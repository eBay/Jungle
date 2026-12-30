/************************************************************************
Copyright 2017-present eBay Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#pragma once

#include "packed_btree.h"
#include "packed_btree_status.h"

#include <libjungle/sized_buf.h>

#include <map>
#include <memory>
#include <string>
#include <vector>

#include <stdint.h>

namespace jungle {

class FileOps;
class FileHandle;

struct PackedBtreeStoreOptions {
    PackedBtreeStoreOptions()
        : fileOps(nullptr)
        , useSeqTree(true)
        {}

    // Jungle file operations to access the file.
    // Not owned, should outlive the store.
    FileOps* fileOps;

    // Options of each tree. `fileOps` in it is ignored, as the store
    // gives its own file operations to the trees.
    PackedBtreeOptions treeOptions;

    // Maintain the sequence number tree. Applied only to a new file.
    // An existing file follows the number of trees in its last marker.
    bool useSeqTree;
};

/**
 * A file of Packed B+trees.
 *
 * The store has up to two trees in a single file:
 *   - Key tree (`KEY_TREE`): records by key.
 *   - Sequence number tree (`SEQ_TREE`), optional (`useSeqTree`): the
 *     location of the record of each sequence number in the key tree.
 *     Its key is the sequence number in UVar, and its value is the offset
 *     of the terminal node and the index of the record in the node, both
 *     in UVar.
 *
 * Only the key tree is modified by `set()` and `del()`, and the sequence
 * number tree is updated at commit: new records get their locations, and
 * the sequence numbers of overwritten or removed records are removed.
 * Other records are not touched, as they stay where they were in the
 * append-only file.
 *
 * The store assigns sequence numbers: each `set()` takes the last
 * sequence number + 1, or the given one which should be bigger than the
 * last one.
 *
 * Nodes of all trees are appended to the file. At each commit, after all
 * dirty nodes are appended, a marker of `MARKER_SIZE` bytes is appended at
 * the next offset aligned to `MARKER_SIZE`, which has the last sequence
 * number and the root offsets of all trees:
 *   magic number "MARK"                4 bytes
 *   CRC32 (excluding magic and CRC)    4 bytes
 *   format version                     1 byte
 *   last sequence number               8 bytes
 *   number of trees (T)                1 byte
 *   root offsets                       8 bytes * T
 *   reserved (zero)                    the rest
 *
 * All integers are encoded in big endian.
 *
 * When the file is opened, the last marker is found by scanning the file
 * backward from its end by `MARKER_SIZE`, and the trees are opened from
 * the root offsets in it.
 *
 * Not thread-safe.
 */
class PackedBtreeStore {
public:
    static const size_t MARKER_SIZE = 512;
    static const uint8_t MARKER_FORMAT_VERSION = 0;

    enum TreeId : size_t {
        KEY_TREE = 0,
        SEQ_TREE = 1,
    };
    static const size_t MAX_NUM_TREES = 2;

    PackedBtreeStore(const PackedBtreeStoreOptions& options);

    ~PackedBtreeStore();

    /**
     * Open the file at the given path, creating it if it does not exist.
     *
     * If the file is empty, the store starts with empty trees, with the
     * sequence number tree if `useSeqTree` is set. Otherwise, the trees in
     * the last marker in the file are opened, regardless of `useSeqTree`.
     * Anything after the last marker (e.g., an incomplete commit) is
     * ignored, and left as it is.
     *
     * Returns `MARKER_NOT_FOUND` if the file is not empty but has no marker,
     * `UNSUPPORTED_VERSION` if the last marker has an unknown format version,
     * or `CORRUPTED_MARKER` if it has no tree or more than `MAX_NUM_TREES`.
     * If it fails, the store is not opened.
     */
    PackedBtreeStatus open(const std::string& path);

    /**
     * Close the file. All uncommitted changes are discarded.
     */
    PackedBtreeStatus close();

    bool isOpened() const { return fHandle != nullptr; }

    /**
     * Insert or update the given key with the next sequence number, which
     * is the last sequence number + 1. It is visible to `get()` after the
     * next `commit()`.
     *
     * Returns `INVALID_SEQNUM` if the last sequence number is `UINT64_MAX`.
     *
     * @param[out] seq_num_out Assigned sequence number. Can be `nullptr`.
     */
    PackedBtreeStatus set(const SizedBuf& key,
                          const SizedBuf& meta,
                          const SizedBuf& value,
                          uint64_t* seq_num_out = nullptr);

    /**
     * Same as above, but with the given sequence number, which then
     * becomes the last sequence number.
     *
     * Returns `INVALID_SEQNUM` if it is equal to or smaller than the last
     * sequence number.
     *
     * The sequence number is consumed only if the key is modified, which
     * can happen even if it fails after that (e.g., by split).
     */
    PackedBtreeStatus set(const SizedBuf& key,
                          uint64_t seq_num,
                          const SizedBuf& meta,
                          const SizedBuf& value);

    /**
     * Remove the given key, which is applied to `get()` after the next
     * `commit()`. Returns `KEY_NOT_FOUND` if the key does not exist.
     */
    PackedBtreeStatus del(const SizedBuf& key);

    /**
     * Find the given key in the last commit. Same as `PackedBtree::get()`:
     * meta and value are newly allocated, and the caller is responsible
     * for freeing them.
     *
     * @param[out] seq_num_out Can be `nullptr`.
     * @param[out] meta_out Can be `nullptr`.
     * @param[out] value_out Can be `nullptr`.
     */
    PackedBtreeStatus get(const SizedBuf& key,
                          uint64_t* seq_num_out,
                          SizedBuf* meta_out,
                          SizedBuf* value_out);

    /**
     * Find the record of the given sequence number in the last commit of
     * the sequence number tree. Key, meta, and value are newly allocated,
     * and the caller is responsible for freeing them.
     *
     * Returns `NO_SEQ_TREE` if the store does not have the sequence number
     * tree, or `KEY_NOT_FOUND` if the sequence number does not exist.
     *
     * @param[out] key_out Can be `nullptr`.
     * @param[out] meta_out Can be `nullptr`.
     * @param[out] value_out Can be `nullptr`.
     */
    PackedBtreeStatus getSN(uint64_t seq_num,
                            SizedBuf* key_out,
                            SizedBuf* meta_out,
                            SizedBuf* value_out);

    /**
     * Commit the key tree, update and commit the sequence number tree,
     * sync the file, and append a marker that has the last sequence number
     * and their root offsets. Then sync the file again.
     *
     * Does nothing if nothing has been modified after the last marker.
     *
     * If it fails, it can be retried. Data appended so far by the failed
     * attempt is overwritten by the retry.
     */
    PackedBtreeStatus commit();

    /**
     * Offset of the last marker, written by `commit()` or found by
     * `open()`. `PackedBtree::INVALID_OFFSET` if there is no marker yet.
     */
    uint64_t getLastMarkerOffset() const { return lastMarkerOffset; }

    /**
     * The last sequence number assigned by `set()`, including uncommitted
     * ones. 0 if never assigned. After `open()`, it is the one in the last
     * marker.
     */
    uint64_t getLastSeqNum() const { return lastSeqNum; }

    /**
     * True if the opened file has the sequence number tree.
     */
    bool hasSeqTree() const { return trees.size() > SEQ_TREE; }

    /**
     * Iterator over the last commit of the store, in key order on the key
     * tree (`init()`), or in sequence number order on the sequence number
     * tree (`initSN()`). Same as `PackedBtree::Iterator`: it is a snapshot
     * of the last commit of the tree at init, and uncommitted changes are
     * never seen.
     *
     * The store should stay opened while the iterator is used, and the
     * iterator should be closed before the store is closed.
     *
     * Same API and behavior as `TableFile::Iterator`. See
     * `PackedBtree::Iterator` for details.
     *
     * Not thread-safe.
     */
    class Iterator {
    public:
        Iterator();
        ~Iterator();

        enum SeekOption {
            GREATER = 0,
            SMALLER = 1,
        };

        /**
         * Initialize the iterator over the keys in [`start_key`,
         * `end_key`] of the last commit, and place the cursor at the first
         * key. Empty `start_key` or `end_key` means no bound.
         *
         * Returns `NOT_OPENED` if the store is not opened.
         */
        PackedBtreeStatus init(PackedBtreeStore* store,
                               const SizedBuf& start_key,
                               const SizedBuf& end_key);

        /**
         * Initialize the iterator over the sequence numbers in [`min_seq`,
         * `max_seq`] of the last commit of the sequence number tree, and
         * place the cursor at the first one.
         *
         * Returns `NOT_OPENED` if the store is not opened, or `NO_SEQ_TREE`
         * if it does not have the sequence number tree.
         */
        PackedBtreeStatus initSN(PackedBtreeStore* store,
                                 uint64_t min_seq,
                                 uint64_t max_seq);

        /**
         * Same as `PackedBtree::Iterator::get()`: key, meta, and value are
         * newly allocated, and the caller is responsible for freeing them.
         */
        PackedBtreeStatus get(SizedBuf* key_out,
                              uint64_t* seq_num_out,
                              SizedBuf* meta_out,
                              SizedBuf* value_out);

        PackedBtreeStatus getMeta(SizedBuf* key_out,
                                  uint64_t* seq_num_out,
                                  SizedBuf* meta_out,
                                  size_t* value_size_out);

        PackedBtreeStatus prev();

        PackedBtreeStatus next();

        /**
         * Returns `INVALID_PARAMETERS` if initialized by `initSN()`.
         */
        PackedBtreeStatus seek(const SizedBuf& key, SeekOption opt = GREATER);

        /**
         * Same as `seek()`, but by sequence number. Returns
         * `INVALID_PARAMETERS` if initialized by `init()`.
         */
        PackedBtreeStatus seekSN(uint64_t seqnum, SeekOption opt = GREATER);

        PackedBtreeStatus gotoBegin();

        PackedBtreeStatus gotoEnd();

        PackedBtreeStatus close();

    private:
        enum Mode {
            NONE,
            BY_KEY,
            BY_SEQ,
        };

        // The record that the entry of the sequence number tree at the
        // cursor points to. Any output can be `nullptr`.
        PackedBtreeStatus getSeqRecord(SizedBuf* key_out,
                                       uint64_t* seq_num_out,
                                       SizedBuf* meta_out,
                                       SizedBuf* value_out,
                                       size_t* value_size_out);

        // Set by a successful `init()` or `initSN()`.
        Mode mode;

        // Iterator of the key tree, by `init()`.
        PackedBtree::Iterator keyItr;

        // Iterator of the sequence number tree, by `initSN()`.
        PackedBtree::Iterator seqItr;

        // The store of `initSN()`, to read the records of `seqItr`.
        PackedBtreeStore* store;

        // The terminal node of the key tree that has the last record read
        // by `getSeqRecord()`, and its offset. Records of consecutive
        // sequence numbers are mostly in the same node, so it is not read
        // again for them.
        PackedBtreeNode seqNode;
        uint64_t seqNodeOffset;
    };

private:
    // Writes a file of the same format.
    friend class PackedBtreeBuilder;

    class TreeFileOps;

    // Contents of a marker.
    struct Marker {
        Marker() : lastSeqNum(0) {}

        bool operator==(const Marker& other) const {
            return lastSeqNum == other.lastSeqNum && roots == other.roots;
        }

        uint64_t lastSeqNum;

        // Root offsets of all trees, in the order of `TreeId`.
        std::vector<uint64_t> roots;
    };

    static void encodeMarker(const Marker& marker, uint8_t* buf);

    static PackedBtreeStatus decodeMarker(const uint8_t* buf,
                                          Marker& marker_out);

    // Max size of UVar.
    static const size_t MAX_UVAR_SIZE = 9;

    static SizedBuf encodeSeqKey(uint64_t seq_num,
                                 uint8_t (&buf)[MAX_UVAR_SIZE]);

    static std::string encodeSeqValue(uint64_t node_offset, size_t idx);

    // Read the terminal node of the key tree that the given entry of the
    // sequence number tree points to, into `node`, unless `node_offset`
    // says it is already there. `node_offset` is updated accordingly.
    //
    // Returns `CORRUPTED_NODE` if the entry is broken, or does not point
    // to the record of the same sequence number in a terminal node.
    PackedBtreeStatus readSeqRecord(const SizedBuf& seq_key,
                                    const SizedBuf& seq_value,
                                    PackedBtreeNode& node,
                                    uint64_t& node_offset,
                                    size_t& idx_out);

    PackedBtreeStatus readFile(uint64_t offset, size_t size, void* buf);

    PackedBtreeStatus writeFile(const void* buf, size_t size,
                                uint64_t& offset_out);

    PackedBtreeStatus syncFile();

    PackedBtreeStatus findLastMarker(uint64_t& marker_offset_out,
                                     Marker& marker_out);

    void createTrees(size_t num_trees);

    void removeSeqNum(uint64_t seq_num);

    PackedBtreeStatus applySeqChanges();

    PackedBtreeStoreOptions opt;

    FileHandle* fHandle;

    // File operations given to the trees, to read and append nodes.
    std::unique_ptr<TreeFileOps> treeFileOps;

    std::vector<std::unique_ptr<PackedBtree>> trees;

    // Offset where the next write goes. Data after this, written by a
    // failed write, is overwritten by the next write.
    uint64_t endOffset;

    uint64_t lastMarkerOffset;

    // Contents of the last marker.
    Marker lastMarker;

    // The last sequence number assigned, including uncommitted ones.
    uint64_t lastSeqNum;

    // The last sequence number at the last commit of the key tree.
    // Records with bigger sequence numbers are not committed yet.
    uint64_t keyCommittedSeqNum;

    // Changes to the sequence number tree, by sequence number: the value
    // to set, or empty to remove. Kept until the sequence number tree is
    // committed, so that they are applied again if the commit fails.
    std::map<uint64_t, std::string> pendingSeqChanges;
};

} // namespace jungle

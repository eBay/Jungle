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

#include "packed_btree_node.h"
#include "packed_btree_status.h"

#include <libjungle/sized_buf.h>

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <stdint.h>

namespace jungle {

/**
 * File operations of Packed B+tree, to read and append nodes.
 */
class PackedBtreeFileOps {
public:
    virtual ~PackedBtreeFileOps() {}

    /**
     * Read the node at the given offset, and decode it into `node_out`.
     */
    virtual PackedBtreeStatus read(uint64_t offset,
                                   PackedBtreeNode& node_out) = 0;

    /**
     * Append the given encoded node.
     *
     * @param[out] offset_out Offset where the node starts.
     */
    virtual PackedBtreeStatus append(const SizedBuf& encoded,
                                     uint64_t& offset_out) = 0;
};

struct PackedBtreeOptions {
    static const size_t DEFAULT_MAX_NODE_SIZE = 4096;

    PackedBtreeOptions()
        : fileOps(nullptr)
        , maxTerminalNodeSize(DEFAULT_MAX_NODE_SIZE)
        , maxNonTerminalNodeSize(DEFAULT_MAX_NODE_SIZE)
        {}

    // File operations to read and append nodes.
    // Not owned, should outlive the tree.
    PackedBtreeFileOps* fileOps;

    // A terminal node is split if its estimated size exceeds this,
    // and it has at least 2 keys.
    size_t maxTerminalNodeSize;

    // A non-terminal node is split if its estimated size exceeds this,
    // and it has at least 2 keys.
    size_t maxNonTerminalNodeSize;
};

/**
 * Append-only B+tree consisting of `PackedBtreeNode`s.
 *
 * Terminal nodes (height 1) have records, and non-terminal nodes
 * (height > 1) have the offsets of their children:
 *   key        separator key, equal to or smaller than all keys of the child
 *   seq num    0
 *   meta       empty
 *   value      offset of the child, big endian without leading zero bytes
 *
 * A key goes to the child whose separator key is the largest one
 * equal to or smaller than the key, or the first child if the key is
 * smaller than all separator keys. In the latter case, insert replaces the
 * separator key of the first child with the new key.
 *
 * Modified nodes are kept in memory until `commit()`, which appends them
 * and their ancestors up to the root. The root node is always in memory.
 *
 * Since the tree is append-only, each commit is a version of the tree
 * (MVCC). Uncommitted changes are seen only by the writer (insert, update,
 * and remove), and readers (`get()`) see the last commit only.
 *
 * If a node gets bigger than the max node size by insert or update, it is
 * split into two, and the new node is added to its parent, which may also
 * be split. If the root is split, a new root is added on top of them.
 * Nodes are never merged; compaction (rewriting the tree) does that.
 *
 * Not thread-safe.
 */
class PackedBtree {
public:
    static const uint64_t INVALID_OFFSET = UINT64_MAX;

    // Max size of a child offset in the value of a non-terminal node.
    static const size_t MAX_OFFSET_SIZE = 8;

    /**
     * Encode a child offset into the value of a non-terminal node:
     * big endian without leading zero bytes, so that offset 0 is an empty
     * value.
     *
     * @param buf Buffer for the encoded offset, which the result refers to.
     */
    static SizedBuf encodeOffset(uint64_t offset,
                                 uint8_t (&buf)[MAX_OFFSET_SIZE]);

    struct Header {
        Header() : rootOffset(INVALID_OFFSET) {}

        // Offset of the root node of the last commit,
        // `INVALID_OFFSET` if never committed.
        uint64_t rootOffset;
    };

    // Location of a record in the file.
    struct RecordLocation {
        uint64_t seqNum;
        // Offset of the terminal node.
        uint64_t nodeOffset;
        // Index of the record in the node.
        size_t idx;
    };

    /**
     * Create an empty tree, which has an empty root node (height 1)
     * in memory. It is appended at the first `commit()`.
     */
    PackedBtree(const PackedBtreeOptions& options);

    ~PackedBtree();

    /**
     * Open the tree whose root node is at the given offset.
     * All uncommitted changes are discarded.
     *
     * If reading the root node fails, nothing is changed.
     */
    PackedBtreeStatus open(uint64_t root_offset);

    const Header& getHeader() const { return header; }

    /**
     * Height of the tree, which is the height of the root node.
     */
    uint8_t getHeight() const { return root->node.getHeight(); }

    /**
     * Same as `PackedBtreeNode::insert()`, on the terminal node of the key.
     * Then split nodes if needed.
     */
    PackedBtreeStatus insert(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf& meta,
                             const SizedBuf& value);

    /**
     * Same as `PackedBtreeNode::update()`, on the terminal node of the key.
     * Then split nodes if needed, since the node can get bigger.
     */
    PackedBtreeStatus update(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf* meta,
                             const SizedBuf* value);

    /**
     * Insert the key if it does not exist, or update it otherwise
     * (replacing both meta and value), with a single traversal.
     * Then split nodes if needed.
     *
     * @param[out] modified_out True if the key has been modified, even if
     *                          it fails after that (e.g., by split).
     *                          Can be `nullptr`.
     * @param[out] prev_seq_num_out If the key has been modified, the
     *                              sequence number of the key before that,
     *                              or 0 if the key did not exist.
     *                              Can be `nullptr`.
     */
    PackedBtreeStatus upsert(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf& meta,
                             const SizedBuf& value,
                             bool* modified_out = nullptr,
                             uint64_t* prev_seq_num_out = nullptr);

    /**
     * Same as `PackedBtreeNode::remove()`, on the terminal node of the key.
     *
     * @param[out] prev_seq_num_out Sequence number of the removed key.
     *                              Can be `nullptr`.
     */
    PackedBtreeStatus remove(const SizedBuf& key,
                             uint64_t* prev_seq_num_out = nullptr);

    /**
     * Find the given key in the last commit, for readers.
     * Uncommitted changes are not seen. Returns `KEY_NOT_FOUND` if never
     * committed.
     *
     * It starts from the root of the last commit, and reads its children
     * from the file, without using the nodes of the writer in memory.
     *
     * Unlike `PackedBtreeNode::get()`, meta and value are copied into
     * newly allocated memory, since the node is freed on return.
     * The caller is responsible for freeing them, by using
     * `SizedBuf::free()` or `SizedBuf::Holder`.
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
     * Encode and append all nodes modified after the last commit,
     * children first, and reflect their new offsets in their parents,
     * up to the root. Then update the root offset in the header, make the
     * new root visible to readers, and free all nodes in memory except for
     * the root.
     *
     * Does nothing if nothing has been modified.
     *
     * If it fails, the header is not changed and all uncommitted changes
     * are kept, so that it can be retried. Nodes appended so far are
     * left unreferenced.
     *
     * @param[out] new_records_out If given, the locations of the records in
     *                             the appended terminal nodes whose sequence
     *                             numbers are bigger than `after_seq_num`.
     *                             Set only if it succeeds.
     */
    PackedBtreeStatus commit(std::vector<RecordLocation>* new_records_out
                                 = nullptr,
                             uint64_t after_seq_num = 0);

    /**
     * Iterator over the last commit of the tree, in key order.
     *
     * It is a snapshot: it sees the last commit at `init()`, and is not
     * affected by later modifications or commits. Uncommitted changes are
     * never seen. It reads nodes from the file through the file operations
     * of the tree, so the tree should outlive the iterator.
     *
     * The API and behavior are the same as `TableFile::Iterator` by key:
     *   - `init()` places the cursor at the first key in the range.
     *   - `next()` and `prev()` return `OUT_OF_RANGE` at the end, and the
     *     cursor stays where it was.
     *   - `seek()` with `GREATER` goes to the smallest key equal to or
     *     bigger than the given key, and if there is no such key, to the
     *     last key. `SMALLER` is the opposite.
     *   - `get()` returns `KEY_NOT_FOUND` if there is no key in the range.
     *
     * A tree only knows its keys, so iteration by sequence number
     * (`initSN()` and `seekSN()`) is done by `PackedBtreeStore::Iterator`,
     * on a tree whose keys are sequence numbers.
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
         * If the tree has never been committed, the iterator has no key.
         */
        PackedBtreeStatus init(PackedBtree* tree,
                               const SizedBuf& start_key,
                               const SizedBuf& end_key);

        /**
         * Get the key at the cursor. Returns `KEY_NOT_FOUND` if there is
         * no key in the range.
         *
         * Key, meta, and value are copied into newly allocated memory.
         * The caller is responsible for freeing them, by using
         * `SizedBuf::free()` or `SizedBuf::Holder`.
         *
         * @param[out] key_out Can be `nullptr`.
         * @param[out] seq_num_out Can be `nullptr`.
         * @param[out] meta_out Can be `nullptr`.
         * @param[out] value_out Can be `nullptr`.
         */
        PackedBtreeStatus get(SizedBuf* key_out,
                              uint64_t* seq_num_out,
                              SizedBuf* meta_out,
                              SizedBuf* value_out);

        /**
         * Same as `get()`, but returns the value size instead of the value.
         *
         * @param[out] value_size_out Can be `nullptr`.
         */
        PackedBtreeStatus getMeta(SizedBuf* key_out,
                                  uint64_t* seq_num_out,
                                  SizedBuf* meta_out,
                                  size_t* value_size_out);

        PackedBtreeStatus prev();

        PackedBtreeStatus next();

        /**
         * Move the cursor to the given key, or a nearby key according to
         * `opt`. If there is no such key in the range, it moves to the last
         * key (`GREATER`) or the first key (`SMALLER`).
         *
         * Returns `OUT_OF_RANGE` if there is no key in the range.
         */
        PackedBtreeStatus seek(const SizedBuf& key, SeekOption opt = GREATER);

        PackedBtreeStatus gotoBegin();

        PackedBtreeStatus gotoEnd();

        PackedBtreeStatus close();

    private:
        // A node on the path from the root to the cursor.
        struct Level {
            std::shared_ptr<const PackedBtreeNode> node;
            // Index of the child, or of the key for a terminal node.
            size_t idx;
        };
        using Path = std::vector<Level>;

        PackedBtreeStatus descend(Path& path,
                                  const SizedBuf* key,
                                  bool forward);

        PackedBtreeStatus locate(const SizedBuf* key,
                                 bool forward,
                                 Path& path_out);

        PackedBtreeStatus normalizeForward(Path& path);

        PackedBtreeStatus normalizeBackward(Path& path);

        PackedBtreeStatus seekInRange(const SizedBuf* key,
                                      bool forward,
                                      bool& found_out);

        bool afterEnd(const std::string& key) const;

        bool beforeStart(const std::string& key) const;

        // `nullptr` if not initialized.
        PackedBtree* tree;

        // Root of the last commit at `init()`. `nullptr` if the tree
        // has never been committed.
        std::shared_ptr<const PackedBtreeNode> root;

        std::string startKey;
        std::string endKey;
        bool hasEndKey;

        // Path to the key at the cursor. Empty if there is no key in
        // the range.
        Path path;
    };

private:
    struct MemNode {
        PackedBtreeNode node;

        // Children modified after the last commit,
        // keyed by their separator keys in `node`.
        std::map<std::string, std::unique_ptr<MemNode>, std::less<>>
            dirtyChildren;
    };

    // A node on the path from the root to a terminal node.
    struct PathStep {
        PathStep() : memNode(nullptr) {}

        // Either a node in memory, or `loaded`.
        MemNode* memNode;

        // Set if the node has been read from the file, and is not
        // attached to its parent yet.
        std::unique_ptr<MemNode> loaded;

        // Separator key of this node in its parent. Empty for the root.
        std::string sepKey;
    };

    PackedBtreeStatus findTerminal(const SizedBuf& key,
                                   std::vector<PathStep>& path_out);

    void markDirty(std::vector<PathStep>& path);

    PackedBtreeStatus splitIfNeeded(std::vector<PathStep>& path);

    PackedBtreeStatus lowerSepKeys(std::vector<PathStep>& path,
                                   const SizedBuf& key);

    PackedBtreeStatus addToParent(MemNode& parent,
                                  std::unique_ptr<MemNode> right,
                                  const std::string& middle_key);

    PackedBtreeStatus growRoot(std::unique_ptr<MemNode> right,
                               const std::string& middle_key);

    PackedBtreeStatus commitNode(MemNode& mem_node,
                                 uint64_t after_seq_num,
                                 std::vector<RecordLocation>* new_records,
                                 uint64_t& offset_out);

    PackedBtreeStatus readChild(const PackedBtreeNode& parent,
                                uint64_t offset,
                                PackedBtreeNode& child_out) const;

    PackedBtreeStatus readChildAt(const PackedBtreeNode& parent,
                                  size_t idx,
                                  PackedBtreeNode& child_out) const;

    PackedBtreeOptions opt;

    Header header;

    // Root of the writer, which may have uncommitted changes.
    std::unique_ptr<MemNode> root;

    // Root of the last commit, for readers. Never modified, but replaced
    // at commit. Iterators share it as their snapshot.
    // `nullptr` if never committed.
    std::shared_ptr<const PackedBtreeNode> committedRoot;

    // True if the root has been modified after the last commit,
    // which means there is something to commit.
    bool rootDirty;
};

} // namespace jungle

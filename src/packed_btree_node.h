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

#include "packed_btree_status.h"

#include <libjungle/sized_buf.h>

#include <functional>
#include <map>
#include <string>
#include <vector>

#include <stdint.h>

namespace jungle {

/**
 * A single node of Packed B+tree.
 *
 * The node keeps the last encoded (or decoded) binary as-is, and tracks
 * modifications made after that in a separate in-memory dirty map.
 * Both are merged into a new binary by `encode()`.
 *
 *   << Encoded format >>
 *   magic number "PACK"                4 bytes
 *   CRC32 (excluding magic and CRC)    4 bytes
 *   format version                     1 byte
 *   height (1 for the bottom-most)     1 byte
 *   flags                              4 bytes
 *   node length                        4 bytes
 *   number of keys (N)                 2 bytes
 *   common prefix length (P)           UVar
 *   common prefix                      P bytes
 *   key offsets in the node            2 bytes * N (4 bytes if LARGE_NODE)
 *   N key-meta-value tuples, sorted by key:
 *     key length                       2 bytes
 *     meta length                      2 bytes
 *     value length                     UVar
 *     sequence number                  UVar
 *     key (excluding common prefix), meta, value
 *
 * All integers are encoded in big endian.
 * Common prefix is the longest common prefix of all keys in the node,
 * and each tuple stores only the rest of its key.
 *
 *   << Flags >>
 *   0x00000001 LARGE_NODE: key offsets are 4 bytes instead of 2 bytes.
 *              Set only if the node does not fit in `MAX_SMALL_NODE_SIZE`
 *              with 2-byte key offsets.
 *
 * Not thread-safe.
 */
class PackedBtreeNode {
public:
    static const uint8_t FORMAT_VERSION = 0;
    static const size_t HEADER_SIZE = 20;
    static const uint8_t DEFAULT_HEIGHT = 1;
    static const uint32_t FLAG_LARGE_NODE = 0x1;
    // Max node size with 2-byte key offsets.
    static const size_t MAX_SMALL_NODE_SIZE = 65536;
    // Max node size with 4-byte key offsets (LARGE_NODE).
    static const size_t MAX_NODE_SIZE = UINT32_MAX;
    static const size_t MAX_NUM_KEYS = 65535;
    static const size_t MAX_KEY_SIZE = 65535;
    static const size_t MAX_META_SIZE = 65535;

    PackedBtreeNode();

    ~PackedBtreeNode();

    /**
     * Merge the current binary and dirty map into a new binary,
     * which replaces the current binary. The dirty map is cleared.
     *
     * If the result exceeds `MAX_NODE_SIZE` or `MAX_NUM_KEYS`,
     * nothing is changed and `NODE_SIZE_EXCEEDED` is returned.
     *
     * @param[out] encoded_out Refers to the new binary owned by this node.
     *                         Valid until the next `encode()` or `decode()`.
     */
    PackedBtreeStatus encode(SizedBuf& encoded_out);

    /**
     * Verify the CRC of the given binary and keep a copy of it as-is.
     * Individual key offsets and keys are not verified.
     * The dirty map is cleared.
     *
     * The given binary can be bigger than the node; only the node length
     * in the header is used.
     *
     * If verification fails, nothing is changed.
     */
    PackedBtreeStatus decode(const SizedBuf& encoded);

    /**
     * Read the node length from the header of the given binary, without
     * verifying the rest of the node. The binary should have at least
     * `HEADER_SIZE` bytes, but does not need to have the entire node.
     *
     * Returns `INVALID_MAGIC` if the magic number is not `PACK`, or
     * `CORRUPTED_NODE` if the binary is smaller than `HEADER_SIZE` or
     * the node length is smaller than `HEADER_SIZE`.
     */
    static PackedBtreeStatus getNodeLength(const SizedBuf& encoded,
                                           size_t& length_out);

    /**
     * Height of this node in the tree. 1 is the bottom-most.
     */
    uint8_t getHeight() const { return height; }

    /**
     * Set the height of this node, applied at the next `encode()`.
     * Returns `INVALID_PARAMETERS` if it is 0.
     */
    PackedBtreeStatus setHeight(uint8_t new_height);

    /**
     * Insert a new key. Returns `KEY_ALREADY_EXISTS` if the key exists.
     */
    PackedBtreeStatus insert(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf& meta,
                             const SizedBuf& value);

    /**
     * Update the sequence number, and the meta and/or value of
     * an existing key. Returns `KEY_NOT_FOUND` if the key does not exist.
     *
     * @param seq_num Always replaces the current sequence number.
     * @param meta If `nullptr`, the current meta is kept.
     * @param value If `nullptr`, the current value is kept.
     */
    PackedBtreeStatus update(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf* meta,
                             const SizedBuf* value);

    /**
     * Remove an existing key.
     * Returns `KEY_NOT_FOUND` if the key does not exist.
     */
    PackedBtreeStatus remove(const SizedBuf& key);

    /*
     * Lookups for readers and writers.
     *
     * The binary is the last committed version of this node, while the
     * dirty map has uncommitted modifications that only the writer should
     * see. Hence the lookups for readers (`get()`, `getFloor()`, and
     * `getFirst()`) see the binary only, and those for the writer
     * (`getLatest()`, `getFloorLatest()`, and `getFirstLatest()`) see the
     * dirty map on top of the binary.
     */

    /**
     * Find the given key in the binary only, for readers.
     * Returns `KEY_NOT_FOUND` if the key does not exist.
     *
     * Returned meta and value refer to the memory owned by this node,
     * valid until the next non-const call.
     *
     * @param[out] seq_num_out Can be `nullptr`.
     * @param[out] meta_out Can be `nullptr`.
     * @param[out] value_out Can be `nullptr`.
     */
    PackedBtreeStatus get(const SizedBuf& key,
                          uint64_t* seq_num_out,
                          SizedBuf* meta_out,
                          SizedBuf* value_out) const;

    /**
     * Same as `get()`, but including the dirty map, for the writer:
     * from the dirty map first and then the binary.
     */
    PackedBtreeStatus getLatest(const SizedBuf& key,
                                uint64_t* seq_num_out,
                                SizedBuf* meta_out,
                                SizedBuf* value_out) const;

    /**
     * Find the largest key that is equal to or smaller than the given key,
     * in the binary only, for readers.
     * Returns `KEY_NOT_FOUND` if there is no such key.
     *
     * Returned meta and value refer to the memory owned by this node,
     * valid until the next non-const call.
     *
     * @param[out] key_out Copy of the found key. Can be `nullptr`.
     * @param[out] seq_num_out Can be `nullptr`.
     * @param[out] meta_out Can be `nullptr`.
     * @param[out] value_out Can be `nullptr`.
     */
    PackedBtreeStatus getFloor(const SizedBuf& key,
                               std::string* key_out,
                               uint64_t* seq_num_out,
                               SizedBuf* meta_out,
                               SizedBuf* value_out) const;

    /**
     * Same as `getFloor()`, but including the dirty map, for the writer.
     */
    PackedBtreeStatus getFloorLatest(const SizedBuf& key,
                                     std::string* key_out,
                                     uint64_t* seq_num_out,
                                     SizedBuf* meta_out,
                                     SizedBuf* value_out) const;

    /**
     * Find the smallest key in the binary only, for readers.
     * Returns `KEY_NOT_FOUND` if there is no key.
     *
     * Outputs are the same as `getFloor()`.
     */
    PackedBtreeStatus getFirst(std::string* key_out,
                               uint64_t* seq_num_out,
                               SizedBuf* meta_out,
                               SizedBuf* value_out) const;

    /**
     * Same as `getFirst()`, but including the dirty map, for the writer.
     */
    PackedBtreeStatus getFirstLatest(std::string* key_out,
                                     uint64_t* seq_num_out,
                                     SizedBuf* meta_out,
                                     SizedBuf* value_out) const;

    /*
     * Index-based lookups for readers, on the binary only. Indexes are in
     * key order, from 0 to `getNumBinaryKeys() - 1`.
     */

    /**
     * Number of keys in the binary only, for readers.
     */
    size_t getNumBinaryKeys() const { return numBinaryKeys; }

    /**
     * Index of the first key in the binary that is equal to or bigger than
     * the given key. `getNumBinaryKeys()` if there is no such key.
     */
    size_t lowerBound(const SizedBuf& key) const;

    /**
     * Index of the first key in the binary that is bigger than the given
     * key. `getNumBinaryKeys()` if there is no such key.
     */
    size_t upperBound(const SizedBuf& key) const;

    /**
     * Read the key at the given index of the binary, for readers.
     * Returns `INVALID_PARAMETERS` if the index is out of range.
     *
     * Outputs are the same as `getFloor()`.
     */
    PackedBtreeStatus getAt(size_t idx,
                            std::string* key_out,
                            uint64_t* seq_num_out,
                            SizedBuf* meta_out,
                            SizedBuf* value_out) const;

    /**
     * The last encoded or decoded binary, owned by this node.
     * Valid until the next `encode()` or `decode()`.
     * Empty if never encoded or decoded.
     */
    SizedBuf getBinary() const {
        return SizedBuf(binary.size(), const_cast<uint8_t*>(binary.data()));
    }

    /**
     * Number of keys in this node, including the dirty map.
     */
    size_t getNumKeys() const {
        return numBinaryKeys - numReplacedKeys + numDirtyLiveKeys;
    }

    /**
     * Estimated size of this node when it is encoded, including the dirty
     * map, without encoding it.
     *
     * The common prefix is assumed to be the common prefix of the binary
     * and all keys inserted or updated after that, so it is exact if the
     * common prefix of the merged keys does not get longer (e.g., by
     * removing the first or last key). Otherwise, it is overestimated.
     */
    size_t getEstimatedSize() const;

    /**
     * Move the latter half of the keys to `right_out`: the middle key,
     * which is the key at index `getNumKeys() / 2`, and all keys bigger
     * than that. `right_out` gets the same height.
     *
     * Returns `INVALID_PARAMETERS` if this node has less than 2 keys,
     * or `right_out` is not empty.
     *
     * @param[out] right_out Node to get the latter half.
     * @param[out] middle_key_out The smallest key of `right_out`.
     */
    PackedBtreeStatus split(PackedBtreeNode& right_out,
                            std::string& middle_key_out);

private:
    struct DirtyEntry {
        DirtyEntry() : removed(false), seqNum(0), binarySize(0) {}
        bool removed;
        uint64_t seqNum;
        std::string meta;
        std::string value;
        // Size of the tuple of the same key in `binary`,
        // 0 if not exists in `binary`.
        size_t binarySize;
    };

    // Refers to the memory of either `binary` or `dirtyMap`.
    // The full key is `keyPrefix` + `keySuffix`. `keyPrefix` is the
    // common prefix of `binary`, or empty for `dirtyMap`.
    struct EntryView {
        EntryView() : seqNum(0) {}
        size_t keySize() const { return keyPrefix.size + keySuffix.size; }
        SizedBuf keyPrefix;
        SizedBuf keySuffix;
        uint64_t seqNum;
        SizedBuf meta;
        SizedBuf value;
    };

    static void readDirtyEntry(const std::string& key,
                               const DirtyEntry& entry,
                               EntryView& out);

    void readBinaryEntry(size_t idx, EntryView& out) const;

    bool isTombstone(const std::string& key) const;

    bool findInBinary(const SizedBuf& key, EntryView& out) const;

    bool findLive(const SizedBuf& key, EntryView& out) const;

    bool findFloorInBinary(const SizedBuf& key,
                           bool skip_tombstones,
                           std::string& key_out,
                           EntryView& out) const;

    bool findFirstInBinary(bool skip_tombstones,
                           std::string& key_out,
                           EntryView& out) const;

    bool findLiveFloor(const SizedBuf& key,
                       std::string& key_out,
                       EntryView& out) const;

    bool findLiveFirst(std::string& key_out, EntryView& out) const;

    static void exportEntry(const EntryView& entry,
                            uint64_t* seq_num_out,
                            SizedBuf* meta_out,
                            SizedBuf* value_out);

    void mergeEntries(std::vector<EntryView>& merged_out) const;

    void resetDirtyStats();

    void addDirtyStats(const std::string& key, const DirtyEntry& entry);

    void removeDirtyStats(const std::string& key, const DirtyEntry& entry);

    void shrinkEstPrefix(const SizedBuf& key);

    // Last encoded or decoded binary.
    std::vector<uint8_t> binary;

    // Number of keys in `binary`.
    uint16_t numBinaryKeys;

    // True if `binary` is LARGE_NODE.
    bool largeNode;

    // Height of this node, 1 for the bottom-most.
    uint8_t height;

    // Common prefix of the keys in `binary`, referring to its memory.
    SizedBuf commonPrefix;

    // Position of the key offset array in `binary`.
    size_t keyOffsetsStart;

    // Keys modified after the last encode or decode.
    // Removed keys that exist in `binary` are kept as tombstones.
    std::map<std::string, DirtyEntry, std::less<>> dirtyMap;

    // Statistics of `dirtyMap` for `getNumKeys()` and `getEstimatedSize()`.
    // Number of entries whose key exists in `binary`.
    size_t numReplacedKeys;
    // Sum of `binarySize` of them.
    size_t replacedBinarySize;
    // Number of entries that are not tombstones.
    size_t numDirtyLiveKeys;
    // Sum of the tuple sizes of them, with the full key.
    size_t dirtyLiveSize;

    // Common prefix of `binary` and all keys inserted or updated after
    // that. Valid only if `hasEstPrefix` is true.
    std::string estPrefix;
    bool hasEstPrefix;
};

} // namespace jungle

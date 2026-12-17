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
 *   flags                              3 bytes
 *   number of keys (N)                 2 bytes
 *   key offsets in the node            2 bytes * N (4 bytes if LARGE_NODE)
 *   N key-meta-value tuples, sorted by key:
 *     key length                       2 bytes
 *     meta length                      2 bytes
 *     value length                     UVar
 *     key, meta, value
 *
 * All integers are encoded in big endian.
 *
 *   << Flags >>
 *   0x000001   LARGE_NODE: key offsets are 4 bytes instead of 2 bytes.
 *              Set only if the node does not fit in `MAX_SMALL_NODE_SIZE`
 *              with 2-byte key offsets.
 *
 * Not thread-safe.
 */
class PackedBtreeNode {
public:
    static const uint8_t FORMAT_VERSION = 0;
    static const size_t HEADER_SIZE = 14;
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
     * If verification fails, nothing is changed.
     */
    PackedBtreeStatus decode(const SizedBuf& encoded);

    /**
     * Insert a new key. Returns `KEY_ALREADY_EXISTS` if the key exists.
     */
    PackedBtreeStatus insert(const SizedBuf& key,
                             const SizedBuf& meta,
                             const SizedBuf& value);

    /**
     * Update the meta and/or value of an existing key.
     * Returns `KEY_NOT_FOUND` if the key does not exist.
     *
     * @param meta If `nullptr`, the current meta is kept.
     * @param value If `nullptr`, the current value is kept.
     */
    PackedBtreeStatus update(const SizedBuf& key,
                             const SizedBuf* meta,
                             const SizedBuf* value);

    /**
     * Remove an existing key.
     * Returns `KEY_NOT_FOUND` if the key does not exist.
     */
    PackedBtreeStatus remove(const SizedBuf& key);

    /**
     * Find the given key, from the dirty map first and then the binary.
     *
     * Returned meta and value refer to the memory owned by this node,
     * valid until the next non-const call.
     *
     * @param[out] meta_out Can be `nullptr`.
     * @param[out] value_out Can be `nullptr`.
     */
    PackedBtreeStatus get(const SizedBuf& key,
                          SizedBuf* meta_out,
                          SizedBuf* value_out) const;

private:
    struct DirtyEntry {
        DirtyEntry() : removed(false) {}
        bool removed;
        std::string meta;
        std::string value;
    };

    // Refers to the memory of either `binary` or `dirtyMap`.
    struct EntryView {
        SizedBuf key;
        SizedBuf meta;
        SizedBuf value;
    };

    void readBinaryEntry(size_t idx, EntryView& out) const;

    bool findInBinary(const SizedBuf& key, EntryView& out) const;

    bool findLive(const SizedBuf& key, EntryView& out) const;

    // Last encoded or decoded binary.
    std::vector<uint8_t> binary;

    // Number of keys in `binary`.
    uint16_t numBinaryKeys;

    // True if `binary` is LARGE_NODE.
    bool largeNode;

    // Keys modified after the last encode or decode.
    // Removed keys that exist in `binary` are kept as tombstones.
    std::map<std::string, DirtyEntry, std::less<>> dirtyMap;
};

} // namespace jungle

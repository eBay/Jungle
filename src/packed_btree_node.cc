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

#include "packed_btree_node.h"

#include "crc32.h"
#include "internal_helper.h"

#include <string_view>

#include <assert.h>
#include <string.h>

namespace jungle {

static const uint8_t NODE_MAGIC[4] = {'P', 'A', 'C', 'K'};

static const size_t CRC_OFFSET = 4;

// CRC covers everything after the magic number and CRC itself.
static const size_t CRC_COVERAGE_START = 8;

// Key length (2 bytes) + meta length (2 bytes).
static const size_t ENTRY_FIXED_SIZE = 4;

static inline std::string_view to_view(const SizedBuf& buf) {
    if (!buf.size) return std::string_view();
    return std::string_view((const char*)buf.data, buf.size);
}

static inline SizedBuf to_buf(const std::string& str) {
    return SizedBuf(str.size(), (void*)str.data());
}

static inline size_t entry_size(size_t key_len,
                                size_t meta_len,
                                size_t value_len)
{
    return ENTRY_FIXED_SIZE + RwSerializer::estUVarSize(value_len) +
           key_len + meta_len + value_len;
}

// Parse the key-meta-value tuple at the given offset of `node`,
// with bounds check. `rws` should be a serializer of `node`.
// Returned key, meta, and value refer to the memory of `node`.
static bool parse_entry(RwSerializer& rws,
                        const uint8_t* node,
                        size_t offset,
                        SizedBuf& key_out,
                        SizedBuf& meta_out,
                        SizedBuf& value_out)
{
    if (offset > rws.size()) return false;
    rws.pos(offset);

    Status s;
    size_t key_len = rws.getU16(s);
    size_t meta_len = rws.getU16(s);
    uint64_t value_len = rws.getUVar(s);
    if (!s) return false;
    if (value_len > rws.size() ||
        !rws.available(key_len + meta_len + value_len)) {
        return false;
    }

    uint8_t* ptr = const_cast<uint8_t*>(node) + rws.pos();
    key_out.set(key_len, ptr);
    meta_out.set(meta_len, ptr + key_len);
    value_out.set(value_len, ptr + key_len + meta_len);
    rws.pos(rws.pos() + key_len + meta_len + value_len);
    return true;
}

PackedBtreeNode::PackedBtreeNode()
    : numBinaryKeys(0)
    , largeNode(false)
    {}

PackedBtreeNode::~PackedBtreeNode() {}

void PackedBtreeNode::readBinaryEntry(size_t idx, EntryView& out) const {
    // `decode()` only verifies CRC, so a malformed entry can only come from
    // a buggy encoder. `parse_entry()` still checks bounds, so it is never
    // read out of `binary`.
    RwSerializer rws(const_cast<uint8_t*>(binary.data()), binary.size());
    Status s;
    size_t offset = 0;
    if (largeNode) {
        rws.pos(HEADER_SIZE + idx * 4);
        offset = rws.getU32(s);
    } else {
        rws.pos(HEADER_SIZE + idx * 2);
        offset = rws.getU16(s);
    }
    bool ok = parse_entry(rws, binary.data(), offset,
                          out.key, out.meta, out.value);
    (void)ok;
    assert(ok);
}

bool PackedBtreeNode::findInBinary(const SizedBuf& key, EntryView& out) const {
    size_t lo = 0, hi = numBinaryKeys;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        EntryView entry;
        readBinaryEntry(mid, entry);
        int cmp = SizedBuf::cmp(entry.key, key);
        if (cmp == 0) {
            out = entry;
            return true;
        }
        if (cmp < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return false;
}

bool PackedBtreeNode::findLive(const SizedBuf& key, EntryView& out) const {
    auto entry = dirtyMap.find(to_view(key));
    if (entry != dirtyMap.end()) {
        if (entry->second.removed) return false;
        out.key = to_buf(entry->first);
        out.meta = to_buf(entry->second.meta);
        out.value = to_buf(entry->second.value);
        return true;
    }
    return findInBinary(key, out);
}

PackedBtreeStatus PackedBtreeNode::encode(SizedBuf& encoded_out) {
    // Merge `binary` and `dirtyMap` in key order.
    // If a key exists in both, the one in `dirtyMap` wins.
    std::vector<EntryView> merged;
    merged.reserve(numBinaryKeys + dirtyMap.size());

    size_t idx = 0;
    auto dirty = dirtyMap.begin();
    while (idx < numBinaryKeys || dirty != dirtyMap.end()) {
        EntryView bin_entry;
        int cmp = 1;
        if (idx < numBinaryKeys) {
            readBinaryEntry(idx, bin_entry);
            cmp = (dirty == dirtyMap.end())
                  ? -1
                  : SizedBuf::cmp(bin_entry.key, to_buf(dirty->first));
        }

        if (cmp < 0) {
            merged.push_back(bin_entry);
            idx++;
            continue;
        }
        if (cmp == 0) idx++;

        if (!dirty->second.removed) {
            EntryView dirty_entry;
            dirty_entry.key = to_buf(dirty->first);
            dirty_entry.meta = to_buf(dirty->second.meta);
            dirty_entry.value = to_buf(dirty->second.value);
            merged.push_back(dirty_entry);
        }
        dirty++;
    }

    size_t num_keys = merged.size();
    if (num_keys > MAX_NUM_KEYS) {
        return PackedBtreeStatus::NODE_SIZE_EXCEEDED;
    }

    size_t entries_size = 0;
    for (const EntryView& entry: merged) {
        entries_size += entry_size(entry.key.size,
                                   entry.meta.size,
                                   entry.value.size);
    }

    // Use 4-byte key offsets only if 2-byte ones cannot address the node.
    bool large_node =
        (HEADER_SIZE + num_keys * 2 + entries_size > MAX_SMALL_NODE_SIZE);
    size_t entries_start = HEADER_SIZE + num_keys * (large_node ? 4 : 2);
    size_t total_size = entries_start + entries_size;
    if (total_size > MAX_NODE_SIZE) {
        return PackedBtreeStatus::NODE_SIZE_EXCEEDED;
    }

    std::vector<uint8_t> new_binary(total_size, 0);
    RwSerializer rws(new_binary.data(), new_binary.size());

    // Header. CRC is filled at the end.
    rws.put(NODE_MAGIC, sizeof(NODE_MAGIC));
    rws.putU32(0);
    rws.putU8(FORMAT_VERSION);
    rws.putU24(large_node ? FLAG_LARGE_NODE : 0);
    rws.putU16(num_keys);

    size_t offset = entries_start;
    for (const EntryView& entry: merged) {
        if (large_node) {
            rws.putU32(offset);
        } else {
            rws.putU16(offset);
        }
        offset += entry_size(entry.key.size,
                             entry.meta.size,
                             entry.value.size);
    }

    for (const EntryView& entry: merged) {
        rws.putU16(entry.key.size);
        rws.putU16(entry.meta.size);
        rws.putUVar(entry.value.size);
        if (entry.key.size) rws.put(entry.key.data, entry.key.size);
        if (entry.meta.size) rws.put(entry.meta.data, entry.meta.size);
        if (entry.value.size) rws.put(entry.value.data, entry.value.size);
    }
    assert(rws.pos() == total_size);

    rws.pos(CRC_OFFSET);
    rws.putU32(crc32_8(new_binary.data() + CRC_COVERAGE_START,
                       total_size - CRC_COVERAGE_START,
                       0));

    // `merged` refers to the old `binary` and `dirtyMap`,
    // so they should be replaced after the new binary is built.
    binary.swap(new_binary);
    numBinaryKeys = num_keys;
    largeNode = large_node;
    dirtyMap.clear();

    encoded_out.referTo(SizedBuf(binary.size(), binary.data()));
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::decode(const SizedBuf& encoded) {
    const uint8_t* src = static_cast<const uint8_t*>(encoded.data);
    size_t size = encoded.size;

    if (!src || size < HEADER_SIZE) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }

    RwSerializer rws(const_cast<uint8_t*>(src), size);
    Status s;

    uint8_t magic[sizeof(NODE_MAGIC)];
    rws.get(magic, sizeof(magic));
    if (memcmp(magic, NODE_MAGIC, sizeof(NODE_MAGIC)) != 0) {
        return PackedBtreeStatus::INVALID_MAGIC;
    }

    uint32_t crc = rws.getU32(s);
    uint32_t crc_chk = crc32_8(src + CRC_COVERAGE_START,
                               size - CRC_COVERAGE_START,
                               0);
    if (crc != crc_chk) {
        return PackedBtreeStatus::CHECKSUM_ERROR;
    }

    if (rws.getU8(s) != FORMAT_VERSION) {
        return PackedBtreeStatus::UNSUPPORTED_VERSION;
    }

    // Undefined flags are ignored.
    bool large_node = (rws.getU24(s) & FLAG_LARGE_NODE);

    // Individual offsets and keys are not verified here, for performance.
    // Only the key offset array should fit in the node, so that reading
    // an offset is always safe.
    size_t num_keys = rws.getU16(s);
    assert(s && rws.pos() == HEADER_SIZE);
    if (HEADER_SIZE + num_keys * (large_node ? 4 : 2) > size) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }

    // `encoded` may refer to the current `binary`.
    std::vector<uint8_t> new_binary(src, src + size);
    binary.swap(new_binary);
    numBinaryKeys = num_keys;
    largeNode = large_node;
    dirtyMap.clear();
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::insert(const SizedBuf& key,
                                          const SizedBuf& meta,
                                          const SizedBuf& value)
{
    if (key.size > MAX_KEY_SIZE || meta.size > MAX_META_SIZE) {
        return PackedBtreeStatus::INVALID_PARAMETERS;
    }

    EntryView existing;
    if (findLive(key, existing)) {
        return PackedBtreeStatus::KEY_ALREADY_EXISTS;
    }

    // May overwrite a tombstone.
    DirtyEntry& entry = dirtyMap[std::string(to_view(key))];
    entry.removed = false;
    entry.meta.assign(to_view(meta));
    entry.value.assign(to_view(value));
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::update(const SizedBuf& key,
                                          const SizedBuf* meta,
                                          const SizedBuf* value)
{
    if (!meta && !value) {
        return PackedBtreeStatus::INVALID_PARAMETERS;
    }
    if (meta && meta->size > MAX_META_SIZE) {
        return PackedBtreeStatus::INVALID_PARAMETERS;
    }

    EntryView existing;
    if (!findLive(key, existing)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }

    auto entry = dirtyMap.find(to_view(key));
    if (entry == dirtyMap.end()) {
        // Exists in `binary` only. Copy the part that is not being updated.
        DirtyEntry new_entry;
        if (!meta) new_entry.meta.assign(to_view(existing.meta));
        if (!value) new_entry.value.assign(to_view(existing.value));
        entry = dirtyMap.emplace(std::string(to_view(key)),
                                 std::move(new_entry)).first;
    }

    if (meta) entry->second.meta.assign(to_view(*meta));
    if (value) entry->second.value.assign(to_view(*value));
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::remove(const SizedBuf& key) {
    EntryView existing;
    if (!findLive(key, existing)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }

    EntryView bin_entry;
    if (findInBinary(key, bin_entry)) {
        // Leave a tombstone to hide the one in `binary`.
        DirtyEntry& entry = dirtyMap[std::string(to_view(key))];
        entry.removed = true;
        entry.meta.clear();
        entry.value.clear();
    } else {
        // Exists in `dirtyMap` only.
        dirtyMap.erase(dirtyMap.find(to_view(key)));
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::get(const SizedBuf& key,
                                       SizedBuf* meta_out,
                                       SizedBuf* value_out) const
{
    EntryView entry;
    if (!findLive(key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    if (meta_out) meta_out->referTo(entry.meta);
    if (value_out) value_out->referTo(entry.value);
    return PackedBtreeStatus::OK;
}

} // namespace jungle

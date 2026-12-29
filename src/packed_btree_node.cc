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

#include <algorithm>
#include <iterator>
#include <string_view>

#include <assert.h>
#include <string.h>

namespace jungle {

static const uint8_t NODE_MAGIC[4] = {'P', 'A', 'C', 'K'};

static const size_t CRC_OFFSET = 4;

// CRC covers everything after the magic number and CRC itself.
static const size_t CRC_COVERAGE_START = 8;

static const size_t NODE_LENGTH_OFFSET = 14;

// Key length (2 bytes) + meta length (2 bytes).
static const size_t ENTRY_FIXED_SIZE = 4;

static inline std::string_view to_view(const SizedBuf& buf) {
    if (!buf.size) return std::string_view();
    return std::string_view((const char*)buf.data, buf.size);
}

static inline SizedBuf to_buf(const std::string& str) {
    return SizedBuf(str.size(), (void*)str.data());
}

static inline std::string join_split_key(const SizedBuf& prefix,
                                         const SizedBuf& suffix)
{
    std::string key;
    key.reserve(prefix.size + suffix.size);
    key.append(to_view(prefix));
    key.append(to_view(suffix));
    return key;
}

static inline size_t entry_size(size_t key_len,
                                uint64_t seq_num,
                                size_t meta_len,
                                size_t value_len)
{
    return ENTRY_FIXED_SIZE + RwSerializer::estUVarSize(value_len) +
           RwSerializer::estUVarSize(seq_num) +
           key_len + meta_len + value_len;
}

// Compare the key split into `prefix` + `suffix` with `key`.
static int cmp_split_key(const SizedBuf& prefix,
                         const SizedBuf& suffix,
                         const SizedBuf& key)
{
    size_t len = std::min(prefix.size, key.size);
    int cmp = SizedBuf::cmp(SizedBuf(len, prefix.data),
                            SizedBuf(len, key.data));
    if (cmp != 0) return cmp;
    // `key` is a prefix of `prefix`, so it is smaller.
    if (key.size < prefix.size) return 1;
    return SizedBuf::cmp(suffix, SizedBuf(key.size - prefix.size,
                                          key.data + prefix.size));
}

static inline uint8_t split_key_at(const SizedBuf& prefix,
                                   const SizedBuf& suffix,
                                   size_t idx)
{
    return (idx < prefix.size) ? prefix.data[idx]
                               : suffix.data[idx - prefix.size];
}

// Write [begin, end) of the key split into `prefix` + `suffix`.
static void put_split_key(RwSerializer& rws,
                          const SizedBuf& prefix,
                          const SizedBuf& suffix,
                          size_t begin,
                          size_t end)
{
    if (begin >= end) return;
    if (begin < prefix.size) {
        size_t prefix_end = std::min(end, (size_t)prefix.size);
        rws.put(prefix.data + begin, prefix_end - begin);
    }
    if (end > prefix.size) {
        size_t suffix_begin = std::max(begin, (size_t)prefix.size) -
                              prefix.size;
        rws.put(suffix.data + suffix_begin,
                end - prefix.size - suffix_begin);
    }
}

// If `key` starts with `prefix`, set the rest of `key` to `suffix_out`.
static bool strip_prefix(const SizedBuf& key,
                         const SizedBuf& prefix,
                         SizedBuf& suffix_out)
{
    if (key.size < prefix.size) return false;
    if (SizedBuf::cmp(SizedBuf(prefix.size, key.data), prefix) != 0) {
        return false;
    }
    suffix_out.set(key.size - prefix.size, key.data + prefix.size);
    return true;
}

// Parse the key-meta-value tuple at the given offset of `node`,
// with bounds check. `rws` should be a serializer of `node`.
// Returned key (excluding common prefix), meta, and value refer to
// the memory of `node`.
static bool parse_entry(RwSerializer& rws,
                        const uint8_t* node,
                        size_t offset,
                        SizedBuf& key_out,
                        uint64_t& seq_num_out,
                        SizedBuf& meta_out,
                        SizedBuf& value_out)
{
    if (offset > rws.size()) return false;
    rws.pos(offset);

    Status s;
    size_t key_len = rws.getU16(s);
    size_t meta_len = rws.getU16(s);
    uint64_t value_len = rws.getUVar(s);
    if (s) seq_num_out = rws.getUVar(s);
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
    , height(DEFAULT_HEIGHT)
    , keyOffsetsStart(HEADER_SIZE)
    , numReplacedKeys(0)
    , replacedBinarySize(0)
    , numDirtyLiveKeys(0)
    , dirtyLiveSize(0)
    , hasEstPrefix(false)
    {}

PackedBtreeNode::~PackedBtreeNode() {}

void PackedBtreeNode::readDirtyEntry(const std::string& key,
                                     const DirtyEntry& entry,
                                     EntryView& out)
{
    out.keyPrefix = SizedBuf();
    out.keySuffix = to_buf(key);
    out.seqNum = entry.seqNum;
    out.meta = to_buf(entry.meta);
    out.value = to_buf(entry.value);
}

void PackedBtreeNode::readBinaryEntry(size_t idx, EntryView& out) const {
    // `decode()` only verifies CRC, so a malformed entry can only come from
    // a buggy encoder. `parse_entry()` still checks bounds, so it is never
    // read out of `binary`.
    RwSerializer rws(const_cast<uint8_t*>(binary.data()), binary.size());
    Status s;
    size_t offset = 0;
    if (largeNode) {
        rws.pos(keyOffsetsStart + idx * 4);
        offset = rws.getU32(s);
    } else {
        rws.pos(keyOffsetsStart + idx * 2);
        offset = rws.getU16(s);
    }
    bool ok = parse_entry(rws, binary.data(), offset,
                          out.keySuffix, out.seqNum, out.meta, out.value);
    out.keyPrefix = commonPrefix;
    (void)ok;
    assert(ok);
}

bool PackedBtreeNode::isTombstone(const std::string& key) const {
    auto entry = dirtyMap.find(key);
    return entry != dirtyMap.end() && entry->second.removed;
}

bool PackedBtreeNode::findInBinary(const SizedBuf& key, EntryView& out) const {
    // All keys in `binary` start with the common prefix.
    SizedBuf suffix;
    if (!strip_prefix(key, commonPrefix, suffix)) return false;

    size_t lo = 0, hi = numBinaryKeys;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        EntryView entry;
        readBinaryEntry(mid, entry);
        int cmp = SizedBuf::cmp(entry.keySuffix, suffix);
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
        readDirtyEntry(entry->first, entry->second, out);
        return true;
    }
    return findInBinary(key, out);
}

bool PackedBtreeNode::findFloorInBinary(const SizedBuf& key,
                                        bool skip_tombstones,
                                        std::string& key_out,
                                        EntryView& out) const
{
    // The last key <= `key`.
    for (size_t idx = upperBound(key); idx > 0; --idx) {
        readBinaryEntry(idx - 1, out);
        key_out = join_split_key(out.keyPrefix, out.keySuffix);
        if (!skip_tombstones || !isTombstone(key_out)) return true;
    }
    return false;
}

bool PackedBtreeNode::findFirstInBinary(bool skip_tombstones,
                                        std::string& key_out,
                                        EntryView& out) const
{
    for (size_t idx = 0; idx < numBinaryKeys; ++idx) {
        readBinaryEntry(idx, out);
        key_out = join_split_key(out.keyPrefix, out.keySuffix);
        if (!skip_tombstones || !isTombstone(key_out)) return true;
    }
    return false;
}

bool PackedBtreeNode::findLiveFloor(const SizedBuf& key,
                                    std::string& key_out,
                                    EntryView& out) const
{
    bool found = findFloorInBinary(key, true, key_out, out);

    // From `dirtyMap`. If a key exists in both, the one in `dirtyMap` wins.
    auto dirty =
        std::make_reverse_iterator(dirtyMap.upper_bound(to_view(key)));
    while (dirty != dirtyMap.rend() && dirty->second.removed) dirty++;
    if (dirty != dirtyMap.rend() && (!found || dirty->first >= key_out)) {
        key_out = dirty->first;
        readDirtyEntry(dirty->first, dirty->second, out);
        return true;
    }
    return found;
}

bool PackedBtreeNode::findLiveFirst(std::string& key_out,
                                    EntryView& out) const
{
    bool found = findFirstInBinary(true, key_out, out);

    // From `dirtyMap`. If a key exists in both, the one in `dirtyMap` wins.
    auto dirty = dirtyMap.begin();
    while (dirty != dirtyMap.end() && dirty->second.removed) dirty++;
    if (dirty != dirtyMap.end() && (!found || dirty->first <= key_out)) {
        key_out = dirty->first;
        readDirtyEntry(dirty->first, dirty->second, out);
        return true;
    }
    return found;
}

void PackedBtreeNode::exportEntry(const EntryView& entry,
                                  uint64_t* seq_num_out,
                                  SizedBuf* meta_out,
                                  SizedBuf* value_out)
{
    if (seq_num_out) *seq_num_out = entry.seqNum;
    if (meta_out) meta_out->referTo(entry.meta);
    if (value_out) value_out->referTo(entry.value);
}

void PackedBtreeNode::mergeEntries(std::vector<EntryView>& merged_out) const {
    // Merge `binary` and `dirtyMap` in key order.
    // If a key exists in both, the one in `dirtyMap` wins.
    merged_out.clear();
    merged_out.reserve(numBinaryKeys + dirtyMap.size());

    size_t idx = 0;
    auto dirty = dirtyMap.begin();
    while (idx < numBinaryKeys || dirty != dirtyMap.end()) {
        EntryView bin_entry;
        int cmp = 1;
        if (idx < numBinaryKeys) {
            readBinaryEntry(idx, bin_entry);
            cmp = (dirty == dirtyMap.end())
                  ? -1
                  : cmp_split_key(bin_entry.keyPrefix,
                                  bin_entry.keySuffix,
                                  to_buf(dirty->first));
        }

        if (cmp < 0) {
            merged_out.push_back(bin_entry);
            idx++;
            continue;
        }
        if (cmp == 0) idx++;

        if (!dirty->second.removed) {
            EntryView dirty_entry;
            readDirtyEntry(dirty->first, dirty->second, dirty_entry);
            merged_out.push_back(dirty_entry);
        }
        dirty++;
    }
}

void PackedBtreeNode::resetDirtyStats() {
    numReplacedKeys = 0;
    replacedBinarySize = 0;
    numDirtyLiveKeys = 0;
    dirtyLiveSize = 0;
    hasEstPrefix = (numBinaryKeys > 0);
    estPrefix.assign(to_view(commonPrefix));
}

void PackedBtreeNode::addDirtyStats(const std::string& key,
                                    const DirtyEntry& entry)
{
    if (entry.binarySize) {
        numReplacedKeys++;
        replacedBinarySize += entry.binarySize;
    }
    if (!entry.removed) {
        numDirtyLiveKeys++;
        dirtyLiveSize += entry_size(key.size(), entry.seqNum,
                                    entry.meta.size(), entry.value.size());
    }
}

void PackedBtreeNode::removeDirtyStats(const std::string& key,
                                       const DirtyEntry& entry)
{
    if (entry.binarySize) {
        numReplacedKeys--;
        replacedBinarySize -= entry.binarySize;
    }
    if (!entry.removed) {
        numDirtyLiveKeys--;
        dirtyLiveSize -= entry_size(key.size(), entry.seqNum,
                                    entry.meta.size(), entry.value.size());
    }
}

void PackedBtreeNode::shrinkEstPrefix(const SizedBuf& key) {
    if (!hasEstPrefix) {
        estPrefix.assign(to_view(key));
        hasEstPrefix = true;
        return;
    }
    size_t len = 0;
    while (len < estPrefix.size() && len < key.size &&
           (uint8_t)estPrefix[len] == key.data[len]) {
        len++;
    }
    estPrefix.resize(len);
}

size_t PackedBtreeNode::getEstimatedSize() const {
    size_t num_keys = getNumKeys();
    size_t prefix_len = hasEstPrefix ? estPrefix.size() : 0;

    // Tuples in `binary` that are not replaced by `dirtyMap`. Their keys
    // get longer if the common prefix gets shorter.
    size_t binary_tuples_size = 0;
    if (numBinaryKeys) {
        binary_tuples_size = binary.size() - keyOffsetsStart -
                             numBinaryKeys * (largeNode ? 4 : 2) -
                             replacedBinarySize +
                             (numBinaryKeys - numReplacedKeys) *
                             (commonPrefix.size - prefix_len);
    }
    // Keys in `dirtyMap` are full keys, and all of them start with
    // `estPrefix`.
    size_t dirty_tuples_size = dirtyLiveSize - numDirtyLiveKeys * prefix_len;

    size_t size = HEADER_SIZE + RwSerializer::estUVarSize(prefix_len) +
                  prefix_len + num_keys * 2 +
                  binary_tuples_size + dirty_tuples_size;
    if (size > MAX_SMALL_NODE_SIZE) {
        // 4-byte key offsets.
        size += num_keys * 2;
    }
    return size;
}

PackedBtreeStatus PackedBtreeNode::encode(SizedBuf& encoded_out) {
    std::vector<EntryView> merged;
    mergeEntries(merged);

    size_t num_keys = merged.size();
    if (num_keys > MAX_NUM_KEYS) {
        return PackedBtreeStatus::NODE_SIZE_EXCEEDED;
    }

    // Since keys are sorted, the common prefix of the first and last keys
    // is the common prefix of all keys.
    size_t prefix_len = 0;
    if (num_keys) {
        const EntryView& first = merged.front();
        const EntryView& last = merged.back();
        size_t max_len = std::min(first.keySize(), last.keySize());
        while (prefix_len < max_len &&
               split_key_at(first.keyPrefix, first.keySuffix, prefix_len) ==
               split_key_at(last.keyPrefix, last.keySuffix, prefix_len)) {
            prefix_len++;
        }
    }

    size_t entries_size = 0;
    for (const EntryView& entry: merged) {
        entries_size += entry_size(entry.keySize() - prefix_len,
                                   entry.seqNum,
                                   entry.meta.size,
                                   entry.value.size);
    }

    size_t key_offsets_start =
        HEADER_SIZE + RwSerializer::estUVarSize(prefix_len) + prefix_len;

    // Use 4-byte key offsets only if 2-byte ones cannot address the node.
    bool large_node = (key_offsets_start + num_keys * 2 + entries_size >
                       MAX_SMALL_NODE_SIZE);
    size_t entries_start =
        key_offsets_start + num_keys * (large_node ? 4 : 2);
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
    rws.putU8(height);
    rws.putU32(large_node ? FLAG_LARGE_NODE : 0);
    rws.putU32(total_size);
    rws.putU16(num_keys);
    rws.putUVar(prefix_len);
    if (num_keys) {
        const EntryView& first = merged.front();
        put_split_key(rws, first.keyPrefix, first.keySuffix, 0, prefix_len);
    }
    assert(rws.pos() == key_offsets_start);

    size_t offset = entries_start;
    for (const EntryView& entry: merged) {
        if (large_node) {
            rws.putU32(offset);
        } else {
            rws.putU16(offset);
        }
        offset += entry_size(entry.keySize() - prefix_len,
                             entry.seqNum,
                             entry.meta.size,
                             entry.value.size);
    }

    for (const EntryView& entry: merged) {
        rws.putU16(entry.keySize() - prefix_len);
        rws.putU16(entry.meta.size);
        rws.putUVar(entry.value.size);
        rws.putUVar(entry.seqNum);
        put_split_key(rws, entry.keyPrefix, entry.keySuffix,
                      prefix_len, entry.keySize());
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
    commonPrefix.set(prefix_len,
                     binary.data() + key_offsets_start - prefix_len);
    keyOffsetsStart = key_offsets_start;
    dirtyMap.clear();
    resetDirtyStats();

    encoded_out.referTo(SizedBuf(binary.size(), binary.data()));
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::getNodeLength(const SizedBuf& encoded,
                                                 size_t& length_out)
{
    const uint8_t* src = static_cast<const uint8_t*>(encoded.data);
    if (!src || encoded.size < HEADER_SIZE) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }

    if (memcmp(src, NODE_MAGIC, sizeof(NODE_MAGIC)) != 0) {
        return PackedBtreeStatus::INVALID_MAGIC;
    }

    Status s;
    RwSerializer header(const_cast<uint8_t*>(src), HEADER_SIZE);
    header.pos(NODE_LENGTH_OFFSET);
    size_t length = header.getU32(s);
    if (length < HEADER_SIZE) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }
    length_out = length;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::decode(const SizedBuf& encoded) {
    // The given binary can be bigger than the node, so read the node length
    // first, to know the range to verify and keep.
    size_t size = 0;
    PackedBtreeStatus ps = getNodeLength(encoded, size);
    if (!ps) return ps;
    if (size > encoded.size) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }

    const uint8_t* src = static_cast<const uint8_t*>(encoded.data);
    Status s;

    RwSerializer rws(const_cast<uint8_t*>(src), size);
    rws.pos(CRC_OFFSET);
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

    uint8_t node_height = rws.getU8(s);
    if (node_height == 0) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }

    // Undefined flags are ignored.
    bool large_node = (rws.getU32(s) & FLAG_LARGE_NODE);

    // Node length, already read above.
    rws.getU32(s);

    size_t num_keys = rws.getU16(s);
    assert(s && rws.pos() == HEADER_SIZE);

    // Individual offsets and keys are not verified here, for performance.
    // Only the common prefix and key offset array should fit in the node,
    // so that reading them is always safe.
    uint64_t prefix_len = rws.getUVar(s);
    if (!s || prefix_len > size - rws.pos()) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }
    size_t key_offsets_start = rws.pos() + prefix_len;
    if (key_offsets_start + num_keys * (large_node ? 4 : 2) > size) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }

    // `encoded` may refer to the current `binary`.
    std::vector<uint8_t> new_binary(src, src + size);
    binary.swap(new_binary);
    numBinaryKeys = num_keys;
    largeNode = large_node;
    height = node_height;
    commonPrefix.set(prefix_len,
                     binary.data() + key_offsets_start - prefix_len);
    keyOffsetsStart = key_offsets_start;
    dirtyMap.clear();
    resetDirtyStats();
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::setHeight(uint8_t new_height) {
    if (new_height == 0) {
        return PackedBtreeStatus::INVALID_PARAMETERS;
    }
    height = new_height;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::insert(const SizedBuf& key,
                                          uint64_t seq_num,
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

    // May overwrite a tombstone. Otherwise, the key does not exist in
    // `binary`, so `binarySize` is 0.
    auto entry = dirtyMap.find(to_view(key));
    if (entry == dirtyMap.end()) {
        entry = dirtyMap.emplace(std::string(to_view(key)),
                                 DirtyEntry()).first;
    } else {
        removeDirtyStats(entry->first, entry->second);
    }
    entry->second.removed = false;
    entry->second.seqNum = seq_num;
    entry->second.meta.assign(to_view(meta));
    entry->second.value.assign(to_view(value));
    addDirtyStats(entry->first, entry->second);
    shrinkEstPrefix(key);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::update(const SizedBuf& key,
                                          uint64_t seq_num,
                                          const SizedBuf* meta,
                                          const SizedBuf* value)
{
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
        new_entry.binarySize = entry_size(existing.keySuffix.size,
                                          existing.seqNum,
                                          existing.meta.size,
                                          existing.value.size);
        entry = dirtyMap.emplace(std::string(to_view(key)),
                                 std::move(new_entry)).first;
    } else {
        removeDirtyStats(entry->first, entry->second);
    }

    entry->second.seqNum = seq_num;
    if (meta) entry->second.meta.assign(to_view(*meta));
    if (value) entry->second.value.assign(to_view(*value));
    addDirtyStats(entry->first, entry->second);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::remove(const SizedBuf& key) {
    EntryView existing;
    if (!findLive(key, existing)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }

    auto entry = dirtyMap.find(to_view(key));
    if (entry != dirtyMap.end()) {
        removeDirtyStats(entry->first, entry->second);
    }

    EntryView bin_entry;
    if (findInBinary(key, bin_entry)) {
        // Leave a tombstone to hide the one in `binary`.
        if (entry == dirtyMap.end()) {
            entry = dirtyMap.emplace(std::string(to_view(key)),
                                     DirtyEntry()).first;
            entry->second.binarySize = entry_size(bin_entry.keySuffix.size,
                                                  bin_entry.seqNum,
                                                  bin_entry.meta.size,
                                                  bin_entry.value.size);
        }
        entry->second.removed = true;
        entry->second.seqNum = 0;
        entry->second.meta.clear();
        entry->second.value.clear();
        addDirtyStats(entry->first, entry->second);
    } else {
        // Exists in `dirtyMap` only.
        dirtyMap.erase(entry);
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::get(const SizedBuf& key,
                                       uint64_t* seq_num_out,
                                       SizedBuf* meta_out,
                                       SizedBuf* value_out) const
{
    EntryView entry;
    if (!findInBinary(key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::getLatest(const SizedBuf& key,
                                             uint64_t* seq_num_out,
                                             SizedBuf* meta_out,
                                             SizedBuf* value_out) const
{
    EntryView entry;
    if (!findLive(key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::getFloor(const SizedBuf& key,
                                            std::string* key_out,
                                            uint64_t* seq_num_out,
                                            SizedBuf* meta_out,
                                            SizedBuf* value_out) const
{
    std::string found_key;
    EntryView entry;
    if (!findFloorInBinary(key, false, found_key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    if (key_out) key_out->swap(found_key);
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::getFloorLatest(const SizedBuf& key,
                                                  std::string* key_out,
                                                  uint64_t* seq_num_out,
                                                  SizedBuf* meta_out,
                                                  SizedBuf* value_out) const
{
    std::string found_key;
    EntryView entry;
    if (!findLiveFloor(key, found_key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    if (key_out) key_out->swap(found_key);
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::getFirst(std::string* key_out,
                                            uint64_t* seq_num_out,
                                            SizedBuf* meta_out,
                                            SizedBuf* value_out) const
{
    std::string found_key;
    EntryView entry;
    if (!findFirstInBinary(false, found_key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    if (key_out) key_out->swap(found_key);
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::getFirstLatest(std::string* key_out,
                                                  uint64_t* seq_num_out,
                                                  SizedBuf* meta_out,
                                                  SizedBuf* value_out) const
{
    std::string found_key;
    EntryView entry;
    if (!findLiveFirst(found_key, entry)) {
        return PackedBtreeStatus::KEY_NOT_FOUND;
    }
    if (key_out) key_out->swap(found_key);
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

size_t PackedBtreeNode::lowerBound(const SizedBuf& key) const {
    size_t lo = 0, hi = numBinaryKeys;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        EntryView entry;
        readBinaryEntry(mid, entry);
        if (cmp_split_key(entry.keyPrefix, entry.keySuffix, key) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

size_t PackedBtreeNode::upperBound(const SizedBuf& key) const {
    size_t lo = 0, hi = numBinaryKeys;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        EntryView entry;
        readBinaryEntry(mid, entry);
        if (cmp_split_key(entry.keyPrefix, entry.keySuffix, key) <= 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

PackedBtreeStatus PackedBtreeNode::getAt(size_t idx,
                                         std::string* key_out,
                                         uint64_t* seq_num_out,
                                         SizedBuf* meta_out,
                                         SizedBuf* value_out) const
{
    if (idx >= numBinaryKeys) return PackedBtreeStatus::INVALID_PARAMETERS;

    EntryView entry;
    readBinaryEntry(idx, entry);
    if (key_out) *key_out = join_split_key(entry.keyPrefix, entry.keySuffix);
    exportEntry(entry, seq_num_out, meta_out, value_out);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeNode::split(PackedBtreeNode& right_out,
                                         std::string& middle_key_out)
{
    if (getNumKeys() < 2 || right_out.getNumKeys() > 0) {
        return PackedBtreeStatus::INVALID_PARAMETERS;
    }

    std::vector<EntryView> merged;
    mergeEntries(merged);
    assert(merged.size() == getNumKeys());

    right_out.setHeight(height);
    std::vector<std::string> moved_keys;
    for (size_t idx = merged.size() / 2; idx < merged.size(); ++idx) {
        const EntryView& entry = merged[idx];
        moved_keys.push_back(join_split_key(entry.keyPrefix, entry.keySuffix));
        PackedBtreeStatus s = right_out.insert(SizedBuf(moved_keys.back()),
                                               entry.seqNum,
                                               entry.meta,
                                               entry.value);
        (void)s;
        assert(s);
    }

    // `merged` refers to `dirtyMap`, so remove them after all are copied.
    for (const std::string& key: moved_keys) {
        PackedBtreeStatus s = remove(SizedBuf(key));
        (void)s;
        assert(s);
    }
    middle_key_out = moved_keys.front();
    return PackedBtreeStatus::OK;
}

} // namespace jungle

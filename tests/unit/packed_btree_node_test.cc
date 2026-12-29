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

#include "test_common.h"

#include "crc32.h"
#include "internal_helper.h"
#include "packed_btree_node.h"

#include <map>
#include <random>
#include <string>
#include <vector>

#include <stdio.h>

using namespace jungle;

namespace packed_btree_node_test {

struct MetaValue {
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

using Model = std::map<std::string, MetaValue>;

static std::string make_key(size_t idx) {
    char buf[32];
    snprintf(buf, sizeof(buf), "key%08zu", idx);
    return buf;
}

static std::string to_str(const SizedBuf& buf) {
    if (!buf.size) return std::string();
    return std::string((const char*)buf.data, buf.size);
}

static uint32_t get_flags(const SizedBuf& encoded) {
    const uint8_t* ptr = (const uint8_t*)encoded.data;
    return ((uint32_t)ptr[10] << 24) | (ptr[11] << 16) |
           (ptr[12] << 8) | ptr[13];
}

static void set_u32(std::string& bin, size_t pos, uint32_t val) {
    bin[pos    ] = (val >> 24) & 0xff;
    bin[pos + 1] = (val >> 16) & 0xff;
    bin[pos + 2] = (val >>  8) & 0xff;
    bin[pos + 3] = (val      ) & 0xff;
}

static std::string get_common_prefix(const SizedBuf& encoded) {
    RwSerializer rr(encoded.data, encoded.size);
    rr.pos(PackedBtreeNode::HEADER_SIZE);
    Status s;
    uint64_t len = rr.getUVar(s);
    if (!s) return "<invalid>";
    return std::string((const char*)encoded.data + rr.pos(), len);
}

static std::string longest_common_prefix(const std::string& a,
                                         const std::string& b)
{
    size_t len = 0;
    while (len < a.size() && len < b.size() && a[len] == b[len]) len++;
    return a.substr(0, len);
}

// Verify the node against the model, with the lookups for the writer if
// `latest` is true, or those for readers otherwise.
static int verify_node(const PackedBtreeNode& node,
                       const Model& model,
                       const std::vector<std::string>& keys,
                       bool latest = true)
{
    for (const std::string& key: keys) {
        uint64_t seq_num_out = 0;
        SizedBuf meta_out, value_out;
        PackedBtreeStatus s =
            latest
            ? node.getLatest(SizedBuf(key), &seq_num_out,
                             &meta_out, &value_out)
            : node.get(SizedBuf(key), &seq_num_out, &meta_out, &value_out);

        auto entry = model.find(key);
        if (entry == model.end()) {
            CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            continue;
        }
        CHK_Z(s);
        CHK_EQ(entry->second.seqNum, seq_num_out);
        CHK_EQ(entry->second.meta, to_str(meta_out));
        CHK_EQ(entry->second.value, to_str(value_out));
    }

    // `getFloor()` of each key, and a key slightly bigger than it.
    for (const std::string& key: keys) {
        for (const std::string& probe: {key, key + '\x01'}) {
            std::string key_out;
            uint64_t seq_num_out = 0;
            SizedBuf meta_out, value_out;
            PackedBtreeStatus s =
                latest
                ? node.getFloorLatest(SizedBuf(probe), &key_out,
                                      &seq_num_out, &meta_out, &value_out)
                : node.getFloor(SizedBuf(probe), &key_out,
                                &seq_num_out, &meta_out, &value_out);

            auto entry = model.upper_bound(probe);
            if (entry == model.begin()) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
                continue;
            }
            entry--;
            CHK_Z(s);
            CHK_EQ(entry->first, key_out);
            CHK_EQ(entry->second.seqNum, seq_num_out);
            CHK_EQ(entry->second.meta, to_str(meta_out));
            CHK_EQ(entry->second.value, to_str(value_out));
        }
    }

    std::string key_out;
    uint64_t seq_num_out = 0;
    SizedBuf meta_out, value_out;
    PackedBtreeStatus s =
        latest
        ? node.getFirstLatest(&key_out, &seq_num_out, &meta_out, &value_out)
        : node.getFirst(&key_out, &seq_num_out, &meta_out, &value_out);
    if (model.empty()) {
        CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
    } else {
        CHK_Z(s);
        CHK_EQ(model.begin()->first, key_out);
        CHK_EQ(model.begin()->second.seqNum, seq_num_out);
        CHK_EQ(model.begin()->second.meta, to_str(meta_out));
        CHK_EQ(model.begin()->second.value, to_str(value_out));
    }
    return 0;
}

int rw_serializer_uvar_test() {
    std::vector<uint64_t> vals = {
        0, 1, 0xff, 0x100, 0x123, 0xffff, 0x10000,
        0x123456789abcULL, UINT64_MAX
    };
    std::vector<uint8_t> buf(vals.size() * 9, 0);
    RwSerializer ww(buf.data(), buf.size());
    for (uint64_t val: vals) {
        size_t prev_pos = ww.pos();
        CHK_Z(ww.putUVar(val));
        CHK_EQ(RwSerializer::estUVarSize(val), ww.pos() - prev_pos);
    }
    size_t total = ww.pos();

    // 1-byte length, and then the value in big endian without leading
    // zero bytes.
    CHK_EQ(0x00, (int)buf[0]);
    CHK_EQ(0x01, (int)buf[1]);
    CHK_EQ(0x01, (int)buf[2]);

    RwSerializer rr(buf.data(), total);
    for (uint64_t val: vals) {
        Status s;
        CHK_EQ(val, rr.getUVar(s));
        CHK_Z(s);
    }
    CHK_EQ(total, rr.pos());

    {   // Truncated data, position should not move.
        RwSerializer tt(buf.data(), total - 1);
        tt.pos(total - RwSerializer::estUVarSize(UINT64_MAX));
        size_t prev_pos = tt.pos();
        Status s;
        CHK_EQ((uint64_t)0, tt.getUVar(s));
        CHK_EQ(Status::READ_VIOLATION, s.getValue());
        CHK_EQ(prev_pos, tt.pos());
    }
    {   // Invalid length.
        uint8_t bad[16] = {9};
        RwSerializer tt(bad, sizeof(bad));
        Status s;
        CHK_EQ((uint64_t)0, tt.getUVar(s));
        CHK_EQ(Status::INVALID_RECORD, s.getValue());
        CHK_EQ((size_t)0, tt.pos());
    }
    return 0;
}

int rw_serializer_u24_test() {
    std::vector<uint32_t> vals = {0, 1, 0x123, 0xabcdef, 0xffffff};
    std::vector<uint8_t> buf(vals.size() * 3, 0);
    RwSerializer ww(buf.data(), buf.size());
    for (uint32_t val: vals) {
        CHK_Z(ww.putU24(val));
    }
    CHK_EQ(buf.size(), ww.pos());

    // Big endian.
    CHK_EQ(0xab, (int)buf[9]);
    CHK_EQ(0xcd, (int)buf[10]);
    CHK_EQ(0xef, (int)buf[11]);

    RwSerializer rr(buf.data(), buf.size());
    for (uint32_t val: vals) {
        Status s;
        CHK_EQ(val, rr.getU24(s));
        CHK_Z(s);
    }

    {   // Truncated data.
        RwSerializer tt(buf.data(), 2);
        Status s;
        CHK_EQ((uint32_t)0, tt.getU24(s));
        CHK_EQ(Status::READ_VIOLATION, s.getValue());
        CHK_EQ((size_t)0, tt.pos());
    }
    return 0;
}

int empty_node_test() {
    PackedBtreeNode node;
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    CHK_EQ(PackedBtreeNode::HEADER_SIZE + 1, (size_t)encoded.size);

    const uint8_t* ptr = (const uint8_t*)encoded.data;
    CHK_Z(memcmp(ptr, "PACK", 4));
    std::vector<uint8_t> expected = {
        0,                      // Version.
        1,                      // Height.
        0, 0, 0, 0,             // Flags.
        0, 0, 0, 21,            // Node length.
        0, 0,                   // Number of keys.
        0,                      // Common prefix length.
    };
    CHK_Z(memcmp(expected.data(), ptr + 8, expected.size()));

    PackedBtreeNode node2;
    CHK_Z(node2.decode(encoded));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node2.getLatest(SizedBuf("a"), nullptr, nullptr, nullptr)
               .getValue());
    return 0;
}

int encoded_format_test() {
    PackedBtreeNode node;
    std::string value_0x123(0x123, 'v');
    CHK_Z(node.insert(SizedBuf("kb"), 0, SizedBuf(), SizedBuf()));
    CHK_Z(node.insert(SizedBuf("ka"), 1, SizedBuf("m"), SizedBuf("v")));
    CHK_Z(node.insert(SizedBuf("kc"), 0x12345, SizedBuf(),
                      SizedBuf(value_0x123)));

    SizedBuf encoded;
    CHK_Z(node.encode(encoded));

    std::vector<uint8_t> expected = {
        'P', 'A', 'C', 'K',
        0, 0, 0, 0,             // CRC, filled below.
        0,                      // Version.
        1,                      // Height.
        0, 0, 0, 0,             // Flags.
        0, 0, 0, 0,             // Node length, filled below.
        0, 3,                   // Number of keys.
        0x01, 0x01, 'k',        // Common prefix "k".
        0, 29, 0, 40, 0, 47,    // Key offsets.
        // "ka": key len 1, meta len 1, value len 1, seq num 1.
        0, 1, 0, 1, 0x01, 0x01, 0x01, 0x01, 'a', 'm', 'v',
        // "kb": key len 1, meta len 0, empty value, seq num 0.
        0, 1, 0, 0, 0x00, 0x00, 'b',
        // "kc": key len 1, meta len 0, value len 0x123, seq num 0x12345.
        0, 1, 0, 0, 0x02, 0x01, 0x23, 0x03, 0x01, 0x23, 0x45, 'c',
    };
    expected.insert(expected.end(), value_0x123.begin(), value_0x123.end());

    size_t node_len = expected.size();
    CHK_EQ((size_t)0x15e, node_len);
    expected[16] = (node_len >> 8) & 0xff;
    expected[17] = (node_len     ) & 0xff;

    uint32_t crc = crc32_8(expected.data() + 8, expected.size() - 8, 0);
    expected[4] = (crc >> 24) & 0xff;
    expected[5] = (crc >> 16) & 0xff;
    expected[6] = (crc >>  8) & 0xff;
    expected[7] = (crc      ) & 0xff;

    CHK_EQ(expected.size(), (size_t)encoded.size);
    CHK_Z(memcmp(expected.data(), encoded.data, expected.size()));
    return 0;
}

int basic_ops_test() {
    PackedBtreeNode node;
    uint64_t seq_num_out = 0;
    SizedBuf meta_out, value_out;

    // Dirty map only.
    CHK_Z(node.insert(SizedBuf("k1"), 1, SizedBuf("m1"), SizedBuf("v1")));
    CHK_Z(node.insert(SizedBuf("k2"), 2, SizedBuf("m2"), SizedBuf("v2")));
    CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
           node.insert(SizedBuf("k1"), 3, SizedBuf(), SizedBuf()).getValue());
    CHK_Z(node.getLatest(SizedBuf("k1"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)1, seq_num_out);
    CHK_EQ(std::string("m1"), to_str(meta_out));
    CHK_EQ(std::string("v1"), to_str(value_out));

    SizedBuf new_meta("M2");
    CHK_Z(node.update(SizedBuf("k2"), 4, &new_meta, nullptr));
    CHK_Z(node.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)4, seq_num_out);
    CHK_EQ(std::string("M2"), to_str(meta_out));
    CHK_EQ(std::string("v2"), to_str(value_out));

    CHK_Z(node.remove(SizedBuf("k1")));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getLatest(SizedBuf("k1"), nullptr, nullptr, nullptr)
               .getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.remove(SizedBuf("k1")).getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.update(SizedBuf("k1"), 5, &new_meta, nullptr).getValue());

    // Update the sequence number only.
    CHK_Z(node.update(SizedBuf("k2"), 5, nullptr, nullptr));
    CHK_Z(node.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)5, seq_num_out);
    CHK_EQ(std::string("M2"), to_str(meta_out));
    CHK_EQ(std::string("v2"), to_str(value_out));

    SizedBuf encoded;
    CHK_Z(node.encode(encoded));

    // Binary only.
    PackedBtreeNode node2;
    CHK_Z(node2.decode(encoded));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node2.getLatest(SizedBuf("k1"), nullptr, nullptr, nullptr)
               .getValue());
    CHK_Z(node2.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)5, seq_num_out);
    CHK_EQ(std::string("M2"), to_str(meta_out));
    CHK_EQ(std::string("v2"), to_str(value_out));

    // Update the value only of a key in the binary.
    SizedBuf new_value("V2");
    CHK_Z(node2.update(SizedBuf("k2"), 6, nullptr, &new_value));
    CHK_Z(node2.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)6, seq_num_out);
    CHK_EQ(std::string("M2"), to_str(meta_out));
    CHK_EQ(std::string("V2"), to_str(value_out));

    // Remove a key in the binary, and then insert it again.
    CHK_Z(node2.remove(SizedBuf("k2")));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node2.getLatest(SizedBuf("k2"), nullptr, nullptr, nullptr)
               .getValue());
    CHK_Z(node2.insert(SizedBuf("k2"), 7, SizedBuf(), SizedBuf()));
    CHK_Z(node2.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)7, seq_num_out);
    CHK_EQ((uint32_t)0, meta_out.size);
    CHK_EQ((uint32_t)0, value_out.size);

    // Empty key is also a valid key.
    CHK_Z(node2.insert(SizedBuf(), UINT64_MAX, SizedBuf("m0"), SizedBuf()));

    CHK_Z(node2.encode(encoded));
    PackedBtreeNode node3;
    CHK_Z(node3.decode(encoded));
    CHK_Z(node3.getLatest(SizedBuf(), &seq_num_out, &meta_out, nullptr));
    CHK_EQ(UINT64_MAX, seq_num_out);
    CHK_EQ(std::string("m0"), to_str(meta_out));
    CHK_Z(node3.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)7, seq_num_out);
    CHK_EQ((uint32_t)0, meta_out.size);
    CHK_EQ((uint32_t)0, value_out.size);

    // Re-decode its own binary.
    CHK_Z(node3.decode(encoded));
    CHK_Z(node3.getLatest(SizedBuf("k2"), nullptr, nullptr, nullptr));
    return 0;
}

static int do_random_ops(const std::vector<std::string>& keys,
                         size_t num_ops,
                         size_t encode_interval)
{
    PackedBtreeNode node;
    Model model;
    // Model of the last encoded binary, which readers see.
    Model binary_model;
    std::mt19937 rng(1234);

    for (size_t ii = 0; ii < num_ops; ++ii) {
        const std::string& key = keys[rng() % keys.size()];
        bool exists = (model.find(key) != model.end());
        // Keep the encoded size under the node size limit.
        std::string meta = (rng() % 2) ? std::string(rng() % 8, 'm') : "";
        std::string value = (rng() % 4) ? "" : std::to_string(rng());
        // Various UVar sizes, from 1 to 9 bytes.
        uint64_t seq_num = (((uint64_t)rng() << 32) | rng()) >> (rng() % 64);

        switch (rng() % 4) {
        case 0: {
            PackedBtreeStatus s =
                node.insert(SizedBuf(key), seq_num,
                            SizedBuf(meta), SizedBuf(value));
            if (exists) {
                CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS, s.getValue());
            } else {
                CHK_Z(s);
                model[key] = MetaValue{seq_num, meta, value};
            }
            break;
        }
        case 1: {
            SizedBuf meta_buf(meta), value_buf(value);
            // Both can be false, to update the sequence number only.
            bool upd_meta = rng() % 2;
            bool upd_value = rng() % 2;
            PackedBtreeStatus s = node.update(SizedBuf(key),
                                              seq_num,
                                              upd_meta ? &meta_buf : nullptr,
                                              upd_value ? &value_buf : nullptr);
            if (!exists) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            } else {
                CHK_Z(s);
                model[key].seqNum = seq_num;
                if (upd_meta) model[key].meta = meta;
                if (upd_value) model[key].value = value;
            }
            break;
        }
        case 2: {
            PackedBtreeStatus s = node.remove(SizedBuf(key));
            if (!exists) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            } else {
                CHK_Z(s);
                model.erase(key);
            }
            break;
        }
        default: {
            uint64_t seq_num_out = 0;
            SizedBuf meta_out, value_out;
            PackedBtreeStatus s = node.getLatest(SizedBuf(key), &seq_num_out,
                                                 &meta_out, &value_out);
            if (!exists) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            } else {
                CHK_Z(s);
                CHK_EQ(model[key].seqNum, seq_num_out);
                CHK_EQ(model[key].meta, to_str(meta_out));
                CHK_EQ(model[key].value, to_str(value_out));
            }
            break;
        }
        }

        CHK_EQ(model.size(), node.getNumKeys());

        if ((ii + 1) % encode_interval == 0) {
            CHK_Z(verify_node(node, model, keys));
            CHK_Z(verify_node(node, binary_model, keys, false));

            // Not underestimated, except for a single key whose
            // common prefix length takes one more byte.
            size_t estimated = node.getEstimatedSize();
            SizedBuf encoded;
            CHK_Z(node.encode(encoded));
            CHK_GTEQ(estimated + 1, (size_t)encoded.size);
            CHK_EQ((size_t)encoded.size, node.getEstimatedSize());
            CHK_Z(verify_node(node, model, keys));
            binary_model = model;
            CHK_Z(verify_node(node, binary_model, keys, false));

            std::string expected_prefix;
            if (!model.empty()) {
                expected_prefix = longest_common_prefix(
                    model.begin()->first, model.rbegin()->first);
            }
            CHK_EQ(expected_prefix, get_common_prefix(encoded));

            // Continue with a freshly decoded node.
            std::string copied = to_str(encoded);
            PackedBtreeNode decoded;
            CHK_Z(decoded.decode(SizedBuf(copied)));
            CHK_Z(verify_node(decoded, model, keys));
            CHK_Z(verify_node(decoded, model, keys, false));
            CHK_Z(node.decode(SizedBuf(copied)));
        }
    }
    return 0;
}

int random_ops_test() {
    std::vector<std::string> keys;
    for (size_t ii = 0; ii < 1000; ++ii) {
        keys.push_back(make_key(ii));
    }
    return do_random_ops(keys, 20000, 500);
}

int random_ops_short_keys_test() {
    // All strings of `a` and `b` up to 4 characters, including empty one,
    // so that keys are often prefixes of each other or the common prefix.
    std::vector<std::string> keys = {""};
    for (size_t ii = 0; keys[ii].size() < 4; ++ii) {
        keys.push_back(keys[ii] + "a");
        keys.push_back(keys[ii] + "b");
    }
    return do_random_ops(keys, 20000, 7);
}

int floor_first_test() {
    PackedBtreeNode node;
    std::string key_out;
    uint64_t seq_num_out = 0;
    SizedBuf value_out;

    // Empty node.
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFloorLatest(SizedBuf("k"), &key_out,
                               nullptr, nullptr, nullptr)
               .getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFirstLatest(&key_out, nullptr, nullptr, nullptr).getValue());

    // "kb", "kd", "kf" in the binary.
    CHK_Z(node.insert(SizedBuf("kb"), 1, SizedBuf(), SizedBuf("vb")));
    CHK_Z(node.insert(SizedBuf("kd"), 2, SizedBuf(), SizedBuf("vd")));
    CHK_Z(node.insert(SizedBuf("kf"), 3, SizedBuf(), SizedBuf("vf")));
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));

    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFloorLatest(SizedBuf("ka"), &key_out,
                               nullptr, nullptr, nullptr)
               .getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFloorLatest(SizedBuf("k"), &key_out,
                               nullptr, nullptr, nullptr)
               .getValue());
    CHK_Z(node.getFloorLatest(SizedBuf("kb"), &key_out, &seq_num_out,
                              nullptr, &value_out));
    CHK_EQ(std::string("kb"), key_out);
    CHK_EQ((uint64_t)1, seq_num_out);
    CHK_EQ(std::string("vb"), to_str(value_out));
    CHK_Z(node.getFloorLatest(SizedBuf("ke"), &key_out,
                              nullptr, nullptr, nullptr));
    CHK_EQ(std::string("kd"), key_out);
    CHK_Z(node.getFloorLatest(SizedBuf("z"), &key_out,
                              nullptr, nullptr, nullptr));
    CHK_EQ(std::string("kf"), key_out);
    CHK_Z(node.getFirstLatest(&key_out, nullptr, nullptr, nullptr));
    CHK_EQ(std::string("kb"), key_out);

    // Tombstones in the binary are skipped.
    CHK_Z(node.remove(SizedBuf("kd")));
    CHK_Z(node.remove(SizedBuf("kb")));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFloorLatest(SizedBuf("ke"), &key_out,
                               nullptr, nullptr, nullptr)
               .getValue());
    CHK_Z(node.getFloorLatest(SizedBuf("kz"), &key_out,
                              nullptr, nullptr, nullptr));
    CHK_EQ(std::string("kf"), key_out);
    CHK_Z(node.getFirstLatest(&key_out, nullptr, nullptr, nullptr));
    CHK_EQ(std::string("kf"), key_out);

    // Keys in the dirty map, between and around the ones in the binary.
    CHK_Z(node.insert(SizedBuf("kc"), 4, SizedBuf(), SizedBuf("vc")));
    CHK_Z(node.insert(SizedBuf("a"), 5, SizedBuf(), SizedBuf("va")));
    CHK_Z(node.getFloorLatest(SizedBuf("ke"), &key_out, &seq_num_out,
                              nullptr, &value_out));
    CHK_EQ(std::string("kc"), key_out);
    CHK_EQ((uint64_t)4, seq_num_out);
    CHK_EQ(std::string("vc"), to_str(value_out));
    CHK_Z(node.getFirstLatest(&key_out, nullptr, nullptr, nullptr));
    CHK_EQ(std::string("a"), key_out);

    // Updated key: the one in the dirty map wins.
    SizedBuf new_value("vf2");
    CHK_Z(node.update(SizedBuf("kf"), 6, nullptr, &new_value));
    CHK_Z(node.getFloorLatest(SizedBuf("kz"), &key_out, &seq_num_out,
                              nullptr, &value_out));
    CHK_EQ(std::string("kf"), key_out);
    CHK_EQ((uint64_t)6, seq_num_out);
    CHK_EQ(std::string("vf2"), to_str(value_out));

    // Empty key is the smallest key.
    CHK_Z(node.insert(SizedBuf(), 7, SizedBuf(), SizedBuf()));
    CHK_Z(node.getFirstLatest(&key_out, &seq_num_out, nullptr, nullptr));
    CHK_EQ(std::string(), key_out);
    CHK_EQ((uint64_t)7, seq_num_out);
    CHK_Z(node.getFloorLatest(SizedBuf("0"), &key_out,
                              nullptr, nullptr, nullptr));
    CHK_EQ(std::string(), key_out);
    return 0;
}

int reader_writer_test() {
    PackedBtreeNode node;
    CHK_Z(node.getBinary().size);

    // Nothing is visible to readers before encode.
    CHK_Z(node.insert(SizedBuf("k1"), 1, SizedBuf("m1"), SizedBuf("v1")));
    CHK_Z(node.insert(SizedBuf("k3"), 3, SizedBuf("m3"), SizedBuf("v3")));
    CHK_Z(node.getLatest(SizedBuf("k1"), nullptr, nullptr, nullptr));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.get(SizedBuf("k1"), nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFloor(SizedBuf("k9"), nullptr, nullptr, nullptr, nullptr)
               .getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node.getFirst(nullptr, nullptr, nullptr, nullptr).getValue());

    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    CHK_EQ(encoded.size, node.getBinary().size);
    CHK_EQ(encoded.data, node.getBinary().data);

    // Modifications after encode: insert "k0" and "k2", update "k3",
    // and remove "k1".
    CHK_Z(node.insert(SizedBuf("k0"), 10, SizedBuf(), SizedBuf("v0")));
    CHK_Z(node.insert(SizedBuf("k2"), 12, SizedBuf(), SizedBuf("v2")));
    SizedBuf new_value("new");
    CHK_Z(node.update(SizedBuf("k3"), 13, nullptr, &new_value));
    CHK_Z(node.remove(SizedBuf("k1")));

    Model writer_model = {
        {"k0", {10, "", "v0"}},
        {"k2", {12, "", "v2"}},
        {"k3", {13, "m3", "new"}},
    };
    Model reader_model = {
        {"k1", {1, "m1", "v1"}},
        {"k3", {3, "m3", "v3"}},
    };
    std::vector<std::string> keys = {"", "k", "k0", "k1", "k2", "k3", "k4"};
    CHK_Z(verify_node(node, writer_model, keys, true));
    CHK_Z(verify_node(node, reader_model, keys, false));

    // The binary is not changed until encode.
    CHK_EQ(encoded.data, node.getBinary().data);

    CHK_Z(node.encode(encoded));
    CHK_Z(verify_node(node, writer_model, keys, true));
    CHK_Z(verify_node(node, writer_model, keys, false));
    return 0;
}

int estimated_size_test() {
    PackedBtreeNode node;
    CHK_EQ(PackedBtreeNode::HEADER_SIZE + 1, node.getEstimatedSize());
    CHK_Z(node.getNumKeys());

    // The smallest and biggest keys are never removed, so that the common
    // prefix is always empty, and the estimation should be exact.
    CHK_Z(node.insert(SizedBuf(""), 0, SizedBuf(), SizedBuf()));
    CHK_Z(node.insert(SizedBuf("\xff"), 0, SizedBuf(), SizedBuf()));

    Model model;
    std::mt19937 rng(4321);
    size_t num_small = 0, num_large = 0;
    for (size_t ii = 0; ii < 20000; ++ii) {
        std::string key = make_key(rng() % 100);
        bool exists = (model.find(key) != model.end());
        std::string meta(rng() % 4, 'm');
        std::string value(rng() % 3000, 'v');
        uint64_t seq_num = (((uint64_t)rng() << 32) | rng()) >> (rng() % 64);

        switch (rng() % 3) {
        case 0:
            if (exists) break;
            CHK_Z(node.insert(SizedBuf(key), seq_num,
                              SizedBuf(meta), SizedBuf(value)));
            model[key] = MetaValue{seq_num, meta, value};
            break;
        case 1: {
            if (!exists) break;
            SizedBuf meta_buf(meta), value_buf(value);
            bool upd_meta = rng() % 2;
            bool upd_value = rng() % 2;
            CHK_Z(node.update(SizedBuf(key), seq_num,
                              upd_meta ? &meta_buf : nullptr,
                              upd_value ? &value_buf : nullptr));
            break;
        }
        default:
            if (!exists) break;
            CHK_Z(node.remove(SizedBuf(key)));
            model.erase(key);
            break;
        }
        CHK_EQ(model.size() + 2, node.getNumKeys());

        if ((ii + 1) % 7 == 0) {
            size_t estimated = node.getEstimatedSize();
            SizedBuf encoded;
            CHK_Z(node.encode(encoded));
            CHK_EQ((size_t)encoded.size, estimated);
            if (encoded.size > PackedBtreeNode::MAX_SMALL_NODE_SIZE) {
                num_large++;
            } else {
                num_small++;
            }
        }
    }
    // Crosses `MAX_SMALL_NODE_SIZE` from time to time.
    CHK_GT(num_small, (size_t)0);
    CHK_GT(num_large, (size_t)0);
    return 0;
}

int split_test() {
    PackedBtreeNode node;
    PackedBtreeNode right;
    std::string middle_key;

    // Less than 2 keys.
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           node.split(right, middle_key).getValue());
    CHK_Z(node.insert(SizedBuf(make_key(0)), 0, SizedBuf(), SizedBuf()));
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           node.split(right, middle_key).getValue());

    // Non-empty `right`.
    CHK_Z(node.insert(SizedBuf(make_key(1)), 1, SizedBuf(), SizedBuf()));
    CHK_Z(right.insert(SizedBuf("x"), 0, SizedBuf(), SizedBuf()));
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           node.split(right, middle_key).getValue());
    CHK_EQ((size_t)2, node.getNumKeys());

    PackedBtreeNode right2;
    CHK_Z(node.split(right2, middle_key));
    CHK_EQ(make_key(1), middle_key);
    CHK_EQ((size_t)1, node.getNumKeys());
    CHK_EQ((size_t)1, right2.getNumKeys());
    CHK_Z(node.getLatest(SizedBuf(make_key(0)), nullptr, nullptr, nullptr));
    CHK_Z(right2.getLatest(SizedBuf(make_key(1)), nullptr, nullptr, nullptr));
    return 0;
}

int random_split_test() {
    std::mt19937 rng(5678);
    for (size_t round = 0; round < 200; ++round) {
        // Mix of keys in the binary and the dirty map,
        // including updated and removed ones.
        PackedBtreeNode node;
        CHK_Z(node.setHeight(1 + rng() % 3));
        Model model;
        for (size_t ii = 0; ii < 2 + rng() % 50; ++ii) {
            std::string key = make_key(rng() % 100);
            if (model.count(key)) continue;
            MetaValue mv{rng(), std::string(rng() % 4, 'm'),
                         std::to_string(rng())};
            CHK_Z(node.insert(SizedBuf(key), mv.seqNum,
                              SizedBuf(mv.meta), SizedBuf(mv.value)));
            model[key] = mv;
        }
        SizedBuf encoded;
        CHK_Z(node.encode(encoded));
        Model binary_model = model;
        for (size_t ii = 0; ii < rng() % 30; ++ii) {
            std::string key = make_key(rng() % 100);
            auto entry = model.find(key);
            if (entry == model.end()) {
                MetaValue mv{rng(), "", std::to_string(rng())};
                CHK_Z(node.insert(SizedBuf(key), mv.seqNum,
                                  SizedBuf(mv.meta), SizedBuf(mv.value)));
                model[key] = mv;
            } else if (rng() % 2 && model.size() > 2) {
                CHK_Z(node.remove(SizedBuf(key)));
                model.erase(entry);
            } else {
                entry->second.seqNum = rng();
                SizedBuf value("updated");
                entry->second.value = "updated";
                CHK_Z(node.update(SizedBuf(key), entry->second.seqNum,
                                  nullptr, &value));
            }
        }
        if (model.size() < 2) continue;

        // Expected halves.
        Model left_model, right_model;
        size_t mid = model.size() / 2;
        size_t idx = 0;
        for (auto& entry: model) {
            ((idx++ < mid) ? left_model : right_model).insert(entry);
        }
        std::vector<std::string> keys;
        for (size_t ii = 0; ii < 100; ++ii) keys.push_back(make_key(ii));

        PackedBtreeNode right;
        std::string middle_key;
        CHK_Z(node.split(right, middle_key));
        CHK_EQ(right_model.begin()->first, middle_key);
        CHK_EQ(node.getHeight(), right.getHeight());
        CHK_EQ(left_model.size(), node.getNumKeys());
        CHK_EQ(right_model.size(), right.getNumKeys());
        CHK_Z(verify_node(node, left_model, keys));
        CHK_Z(verify_node(right, right_model, keys));

        // Readers still see the binary before split, and nothing in the
        // new node until it is encoded.
        CHK_Z(verify_node(node, binary_model, keys, false));
        CHK_Z(verify_node(right, Model(), keys, false));

        // Estimation is still not underestimated.
        for (auto* nn: {&node, &right}) {
            size_t estimated = nn->getEstimatedSize();
            CHK_Z(nn->encode(encoded));
            CHK_GTEQ(estimated + 1, (size_t)encoded.size);
        }
        CHK_Z(verify_node(node, left_model, keys));
        CHK_Z(verify_node(right, right_model, keys));
        CHK_Z(verify_node(node, left_model, keys, false));
        CHK_Z(verify_node(right, right_model, keys, false));
    }
    return 0;
}

int common_prefix_test() {
    PackedBtreeNode node;
    CHK_Z(node.insert(SizedBuf("prefix_b"), 1, SizedBuf("m1"), SizedBuf()));
    CHK_Z(node.insert(SizedBuf("prefix_c"), 2, SizedBuf("m2"), SizedBuf()));
    CHK_Z(node.insert(SizedBuf("prefix_a"), 3, SizedBuf("m3"), SizedBuf()));

    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    CHK_EQ(std::string("prefix_"), get_common_prefix(encoded));

    PackedBtreeNode node2;
    CHK_Z(node2.decode(encoded));
    uint64_t seq_num_out = 0;
    SizedBuf meta_out;
    CHK_Z(node2.getLatest(SizedBuf("prefix_b"), &seq_num_out, &meta_out,
                          nullptr));
    CHK_EQ((uint64_t)1, seq_num_out);
    CHK_EQ(std::string("m1"), to_str(meta_out));

    // Keys not starting with the common prefix, or equal to it.
    for (const char* key: {"", "p", "prefix", "prefix_", "prefiy_a", "z"}) {
        CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
               node2.getLatest(SizedBuf(key), nullptr, nullptr, nullptr)
                   .getValue());
    }

    // Keys shorter than the common prefix shrink it.
    CHK_Z(node2.insert(SizedBuf("prefix_"), 4, SizedBuf(), SizedBuf()));
    CHK_Z(node2.insert(SizedBuf("pre"), 5, SizedBuf(), SizedBuf()));
    CHK_Z(node2.encode(encoded));
    CHK_EQ(std::string("pre"), get_common_prefix(encoded));
    CHK_Z(node2.getLatest(SizedBuf("pre"), &seq_num_out, nullptr, nullptr));
    CHK_EQ((uint64_t)5, seq_num_out);
    CHK_Z(node2.getLatest(SizedBuf("prefix_"), &seq_num_out, nullptr, nullptr));
    CHK_EQ((uint64_t)4, seq_num_out);
    CHK_Z(node2.getLatest(SizedBuf("prefix_c"), &seq_num_out, &meta_out,
                          nullptr));
    CHK_EQ((uint64_t)2, seq_num_out);
    CHK_EQ(std::string("m2"), to_str(meta_out));

    // Removing it grows the common prefix back.
    // A key equal to the common prefix is stored as an empty key.
    CHK_Z(node2.remove(SizedBuf("pre")));
    CHK_Z(node2.encode(encoded));
    CHK_EQ(std::string("prefix_"), get_common_prefix(encoded));
    CHK_Z(node2.getLatest(SizedBuf("prefix_"), &seq_num_out, nullptr, nullptr));
    CHK_EQ((uint64_t)4, seq_num_out);

    // Keys on both sides with nothing in common.
    CHK_Z(node2.insert(SizedBuf("a"), 6, SizedBuf(), SizedBuf()));
    CHK_Z(node2.insert(SizedBuf("z"), 7, SizedBuf(), SizedBuf()));
    CHK_Z(node2.encode(encoded));
    CHK_Z(get_common_prefix(encoded).size());

    // A single key is entirely the common prefix.
    for (const char* key: {"a", "z", "prefix_", "prefix_a", "prefix_c"}) {
        CHK_Z(node2.remove(SizedBuf(key)));
    }
    CHK_Z(node2.encode(encoded));
    CHK_EQ(std::string("prefix_b"), get_common_prefix(encoded));

    PackedBtreeNode node3;
    CHK_Z(node3.decode(encoded));
    SizedBuf new_value("v1");
    CHK_Z(node3.update(SizedBuf("prefix_b"), 8, nullptr, &new_value));
    CHK_Z(node3.encode(encoded));
    CHK_EQ(std::string("prefix_b"), get_common_prefix(encoded));
    SizedBuf value_out;
    CHK_Z(node3.getLatest(SizedBuf("prefix_b"), &seq_num_out, &meta_out,
                          &value_out));
    CHK_EQ((uint64_t)8, seq_num_out);
    CHK_EQ(std::string("m1"), to_str(meta_out));
    CHK_EQ(std::string("v1"), to_str(value_out));

    CHK_Z(node3.remove(SizedBuf("prefix_b")));
    CHK_Z(node3.encode(encoded));
    CHK_EQ(PackedBtreeNode::HEADER_SIZE + 1, (size_t)encoded.size);
    CHK_Z(get_common_prefix(encoded).size());
    return 0;
}

int corruption_test() {
    PackedBtreeNode node;
    for (size_t ii = 0; ii < 10; ++ii) {
        std::string key = make_key(ii);
        CHK_Z(node.insert(SizedBuf(key), ii,
                          SizedBuf("meta"), SizedBuf("value")));
    }
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    const std::string original = to_str(encoded);

    PackedBtreeNode node2;
    {   // Wrong magic.
        std::string bin = original;
        bin[0] = 'X';
        CHK_EQ(PackedBtreeStatus::INVALID_MAGIC,
               node2.decode(SizedBuf(bin)).getValue());
    }
    {   // Any flipped byte after the magic should be caught by CRC,
        // except for the node length (offset 14-17), which is checked
        // against the buffer size before CRC.
        for (size_t ii = 4; ii < original.size(); ++ii) {
            std::string bin = original;
            bin[ii] ^= 0x01;
            PackedBtreeStatus s = node2.decode(SizedBuf(bin));
            if (ii >= 14 && ii < 18) {
                CHK_NEQ(PackedBtreeStatus::OK, s.getValue());
            } else {
                CHK_EQ(PackedBtreeStatus::CHECKSUM_ERROR, s.getValue());
            }
        }
    }
    {   // Truncated.
        std::string bin = original.substr(0, original.size() - 1);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
        bin = original.substr(0, PackedBtreeNode::HEADER_SIZE - 1);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }
    {   // Node length smaller than the header.
        std::string bin = original;
        set_u32(bin, 14, PackedBtreeNode::HEADER_SIZE - 1);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }

    auto fix_crc = [](std::string& bin) {
        uint32_t crc = crc32_8(bin.data() + 8, bin.size() - 8, 0);
        bin[4] = (crc >> 24) & 0xff;
        bin[5] = (crc >> 16) & 0xff;
        bin[6] = (crc >>  8) & 0xff;
        bin[7] = (crc      ) & 0xff;
    };
    {   // Unknown version with valid CRC.
        std::string bin = original;
        bin[8] = 1;
        fix_crc(bin);
        CHK_EQ(PackedBtreeStatus::UNSUPPORTED_VERSION,
               node2.decode(SizedBuf(bin)).getValue());
    }
    {   // Zero height with valid CRC.
        std::string bin = original;
        bin[9] = 0;
        fix_crc(bin);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }
    {   // Too many keys with valid CRC.
        std::string bin = original;
        bin[18] = (char)0xff;
        fix_crc(bin);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }

    // Common prefix "key0000000" is at offset 20: 0x01 0x0a "key0000000".
    CHK_EQ(std::string("key0000000"),
           get_common_prefix(SizedBuf(original)));
    {   // Invalid common prefix length with valid CRC.
        std::string bin = original;
        bin[20] = 9;
        fix_crc(bin);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }
    {   // Common prefix exceeding the node with valid CRC.
        CHK_GT(256, (int)original.size());
        std::string bin = original;
        bin[21] = (char)(original.size() - 21);
        fix_crc(bin);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }
    {   // Common prefix fits, but key offsets do not, with valid CRC.
        std::string bin = original;
        bin[21] = (char)(original.size() - 22);
        fix_crc(bin);
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               node2.decode(SizedBuf(bin)).getValue());
    }

    // Failed decodes should not affect the node.
    CHK_Z(node2.decode(SizedBuf(original)));
    CHK_Z(node2.getLatest(SizedBuf(make_key(0)), nullptr, nullptr, nullptr));
    std::string bin = original;
    bin[0] = 'X';
    CHK_EQ(PackedBtreeStatus::INVALID_MAGIC,
           node2.decode(SizedBuf(bin)).getValue());
    CHK_Z(node2.getLatest(SizedBuf(make_key(0)), nullptr, nullptr, nullptr));
    return 0;
}

int bigger_buffer_test() {
    PackedBtreeNode node;
    CHK_Z(node.insert(SizedBuf("k1"), 1, SizedBuf("m1"), SizedBuf("v1")));
    CHK_Z(node.insert(SizedBuf("k2"), 2, SizedBuf("m2"), SizedBuf("v2")));
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    const std::string original = to_str(encoded);

    // Trailing bytes after the node are not part of the node.
    std::string bin = original + std::string(100, 'x');
    PackedBtreeNode node2;
    CHK_Z(node2.decode(SizedBuf(bin)));
    uint64_t seq_num_out = 0;
    SizedBuf meta_out, value_out;
    CHK_Z(node2.getLatest(SizedBuf("k2"), &seq_num_out, &meta_out, &value_out));
    CHK_EQ((uint64_t)2, seq_num_out);
    CHK_EQ(std::string("m2"), to_str(meta_out));
    CHK_EQ(std::string("v2"), to_str(value_out));

    // Only the node is kept, so re-encoding gives the same binary.
    CHK_Z(node2.encode(encoded));
    CHK_EQ(original, to_str(encoded));

    // Two nodes back-to-back, located by the node length.
    PackedBtreeNode node3;
    CHK_Z(node3.insert(SizedBuf("k3"), 3, SizedBuf(), SizedBuf()));
    CHK_Z(node3.encode(encoded));
    bin = original + to_str(encoded);
    CHK_Z(node2.decode(SizedBuf(bin)));
    CHK_Z(node2.getLatest(SizedBuf("k1"), nullptr, nullptr, nullptr));
    SizedBuf second(bin.size() - original.size(),
                    (void*)(bin.data() + original.size()));
    CHK_Z(node2.decode(second));
    CHK_Z(node2.getLatest(SizedBuf("k3"), nullptr, nullptr, nullptr));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           node2.getLatest(SizedBuf("k1"), nullptr, nullptr, nullptr)
               .getValue());
    return 0;
}

int node_length_test() {
    PackedBtreeNode node;
    CHK_Z(node.insert(SizedBuf("k1"), 1, SizedBuf("m1"), SizedBuf("v1")));
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    const std::string original = to_str(encoded);

    // The header is enough, and trailing bytes are ignored.
    size_t length = 0;
    std::string header = original.substr(0, PackedBtreeNode::HEADER_SIZE);
    CHK_Z(PackedBtreeNode::getNodeLength(SizedBuf(header), length));
    CHK_EQ(original.size(), length);
    std::string bin = original + std::string(100, 'x');
    length = 0;
    CHK_Z(PackedBtreeNode::getNodeLength(SizedBuf(bin), length));
    CHK_EQ(original.size(), length);

    // Smaller than the header.
    CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
           PackedBtreeNode::getNodeLength(
               SizedBuf(header.substr(0, header.size() - 1)), length)
           .getValue());
    CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
           PackedBtreeNode::getNodeLength(SizedBuf(), length).getValue());

    // Invalid magic.
    bin = header;
    bin[0] = 'X';
    CHK_EQ(PackedBtreeStatus::INVALID_MAGIC,
           PackedBtreeNode::getNodeLength(SizedBuf(bin), length).getValue());

    // Node length smaller than the header.
    bin = header;
    bin[14] = bin[15] = bin[16] = 0;
    bin[17] = PackedBtreeNode::HEADER_SIZE - 1;
    CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
           PackedBtreeNode::getNodeLength(SizedBuf(bin), length).getValue());
    return 0;
}

int height_test() {
    PackedBtreeNode node;
    CHK_EQ(1, (int)node.getHeight());
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    CHK_EQ(1, (int)((const uint8_t*)encoded.data)[9]);

    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           node.setHeight(0).getValue());
    CHK_EQ(1, (int)node.getHeight());

    CHK_Z(node.insert(SizedBuf("k"), 1, SizedBuf(), SizedBuf()));
    CHK_Z(node.setHeight(3));
    CHK_EQ(3, (int)node.getHeight());
    CHK_Z(node.encode(encoded));
    CHK_EQ(3, (int)((const uint8_t*)encoded.data)[9]);
    const std::string height3 = to_str(encoded);

    PackedBtreeNode node2;
    CHK_Z(node2.decode(SizedBuf(height3)));
    CHK_EQ(3, (int)node2.getHeight());
    CHK_Z(node2.getLatest(SizedBuf("k"), nullptr, nullptr, nullptr));

    // Failed decode does not change the height.
    std::string bin = height3;
    bin[0] = 'X';
    CHK_EQ(PackedBtreeStatus::INVALID_MAGIC,
           node2.decode(SizedBuf(bin)).getValue());
    CHK_EQ(3, (int)node2.getHeight());

    // Decoding another node replaces the height.
    PackedBtreeNode node3;
    CHK_Z(node3.encode(encoded));
    CHK_Z(node2.decode(encoded));
    CHK_EQ(1, (int)node2.getHeight());
    return 0;
}

int node_size_limit_test() {
    PackedBtreeNode node;
    std::string big_key(PackedBtreeNode::MAX_KEY_SIZE + 1, 'k');
    std::string big_meta(PackedBtreeNode::MAX_META_SIZE + 1, 'm');
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           node.insert(SizedBuf(big_key), 0, SizedBuf(), SizedBuf())
               .getValue());
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           node.insert(SizedBuf("k"), 0, SizedBuf(big_meta), SizedBuf())
               .getValue());

    // A single entry that exactly fills the small node. The key is entirely
    // the common prefix, so the tuple has an empty key:
    //   header 20 + common prefix 3 + offset 2 + lengths 4 + value len 3 +
    //   seq num 1.
    size_t value_len = PackedBtreeNode::MAX_SMALL_NODE_SIZE - 33;
    std::string value(value_len, 'v');
    CHK_Z(node.insert(SizedBuf("k"), 0, SizedBuf(), SizedBuf(value)));
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    CHK_EQ(PackedBtreeNode::MAX_SMALL_NODE_SIZE, (size_t)encoded.size);
    CHK_Z(get_flags(encoded));

    PackedBtreeNode node2;
    CHK_Z(node2.decode(encoded));
    SizedBuf value_out;
    CHK_Z(node2.getLatest(SizedBuf("k"), nullptr, nullptr, &value_out));
    CHK_EQ(value, to_str(value_out));

    // One more entry does not fit in the small node,
    // so it should become a large node with 4-byte key offsets.
    CHK_Z(node2.insert(SizedBuf(), 0, SizedBuf("m"), SizedBuf()));
    CHK_Z(node2.encode(encoded));
    // Now the common prefix is empty:
    //   header 20 + common prefix 1 + offsets 4 * 2 +
    //   entries (8 + 1 + value_len) + (4 + 1 + 1 + 1).
    CHK_EQ(PackedBtreeNode::MAX_SMALL_NODE_SIZE + 12, (size_t)encoded.size);
    CHK_EQ(PackedBtreeNode::FLAG_LARGE_NODE, get_flags(encoded));
    const uint8_t* ptr = (const uint8_t*)encoded.data;
    // The first key offset is right after the 4-byte key offsets.
    CHK_EQ(0, (int)ptr[21]);
    CHK_EQ(0, (int)ptr[22]);
    CHK_EQ(0, (int)ptr[23]);
    CHK_EQ(29, (int)ptr[24]);

    PackedBtreeNode node3;
    CHK_Z(node3.decode(encoded));
    SizedBuf meta_out;
    CHK_Z(node3.getLatest(SizedBuf(), nullptr, &meta_out, nullptr));
    CHK_EQ(std::string("m"), to_str(meta_out));
    CHK_Z(node3.getLatest(SizedBuf("k"), nullptr, nullptr, &value_out));
    CHK_EQ(value, to_str(value_out));

    // Shrinking back to the small node.
    CHK_Z(node3.remove(SizedBuf()));
    CHK_Z(node3.encode(encoded));
    CHK_EQ(PackedBtreeNode::MAX_SMALL_NODE_SIZE, (size_t)encoded.size);
    CHK_Z(get_flags(encoded));
    CHK_Z(node3.getLatest(SizedBuf("k"), nullptr, nullptr, &value_out));
    CHK_EQ(value, to_str(value_out));
    return 0;
}

int max_num_keys_test() {
    PackedBtreeNode node;
    for (size_t ii = 0; ii < PackedBtreeNode::MAX_NUM_KEYS; ++ii) {
        std::string key = make_key(ii);
        CHK_Z(node.insert(SizedBuf(key), ii, SizedBuf(), SizedBuf()));
    }
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));
    CHK_EQ(PackedBtreeNode::FLAG_LARGE_NODE, get_flags(encoded));

    PackedBtreeNode node2;
    CHK_Z(node2.decode(encoded));
    for (size_t ii = 0; ii < PackedBtreeNode::MAX_NUM_KEYS; ++ii) {
        std::string key = make_key(ii);
        uint64_t seq_num_out = 0;
        CHK_Z(node2.getLatest(SizedBuf(key), &seq_num_out, nullptr, nullptr));
        CHK_EQ((uint64_t)ii, seq_num_out);
    }

    // One more key exceeds the limit, and the node should stay the same.
    std::string key = make_key(PackedBtreeNode::MAX_NUM_KEYS);
    CHK_Z(node2.insert(SizedBuf(key), 0, SizedBuf(), SizedBuf()));
    CHK_EQ(PackedBtreeStatus::NODE_SIZE_EXCEEDED,
           node2.encode(encoded).getValue());
    CHK_Z(node2.getLatest(SizedBuf(key), nullptr, nullptr, nullptr));
    CHK_Z(node2.remove(SizedBuf(key)));
    CHK_Z(node2.encode(encoded));
    return 0;
}

} // namespace packed_btree_node_test
using namespace packed_btree_node_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.doTest("rw serializer uvar test", rw_serializer_uvar_test);
    ts.doTest("rw serializer u24 test", rw_serializer_u24_test);
    ts.doTest("empty node test", empty_node_test);
    ts.doTest("encoded format test", encoded_format_test);
    ts.doTest("basic ops test", basic_ops_test);
    ts.doTest("random ops test", random_ops_test);
    ts.doTest("random ops short keys test", random_ops_short_keys_test);
    ts.doTest("floor first test", floor_first_test);
    ts.doTest("reader writer test", reader_writer_test);
    ts.doTest("estimated size test", estimated_size_test);
    ts.doTest("split test", split_test);
    ts.doTest("random split test", random_split_test);
    ts.doTest("common prefix test", common_prefix_test);
    ts.doTest("corruption test", corruption_test);
    ts.doTest("bigger buffer test", bigger_buffer_test);
    ts.doTest("node length test", node_length_test);
    ts.doTest("height test", height_test);
    ts.doTest("node size limit test", node_size_limit_test);
    ts.doTest("max num keys test", max_num_keys_test);

    return 0;
}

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

#include "internal_helper.h"
#include "packed_btree.h"
#include "packed_btree_node.h"

#include <algorithm>
#include <map>
#include <random>
#include <string>
#include <vector>

#include <stdio.h>

using namespace jungle;

namespace packed_btree_test {

// File in memory, counting reads and appends, with fault injection.
class MemFileOps : public PackedBtreeFileOps {
public:
    MemFileOps()
        : numReads(0)
        , numAppends(0)
        , readsBeforeFailure(SIZE_MAX)
        , appendsBeforeFailure(SIZE_MAX)
        {}

    PackedBtreeStatus read(uint64_t offset,
                           PackedBtreeNode& node_out) override
    {
        if (readsBeforeFailure == 0) return PackedBtreeStatus::ERROR;
        if (readsBeforeFailure != SIZE_MAX) readsBeforeFailure--;
        numReads++;

        if (offset >= file.size()) return PackedBtreeStatus::CORRUPTED_NODE;
        // Up to the end of the file. Only the node length is used.
        return node_out.decode(SizedBuf(file.size() - offset,
                                        file.data() + offset));
    }

    PackedBtreeStatus append(const SizedBuf& encoded,
                             uint64_t& offset_out) override
    {
        if (appendsBeforeFailure == 0) return PackedBtreeStatus::ERROR;
        if (appendsBeforeFailure != SIZE_MAX) appendsBeforeFailure--;
        numAppends++;

        offset_out = file.size();
        file.insert(file.end(), encoded.data, encoded.data + encoded.size);
        return PackedBtreeStatus::OK;
    }

    void resetCounters() {
        numReads = 0;
        numAppends = 0;
    }

    std::vector<uint8_t> file;
    size_t numReads;
    size_t numAppends;
    // Fail after this number of successful calls. `SIZE_MAX`: never.
    size_t readsBeforeFailure;
    size_t appendsBeforeFailure;
};

struct MetaValue {
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

using Model = std::map<std::string, MetaValue>;

static PackedBtreeOptions make_options(
    MemFileOps& fops,
    size_t max_terminal = PackedBtreeOptions::DEFAULT_MAX_NODE_SIZE,
    size_t max_non_terminal = PackedBtreeOptions::DEFAULT_MAX_NODE_SIZE)
{
    PackedBtreeOptions opt;
    opt.fileOps = &fops;
    opt.maxTerminalNodeSize = max_terminal;
    opt.maxNonTerminalNodeSize = max_non_terminal;
    return opt;
}

static std::string make_key(size_t idx) {
    char buf[32];
    snprintf(buf, sizeof(buf), "key%08zu", idx);
    return buf;
}

// Big endian without leading zero bytes.
static std::string offset_value(uint64_t offset) {
    std::string value;
    for (; offset; offset >>= 8) {
        value.insert(value.begin(), (char)(offset & 0xff));
    }
    return value;
}

static uint64_t append_node(MemFileOps& fops, PackedBtreeNode& node) {
    SizedBuf encoded;
    PackedBtreeStatus s = node.encode(encoded);
    assert(s);
    uint64_t offset = PackedBtree::INVALID_OFFSET;
    s = fops.append(encoded, offset);
    assert(s);
    (void)s;
    return offset;
}

// Non-terminal node pointing to the given children.
static uint64_t append_non_terminal(
    MemFileOps& fops,
    uint8_t height,
    const std::vector<std::pair<std::string, uint64_t>>& children)
{
    PackedBtreeNode node;
    node.setHeight(height);
    for (auto& entry: children) {
        std::string value = offset_value(entry.second);
        node.insert(SizedBuf(entry.first), 0, SizedBuf(), SizedBuf(value));
    }
    return append_node(fops, node);
}

static const size_t NUM_LEAVES = 8;
static const size_t KEYS_PER_LEAF = 25;
static const size_t LEAVES_PER_PARENT = 4;

// Build a tree of height 3 by hand, and return the root offset:
//   root (height 3): 2 children
//   height 2:        4 children each
//   leaves:          `KEYS_PER_LEAF` keys each, `key00000000` ~
// The first leaf is at offset 0, whose offset value is empty.
static uint64_t build_tree(MemFileOps& fops, Model& model) {
    std::vector<std::pair<std::string, uint64_t>> leaves;
    for (size_t ii = 0; ii < NUM_LEAVES; ++ii) {
        PackedBtreeNode leaf;
        for (size_t jj = 0; jj < KEYS_PER_LEAF; ++jj) {
            size_t idx = ii * KEYS_PER_LEAF + jj;
            std::string key = make_key(idx);
            MetaValue mv{idx, "m" + std::to_string(idx),
                         "v" + std::to_string(idx)};
            leaf.insert(SizedBuf(key), mv.seqNum,
                        SizedBuf(mv.meta), SizedBuf(mv.value));
            model[key] = mv;
        }
        leaves.emplace_back(make_key(ii * KEYS_PER_LEAF),
                            append_node(fops, leaf));
    }

    std::vector<std::pair<std::string, uint64_t>> parents;
    for (size_t ii = 0; ii < NUM_LEAVES; ii += LEAVES_PER_PARENT) {
        std::vector<std::pair<std::string, uint64_t>> children(
            leaves.begin() + ii, leaves.begin() + ii + LEAVES_PER_PARENT);
        parents.emplace_back(children.front().first,
                             append_non_terminal(fops, 2, children));
    }
    return append_non_terminal(fops, 3, parents);
}

static int verify_tree(PackedBtree& tree,
                       const Model& model,
                       const std::vector<std::string>& extra_keys)
{
    std::vector<std::string> keys = extra_keys;
    for (auto& entry: model) keys.push_back(entry.first);

    for (const std::string& key: keys) {
        uint64_t seq_num_out = 0;
        SizedBuf meta_out, value_out;
        PackedBtreeStatus s =
            tree.get(SizedBuf(key), &seq_num_out, &meta_out, &value_out);
        SizedBuf::Holder h_meta(meta_out);
        SizedBuf::Holder h_value(value_out);

        auto entry = model.find(key);
        if (entry == model.end()) {
            CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            continue;
        }
        CHK_Z(s);
        CHK_EQ(entry->second.seqNum, seq_num_out);
        CHK_EQ(entry->second.meta, meta_out.toString());
        CHK_EQ(entry->second.value, value_out.toString());
    }
    return 0;
}

struct Record {
    std::string key;
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

struct RawNode {
    uint8_t height;
    size_t size;
    std::vector<Record> records;
};

// Parse the node at the given offset, independently of `PackedBtreeNode`.
static int parse_node(const MemFileOps& fops, uint64_t offset, RawNode& out) {
    CHK_SM(offset, (uint64_t)fops.file.size());
    uint8_t* ptr = const_cast<uint8_t*>(fops.file.data()) + offset;
    size_t len = fops.file.size() - offset;

    // Verify CRC and header.
    PackedBtreeNode node;
    CHK_Z(node.decode(SizedBuf(len, ptr)));

    RwSerializer rr(ptr, len);
    rr.pos(9);
    out.height = rr.getU8();
    bool large_node = rr.getU32() & PackedBtreeNode::FLAG_LARGE_NODE;
    out.size = rr.getU32();
    size_t num_keys = rr.getU16();
    size_t prefix_len = rr.getUVar();
    std::string prefix((const char*)ptr + rr.pos(), prefix_len);
    rr.pos(rr.pos() + prefix_len);

    std::vector<size_t> offsets;
    for (size_t ii = 0; ii < num_keys; ++ii) {
        offsets.push_back(large_node ? rr.getU32() : rr.getU16());
    }
    out.records.clear();
    for (size_t tuple_offset: offsets) {
        rr.pos(tuple_offset);
        size_t key_len = rr.getU16();
        size_t meta_len = rr.getU16();
        size_t value_len = rr.getUVar();
        Record rec;
        rec.seqNum = rr.getUVar();
        const char* data = (const char*)ptr + rr.pos();
        CHK_GTEQ(out.size, rr.pos() + key_len + meta_len + value_len);
        rec.key = prefix + std::string(data, key_len);
        rec.meta.assign(data + key_len, meta_len);
        rec.value.assign(data + key_len + meta_len, value_len);
        out.records.push_back(rec);
    }
    return 0;
}

static uint64_t offset_of(const std::string& value) {
    uint64_t offset = 0;
    for (char cc: value) offset = (offset << 8) | (uint8_t)cc;
    return offset;
}

struct WalkStats {
    WalkStats() : numNodes(0), height(0) {}
    size_t numNodes;
    uint8_t height;
};

// Walk the committed tree from the given node, and check that
//   * the height decreases by 1 at each level,
//   * keys are sorted, and in the range of the separator keys,
//   * a node of 2 or more keys does not exceed the max node size,
// and collect all records in terminal nodes in key order.
static int walk_tree(const MemFileOps& fops,
                     const PackedBtreeOptions& opt,
                     bool check_size,
                     uint64_t offset,
                     uint8_t expected_height,
                     const std::string* lower,
                     const std::string* upper,
                     std::vector<Record>& records_out,
                     WalkStats& stats)
{
    RawNode raw;
    CHK_Z(parse_node(fops, offset, raw));
    if (expected_height) {
        CHK_EQ(expected_height, raw.height);
    } else {
        stats.height = raw.height;
    }
    stats.numNodes++;

    for (size_t ii = 0; ii < raw.records.size(); ++ii) {
        const std::string& key = raw.records[ii].key;
        if (ii) CHK_GT(key, raw.records[ii - 1].key);
        if (lower) CHK_GTEQ(key, *lower);
        if (upper) CHK_SM(key, *upper);
    }

    size_t num_keys = raw.records.size();
    if (raw.height == 1) {
        if (check_size && num_keys >= 2) {
            CHK_SMEQ(raw.size, opt.maxTerminalNodeSize);
        }
        records_out.insert(records_out.end(),
                           raw.records.begin(), raw.records.end());
        return 0;
    }

    // Offsets of existing entries can get longer at commit, which is not
    // checked by split. Offsets in this test are at most 3 bytes.
    CHK_SM(fops.file.size(), (size_t)0x1000000);
    if (check_size && num_keys >= 2) {
        CHK_SMEQ(raw.size, opt.maxNonTerminalNodeSize + num_keys * 3);
    }
    CHK_GT(num_keys, (size_t)0);
    for (size_t ii = 0; ii < num_keys; ++ii) {
        const Record& rec = raw.records[ii];
        CHK_Z(rec.seqNum);
        CHK_Z(rec.meta.size());
        // Including the first child, the separator key is equal to or
        // smaller than all keys of the child.
        const std::string* child_lower = &rec.key;
        const std::string* child_upper =
            (ii + 1 < num_keys) ? &raw.records[ii + 1].key : upper;
        CHK_Z(walk_tree(fops, opt, check_size, offset_of(rec.value),
                        raw.height - 1, child_lower, child_upper,
                        records_out, stats));
    }
    return 0;
}

// Walk the committed tree and compare its records with the model.
static int check_tree(const MemFileOps& fops,
                      const PackedBtreeOptions& opt,
                      bool check_size,
                      const PackedBtree& tree,
                      const Model& model,
                      WalkStats* stats_out = nullptr)
{
    std::vector<Record> records;
    WalkStats stats;
    CHK_Z(walk_tree(fops, opt, check_size, tree.getHeader().rootOffset, 0,
                    nullptr, nullptr, records, stats));
    CHK_EQ((int)tree.getHeight(), (int)stats.height);

    CHK_EQ(model.size(), records.size());
    size_t idx = 0;
    for (auto& entry: model) {
        const Record& rec = records[idx++];
        CHK_EQ(entry.first, rec.key);
        CHK_EQ(entry.second.seqNum, rec.seqNum);
        CHK_EQ(entry.second.meta, rec.meta);
        CHK_EQ(entry.second.value, rec.value);
    }
    if (stats_out) *stats_out = stats;
    return 0;
}

int empty_tree_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops));
    CHK_EQ(PackedBtree::INVALID_OFFSET, tree.getHeader().rootOffset);
    CHK_EQ(1, (int)tree.getHeight());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree.get(SizedBuf("k"), nullptr, nullptr, nullptr).getValue());

    // The empty root is appended at the first commit.
    CHK_Z(tree.commit());
    CHK_EQ((size_t)1, fops.numAppends);
    CHK_EQ((uint64_t)0, tree.getHeader().rootOffset);

    // Nothing to commit.
    CHK_Z(tree.commit());
    CHK_EQ((size_t)1, fops.numAppends);

    PackedBtree tree2(make_options(fops));
    CHK_Z(tree2.open(0));
    CHK_EQ((uint64_t)0, tree2.getHeader().rootOffset);
    CHK_EQ(1, (int)tree2.getHeight());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree2.get(SizedBuf("k"), nullptr, nullptr, nullptr).getValue());

    // Nothing to commit right after open.
    CHK_Z(tree2.commit());
    CHK_EQ((size_t)1, fops.numAppends);
    return 0;
}

int single_node_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops));
    Model model;

    for (size_t ii = 0; ii < 10; ++ii) {
        std::string key = make_key(ii);
        MetaValue mv{ii, "m", "v" + std::to_string(ii)};
        CHK_Z(tree.insert(SizedBuf(key), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[key] = mv;
    }
    CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
           tree.insert(SizedBuf(make_key(0)), 0, SizedBuf(), SizedBuf())
               .getValue());

    SizedBuf new_value("new");
    CHK_Z(tree.update(SizedBuf(make_key(1)), 100, nullptr, &new_value));
    model[make_key(1)].seqNum = 100;
    model[make_key(1)].value = "new";
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree.update(SizedBuf("x"), 0, nullptr, nullptr).getValue());

    CHK_Z(tree.remove(SizedBuf(make_key(2))));
    model.erase(make_key(2));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree.remove(SizedBuf(make_key(2))).getValue());

    // Nothing is visible to readers before commit.
    CHK_Z(verify_tree(tree, Model(), {"", "x", make_key(0), make_key(2)}));

    // The root is always in memory.
    CHK_Z(fops.numReads);

    CHK_Z(tree.commit());
    CHK_EQ((size_t)1, fops.numAppends);
    CHK_Z(verify_tree(tree, model, {"", "x", make_key(2)}));

    // Outputs can be `nullptr`.
    CHK_Z(tree.get(SizedBuf(make_key(0)), nullptr, nullptr, nullptr));

    // The committed root is also in memory.
    CHK_Z(fops.numReads);

    // Uncommitted changes are not visible to readers.
    Model committed_model = model;
    CHK_Z(tree.remove(SizedBuf(make_key(0))));
    model.erase(make_key(0));
    CHK_Z(tree.insert(SizedBuf("x"), 200, SizedBuf(), SizedBuf()));
    model["x"] = MetaValue{200, "", ""};
    CHK_Z(verify_tree(tree, committed_model, {"x"}));
    CHK_Z(tree.commit());
    CHK_Z(verify_tree(tree, model, {make_key(0)}));

    PackedBtree tree2(make_options(fops));
    CHK_Z(tree2.open(tree.getHeader().rootOffset));
    CHK_Z(verify_tree(tree2, model, {"", "x", make_key(2)}));
    return 0;
}

int multi_level_test() {
    MemFileOps fops;
    Model model;
    uint64_t root_offset = build_tree(fops, model);
    Model old_model = model;

    PackedBtree tree(make_options(fops));
    CHK_Z(tree.open(root_offset));
    CHK_EQ(root_offset, tree.getHeader().rootOffset);
    CHK_EQ(3, (int)tree.getHeight());
    CHK_Z(verify_tree(tree, model, {"", "a", "key", "z",
                                    make_key(24) + "x",
                                    make_key(NUM_LEAVES * KEYS_PER_LEAF)}));

    // Clean nodes are read for each lookup.
    fops.resetCounters();
    CHK_Z(tree.get(SizedBuf(make_key(60)), nullptr, nullptr, nullptr));
    CHK_EQ((size_t)2, fops.numReads);

    // Keys smaller than all separator keys go to the first leaf,
    // and bigger ones go to the last leaf.
    CHK_Z(tree.insert(SizedBuf(""), 1000, SizedBuf(), SizedBuf("empty")));
    model[""] = MetaValue{1000, "", "empty"};
    CHK_Z(tree.insert(SizedBuf("z"), 1001, SizedBuf("mz"), SizedBuf()));
    model["z"] = MetaValue{1001, "mz", ""};

    SizedBuf new_meta("new_meta");
    CHK_Z(tree.update(SizedBuf(make_key(60)), 1002, &new_meta, nullptr));
    model[make_key(60)].seqNum = 1002;
    model[make_key(60)].meta = "new_meta";
    CHK_Z(tree.remove(SizedBuf(make_key(61))));
    model.erase(make_key(61));

    // Dirty nodes are in memory, and not read again by the writer.
    fops.resetCounters();
    for (const char* key: {"", "z"}) {
        CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
               tree.insert(SizedBuf(key), 0, SizedBuf(), SizedBuf())
                   .getValue());
    }
    CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
           tree.insert(SizedBuf(make_key(KEYS_PER_LEAF - 1)), 0,
                       SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree.remove(SizedBuf(make_key(61))).getValue());
    CHK_Z(fops.numReads);

    // Readers see the committed data only, read from the file even if
    // the writer has the node in memory.
    CHK_Z(verify_tree(tree, old_model, {"", "z"}));
    fops.resetCounters();
    CHK_Z(tree.get(SizedBuf(make_key(60)), nullptr, nullptr, nullptr));
    CHK_EQ((size_t)2, fops.numReads);

    // Failed operations do not keep nodes in memory.
    size_t idx = 6 * KEYS_PER_LEAF;
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree.update(SizedBuf(make_key(idx) + "x"), 0, nullptr, nullptr)
               .getValue());
    CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
           tree.insert(SizedBuf(make_key(idx)), 0, SizedBuf(), SizedBuf())
               .getValue());
    fops.resetCounters();
    CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
           tree.insert(SizedBuf(make_key(idx)), 0, SizedBuf(), SizedBuf())
               .getValue());
    CHK_EQ((size_t)1, fops.numReads);

    // Dirty leaves (0, 2, 7), their parents (2), and the root.
    fops.resetCounters();
    CHK_Z(tree.commit());
    CHK_EQ((size_t)6, fops.numAppends);
    CHK_EQ(3, (int)tree.getHeight());
    uint64_t new_root_offset = tree.getHeader().rootOffset;
    CHK_NEQ(root_offset, new_root_offset);

    // Nothing to commit.
    CHK_Z(tree.commit());
    CHK_EQ((size_t)6, fops.numAppends);

    // All nodes except for the root are freed.
    fops.resetCounters();
    CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
           tree.insert(SizedBuf(make_key(60)), 0, SizedBuf(), SizedBuf())
               .getValue());
    CHK_EQ((size_t)2, fops.numReads);

    CHK_Z(verify_tree(tree, model, {"a", make_key(61),
                                    make_key(idx) + "x"}));

    PackedBtree tree2(make_options(fops));
    CHK_Z(tree2.open(new_root_offset));
    CHK_EQ(3, (int)tree2.getHeight());
    CHK_Z(verify_tree(tree2, model, {"a", make_key(61)}));

    // The old root still has the old data.
    PackedBtree tree3(make_options(fops));
    CHK_Z(tree3.open(root_offset));
    CHK_Z(verify_tree(tree3, old_model, {"", "z"}));

    // Open discards uncommitted changes, so the key can be removed again.
    CHK_Z(tree2.remove(SizedBuf(make_key(0))));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           tree2.remove(SizedBuf(make_key(0))).getValue());
    CHK_Z(tree2.open(new_root_offset));
    CHK_Z(tree2.remove(SizedBuf(make_key(0))));
    CHK_Z(verify_tree(tree2, model, {}));
    return 0;
}

int random_ops_test() {
    MemFileOps fops;
    Model model;
    uint64_t root_offset = build_tree(fops, model);

    PackedBtree tree(make_options(fops));
    CHK_Z(tree.open(root_offset));
    // Readers see the last commit only.
    Model committed_model = model;

    const size_t NUM_KEYS = NUM_LEAVES * KEYS_PER_LEAF;
    std::vector<std::string> keys;
    for (size_t ii = 0; ii < NUM_KEYS; ++ii) {
        keys.push_back(make_key(ii));
        keys.push_back(make_key(ii) + "x");
    }
    keys.push_back("");
    keys.push_back("z");

    std::mt19937 rng(1234);
    for (size_t ii = 0; ii < 20000; ++ii) {
        const std::string& key = keys[rng() % keys.size()];
        bool exists = (model.find(key) != model.end());
        std::string meta = (rng() % 2) ? std::string(rng() % 8, 'm') : "";
        std::string value = (rng() % 4) ? "" : std::to_string(rng());
        uint64_t seq_num = rng();

        switch (rng() % 4) {
        case 0: {
            PackedBtreeStatus s = tree.insert(SizedBuf(key), seq_num,
                                              SizedBuf(meta),
                                              SizedBuf(value));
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
            bool upd_meta = rng() % 2;
            bool upd_value = rng() % 2;
            PackedBtreeStatus s = tree.update(SizedBuf(key),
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
            PackedBtreeStatus s = tree.remove(SizedBuf(key));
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
            PackedBtreeStatus s = tree.get(SizedBuf(key), &seq_num_out,
                                           &meta_out, &value_out);
            SizedBuf::Holder h_meta(meta_out);
            SizedBuf::Holder h_value(value_out);
            auto entry = committed_model.find(key);
            if (entry == committed_model.end()) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            } else {
                CHK_Z(s);
                CHK_EQ(entry->second.seqNum, seq_num_out);
                CHK_EQ(entry->second.meta, meta_out.toString());
                CHK_EQ(entry->second.value, value_out.toString());
            }
            break;
        }
        }

        if ((ii + 1) % 500 == 0) {
            CHK_Z(verify_tree(tree, committed_model, keys));
            CHK_Z(tree.commit());
            committed_model = model;
            CHK_Z(verify_tree(tree, model, keys));

            // Continue with a freshly opened tree from time to time.
            if ((ii + 1) % 2000 == 0) {
                CHK_Z(tree.open(tree.getHeader().rootOffset));
                CHK_Z(verify_tree(tree, model, keys));
            }
        }
    }
    return 0;
}

int read_failure_test() {
    MemFileOps fops;
    Model model;
    uint64_t root_offset = build_tree(fops, model);

    PackedBtree tree(make_options(fops));
    fops.readsBeforeFailure = 0;
    CHK_EQ(PackedBtreeStatus::ERROR, tree.open(root_offset).getValue());

    // Nothing is changed: still an empty tree.
    CHK_EQ(PackedBtree::INVALID_OFFSET, tree.getHeader().rootOffset);
    CHK_EQ(1, (int)tree.getHeight());

    fops.readsBeforeFailure = SIZE_MAX;
    CHK_Z(tree.open(root_offset));

    // Fail at each level.
    for (size_t num_reads: {0, 1}) {
        fops.readsBeforeFailure = num_reads;
        CHK_EQ(PackedBtreeStatus::ERROR,
               tree.get(SizedBuf(make_key(0)), nullptr, nullptr, nullptr)
                   .getValue());
        fops.readsBeforeFailure = num_reads;
        CHK_EQ(PackedBtreeStatus::ERROR,
               tree.insert(SizedBuf("a"), 0, SizedBuf(), SizedBuf())
                   .getValue());
        fops.readsBeforeFailure = num_reads;
        CHK_EQ(PackedBtreeStatus::ERROR,
               tree.update(SizedBuf(make_key(0)), 0, nullptr, nullptr)
                   .getValue());
        fops.readsBeforeFailure = num_reads;
        CHK_EQ(PackedBtreeStatus::ERROR,
               tree.remove(SizedBuf(make_key(0))).getValue());
    }
    fops.readsBeforeFailure = SIZE_MAX;

    // Nothing has been modified.
    fops.resetCounters();
    CHK_Z(tree.commit());
    CHK_Z(fops.numAppends);
    CHK_Z(verify_tree(tree, model, {"a"}));
    return 0;
}

int append_failure_test() {
    // 6 nodes to append: 3 leaves, 2 parents, and the root.
    const std::vector<size_t> dirty_keys =
        {0, 2 * KEYS_PER_LEAF, 7 * KEYS_PER_LEAF};
    for (size_t num_appends = 0; num_appends < 6; ++num_appends) {
        MemFileOps fops;
        Model model;
        uint64_t root_offset = build_tree(fops, model);
        Model old_model = model;

        PackedBtree tree(make_options(fops));
        CHK_Z(tree.open(root_offset));
        for (size_t idx: dirty_keys) {
            std::string key = make_key(idx);
            SizedBuf new_value("new");
            CHK_Z(tree.update(SizedBuf(key), 1000 + idx, nullptr, &new_value));
            model[key].seqNum = 1000 + idx;
            model[key].value = "new";
        }

        fops.appendsBeforeFailure = num_appends;
        CHK_EQ(PackedBtreeStatus::ERROR, tree.commit().getValue());

        // The header is not changed, and readers still see the old data,
        // even if the root of the writer has been encoded.
        CHK_EQ(root_offset, tree.getHeader().rootOffset);
        CHK_Z(verify_tree(tree, old_model, {}));

        // All changes are kept in memory.
        fops.resetCounters();
        for (size_t idx: dirty_keys) {
            CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS,
                   tree.insert(SizedBuf(make_key(idx)), 0,
                               SizedBuf(), SizedBuf()).getValue());
        }
        CHK_Z(fops.numReads);

        // Retry.
        fops.appendsBeforeFailure = SIZE_MAX;
        fops.resetCounters();
        CHK_Z(tree.commit());
        CHK_EQ((size_t)6, fops.numAppends);
        CHK_NEQ(root_offset, tree.getHeader().rootOffset);
        CHK_Z(verify_tree(tree, model, {}));

        PackedBtree tree2(make_options(fops));
        CHK_Z(tree2.open(tree.getHeader().rootOffset));
        CHK_Z(verify_tree(tree2, model, {}));
    }
    return 0;
}

int corruption_test() {
    MemFileOps fops;
    PackedBtreeNode leaf;
    CHK_Z(leaf.insert(SizedBuf("k"), 1, SizedBuf(), SizedBuf("v")));
    uint64_t leaf_offset = append_node(fops, leaf);

    // Both readers and the writer should detect corruption.
    auto chk = [&](uint64_t root_offset,
                   PackedBtreeStatus::Value expected) -> int {
        PackedBtree tree(make_options(fops));
        CHK_Z(tree.open(root_offset));
        CHK_EQ(expected,
               tree.get(SizedBuf("k"), nullptr, nullptr, nullptr)
                   .getValue());
        CHK_EQ(expected,
               tree.insert(SizedBuf("k0"), 0, SizedBuf(), SizedBuf())
                   .getValue());
        return 0;
    };

    {   // Valid.
        uint64_t root = append_non_terminal(fops, 2, {{"k", leaf_offset}});
        CHK_Z(chk(root, PackedBtreeStatus::OK));
    }
    {   // Height of the child is not the height of its parent - 1.
        uint64_t root = append_non_terminal(fops, 3, {{"k", leaf_offset}});
        CHK_Z(chk(root, PackedBtreeStatus::CORRUPTED_NODE));
    }
    {   // Child offset longer than 8 bytes.
        PackedBtreeNode node;
        CHK_Z(node.setHeight(2));
        CHK_Z(node.insert(SizedBuf("k"), 0, SizedBuf(),
                          SizedBuf(std::string(9, '\0'))));
        uint64_t root = append_node(fops, node);
        CHK_Z(chk(root, PackedBtreeStatus::CORRUPTED_NODE));
    }
    {   // Empty non-terminal node.
        PackedBtreeNode node;
        CHK_Z(node.setHeight(2));
        uint64_t root = append_node(fops, node);
        CHK_Z(chk(root, PackedBtreeStatus::CORRUPTED_NODE));
    }
    {   // Child offset pointing to the middle of a node.
        uint64_t root = append_non_terminal(fops, 2, {{"k", leaf_offset + 1}});
        CHK_Z(chk(root, PackedBtreeStatus::INVALID_MAGIC));
    }
    return 0;
}

int default_options_test() {
    PackedBtreeOptions opt;
    CHK_NULL(opt.fileOps);
    CHK_EQ((size_t)4096, opt.maxTerminalNodeSize);
    CHK_EQ((size_t)4096, opt.maxNonTerminalNodeSize);
    return 0;
}

enum class InsertOrder { ASCENDING, DESCENDING, RANDOM };

static int do_split_test(InsertOrder order) {
    MemFileOps fops;
    PackedBtreeOptions opt = make_options(fops, 256, 128);
    PackedBtree tree(opt);
    Model model;

    const size_t NUM_KEYS = 2000;
    std::vector<size_t> indexes;
    for (size_t ii = 0; ii < NUM_KEYS; ++ii) indexes.push_back(ii);
    if (order == InsertOrder::DESCENDING) {
        std::reverse(indexes.begin(), indexes.end());
    } else if (order == InsertOrder::RANDOM) {
        std::shuffle(indexes.begin(), indexes.end(), std::mt19937(1234));
    }

    for (size_t ii = 0; ii < NUM_KEYS; ++ii) {
        size_t idx = indexes[ii];
        std::string key = make_key(idx);
        MetaValue mv{idx, "m", std::to_string(idx)};
        CHK_Z(tree.insert(SizedBuf(key), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[key] = mv;

        // The first half is in memory only, without commit,
        // so nothing is visible to readers.
        if (ii + 1 == NUM_KEYS / 2) {
            CHK_GT((int)tree.getHeight(), 2);
            CHK_Z(verify_tree(tree, Model(), {"", "z", key}));
            CHK_Z(fops.numReads);
            CHK_Z(fops.numAppends);
            CHK_Z(tree.commit());
            CHK_Z(check_tree(fops, opt, true, tree, model));
            CHK_Z(verify_tree(tree, model, {"", "z"}));
        }
        // Then commit from time to time.
        if (ii >= NUM_KEYS / 2 && (ii + 1) % 300 == 0) {
            CHK_Z(tree.commit());
            CHK_Z(check_tree(fops, opt, true, tree, model));
        }
    }
    CHK_Z(tree.commit());
    WalkStats stats;
    CHK_Z(check_tree(fops, opt, true, tree, model, &stats));
    CHK_GT((int)stats.height, 2);
    CHK_GT(stats.numNodes, NUM_KEYS / 100);

    PackedBtree tree2(opt);
    CHK_Z(tree2.open(tree.getHeader().rootOffset));
    CHK_EQ((int)tree.getHeight(), (int)tree2.getHeight());
    CHK_Z(verify_tree(tree2, model, {"", "z"}));
    return 0;
}

int split_ascending_test() {
    return do_split_test(InsertOrder::ASCENDING);
}

int split_descending_test() {
    // Always inserts into the first child with a key smaller than its
    // separator key, which should be lowered.
    return do_split_test(InsertOrder::DESCENDING);
}

int split_random_test() {
    return do_split_test(InsertOrder::RANDOM);
}

int split_cascade_test() {
    // Every node of 2 or more keys exceeds the max size, so that splits
    // cascade up to the root very often.
    MemFileOps fops;
    PackedBtreeOptions opt = make_options(fops, 1, 1);
    PackedBtree tree(opt);
    Model model;
    Model committed_model;

    std::mt19937 rng(1234);
    uint8_t prev_height = tree.getHeight();
    size_t num_root_splits = 0;
    for (size_t ii = 0; ii < 500; ++ii) {
        std::string key = make_key(rng() % 10000);
        if (model.count(key)) continue;
        MetaValue mv{ii, "", "v"};
        CHK_Z(tree.insert(SizedBuf(key), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[key] = mv;

        // The root grows by at most 1 per insert.
        CHK_SMEQ((int)tree.getHeight(), prev_height + 1);
        if (tree.getHeight() > prev_height) num_root_splits++;
        prev_height = tree.getHeight();

        if ((ii + 1) % 50 == 0) {
            CHK_Z(verify_tree(tree, committed_model, {}));
            CHK_Z(tree.commit());
            committed_model = model;
            CHK_Z(check_tree(fops, opt, false, tree, model));
            CHK_Z(verify_tree(tree, model, {}));
        }
    }
    CHK_GT(num_root_splits, (size_t)5);
    CHK_Z(tree.commit());
    CHK_Z(check_tree(fops, opt, false, tree, model));
    return 0;
}

int update_split_test() {
    MemFileOps fops;
    PackedBtreeOptions opt = make_options(fops, 512, 512);
    PackedBtree tree(opt);
    Model model;

    for (size_t ii = 0; ii < 10; ++ii) {
        std::string key = make_key(ii);
        MetaValue mv{ii, "", "v"};
        CHK_Z(tree.insert(SizedBuf(key), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[key] = mv;
    }
    CHK_Z(tree.commit());
    CHK_EQ(1, (int)tree.getHeight());
    Model committed_model = model;

    // Bigger values make the node exceed the max size.
    for (size_t ii = 0; ii < 10; ++ii) {
        std::string key = make_key(ii);
        std::string value(100, 'a' + ii);
        SizedBuf value_buf(value);
        CHK_Z(tree.update(SizedBuf(key), 100 + ii, nullptr, &value_buf));
        model[key].seqNum = 100 + ii;
        model[key].value = value;
    }
    CHK_EQ(2, (int)tree.getHeight());
    CHK_Z(verify_tree(tree, committed_model, {}));
    CHK_Z(tree.commit());
    CHK_Z(check_tree(fops, opt, true, tree, model));
    CHK_Z(verify_tree(tree, model, {}));
    return 0;
}

int big_record_test() {
    MemFileOps fops;
    PackedBtreeOptions opt = make_options(fops, 256, 256);
    PackedBtree tree(opt);
    Model model;

    // A single key bigger than the max size is not split.
    std::string big_value(1000, 'v');
    CHK_Z(tree.insert(SizedBuf("k1"), 1, SizedBuf(), SizedBuf(big_value)));
    model["k1"] = MetaValue{1, "", big_value};
    CHK_EQ(1, (int)tree.getHeight());

    // Split into two, each of which still exceeds the max size.
    CHK_Z(tree.insert(SizedBuf("k2"), 2, SizedBuf(), SizedBuf(big_value)));
    model["k2"] = MetaValue{2, "", big_value};
    CHK_EQ(2, (int)tree.getHeight());
    CHK_Z(verify_tree(tree, Model(), {"k0", "k1", "k2", "k3"}));

    CHK_Z(tree.commit());
    CHK_Z(verify_tree(tree, model, {"k0", "k3"}));
    WalkStats stats;
    CHK_Z(check_tree(fops, opt, true, tree, model, &stats));
    CHK_EQ((size_t)3, stats.numNodes);
    return 0;
}

int upsert_test() {
    MemFileOps fops;
    PackedBtreeOptions opt = make_options(fops, 256, 256);
    PackedBtree tree(opt);
    Model model;
    Model committed_model;

    std::mt19937 rng(1234);
    for (size_t ii = 0; ii < 5000; ++ii) {
        // Keys get smaller over time, so that new keys are often smaller
        // than all keys in the tree, lowering separator keys.
        std::string key = make_key(10000 - ii - rng() % 1000);
        if (rng() % 5 == 0) {
            PackedBtreeStatus s = tree.remove(SizedBuf(key));
            if (model.erase(key)) {
                CHK_Z(s);
            } else {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            }
        } else {
            // Both insert and update, replacing meta and value.
            MetaValue mv{rng(),
                         (rng() % 2) ? std::string(rng() % 8, 'm') : "",
                         (rng() % 2) ? std::to_string(rng()) : ""};
            CHK_Z(tree.upsert(SizedBuf(key), mv.seqNum,
                              SizedBuf(mv.meta), SizedBuf(mv.value)));
            model[key] = mv;
        }

        if ((ii + 1) % 500 == 0) {
            CHK_Z(verify_tree(tree, committed_model, {}));
            CHK_Z(tree.commit());
            committed_model = model;
            CHK_Z(check_tree(fops, opt, false, tree, model));
            CHK_Z(verify_tree(tree, model, {}));
        }
    }
    CHK_GT((int)tree.getHeight(), 2);

    // Key too long.
    std::string long_key(PackedBtreeNode::MAX_KEY_SIZE + 1, 'k');
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           tree.upsert(SizedBuf(long_key), 0, SizedBuf(), SizedBuf())
               .getValue());
    return 0;
}

int random_split_ops_test() {
    MemFileOps fops;
    PackedBtreeOptions opt = make_options(fops, 512, 256);
    PackedBtree tree(opt);
    Model model;
    Model committed_model;

    std::vector<std::string> keys;
    for (size_t ii = 0; ii < 3000; ++ii) keys.push_back(make_key(ii));

    std::mt19937 rng(1234);
    size_t num_commit_failures = 0;
    for (size_t ii = 0; ii < 30000; ++ii) {
        const std::string& key = keys[rng() % keys.size()];
        bool exists = (model.find(key) != model.end());
        std::string meta = (rng() % 2) ? std::string(rng() % 8, 'm') : "";
        std::string value = (rng() % 4) ? "" : std::to_string(rng());
        uint64_t seq_num = rng();

        // More inserts than removes, to grow the tree.
        switch (rng() % 5) {
        case 0:
        case 1: {
            PackedBtreeStatus s = tree.insert(SizedBuf(key), seq_num,
                                              SizedBuf(meta),
                                              SizedBuf(value));
            if (exists) {
                CHK_EQ(PackedBtreeStatus::KEY_ALREADY_EXISTS, s.getValue());
            } else {
                CHK_Z(s);
                model[key] = MetaValue{seq_num, meta, value};
            }
            break;
        }
        case 2: {
            SizedBuf meta_buf(meta), value_buf(value);
            PackedBtreeStatus s =
                tree.update(SizedBuf(key), seq_num, &meta_buf, &value_buf);
            if (!exists) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            } else {
                CHK_Z(s);
                model[key] = MetaValue{seq_num, meta, value};
            }
            break;
        }
        case 3: {
            PackedBtreeStatus s = tree.remove(SizedBuf(key));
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
            PackedBtreeStatus s =
                tree.get(SizedBuf(key), &seq_num_out, nullptr, nullptr);
            auto entry = committed_model.find(key);
            if (entry == committed_model.end()) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            } else {
                CHK_Z(s);
                CHK_EQ(entry->second.seqNum, seq_num_out);
            }
            break;
        }
        }

        if ((ii + 1) % 1000 == 0) {
            // Fail in the middle of commit from time to time.
            uint64_t prev_root_offset = tree.getHeader().rootOffset;
            fops.appendsBeforeFailure = rng() % 20;
            PackedBtreeStatus s = tree.commit();
            fops.appendsBeforeFailure = SIZE_MAX;
            if (!s) {
                CHK_EQ(PackedBtreeStatus::ERROR, s.getValue());
                CHK_EQ(prev_root_offset, tree.getHeader().rootOffset);
                CHK_Z(verify_tree(tree, committed_model, {}));
                CHK_Z(tree.commit());
                num_commit_failures++;
            }
            committed_model = model;
            CHK_Z(check_tree(fops, opt, true, tree, model));
            CHK_Z(verify_tree(tree, model, {}));

            if ((ii + 1) % 4000 == 0) {
                CHK_Z(tree.open(tree.getHeader().rootOffset));
                CHK_Z(verify_tree(tree, model, {}));
            }
        }
    }
    CHK_GT(num_commit_failures, (size_t)0);
    CHK_GT((int)tree.getHeight(), 2);
    return 0;
}

} // namespace packed_btree_test
using namespace packed_btree_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.doTest("empty tree test", empty_tree_test);
    ts.doTest("single node test", single_node_test);
    ts.doTest("multi level test", multi_level_test);
    ts.doTest("random ops test", random_ops_test);
    ts.doTest("read failure test", read_failure_test);
    ts.doTest("append failure test", append_failure_test);
    ts.doTest("corruption test", corruption_test);
    ts.doTest("default options test", default_options_test);
    ts.doTest("split ascending test", split_ascending_test);
    ts.doTest("split descending test", split_descending_test);
    ts.doTest("split random test", split_random_test);
    ts.doTest("split cascade test", split_cascade_test);
    ts.doTest("update split test", update_split_test);
    ts.doTest("big record test", big_record_test);
    ts.doTest("random split ops test", random_split_ops_test);
    ts.doTest("upsert test", upsert_test);

    return 0;
}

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

#include "fileops_posix.h"
#include "packed_btree_builder.h"
#include "packed_btree_mem_file_ops.h"
#include "packed_btree_node.h"
#include "packed_btree_store.h"

#include <algorithm>
#include <map>
#include <random>
#include <string>
#include <vector>

#include <stdio.h>

using namespace jungle;

namespace packed_btree_builder_test {

struct Record {
    std::string key;
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

// Records in key order.
using Records = std::vector<Record>;

static const std::string FILE_NAME = "pb_builder";

static const size_t MARKER_SIZE = PackedBtreeStore::MARKER_SIZE;

// Positions of the fields in a marker.
static const size_t MARKER_SEQ_NUM_POS = 9;
static const size_t MARKER_NUM_TREES_POS = 17;
static const size_t MARKER_ROOTS_POS = 18;

static PackedBtreeBuilderOptions make_options(FileOps& fops,
                                              size_t max_node_size = 4096,
                                              bool use_seq_tree = true)
{
    PackedBtreeBuilderOptions opt;
    opt.fileOps = &fops;
    opt.treeOptions.maxTerminalNodeSize = max_node_size;
    opt.treeOptions.maxNonTerminalNodeSize = max_node_size;
    opt.useSeqTree = use_seq_tree;
    return opt;
}

// Store options matching the given builder options.
static PackedBtreeStoreOptions make_store_options(
    const PackedBtreeBuilderOptions& opt)
{
    PackedBtreeStoreOptions store_opt;
    store_opt.fileOps = opt.fileOps;
    store_opt.treeOptions = opt.treeOptions;
    store_opt.useSeqTree = opt.useSeqTree;
    return store_opt;
}

static std::string make_key(size_t idx) {
    char buf[32];
    snprintf(buf, sizeof(buf), "key%08zu", idx);
    return buf;
}

// `num` records with unique sequence numbers in random order, and
// values of random sizes up to `max_value_size`.
static Records make_records(size_t num,
                            size_t max_value_size,
                            std::mt19937& rng)
{
    std::vector<uint64_t> seq_nums(num);
    for (size_t ii = 0; ii < num; ++ii) seq_nums[ii] = ii * 3 + 1;
    std::shuffle(seq_nums.begin(), seq_nums.end(), rng);

    Records records;
    for (size_t ii = 0; ii < num; ++ii) {
        size_t value_size = rng() % (max_value_size + 1);
        records.push_back(Record{make_key(ii * 2),
                                 seq_nums[ii],
                                 (ii % 3) ? "m" + std::to_string(ii) : "",
                                 std::string(value_size, 'a' + ii % 26)});
    }
    return records;
}

static PackedBtreeStatus set_record(PackedBtreeBuilder& builder,
                                    const Record& rec)
{
    return builder.set(SizedBuf(rec.key), rec.seqNum,
                       SizedBuf(rec.meta), SizedBuf(rec.value));
}

static int build(const PackedBtreeBuilderOptions& opt,
                 const Records& records)
{
    PackedBtreeBuilder builder;
    CHK_Z(builder.init(FILE_NAME, opt));
    for (const Record& rec: records) CHK_Z(set_record(builder, rec));
    CHK_Z(builder.commit());
    CHK_Z(builder.close());
    return 0;
}

static uint64_t read_be(const uint8_t* buf, size_t len) {
    uint64_t val = 0;
    for (size_t ii = 0; ii < len; ++ii) val = (val << 8) | buf[ii];
    return val;
}

static int decode_node(const std::vector<uint8_t>& file,
                       uint64_t offset,
                       PackedBtreeNode& node_out)
{
    CHK_GT(file.size(), offset);
    CHK_Z(node_out.decode(SizedBuf(file.size() - offset,
                                   const_cast<uint8_t*>(file.data()) +
                                       offset)));
    return 0;
}

// The marker should be at the end of the file, and have the given fields.
static int read_marker(const std::vector<uint8_t>& file,
                       uint64_t last_seq_num,
                       bool use_seq_tree,
                       std::vector<uint64_t>& roots_out)
{
    CHK_GTEQ(file.size(), MARKER_SIZE);
    CHK_EQ((size_t)0, file.size() % MARKER_SIZE);
    const uint8_t* marker = file.data() + file.size() - MARKER_SIZE;
    CHK_EQ(0, memcmp(marker, "MARK", 4));
    CHK_EQ(last_seq_num, read_be(marker + MARKER_SEQ_NUM_POS, 8));

    size_t num_trees = marker[MARKER_NUM_TREES_POS];
    CHK_EQ(use_seq_tree ? PackedBtreeStore::MAX_NUM_TREES : (size_t)1,
           num_trees);
    roots_out.clear();
    for (size_t ii = 0; ii < num_trees; ++ii) {
        roots_out.push_back(
            read_be(marker + MARKER_ROOTS_POS + ii * 8, 8));
    }
    return 0;
}

// A tuple of a node.
struct Tuple {
    std::string key;
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

static int read_tuple(const PackedBtreeNode& node,
                      size_t idx,
                      Tuple& tuple_out)
{
    SizedBuf meta, value;
    CHK_Z(node.getAt(idx, &tuple_out.key, &tuple_out.seqNum,
                     &meta, &value));
    tuple_out.meta = meta.toString();
    tuple_out.value = value.toString();
    return 0;
}

// Walk the tree level by level from the root, and verify:
//   - heights,
//   - separator keys are the first keys of the children,
//   - each node is packed: the first tuple of the next node in the same
//     level does not fit in it,
//   - each node fits in the max node size, unless it has a single tuple
//     (two for a non-terminal node), and
//   - a non-terminal node has at least one child.
//
// Returns the tuples of the terminal nodes in order, and their locations.
static int walk_tree(const std::vector<uint8_t>& file,
                     uint64_t root_offset,
                     size_t max_node_size,
                     std::vector<Tuple>& tuples_out,
                     std::vector<std::pair<uint64_t, size_t>>* locations_out
                         = nullptr)
{
    PackedBtreeNode root;
    CHK_Z(decode_node(file, root_offset, root));

    // Offsets of the nodes in the level, and their separator keys.
    std::vector<uint64_t> offsets = {root_offset};
    std::vector<std::string> sep_keys = {""};
    tuples_out.clear();
    for (int height = root.getHeight(); height >= 1; --height) {
        std::vector<uint64_t> child_offsets;
        std::vector<std::string> child_sep_keys;
        size_t min_keys = (height == 1) ? 1 : 2;

        for (size_t ii = 0; ii < offsets.size(); ++ii) {
            PackedBtreeNode node;
            CHK_Z(decode_node(file, offsets[ii], node));
            CHK_EQ(height, (int)node.getHeight());
            size_t num_keys = node.getNumBinaryKeys();
            if (height > 1) CHK_GT(num_keys, (size_t)0);

            size_t node_length = node.getBinary().size;
            if (num_keys > min_keys) CHK_GTEQ(max_node_size, node_length);

            for (size_t jj = 0; jj < num_keys; ++jj) {
                Tuple tuple;
                CHK_Z(read_tuple(node, jj, tuple));
                if (jj == 0 && height < root.getHeight()) {
                    CHK_EQ(sep_keys[ii], tuple.key);
                }
                if (height == 1) {
                    tuples_out.push_back(tuple);
                    if (locations_out) {
                        locations_out->emplace_back(offsets[ii], jj);
                    }
                    continue;
                }
                CHK_EQ((uint64_t)0, tuple.seqNum);
                CHK_TRUE(tuple.meta.empty());
                child_offsets.push_back(read_be(
                    reinterpret_cast<const uint8_t*>(tuple.value.data()),
                    tuple.value.size()));
                child_sep_keys.push_back(tuple.key);
            }

            // Packed.
            if (ii + 1 == offsets.size()) continue;
            if (num_keys == PackedBtreeNode::MAX_NUM_KEYS) continue;
            CHK_GTEQ(num_keys, min_keys);
            PackedBtreeNode next;
            CHK_Z(decode_node(file, offsets[ii + 1], next));
            Tuple first;
            CHK_Z(read_tuple(next, 0, first));
            SizedBuf meta(first.meta), value(first.value);
            CHK_Z(node.insert(SizedBuf(first.key), first.seqNum,
                              meta, value));
            CHK_GT(node.getEstimatedSize(), max_node_size);
        }

        offsets = child_offsets;
        sep_keys = child_sep_keys;
    }
    return 0;
}

// Verify the file built from `records`: the trees in the file, and the
// lookups of `PackedBtreeStore`, for every `lookup_step`-th record.
static int verify_file(MemFileOps& fops,
                       const PackedBtreeBuilderOptions& opt,
                       const Records& records,
                       size_t lookup_step = 1)
{
    const std::vector<uint8_t>& file = fops.files[FILE_NAME];
    uint64_t max_seq_num = 0;
    for (const Record& rec: records) {
        max_seq_num = std::max(max_seq_num, rec.seqNum);
    }

    std::vector<uint64_t> roots;
    CHK_Z(read_marker(file, max_seq_num, opt.useSeqTree, roots));

    // Key tree.
    std::vector<Tuple> tuples;
    std::vector<std::pair<uint64_t, size_t>> locations;
    CHK_Z(walk_tree(file, roots[PackedBtreeStore::KEY_TREE],
                    opt.treeOptions.maxTerminalNodeSize,
                    tuples, &locations));
    CHK_EQ(records.size(), tuples.size());
    for (size_t ii = 0; ii < records.size(); ++ii) {
        CHK_EQ(records[ii].key, tuples[ii].key);
        CHK_EQ(records[ii].seqNum, tuples[ii].seqNum);
        CHK_EQ(records[ii].meta, tuples[ii].meta);
        CHK_EQ(records[ii].value, tuples[ii].value);
    }

    // Sequence number tree: UVar sequence number -> UVar node offset and
    // UVar index, in the order of sequence numbers.
    if (opt.useSeqTree) {
        std::map<uint64_t, std::pair<uint64_t, size_t>> expected;
        for (size_t ii = 0; ii < records.size(); ++ii) {
            expected[records[ii].seqNum] = locations[ii];
        }

        std::vector<Tuple> seq_tuples;
        CHK_Z(walk_tree(file, roots[PackedBtreeStore::SEQ_TREE],
                        opt.treeOptions.maxTerminalNodeSize, seq_tuples));
        CHK_EQ(expected.size(), seq_tuples.size());
        auto entry = expected.begin();
        for (const Tuple& tuple: seq_tuples) {
            const uint8_t* key =
                reinterpret_cast<const uint8_t*>(tuple.key.data());
            CHK_EQ((size_t)1 + key[0], tuple.key.size());
            CHK_EQ(entry->first, read_be(key + 1, key[0]));
            CHK_EQ((uint64_t)0, tuple.seqNum);

            const uint8_t* value =
                reinterpret_cast<const uint8_t*>(tuple.value.data());
            size_t offset_len = value[0];
            const uint8_t* idx_buf = value + 1 + offset_len;
            CHK_EQ(tuple.value.size(), 1 + offset_len + 1 + idx_buf[0]);
            CHK_EQ(entry->second.first, read_be(value + 1, offset_len));
            CHK_EQ(entry->second.second,
                   (size_t)read_be(idx_buf + 1, idx_buf[0]));
            ++entry;
        }
    }

    // By the store.
    PackedBtreeStore store(make_store_options(opt));
    CHK_Z(store.open(FILE_NAME));
    CHK_EQ(opt.useSeqTree, store.hasSeqTree());
    CHK_EQ(max_seq_num, store.getLastSeqNum());
    CHK_EQ(file.size() - MARKER_SIZE, store.getLastMarkerOffset());
    for (size_t ii = 0; ii < records.size(); ii += lookup_step) {
        const Record& rec = records[ii];
        uint64_t seq_num = 0;
        SizedBuf meta, value;
        CHK_Z(store.get(SizedBuf(rec.key), &seq_num, &meta, &value));
        SizedBuf::Holder h_meta(meta);
        SizedBuf::Holder h_value(value);
        CHK_EQ(rec.seqNum, seq_num);
        CHK_EQ(rec.meta, meta.toString());
        CHK_EQ(rec.value, value.toString());
    }
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.get(SizedBuf("not_exist"), nullptr, nullptr, nullptr)
               .getValue());

    PackedBtreeStore::Iterator itr;
    CHK_Z(itr.init(&store, SizedBuf(), SizedBuf()));
    for (size_t ii = 0; ii < records.size(); ++ii) {
        if (ii) CHK_Z(itr.next());
        SizedBuf key;
        SizedBuf::Holder h_key(key);
        CHK_Z(itr.get(&key, nullptr, nullptr, nullptr));
        CHK_EQ(records[ii].key, key.toString());
    }
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
    CHK_Z(itr.close());

    if (opt.useSeqTree) {
        std::map<uint64_t, const Record*> by_seq;
        for (const Record& rec: records) by_seq[rec.seqNum] = &rec;
        size_t idx = 0;
        for (auto& entry: by_seq) {
            if (idx++ % lookup_step) continue;
            SizedBuf key, value;
            SizedBuf::Holder h_key(key);
            SizedBuf::Holder h_value(value);
            CHK_Z(store.getSN(entry.first, &key, nullptr, &value));
            CHK_EQ(entry.second->key, key.toString());
            CHK_EQ(entry.second->value, value.toString());
        }

        CHK_Z(itr.initSN(&store, 0, UINT64_MAX));
        for (auto entry = by_seq.begin(); entry != by_seq.end(); ++entry) {
            if (entry != by_seq.begin()) CHK_Z(itr.next());
            SizedBuf key;
            SizedBuf::Holder h_key(key);
            uint64_t seq_num = 0;
            CHK_Z(itr.get(&key, &seq_num, nullptr, nullptr));
            CHK_EQ(entry->second->key, key.toString());
            CHK_EQ(entry->first, seq_num);
        }
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
        CHK_Z(itr.close());
    }
    CHK_Z(store.close());
    return 0;
}

int api_test() {
    MemFileOps fops;
    PackedBtreeBuilder builder;

    // Not initialized.
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           builder.set(SizedBuf("k"), 1, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, builder.commit().getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, builder.close().getValue());

    PackedBtreeBuilderOptions opt;
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           builder.init(FILE_NAME, opt).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, builder.commit().getValue());

    opt = make_options(fops);
    CHK_Z(builder.init(FILE_NAME, opt));
    CHK_EQ(PackedBtreeStatus::ALREADY_OPENED,
           builder.init(FILE_NAME, opt).getValue());

    Records records = {{"k1", 2, "m", "v"}, {"k2", 1, "", ""}};
    for (const Record& rec: records) CHK_Z(set_record(builder, rec));

    fops.resetCounters();
    CHK_Z(builder.commit());
    // A single terminal node of each tree, and the marker.
    CHK_EQ((size_t)3, fops.numWrites);
    CHK_EQ((size_t)2, fops.numSyncs);
    CHK_Z(verify_file(fops, opt, records));

    // Committed.
    CHK_EQ(PackedBtreeStatus::ALREADY_COMMITTED,
           builder.set(SizedBuf("k3"), 3, SizedBuf(), SizedBuf()).getValue());
    fops.resetCounters();
    CHK_Z(builder.commit());
    CHK_EQ((size_t)0, fops.numWrites);
    CHK_EQ((size_t)0, fops.numSyncs);

    CHK_Z(builder.close());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, builder.close().getValue());
    CHK_Z(verify_file(fops, opt, records));

    // Reused for another file.
    CHK_Z(builder.init(FILE_NAME, opt));
    records = {{"k3", 1, "", "v3"}};
    CHK_Z(set_record(builder, records[0]));
    CHK_Z(builder.commit());
    CHK_Z(builder.close());
    CHK_Z(verify_file(fops, opt, records));
    return 0;
}

int empty_test(bool use_seq_tree) {
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 4096, use_seq_tree);

    PackedBtreeBuilder builder;
    CHK_Z(builder.init(FILE_NAME, opt));
    CHK_Z(builder.commit());
    CHK_Z(builder.close());

    // An empty root node of each tree, and the marker.
    CHK_EQ(MARKER_SIZE * 2, fops.files[FILE_NAME].size());
    CHK_Z(verify_file(fops, opt, Records()));

    // Works as a store.
    PackedBtreeStore store(make_store_options(opt));
    CHK_Z(store.open(FILE_NAME));
    CHK_Z(store.set(SizedBuf("k"), SizedBuf("m"), SizedBuf("v")));
    CHK_Z(store.commit());
    CHK_Z(store.close());
    CHK_Z(store.open(FILE_NAME));
    SizedBuf value;
    SizedBuf::Holder h_value(value);
    CHK_Z(store.get(SizedBuf("k"), nullptr, nullptr, &value));
    CHK_EQ(std::string("v"), value.toString());
    CHK_Z(store.close());
    return 0;
}

int build_test(bool use_seq_tree) {
    std::mt19937 rng(1234);
    struct Config {
        size_t numRecords;
        size_t maxNodeSize;
        size_t maxValueSize;
    };
    std::vector<Config> configs = {
        {1, 256, 16},
        {10, 256, 16},
        {1000, 256, 16},
        {1000, 256, 0},
        {1000, 4096, 100},
        {20000, 4096, 30},
        {20000, 512, 30},
    };

    for (const Config& config: configs) {
        MemFileOps fops;
        PackedBtreeBuilderOptions opt =
            make_options(fops, config.maxNodeSize, use_seq_tree);
        Records records =
            make_records(config.numRecords, config.maxValueSize, rng);
        if (!use_seq_tree) {
            // Anything, including duplicates and 0.
            for (Record& rec: records) rec.seqNum = rng() % 100;
        }
        CHK_Z(build(opt, records));
        CHK_Z(verify_file(fops, opt, records));
    }
    return 0;
}

// Modify the built file by the store.
int store_after_build_test(bool use_seq_tree) {
    std::mt19937 rng(5678);
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 256, use_seq_tree);
    Records records = make_records(2000, 16, rng);
    CHK_Z(build(opt, records));

    // Key -> sequence number and value.
    std::map<std::string, std::pair<uint64_t, std::string>> model;
    for (const Record& rec: records) {
        model[rec.key] = std::make_pair(rec.seqNum, rec.value);
    }

    PackedBtreeStore store(make_store_options(opt));
    CHK_Z(store.open(FILE_NAME));
    for (size_t ii = 0; ii < 1000; ++ii) {
        std::string key = make_key(rng() % 4000);
        if (rng() % 3 == 0) {
            PackedBtreeStatus s = store.del(SizedBuf(key));
            if (model.erase(key)) {
                CHK_Z(s);
            } else {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            }
            continue;
        }
        std::string value = "new" + std::to_string(ii);
        uint64_t seq_num = 0;
        CHK_Z(store.set(SizedBuf(key), SizedBuf(), SizedBuf(value),
                        &seq_num));
        model[key] = std::make_pair(seq_num, value);
    }
    CHK_Z(store.commit());
    CHK_Z(store.close());

    CHK_Z(store.open(FILE_NAME));
    for (const Record& rec: records) {
        uint64_t seq_num = 0;
        SizedBuf value;
        SizedBuf::Holder h_value(value);
        PackedBtreeStatus s =
            store.get(SizedBuf(rec.key), &seq_num, nullptr, &value);
        auto entry = model.find(rec.key);
        if (entry == model.end()) {
            CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            continue;
        }
        CHK_Z(s);
        CHK_EQ(entry->second.first, seq_num);
        CHK_EQ(entry->second.second, value.toString());
    }

    // Overwritten or removed records are not found by their old sequence
    // numbers.
    if (use_seq_tree) {
        size_t num_found = 0;
        for (const Record& rec: records) {
            SizedBuf key;
            SizedBuf::Holder h_key(key);
            PackedBtreeStatus s =
                store.getSN(rec.seqNum, &key, nullptr, nullptr);
            auto entry = model.find(rec.key);
            if (entry == model.end() || entry->second.first != rec.seqNum) {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
                continue;
            }
            CHK_Z(s);
            CHK_EQ(rec.key, key.toString());
            num_found++;
        }
        CHK_GT(num_found, (size_t)0);
        CHK_GT(records.size(), num_found);
        for (auto& entry: model) {
            SizedBuf key;
            SizedBuf::Holder h_key(key);
            CHK_Z(store.getSN(entry.second.first, &key, nullptr, nullptr));
            CHK_EQ(entry.first, key.toString());
        }
    }
    CHK_Z(store.close());
    return 0;
}

int key_order_test() {
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 256);
    PackedBtreeBuilder builder;
    CHK_Z(builder.init(FILE_NAME, opt));

    // Empty key is the smallest key.
    Records records = {{"", 1000, "", "empty"}};
    CHK_Z(set_record(builder, records.back()));

    for (size_t ii = 0; ii < 100; ++ii) {
        Record rec{make_key(ii), ii + 1, "", "v"};
        CHK_Z(set_record(builder, rec));
        records.push_back(rec);

        // The same key, and a smaller key.
        CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
               builder.set(SizedBuf(rec.key), 1000 + ii,
                           SizedBuf(), SizedBuf()).getValue());
        CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
               builder.set(SizedBuf(""), 2000 + ii,
                           SizedBuf(), SizedBuf()).getValue());
    }

    // Too long key or meta, not added.
    std::string long_str(PackedBtreeNode::MAX_KEY_SIZE + 1, 'z');
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           builder.set(SizedBuf(long_str), 3000,
                       SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           builder.set(SizedBuf("z"), 3001,
                       SizedBuf(long_str), SizedBuf()).getValue());

    Record last{"z", 3002, "", ""};
    CHK_Z(set_record(builder, last));
    records.push_back(last);

    CHK_Z(builder.commit());
    CHK_Z(builder.close());
    CHK_Z(verify_file(fops, opt, records));
    return 0;
}

int seq_num_test() {
    // With the sequence number tree.
    {
        MemFileOps fops;
        PackedBtreeBuilderOptions opt = make_options(fops, 256);
        PackedBtreeBuilder builder;
        CHK_Z(builder.init(FILE_NAME, opt));

        Records records = {{"a", UINT64_MAX, "", ""},
                           {"b", 5, "", ""},
                           {"d", 1, "", ""}};
        CHK_Z(set_record(builder, records[0]));
        CHK_Z(set_record(builder, records[1]));
        CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
               builder.set(SizedBuf("c"), 0,
                           SizedBuf(), SizedBuf()).getValue());
        CHK_Z(set_record(builder, records[2]));
        CHK_Z(builder.commit());
        CHK_Z(builder.close());
        CHK_Z(verify_file(fops, opt, records));
    }

    // Duplicates are found at commit.
    {
        MemFileOps fops;
        PackedBtreeBuilderOptions opt = make_options(fops, 256);
        PackedBtreeBuilder builder;
        CHK_Z(builder.init(FILE_NAME, opt));
        for (size_t ii = 0; ii < 1000; ++ii) {
            uint64_t seq_num = (ii == 999) ? 500 : ii + 1;
            CHK_Z(builder.set(SizedBuf(make_key(ii)), seq_num,
                              SizedBuf(), SizedBuf("v")));
        }
        CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
               builder.commit().getValue());
        CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
               builder.commit().getValue());
        CHK_EQ(PackedBtreeStatus::ALREADY_COMMITTED,
               builder.set(SizedBuf("z"), 2000,
                           SizedBuf(), SizedBuf()).getValue());
        CHK_Z(builder.close());

        PackedBtreeStore store(make_store_options(opt));
        CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
               store.open(FILE_NAME).getValue());
    }

    // Without the sequence number tree, anything.
    {
        MemFileOps fops;
        PackedBtreeBuilderOptions opt = make_options(fops, 256, false);
        Records records = {{"a", 0, "", ""},
                           {"b", 7, "", ""},
                           {"c", 7, "", ""},
                           {"d", 3, "", ""}};
        CHK_Z(build(opt, records));
        CHK_Z(verify_file(fops, opt, records));
    }
    return 0;
}

int big_record_test(bool use_seq_tree) {
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 256, use_seq_tree);

    // Records and keys bigger than the max node size, so that a terminal
    // node has a single record, and a non-terminal node has two children.
    Records records;
    for (size_t ii = 0; ii < 200; ++ii) {
        std::string key = make_key(ii);
        if (ii % 2) key += std::string(300, 'k');
        size_t value_size = (ii % 3) ? 10 : 1000;
        records.push_back(Record{key, ii + 1, "",
                                 std::string(value_size, 'v')});
    }
    CHK_Z(build(opt, records));
    CHK_Z(verify_file(fops, opt, records));
    return 0;
}

int max_num_keys_test() {
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 16 * 1024 * 1024);
    size_t num_records = PackedBtreeNode::MAX_NUM_KEYS + 10;
    Records records;
    for (size_t ii = 0; ii < num_records; ++ii) {
        records.push_back(Record{make_key(ii), ii + 1, "", ""});
    }
    CHK_Z(build(opt, records));
    // Each lookup reads the entire big node.
    CHK_Z(verify_file(fops, opt, records, 1000));

    // Two terminal nodes, the first of which is full.
    const std::vector<uint8_t>& file = fops.files[FILE_NAME];
    std::vector<uint64_t> roots;
    CHK_Z(read_marker(file, num_records, true, roots));
    PackedBtreeNode root;
    CHK_Z(decode_node(file, roots[PackedBtreeStore::KEY_TREE], root));
    CHK_EQ(2, (int)root.getHeight());
    CHK_EQ((size_t)2, root.getNumBinaryKeys());

    PackedBtreeNode first;
    CHK_Z(decode_node(file, 0, first));
    CHK_EQ(PackedBtreeNode::MAX_NUM_KEYS, first.getNumBinaryKeys());
    return 0;
}

int truncate_test() {
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 256);

    // A bigger file of the store.
    PackedBtreeStore store(make_store_options(opt));
    CHK_Z(store.open(FILE_NAME));
    for (size_t ii = 0; ii < 1000; ++ii) {
        CHK_Z(store.set(SizedBuf(make_key(ii)), SizedBuf(), SizedBuf("v")));
    }
    CHK_Z(store.commit());
    CHK_Z(store.close());
    size_t old_size = fops.files[FILE_NAME].size();

    Records records = {{"a", 1, "", "x"}};
    CHK_Z(build(opt, records));
    CHK_GT(old_size, fops.files[FILE_NAME].size());
    CHK_Z(verify_file(fops, opt, records));
    return 0;
}

int close_without_commit_test() {
    MemFileOps fops;
    PackedBtreeBuilderOptions opt = make_options(fops, 256);
    PackedBtreeStore store(make_store_options(opt));
    PackedBtreeBuilder builder;

    // Nothing has been appended.
    CHK_Z(builder.init(FILE_NAME, opt));
    CHK_Z(builder.set(SizedBuf("k"), 1, SizedBuf(), SizedBuf()));
    CHK_Z(builder.close());
    CHK_EQ((size_t)0, fops.files[FILE_NAME].size());
    CHK_Z(store.open(FILE_NAME));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.get(SizedBuf("k"), nullptr, nullptr, nullptr).getValue());
    CHK_Z(store.close());

    // Some terminal nodes have been appended, without a marker.
    CHK_Z(builder.init(FILE_NAME, opt));
    for (size_t ii = 0; ii < 100; ++ii) {
        CHK_Z(builder.set(SizedBuf(make_key(ii)), ii + 1,
                          SizedBuf(), SizedBuf("v")));
    }
    CHK_GT(fops.files[FILE_NAME].size(), (size_t)0);
    CHK_Z(builder.close());
    CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
           store.open(FILE_NAME).getValue());
    return 0;
}

// Fail at each write, and then
//   1) retry the failed call, which should result in the same file as
//      the one without failure, or
//   2) close without retry, as if it crashed, which leaves no marker.
int write_failure_test(bool use_seq_tree) {
    std::mt19937 rng(91011);
    Records records = make_records(500, 30, rng);

    std::vector<uint8_t> expected;
    size_t num_writes = 0;
    {
        MemFileOps fops;
        CHK_Z(build(make_options(fops, 256, use_seq_tree), records));
        expected = fops.files[FILE_NAME];
        num_writes = fops.numWrites;
    }
    CHK_GT(num_writes, (size_t)10);

    for (bool retry: {true, false}) {
        for (size_t ii = 0; ii < num_writes; ++ii) {
            MemFileOps fops;
            PackedBtreeBuilderOptions opt =
                make_options(fops, 256, use_seq_tree);
            PackedBtreeBuilder builder;
            CHK_Z(builder.init(FILE_NAME, opt));
            fops.writesBeforeFailure = ii;

            size_t num_failures = 0;
            bool crashed = false;
            for (const Record& rec: records) {
                PackedBtreeStatus s = set_record(builder, rec);
                if (s) continue;
                CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
                num_failures++;
                fops.writesBeforeFailure = SIZE_MAX;
                if (!retry) {
                    crashed = true;
                    break;
                }
                CHK_Z(set_record(builder, rec));
            }

            if (!crashed) {
                PackedBtreeStatus s = builder.commit();
                if (!s) {
                    CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
                    num_failures++;
                    fops.writesBeforeFailure = SIZE_MAX;
                    if (retry) {
                        CHK_Z(builder.commit());
                    } else {
                        crashed = true;
                    }
                }
            }
            CHK_EQ((size_t)1, num_failures);
            CHK_Z(builder.close());

            if (crashed) {
                PackedBtreeStore store(make_store_options(opt));
                CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
                       store.open(FILE_NAME).getValue());
                continue;
            }
            CHK_TRUE(expected == fops.files[FILE_NAME]);
            CHK_Z(verify_file(fops, opt, records));
        }
    }
    return 0;
}

int sync_failure_test() {
    std::mt19937 rng(1213);
    Records records = make_records(300, 30, rng);

    std::vector<uint8_t> expected;
    {
        MemFileOps fops;
        CHK_Z(build(make_options(fops, 256), records));
        expected = fops.files[FILE_NAME];
    }

    // Before and after the marker.
    for (size_t ii = 0; ii < 2; ++ii) {
        MemFileOps fops;
        PackedBtreeBuilderOptions opt = make_options(fops, 256);
        PackedBtreeBuilder builder;
        CHK_Z(builder.init(FILE_NAME, opt));
        for (const Record& rec: records) CHK_Z(set_record(builder, rec));

        fops.syncsBeforeFailure = ii;
        CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR,
               builder.commit().getValue());
        fops.syncsBeforeFailure = SIZE_MAX;

        // Continues from the failed sync: the marker is written again only
        // if the sync before it has failed.
        fops.resetCounters();
        CHK_Z(builder.commit());
        CHK_EQ((size_t)(ii ? 0 : 1), fops.numWrites);
        CHK_EQ((size_t)(ii ? 1 : 2), fops.numSyncs);
        CHK_Z(builder.close());

        CHK_TRUE(expected == fops.files[FILE_NAME]);
        CHK_Z(verify_file(fops, opt, records));
    }
    return 0;
}

int posix_file_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    FileOpsPosix fops;
    PackedBtreeBuilderOptions opt;
    opt.fileOps = &fops;

    PackedBtreeBuilder builder;
    CHK_Z(builder.init(filename, opt));
    for (size_t ii = 0; ii < 10000; ++ii) {
        CHK_Z(builder.set(SizedBuf(make_key(ii)), 10000 - ii,
                          SizedBuf("m"), SizedBuf("v" + std::to_string(ii))));
    }
    CHK_Z(builder.commit());
    CHK_Z(builder.close());

    PackedBtreeStoreOptions store_opt;
    store_opt.fileOps = &fops;
    PackedBtreeStore store(store_opt);
    CHK_Z(store.open(filename));
    CHK_TRUE(store.hasSeqTree());
    CHK_EQ((uint64_t)10000, store.getLastSeqNum());
    for (size_t ii = 0; ii < 10000; ++ii) {
        uint64_t seq_num = 0;
        SizedBuf value;
        SizedBuf::Holder h_value(value);
        CHK_Z(store.get(SizedBuf(make_key(ii)), &seq_num, nullptr, &value));
        CHK_EQ(10000 - ii, seq_num);
        CHK_EQ("v" + std::to_string(ii), value.toString());

        SizedBuf key;
        SizedBuf::Holder h_key(key);
        CHK_Z(store.getSN(10000 - ii, &key, nullptr, nullptr));
        CHK_EQ(make_key(ii), key.toString());
    }
    CHK_Z(store.close());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

} // namespace packed_btree_builder_test
using namespace packed_btree_builder_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.doTest("api test", api_test);
    ts.doTest("empty test", empty_test,
              TestRange<bool>({true, false}));
    ts.doTest("build test", build_test,
              TestRange<bool>({true, false}));
    ts.doTest("store after build test", store_after_build_test,
              TestRange<bool>({true, false}));
    ts.doTest("key order test", key_order_test);
    ts.doTest("seq num test", seq_num_test);
    ts.doTest("big record test", big_record_test,
              TestRange<bool>({true, false}));
    ts.doTest("max num keys test", max_num_keys_test);
    ts.doTest("truncate test", truncate_test);
    ts.doTest("close without commit test", close_without_commit_test);
    ts.doTest("write failure test", write_failure_test,
              TestRange<bool>({true, false}));
    ts.doTest("sync failure test", sync_failure_test);
    ts.doTest("posix file test", posix_file_test);

    return 0;
}

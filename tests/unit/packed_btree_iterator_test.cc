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

#include "packed_btree.h"
#include "packed_btree_node.h"

#include <algorithm>
#include <map>
#include <random>
#include <string>
#include <vector>

#include <stdio.h>

using namespace jungle;

namespace packed_btree_iterator_test {

using Itr = PackedBtree::Iterator;

// File in memory, with fault injection.
class MemFileOps : public PackedBtreeFileOps {
public:
    MemFileOps()
        : numReads(0)
        , readsBeforeFailure(SIZE_MAX)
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
        offset_out = file.size();
        file.insert(file.end(), encoded.data, encoded.data + encoded.size);
        return PackedBtreeStatus::OK;
    }

    std::vector<uint8_t> file;
    size_t numReads;
    // Fail after this number of successful calls. `SIZE_MAX`: never.
    size_t readsBeforeFailure;
};

struct MetaValue {
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

using Model = std::map<std::string, MetaValue>;

// Key range of an iterator. Empty `end` means no upper bound.
struct Range {
    std::string start;
    std::string end;
};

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

static uint64_t append_leaf(MemFileOps& fops,
                            Model& model,
                            const std::vector<std::string>& keys)
{
    PackedBtreeNode leaf;
    for (const std::string& key: keys) {
        MetaValue mv{model.size() + 1, "m" + key, "v" + key};
        leaf.insert(SizedBuf(key), mv.seqNum,
                    SizedBuf(mv.meta), SizedBuf(mv.value));
        model[key] = mv;
    }
    return append_node(fops, leaf);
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

static std::vector<std::string> keys_in_range(const Model& model,
                                              const Range& range)
{
    std::vector<std::string> keys;
    for (auto& entry: model) {
        const std::string& key = entry.first;
        if (key < range.start) continue;
        if (!range.end.empty() && key > range.end) continue;
        keys.push_back(key);
    }
    return keys;
}

// Expected key at the cursor after `seek()`, among the sorted `keys` in the
// range. False if there is no key in the range.
static bool expected_seek(const std::vector<std::string>& keys,
                          const std::string& key,
                          Itr::SeekOption opt,
                          std::string& key_out)
{
    if (keys.empty()) return false;
    if (opt == Itr::GREATER) {
        auto it = std::lower_bound(keys.begin(), keys.end(), key);
        key_out = (it == keys.end()) ? keys.back() : *it;
    } else {
        auto it = std::upper_bound(keys.begin(), keys.end(), key);
        key_out = (it == keys.begin()) ? keys.front() : *(it - 1);
    }
    return true;
}

static std::string cur_key(Itr& itr) {
    SizedBuf key_out;
    SizedBuf::Holder h_key(key_out);
    PackedBtreeStatus s = itr.get(&key_out, nullptr, nullptr, nullptr);
    return s ? key_out.toString() : "<" + s.toString() + ">";
}

// The key at the cursor should be `key`, with its record in `model`.
static int check_cursor(Itr& itr, const Model& model, const std::string& key) {
    auto entry = model.find(key);
    CHK_TRUE(entry != model.end());

    SizedBuf key_out, meta_out, value_out;
    SizedBuf::Holder h_key(key_out);
    SizedBuf::Holder h_meta(meta_out);
    SizedBuf::Holder h_value(value_out);
    uint64_t seq_num_out = 0;
    CHK_Z(itr.get(&key_out, &seq_num_out, &meta_out, &value_out));
    CHK_EQ(key, key_out.toString());
    CHK_EQ(entry->second.seqNum, seq_num_out);
    CHK_EQ(entry->second.meta, meta_out.toString());
    CHK_EQ(entry->second.value, value_out.toString());

    SizedBuf key_meta_out, meta_meta_out;
    SizedBuf::Holder h_key_meta(key_meta_out);
    SizedBuf::Holder h_meta_meta(meta_meta_out);
    size_t value_size_out = 0;
    seq_num_out = 0;
    CHK_Z(itr.getMeta(&key_meta_out, &seq_num_out,
                      &meta_meta_out, &value_size_out));
    CHK_EQ(key, key_meta_out.toString());
    CHK_EQ(entry->second.seqNum, seq_num_out);
    CHK_EQ(entry->second.meta, meta_meta_out.toString());
    CHK_EQ(entry->second.value.size(), value_size_out);

    // All outputs are optional.
    CHK_Z(itr.get(nullptr, nullptr, nullptr, nullptr));
    CHK_Z(itr.getMeta(nullptr, nullptr, nullptr, nullptr));
    return 0;
}

static int check_no_key(Itr& itr) {
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           itr.getMeta(nullptr, nullptr, nullptr, nullptr).getValue());
    return 0;
}

// Scan forward from the beginning, and backward from the end.
static int check_scan(Itr& itr, const Model& model, const Range& range) {
    std::vector<std::string> keys = keys_in_range(model, range);
    if (keys.empty()) {
        CHK_Z(itr.gotoBegin());
        CHK_Z(check_no_key(itr));
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
        CHK_Z(itr.gotoEnd());
        CHK_Z(check_no_key(itr));
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE,
               itr.seek(SizedBuf("k")).getValue());
        CHK_Z(itr.seek(SizedBuf()));
        CHK_Z(check_no_key(itr));
        return 0;
    }

    CHK_Z(itr.gotoBegin());
    for (size_t ii = 0; ii < keys.size(); ++ii) {
        if (ii) CHK_Z(itr.next());
        CHK_Z(check_cursor(itr, model, keys[ii]));
    }
    // Stays at the last key.
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
    CHK_Z(check_cursor(itr, model, keys.back()));

    CHK_Z(itr.gotoEnd());
    for (size_t ii = keys.size(); ii-- > 0; ) {
        if (ii + 1 < keys.size()) CHK_Z(itr.prev());
        CHK_Z(check_cursor(itr, model, keys[ii]));
    }
    // Stays at the first key.
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
    CHK_Z(check_cursor(itr, model, keys.front()));
    return 0;
}

// Seek to the given key with both options, and move from there.
static int check_seek(Itr& itr,
                      const Model& model,
                      const Range& range,
                      const std::string& key)
{
    std::vector<std::string> keys = keys_in_range(model, range);
    for (Itr::SeekOption opt: {Itr::GREATER, Itr::SMALLER}) {
        std::string expected;
        if (!expected_seek(keys, key, opt, expected)) {
            PackedBtreeStatus s = itr.seek(SizedBuf(key), opt);
            if (key.empty()) {
                // Same as `gotoBegin()`.
                CHK_Z(s);
            } else {
                CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, s.getValue());
            }
            CHK_Z(check_no_key(itr));
            continue;
        }

        CHK_Z(itr.seek(SizedBuf(key), opt));
        CHK_Z(check_cursor(itr, model, expected));

        size_t pos = std::lower_bound(keys.begin(), keys.end(), expected) -
                     keys.begin();
        if (pos + 1 < keys.size()) {
            CHK_Z(itr.next());
            CHK_Z(check_cursor(itr, model, keys[pos + 1]));
            CHK_Z(itr.prev());
        } else {
            CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
        }
        CHK_Z(check_cursor(itr, model, expected));

        if (pos > 0) {
            CHK_Z(itr.prev());
            CHK_Z(check_cursor(itr, model, keys[pos - 1]));
            CHK_Z(itr.next());
        } else {
            CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
        }
        CHK_Z(check_cursor(itr, model, expected));
    }
    return 0;
}

// Random moves against `model`.
static int check_random_walk(Itr& itr,
                             const Model& model,
                             const Range& range,
                             const std::vector<std::string>& seek_keys,
                             std::mt19937& rng,
                             size_t num_moves)
{
    std::vector<std::string> keys = keys_in_range(model, range);
    CHK_Z(itr.gotoBegin());
    if (keys.empty()) return check_no_key(itr);

    size_t pos = 0;
    for (size_t ii = 0; ii < num_moves; ++ii) {
        switch (rng() % 6) {
        case 0:
        case 1: {
            PackedBtreeStatus s = itr.next();
            if (pos + 1 < keys.size()) {
                CHK_Z(s);
                pos++;
            } else {
                CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, s.getValue());
            }
            break;
        }
        case 2:
        case 3: {
            PackedBtreeStatus s = itr.prev();
            if (pos > 0) {
                CHK_Z(s);
                pos--;
            } else {
                CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, s.getValue());
            }
            break;
        }
        case 4: {
            const std::string& key = seek_keys[rng() % seek_keys.size()];
            Itr::SeekOption opt = (rng() % 2) ? Itr::GREATER : Itr::SMALLER;
            std::string expected;
            expected_seek(keys, key, opt, expected);
            CHK_Z(itr.seek(SizedBuf(key), opt));
            pos = std::lower_bound(keys.begin(), keys.end(), expected) -
                  keys.begin();
            break;
        }
        default:
            if (rng() % 2) {
                CHK_Z(itr.gotoBegin());
                pos = 0;
            } else {
                CHK_Z(itr.gotoEnd());
                pos = keys.size() - 1;
            }
            break;
        }
        CHK_Z(check_cursor(itr, model, keys[pos]));
    }
    return 0;
}

int uninitialized_test() {
    Itr itr;
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
           itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
           itr.getMeta(nullptr, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.next().getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.prev().getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
           itr.seek(SizedBuf("a")).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
           itr.seek(SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.gotoBegin().getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.gotoEnd().getValue());
    CHK_Z(itr.close());

    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           itr.init(nullptr, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.next().getValue());

    // Not implemented yet.
    MemFileOps fops;
    PackedBtree tree(make_options(fops));
    CHK_EQ(PackedBtreeStatus::NOT_IMPLEMENTED,
           itr.initSN(&tree, 0, UINT64_MAX).getValue());
    CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_EQ(PackedBtreeStatus::NOT_IMPLEMENTED, itr.seekSN(1).getValue());

    // Not initialized after close.
    CHK_Z(itr.close());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.gotoBegin().getValue());
    return 0;
}

int empty_tree_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops));
    Range full;

    // Never committed, with uncommitted keys.
    CHK_Z(tree.insert(SizedBuf("k"), 1, SizedBuf(), SizedBuf()));
    Itr itr;
    CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_Z(check_no_key(itr));
    CHK_Z(check_scan(itr, Model(), full));

    // Committed without any key.
    CHK_Z(tree.remove(SizedBuf("k")));
    CHK_Z(tree.commit());
    CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_Z(check_scan(itr, Model(), full));

    // Uncommitted keys are not seen.
    CHK_Z(tree.insert(SizedBuf("k"), 1, SizedBuf(), SizedBuf()));
    CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_Z(check_scan(itr, Model(), full));
    return 0;
}

int single_node_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops));
    Model model;
    for (const char* key: {"b", "d", "f", "h"}) {
        MetaValue mv{model.size() + 1, std::string("m") + key,
                     std::string("v") + key};
        CHK_Z(tree.insert(SizedBuf(key), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[key] = mv;
    }
    CHK_Z(tree.commit());

    // The same results as `TableFile::Iterator` on the same keys.
    Itr itr;
    CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_EQ(std::string("b"), cur_key(itr));
    CHK_Z(itr.seek(SizedBuf("c")));
    CHK_EQ(std::string("d"), cur_key(itr));
    CHK_Z(itr.seek(SizedBuf("c"), Itr::SMALLER));
    CHK_EQ(std::string("b"), cur_key(itr));
    CHK_Z(itr.seek(SizedBuf("i")));
    CHK_EQ(std::string("h"), cur_key(itr));
    CHK_Z(itr.seek(SizedBuf("a"), Itr::SMALLER));
    CHK_EQ(std::string("b"), cur_key(itr));
    CHK_Z(itr.gotoEnd());
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
    CHK_EQ(std::string("h"), cur_key(itr));
    CHK_Z(itr.prev());
    CHK_EQ(std::string("f"), cur_key(itr));

    CHK_Z(itr.init(&tree, SizedBuf("c"), SizedBuf("g")));
    CHK_EQ(std::string("d"), cur_key(itr));
    CHK_Z(itr.gotoEnd());
    CHK_EQ(std::string("f"), cur_key(itr));
    CHK_Z(itr.seek(SizedBuf()));
    CHK_EQ(std::string("d"), cur_key(itr));
    // Inclusive range.
    CHK_Z(itr.init(&tree, SizedBuf("d"), SizedBuf("d")));
    CHK_EQ(std::string("d"), cur_key(itr));
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
    CHK_EQ(std::string("d"), cur_key(itr));

    // Keys out of the range are clamped to the range, unlike
    // `TableFile::Iterator`, whose ForestDB iterator goes to the other end
    // (`h` and `b`, respectively).
    CHK_Z(itr.init(&tree, SizedBuf("c"), SizedBuf("z")));
    CHK_Z(itr.seek(SizedBuf("a"), Itr::GREATER));
    CHK_EQ(std::string("d"), cur_key(itr));
    CHK_Z(itr.init(&tree, SizedBuf("a"), SizedBuf("e")));
    CHK_Z(itr.seek(SizedBuf("i"), Itr::SMALLER));
    CHK_EQ(std::string("d"), cur_key(itr));

    // All combinations of ranges and seek keys.
    std::vector<std::string> bounds = {"", "a", "b", "c", "d", "e",
                                       "f", "g", "h", "i"};
    for (const std::string& start: bounds) {
        for (const std::string& end: bounds) {
            Range range{start, end};
            CHK_Z(itr.init(&tree, SizedBuf(start), SizedBuf(end)));
            std::vector<std::string> keys = keys_in_range(model, range);
            if (keys.empty()) {
                CHK_Z(check_no_key(itr));
            } else {
                CHK_Z(check_cursor(itr, model, keys.front()));
            }
            CHK_Z(check_scan(itr, model, range));
            for (const std::string& key: bounds) {
                CHK_Z(check_seek(itr, model, range, key));
            }
        }
    }
    return 0;
}

int multi_level_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops, 256, 128));
    Model model;
    std::mt19937 rng(1234);

    const size_t NUM_KEYS = 3000;
    std::vector<std::string> seek_keys = {"", "z"};
    for (size_t ii = 0; ii < NUM_KEYS; ++ii) {
        seek_keys.push_back(make_key(ii));
        seek_keys.push_back(make_key(ii) + "x");
    }
    for (size_t ii = 0; ii < NUM_KEYS; ++ii) {
        std::string key = make_key(rng() % NUM_KEYS);
        MetaValue mv{rng(), std::string(rng() % 8, 'm'),
                     (rng() % 4) ? "" : std::to_string(rng())};
        CHK_Z(tree.upsert(SizedBuf(key), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[key] = mv;
    }
    // The empty key is the smallest key.
    CHK_Z(tree.insert(SizedBuf(), 7, SizedBuf("m"), SizedBuf("v")));
    model[""] = MetaValue{7, "m", "v"};

    // Remove runs of keys, so that some terminal nodes become empty.
    for (size_t ii = 0; ii < 10; ++ii) {
        size_t begin = rng() % NUM_KEYS;
        for (size_t jj = begin; jj < std::min(begin + 100, NUM_KEYS); ++jj) {
            std::string key = make_key(jj);
            if (model.erase(key)) CHK_Z(tree.remove(SizedBuf(key)));
        }
    }
    CHK_Z(tree.commit());
    CHK_GT((int)tree.getHeight(), 2);

    std::vector<Range> ranges = {{"", ""}, {make_key(1500), ""},
                                 {"", make_key(1500)}};
    for (size_t ii = 0; ii < 30; ++ii) {
        std::string start = seek_keys[rng() % seek_keys.size()];
        std::string end = seek_keys[rng() % seek_keys.size()];
        if (start > end && !end.empty()) std::swap(start, end);
        ranges.push_back(Range{start, end});
    }
    // Reverse range, which has no key.
    ranges.push_back(Range{make_key(2000), make_key(1000)});

    for (const Range& range: ranges) {
        Itr itr;
        CHK_Z(itr.init(&tree, SizedBuf(range.start), SizedBuf(range.end)));
        CHK_Z(check_scan(itr, model, range));
        for (size_t ii = 0; ii < 100; ++ii) {
            CHK_Z(check_seek(itr, model, range,
                             seek_keys[rng() % seek_keys.size()]));
        }
        CHK_Z(check_random_walk(itr, model, range, seek_keys, rng, 2000));
    }
    return 0;
}

int empty_terminal_node_test() {
    // root (height 3) -> 3 children (height 2) -> leaves:
    //   [ L0 (empty), L1, L2 (empty), L3 (empty) ]
    //   [ L4 (empty), L5 (empty) ]
    //   [ L6, L7 (empty) ]
    MemFileOps fops;
    Model model;
    auto leaf = [&](const std::vector<std::string>& keys) {
        return append_leaf(fops, model, keys);
    };
    uint64_t p0 = append_non_terminal(fops, 2, {
        {"a", leaf({})},
        {"b", leaf({"b0", "b1", "b2"})},
        {"c", leaf({})},
        {"d", leaf({})} });
    uint64_t p1 = append_non_terminal(fops, 2, {
        {"e", leaf({})},
        {"f", leaf({})} });
    uint64_t p2 = append_non_terminal(fops, 2, {
        {"g", leaf({"g0", "g1"})},
        {"h", leaf({})} });
    uint64_t root = append_non_terminal(fops, 3, {
        {"a", p0}, {"e", p1}, {"g", p2} });

    PackedBtree tree(make_options(fops));
    CHK_Z(tree.open(root));

    std::vector<std::string> bounds = {"", "a", "b", "b1", "b3", "c", "d",
                                       "e", "f", "g", "g0", "g1", "h", "z"};
    for (const std::string& start: bounds) {
        for (const std::string& end: bounds) {
            Range range{start, end};
            Itr itr;
            CHK_Z(itr.init(&tree, SizedBuf(start), SizedBuf(end)));
            CHK_Z(check_scan(itr, model, range));
            for (const std::string& key: bounds) {
                CHK_Z(check_seek(itr, model, range, key));
            }
        }
    }

    {   // Crossing empty terminal nodes, including an entire subtree.
        Itr itr;
        CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
        CHK_Z(itr.seek(SizedBuf("b2")));
        CHK_Z(itr.next());
        CHK_EQ(std::string("g0"), cur_key(itr));
        CHK_Z(itr.prev());
        CHK_EQ(std::string("b2"), cur_key(itr));
        CHK_Z(itr.seek(SizedBuf("c")));
        CHK_EQ(std::string("g0"), cur_key(itr));
        CHK_Z(itr.seek(SizedBuf("f"), Itr::SMALLER));
        CHK_EQ(std::string("b2"), cur_key(itr));
    }

    {   // All terminal nodes are empty.
        Model empty_model;
        uint64_t p = append_non_terminal(fops, 2, {
            {"a", append_leaf(fops, empty_model, {})},
            {"b", append_leaf(fops, empty_model, {})} });
        uint64_t empty_root = append_non_terminal(fops, 3, {
            {"a", p},
            {"c", append_non_terminal(fops, 2, {
                {"c", append_leaf(fops, empty_model, {})} })} });
        CHK_Z(tree.open(empty_root));

        Itr itr;
        CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));
        CHK_Z(check_scan(itr, empty_model, Range()));
    }
    return 0;
}

int snapshot_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops, 256, 128));
    Model model;
    for (size_t ii = 0; ii < 500; ii += 2) {
        MetaValue mv{ii, "m", "v" + std::to_string(ii)};
        CHK_Z(tree.insert(SizedBuf(make_key(ii)), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[make_key(ii)] = mv;
    }
    CHK_Z(tree.commit());
    Model old_model = model;

    Itr old_itr;
    CHK_Z(old_itr.init(&tree, SizedBuf(), SizedBuf()));
    // Placed at the first key at `init()`.
    CHK_Z(old_itr.seek(SizedBuf(make_key(100))));

    // Insert, update, and remove.
    for (size_t ii = 1; ii < 500; ii += 2) {
        MetaValue mv{ii, "", "new"};
        CHK_Z(tree.insert(SizedBuf(make_key(ii)), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[make_key(ii)] = mv;
    }
    for (size_t ii = 0; ii < 500; ii += 4) {
        SizedBuf value("updated");
        CHK_Z(tree.update(SizedBuf(make_key(ii)), 1000 + ii,
                          nullptr, &value));
        model[make_key(ii)].seqNum = 1000 + ii;
        model[make_key(ii)].value = "updated";
    }
    for (size_t ii = 2; ii < 500; ii += 8) {
        CHK_Z(tree.remove(SizedBuf(make_key(ii))));
        model.erase(make_key(ii));
    }

    // The cursor is not affected.
    CHK_Z(check_cursor(old_itr, old_model, make_key(100)));

    // Uncommitted changes are not seen.
    Itr uncommitted_itr;
    CHK_Z(uncommitted_itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_Z(check_scan(uncommitted_itr, old_model, Range()));

    CHK_Z(tree.commit());
    Itr new_itr;
    CHK_Z(new_itr.init(&tree, SizedBuf(), SizedBuf()));
    CHK_Z(check_scan(new_itr, model, Range()));

    // Iterators initialized before the commit still see the old one.
    CHK_Z(check_cursor(old_itr, old_model, make_key(100)));
    CHK_Z(old_itr.next());
    CHK_Z(check_cursor(old_itr, old_model, make_key(102)));
    CHK_Z(check_scan(old_itr, old_model, Range()));
    CHK_Z(check_scan(uncommitted_itr, old_model, Range()));

    // Even after the tree is reopened.
    CHK_Z(tree.open(tree.getHeader().rootOffset));
    CHK_Z(check_scan(old_itr, old_model, Range()));
    CHK_Z(check_scan(new_itr, model, Range()));
    return 0;
}

int read_failure_test() {
    MemFileOps fops;
    PackedBtree tree(make_options(fops, 256, 128));
    Model model;
    for (size_t ii = 0; ii < 1000; ++ii) {
        MetaValue mv{ii, "m", "v"};
        CHK_Z(tree.insert(SizedBuf(make_key(ii)), mv.seqNum,
                          SizedBuf(mv.meta), SizedBuf(mv.value)));
        model[make_key(ii)] = mv;
    }
    CHK_Z(tree.commit());
    CHK_GT((int)tree.getHeight(), 2);

    // At `init()`: fail at each level. The iterator is not initialized.
    Itr itr;
    for (size_t num_reads = 0; num_reads + 1 < tree.getHeight(); ++num_reads) {
        fops.readsBeforeFailure = num_reads;
        CHK_EQ(PackedBtreeStatus::ERROR,
               itr.init(&tree, SizedBuf(), SizedBuf()).getValue());
        fops.readsBeforeFailure = SIZE_MAX;
        CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
               itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
    }
    CHK_Z(itr.init(&tree, SizedBuf(), SizedBuf()));

    // At each move, the cursor stays where it was if it fails.
    std::vector<std::string> keys = keys_in_range(model, Range());
    size_t num_failures = 0;
    for (size_t ii = 1; ii < keys.size(); ++ii) {
        fops.readsBeforeFailure = 0;
        PackedBtreeStatus s = itr.next();
        fops.readsBeforeFailure = SIZE_MAX;
        if (!s) {
            // Crossing terminal nodes.
            CHK_EQ(PackedBtreeStatus::ERROR, s.getValue());
            CHK_Z(check_cursor(itr, model, keys[ii - 1]));
            CHK_Z(itr.next());
            num_failures++;
        }
        CHK_Z(check_cursor(itr, model, keys[ii]));
    }
    CHK_GT(num_failures, (size_t)0);

    num_failures = 0;
    for (size_t ii = keys.size() - 1; ii-- > 0; ) {
        fops.readsBeforeFailure = 0;
        PackedBtreeStatus s = itr.prev();
        fops.readsBeforeFailure = SIZE_MAX;
        if (!s) {
            CHK_EQ(PackedBtreeStatus::ERROR, s.getValue());
            CHK_Z(check_cursor(itr, model, keys[ii + 1]));
            CHK_Z(itr.prev());
            num_failures++;
        }
        CHK_Z(check_cursor(itr, model, keys[ii]));
    }
    CHK_GT(num_failures, (size_t)0);

    // Seek and goto, at each level.
    for (size_t num_reads = 0; num_reads + 1 < tree.getHeight(); ++num_reads) {
        CHK_Z(itr.seek(SizedBuf(make_key(500))));
        auto chk_fail = [&](PackedBtreeStatus s) -> int {
            fops.readsBeforeFailure = SIZE_MAX;
            CHK_EQ(PackedBtreeStatus::ERROR, s.getValue());
            CHK_Z(check_cursor(itr, model, make_key(500)));
            return 0;
        };
        fops.readsBeforeFailure = num_reads;
        CHK_Z(chk_fail(itr.seek(SizedBuf(make_key(10)))));
        fops.readsBeforeFailure = num_reads;
        CHK_Z(chk_fail(itr.seek(SizedBuf(make_key(10)), Itr::SMALLER)));
        fops.readsBeforeFailure = num_reads;
        CHK_Z(chk_fail(itr.gotoBegin()));
        fops.readsBeforeFailure = num_reads;
        CHK_Z(chk_fail(itr.gotoEnd()));
    }
    return 0;
}

int corruption_test() {
    MemFileOps fops;
    Model model;
    uint64_t leaf_offset = append_leaf(fops, model, {"k"});

    auto chk = [&](uint64_t root_offset,
                   PackedBtreeStatus::Value expected) -> int {
        PackedBtree tree(make_options(fops));
        CHK_Z(tree.open(root_offset));
        Itr itr;
        CHK_EQ(expected,
               itr.init(&tree, SizedBuf(), SizedBuf()).getValue());
        if (expected == PackedBtreeStatus::OK) {
            CHK_Z(check_scan(itr, model, Range()));
        } else {
            CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
                   itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
        }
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
    {   // Empty non-terminal node, as the root and as a child.
        PackedBtreeNode node;
        CHK_Z(node.setHeight(2));
        uint64_t empty = append_node(fops, node);
        CHK_Z(chk(empty, PackedBtreeStatus::CORRUPTED_NODE));
        uint64_t root = append_non_terminal(fops, 3, {{"k", empty}});
        CHK_Z(chk(root, PackedBtreeStatus::CORRUPTED_NODE));
    }
    {   // Child offset pointing to the middle of a node.
        uint64_t root = append_non_terminal(fops, 2, {{"k", leaf_offset + 1}});
        CHK_Z(chk(root, PackedBtreeStatus::INVALID_MAGIC));
    }
    return 0;
}

} // namespace packed_btree_iterator_test
using namespace packed_btree_iterator_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.doTest("uninitialized test", uninitialized_test);
    ts.doTest("empty tree test", empty_tree_test);
    ts.doTest("single node test", single_node_test);
    ts.doTest("multi level test", multi_level_test);
    ts.doTest("empty terminal node test", empty_terminal_node_test);
    ts.doTest("snapshot test", snapshot_test);
    ts.doTest("read failure test", read_failure_test);
    ts.doTest("corruption test", corruption_test);

    return 0;
}

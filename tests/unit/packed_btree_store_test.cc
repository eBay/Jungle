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
#include "fileops_posix.h"
#include "internal_helper.h"
#include "packed_btree_node.h"
#include "packed_btree_store.h"

#include <map>
#include <random>
#include <string>
#include <vector>

#include <stdio.h>
#include <string.h>

using namespace jungle;

namespace packed_btree_store_test {

class MemFileHandle : public FileHandle {
public:
    MemFileHandle(FileOps* ops, std::vector<uint8_t>* _file)
        : file(_file)
        , opened(true)
    {
        fOps = ops;
    }

    bool isOpened() override { return opened; }

    std::vector<uint8_t>* file;
    bool opened;
};

// Files in memory, counting calls, with fault injection.
// A failed write writes only a part of the data.
class MemFileOps : public FileOps {
public:
    MemFileOps()
        : numReads(0)
        , numWrites(0)
        , numSyncs(0)
        , readsBeforeFailure(SIZE_MAX)
        , writesBeforeFailure(SIZE_MAX)
        , syncsBeforeFailure(SIZE_MAX)
        {}

    Status open(FileHandle** fhandle_out,
                const std::string& pathname,
                FileOps::Mode mode) override
    {
        *fhandle_out = new MemFileHandle(this, &files[pathname]);
        return Status();
    }

    Status close(FileHandle* fhandle) override {
        static_cast<MemFileHandle*>(fhandle)->opened = false;
        return Status();
    }

    Status pread(FileHandle* fhandle,
                 void* buf,
                 size_t count,
                 cs_off_t offset) override
    {
        if (readsBeforeFailure == 0) return Status::ERROR;
        if (readsBeforeFailure != SIZE_MAX) readsBeforeFailure--;
        numReads++;

        std::vector<uint8_t>& file = *get_file(fhandle);
        if (offset < 0 || offset + count > file.size()) {
            return Status::FILE_READ_SIZE_MISMATCH;
        }
        memcpy(buf, file.data() + offset, count);
        return Status();
    }

    Status pwrite(FileHandle* fhandle,
                  const void* buf,
                  size_t count,
                  cs_off_t offset) override
    {
        bool fail = (writesBeforeFailure == 0);
        if (writesBeforeFailure != SIZE_MAX && !fail) writesBeforeFailure--;
        numWrites++;

        // Partial write.
        size_t to_write = fail ? count / 2 : count;
        std::vector<uint8_t>& file = *get_file(fhandle);
        if (file.size() < offset + to_write) file.resize(offset + to_write);
        memcpy(file.data() + offset, buf, to_write);
        return fail ? Status::FILE_WRITE_SIZE_MISMATCH : Status();
    }

    Status append(FileHandle* fhandle,
                  const void* buf,
                  size_t count) override
    {
        return pwrite(fhandle, buf, count, get_file(fhandle)->size());
    }

    cs_off_t eof(FileHandle* fhandle) override {
        return get_file(fhandle)->size();
    }

    Status flush(FileHandle* fhandle) override { return Status(); }

    Status fsync(FileHandle* fhandle) override {
        if (syncsBeforeFailure == 0) return Status::ERROR;
        if (syncsBeforeFailure != SIZE_MAX) syncsBeforeFailure--;
        numSyncs++;
        return Status();
    }

    Status ftruncate(FileHandle* fhandle, cs_off_t length) override {
        get_file(fhandle)->resize(length);
        return Status();
    }

    Status mkdir(const std::string& path) override { return Status(); }

    bool exist(const std::string& path) override {
        return files.find(path) != files.end();
    }

    Status remove(const std::string& path) override {
        files.erase(path);
        return Status();
    }

    void resetCounters() {
        numReads = 0;
        numWrites = 0;
        numSyncs = 0;
    }

    std::map<std::string, std::vector<uint8_t>> files;
    size_t numReads;
    size_t numWrites;
    size_t numSyncs;
    // Fail after this number of successful calls. `SIZE_MAX`: never.
    size_t readsBeforeFailure;
    size_t writesBeforeFailure;
    size_t syncsBeforeFailure;

private:
    static std::vector<uint8_t>* get_file(FileHandle* fhandle) {
        return static_cast<MemFileHandle*>(fhandle)->file;
    }
};

struct MetaValue {
    uint64_t seqNum;
    std::string meta;
    std::string value;
};

using Model = std::map<std::string, MetaValue>;

static const std::string FILE_NAME = "pb_store";

static const size_t MARKER_SIZE = PackedBtreeStore::MARKER_SIZE;

// Positions of the fields in a marker.
static const size_t MARKER_SEQ_NUM_POS = 9;
static const size_t MARKER_NUM_TREES_POS = 17;
static const size_t MARKER_ROOTS_POS = 18;

static PackedBtreeStoreOptions make_options(FileOps& fops,
                                            size_t max_node_size = 4096)
{
    PackedBtreeStoreOptions opt;
    opt.fileOps = &fops;
    opt.treeOptions.maxTerminalNodeSize = max_node_size;
    opt.treeOptions.maxNonTerminalNodeSize = max_node_size;
    return opt;
}

static std::string make_key(size_t idx) {
    char buf[32];
    snprintf(buf, sizeof(buf), "key%08zu", idx);
    return buf;
}

// Set with the given sequence number, or the next one if it is 0.
static PackedBtreeStatus set_model(PackedBtreeStore& store,
                                   Model& model,
                                   const std::string& key,
                                   MetaValue mv)
{
    PackedBtreeStatus s =
        mv.seqNum
        ? store.set(SizedBuf(key), mv.seqNum,
                    SizedBuf(mv.meta), SizedBuf(mv.value))
        : store.set(SizedBuf(key), SizedBuf(mv.meta), SizedBuf(mv.value),
                    &mv.seqNum);
    if (s) model[key] = mv;
    return s;
}

// All keys in `model` and `extra_keys` against `model`.
static int verify_store(PackedBtreeStore& store,
                        const Model& model,
                        const std::vector<std::string>& extra_keys = {})
{
    std::vector<std::string> keys = extra_keys;
    for (auto& entry: model) keys.push_back(entry.first);

    for (const std::string& key: keys) {
        uint64_t seq_num_out = 0;
        SizedBuf meta_out, value_out;
        PackedBtreeStatus s =
            store.get(SizedBuf(key), &seq_num_out, &meta_out, &value_out);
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

static int reopen(PackedBtreeStore& store) {
    CHK_Z(store.close());
    CHK_Z(store.open(FILE_NAME));
    return 0;
}

static uint64_t read_u64(const uint8_t* buf) {
    uint64_t val = 0;
    for (size_t ii = 0; ii < 8; ++ii) val = (val << 8) | buf[ii];
    return val;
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

// Location of a record: offset of the terminal node, and index in it.
using Location = std::pair<uint64_t, size_t>;

// Sequence number -> location of its record.
using SeqTree = std::map<uint64_t, Location>;

// Read all entries of the sequence number tree under the given node.
static int read_seq_tree(const std::vector<uint8_t>& file,
                         uint64_t node_offset,
                         SeqTree& seq_tree_out)
{
    PackedBtreeNode node;
    CHK_Z(decode_node(file, node_offset, node));
    for (size_t ii = 0; ii < node.getNumBinaryKeys(); ++ii) {
        std::string key;
        uint64_t seq_num = 0;
        SizedBuf value;
        CHK_Z(node.getAt(ii, &key, &seq_num, nullptr, &value));
        if (node.getHeight() > 1) {
            CHK_Z(read_seq_tree(file, read_be(value.data, value.size),
                                seq_tree_out));
            continue;
        }

        // Key: sequence number in UVar.
        const uint8_t* key_buf = reinterpret_cast<const uint8_t*>(key.data());
        CHK_EQ((size_t)1 + key_buf[0], key.size());
        uint64_t seq_key = read_be(key_buf + 1, key_buf[0]);
        CHK_EQ((uint64_t)0, seq_num);

        // Value: node offset and index, both in UVar.
        CHK_GT(value.size, (size_t)0);
        size_t offset_len = value.data[0];
        CHK_GT(value.size, 1 + offset_len);
        uint64_t offset = read_be(value.data + 1, offset_len);
        const uint8_t* idx_buf = value.data + 1 + offset_len;
        CHK_EQ(value.size, 1 + offset_len + 1 + idx_buf[0]);
        size_t idx = read_be(idx_buf + 1, idx_buf[0]);

        // In key order, which is the order of sequence numbers.
        if (!seq_tree_out.empty()) {
            CHK_GT(seq_key, seq_tree_out.rbegin()->first);
        }
        seq_tree_out[seq_key] = Location(offset, idx);
    }
    return 0;
}

using StoreItr = PackedBtreeStore::Iterator;

// The key at the cursor should be `key`, with its record in `model`.
static int check_cursor(StoreItr& itr,
                        const Model& model,
                        const std::string& key)
{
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
    CHK_Z(itr.getMeta(&key_meta_out, nullptr,
                      &meta_meta_out, &value_size_out));
    CHK_EQ(key, key_meta_out.toString());
    CHK_EQ(entry->second.meta, meta_meta_out.toString());
    CHK_EQ(entry->second.value.size(), value_size_out);
    return 0;
}

// `getSN()` of each record in `model`, and of the sequence numbers right
// after them, and the iteration by sequence number forward and backward.
static int verify_seq_lookup(PackedBtreeStore& store, const Model& model) {
    StoreItr itr;
    if (!store.hasSeqTree()) {
        CHK_EQ(PackedBtreeStatus::NO_SEQ_TREE,
               store.getSN(1, nullptr, nullptr, nullptr).getValue());
        CHK_EQ(PackedBtreeStatus::NO_SEQ_TREE,
               itr.initSN(&store, 0, UINT64_MAX).getValue());
        return 0;
    }

    // Sequence number -> key.
    std::map<uint64_t, std::string> keys;
    for (auto& entry: model) keys[entry.second.seqNum] = entry.first;

    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.getSN(0, nullptr, nullptr, nullptr).getValue());
    for (auto& entry: keys) {
        const MetaValue& mv = model.at(entry.second);
        SizedBuf key_out, meta_out, value_out;
        SizedBuf::Holder h_key(key_out);
        SizedBuf::Holder h_meta(meta_out);
        SizedBuf::Holder h_value(value_out);
        CHK_Z(store.getSN(entry.first, &key_out, &meta_out, &value_out));
        CHK_EQ(entry.second, key_out.toString());
        CHK_EQ(mv.meta, meta_out.toString());
        CHK_EQ(mv.value, value_out.toString());

        if (keys.count(entry.first + 1)) continue;
        PackedBtreeStatus s =
            store.getSN(entry.first + 1, nullptr, nullptr, nullptr);
        CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
    }

    CHK_Z(itr.initSN(&store, 0, UINT64_MAX));
    if (keys.empty()) {
        CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
               itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
        return 0;
    }

    for (auto entry = keys.begin(); entry != keys.end(); ++entry) {
        if (entry != keys.begin()) CHK_Z(itr.next());
        CHK_Z(check_cursor(itr, model, entry->second));
    }
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());

    CHK_Z(itr.gotoEnd());
    for (auto entry = keys.rbegin(); entry != keys.rend(); ++entry) {
        if (entry != keys.rbegin()) CHK_Z(itr.prev());
        CHK_Z(check_cursor(itr, model, entry->second));
    }
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
    return 0;
}

// The sequence number tree of the last marker should have all records in
// `model`, each of which points to its record in the key tree. If the store
// does not have it, the marker should have the key tree only.
static int verify_seq_tree(MemFileOps& fops,
                           PackedBtreeStore& store,
                           const Model& model,
                           SeqTree* seq_tree_out = nullptr)
{
    const std::vector<uint8_t>& file = fops.files[FILE_NAME];
    uint64_t marker_offset = store.getLastMarkerOffset();
    CHK_GTEQ(file.size(), marker_offset + MARKER_SIZE);
    size_t num_trees = file[marker_offset + MARKER_NUM_TREES_POS];
    if (!store.hasSeqTree()) {
        CHK_EQ((size_t)1, num_trees);
        return 0;
    }
    CHK_EQ(PackedBtreeStore::MAX_NUM_TREES, num_trees);

    uint64_t seq_root = read_u64(file.data() + marker_offset +
                                 MARKER_ROOTS_POS + 8);

    SeqTree seq_tree;
    CHK_Z(read_seq_tree(file, seq_root, seq_tree));
    CHK_EQ(model.size(), seq_tree.size());
    for (auto& entry: seq_tree) {
        PackedBtreeNode node;
        CHK_Z(decode_node(file, entry.second.first, node));
        CHK_EQ(1, (int)node.getHeight());

        std::string key;
        uint64_t seq_num = 0;
        SizedBuf meta, value;
        CHK_Z(node.getAt(entry.second.second, &key, &seq_num,
                         &meta, &value));
        CHK_EQ(entry.first, seq_num);

        auto rec = model.find(key);
        CHK_TRUE(rec != model.end());
        CHK_EQ(rec->second.seqNum, seq_num);
        CHK_EQ(rec->second.meta, meta.toString());
        CHK_EQ(rec->second.value, value.toString());
    }
    if (seq_tree_out) *seq_tree_out = seq_tree;
    return 0;
}

// Overwrite the marker at the given offset with the given fields,
// with a valid CRC.
static void write_marker(std::vector<uint8_t>& file,
                         uint64_t marker_offset,
                         uint8_t version,
                         uint64_t last_seq_num,
                         const std::vector<uint64_t>& roots)
{
    uint8_t* buf = file.data() + marker_offset;
    memset(buf, 0x0, MARKER_SIZE);
    RwSerializer rws(buf, MARKER_SIZE);
    rws.put("MARK", 4);
    rws.putU32(0);
    rws.putU8(version);
    rws.putU64(last_seq_num);
    rws.putU8(roots.size());
    for (uint64_t root: roots) rws.putU64(root);
    rws.pos(4);
    rws.putU32(crc32_8(buf + 8, MARKER_SIZE - 8, 0));
}

int empty_store_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));

    // Not opened.
    CHK_FALSE(store.isOpened());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           store.set(SizedBuf("k"), 1, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           store.set(SizedBuf("k"), SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           store.del(SizedBuf("k")).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           store.get(SizedBuf("k"), nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           store.getSN(1, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, store.commit().getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, store.close().getValue());

    // New file.
    CHK_Z(store.open(FILE_NAME));
    CHK_TRUE(store.isOpened());
    CHK_EQ(PackedBtreeStatus::ALREADY_OPENED,
           store.open(FILE_NAME).getValue());
    CHK_EQ(PackedBtree::INVALID_OFFSET, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, Model(), {"", "k"}));

    // The empty root nodes of both trees and the marker.
    fops.resetCounters();
    CHK_Z(store.commit());
    std::vector<uint8_t>& file = fops.files[FILE_NAME];
    CHK_EQ((uint64_t)MARKER_SIZE, store.getLastMarkerOffset());
    CHK_EQ(MARKER_SIZE * 2, file.size());
    CHK_EQ((size_t)3, fops.numWrites);
    CHK_Z(verify_seq_tree(fops, store, Model()));
    CHK_Z(verify_seq_lookup(store, Model()));
    CHK_EQ((size_t)2, fops.numSyncs);

    // Nothing to commit.
    fops.resetCounters();
    CHK_Z(store.commit());
    CHK_EQ((size_t)0, fops.numWrites);
    CHK_EQ((size_t)0, fops.numSyncs);
    CHK_EQ(MARKER_SIZE * 2, file.size());

    CHK_Z(reopen(store));
    CHK_EQ((uint64_t)MARKER_SIZE, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, Model(), {"", "k"}));

    // Nothing to commit after reopen either.
    fops.resetCounters();
    CHK_Z(store.commit());
    CHK_EQ((size_t)0, fops.numWrites);

    CHK_Z(store.close());
    CHK_FALSE(store.isOpened());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED, store.close().getValue());
    return 0;
}

int marker_format_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));
    CHK_Z(store.open(FILE_NAME));
    CHK_Z(store.set(SizedBuf("k1"), 1, SizedBuf("m1"), SizedBuf("v1")));
    CHK_Z(store.commit());

    // A single node of 1 key for each tree, and then the marker.
    std::vector<uint8_t>& file = fops.files[FILE_NAME];
    size_t key_node_length = 0;
    CHK_Z(PackedBtreeNode::getNodeLength(SizedBuf(file.size(), file.data()),
                                         key_node_length));
    size_t seq_node_length = 0;
    CHK_Z(PackedBtreeNode::getNodeLength(
              SizedBuf(file.size() - key_node_length,
                       file.data() + key_node_length),
              seq_node_length));
    size_t nodes_length = key_node_length + seq_node_length;
    CHK_GT(MARKER_SIZE, nodes_length);
    CHK_EQ((uint64_t)MARKER_SIZE, store.getLastMarkerOffset());
    CHK_EQ(MARKER_SIZE * 2, file.size());

    // Zero padding.
    for (size_t ii = nodes_length; ii < MARKER_SIZE; ++ii) {
        CHK_EQ(0, (int)file[ii]);
    }

    // The sequence number tree: key 1 in UVar, and the value pointing to
    // index 0 of the key tree node at offset 0, both in UVar.
    PackedBtreeNode seq_node;
    CHK_Z(decode_node(file, key_node_length, seq_node));
    CHK_EQ((size_t)1, seq_node.getNumBinaryKeys());
    std::string seq_key;
    SizedBuf seq_value;
    CHK_Z(seq_node.getAt(0, &seq_key, nullptr, nullptr, &seq_value));
    CHK_EQ(std::string("\x01\x01", 2), seq_key);
    CHK_EQ(std::string("\x00\x00", 2), seq_value.toString());

    const uint8_t* marker = file.data() + MARKER_SIZE;
    CHK_Z(memcmp(marker, "MARK", 4));
    uint32_t crc = ((uint32_t)marker[4] << 24) | ((uint32_t)marker[5] << 16) |
                   ((uint32_t)marker[6] << 8) | (uint32_t)marker[7];
    CHK_EQ(crc32_8(marker + 8, MARKER_SIZE - 8, 0), crc);
    CHK_EQ((int)PackedBtreeStore::MARKER_FORMAT_VERSION, (int)marker[8]);
    CHK_EQ((uint64_t)1, read_u64(marker + MARKER_SEQ_NUM_POS));
    CHK_EQ((int)PackedBtreeStore::MAX_NUM_TREES,
           (int)marker[MARKER_NUM_TREES_POS]);
    // Roots of the key tree and the sequence number tree.
    CHK_EQ((uint64_t)0, read_u64(marker + MARKER_ROOTS_POS));
    CHK_EQ((uint64_t)key_node_length, read_u64(marker + MARKER_ROOTS_POS + 8));
    // Reserved.
    for (size_t ii = MARKER_ROOTS_POS + 16; ii < MARKER_SIZE; ++ii) {
        CHK_EQ(0, (int)marker[ii]);
    }

    // The next commit: the new root nodes right after the marker,
    // and the next marker at the next aligned offset.
    CHK_Z(store.set(SizedBuf("k2"), 0x123456789a, SizedBuf(), SizedBuf()));
    CHK_Z(store.commit());
    CHK_EQ((uint64_t)MARKER_SIZE * 3, store.getLastMarkerOffset());
    CHK_EQ(MARKER_SIZE * 4, file.size());
    marker = file.data() + MARKER_SIZE * 3;
    CHK_EQ((uint64_t)0x123456789a, read_u64(marker + MARKER_SEQ_NUM_POS));
    CHK_EQ((uint64_t)MARKER_SIZE * 2, read_u64(marker + MARKER_ROOTS_POS));
    return 0;
}

int set_del_get_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));
    CHK_Z(store.open(FILE_NAME));

    Model model;
    for (size_t ii = 0; ii < 100; ++ii) {
        MetaValue mv{ii + 1, "m" + std::to_string(ii),
                     "v" + std::to_string(ii)};
        CHK_Z(set_model(store, model, make_key(ii), mv));
    }
    // Empty key, meta, and value.
    CHK_Z(set_model(store, model, "", MetaValue{1000, "", ""}));

    // Not visible before commit.
    CHK_Z(verify_store(store, Model(), {"", make_key(0)}));
    CHK_Z(store.commit());
    CHK_Z(verify_store(store, model, {"z"}));
    CHK_Z(verify_seq_tree(fops, store, model));

    // Overwrite, remove, and remove a non-existing key.
    Model committed_model = model;
    for (size_t ii = 0; ii < 100; ii += 2) {
        MetaValue mv{0, "", "new" + std::to_string(ii)};
        CHK_Z(set_model(store, model, make_key(ii), mv));
    }
    for (size_t ii = 1; ii < 100; ii += 4) {
        CHK_Z(store.del(SizedBuf(make_key(ii))));
        model.erase(make_key(ii));
    }
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.del(SizedBuf(make_key(1))).getValue());
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.del(SizedBuf("z")).getValue());
    // Remove and set again.
    CHK_Z(store.del(SizedBuf(make_key(2))));
    CHK_Z(set_model(store, model, make_key(2), MetaValue{0, "m", "v"}));

    CHK_Z(verify_store(store, committed_model));
    CHK_Z(store.commit());
    CHK_Z(verify_store(store, model, {make_key(1), "z"}));
    CHK_Z(verify_seq_tree(fops, store, model));

    // Uncommitted changes are discarded at close.
    CHK_Z(store.set(SizedBuf("z"), SizedBuf(), SizedBuf()));
    CHK_Z(store.del(SizedBuf(make_key(0))));
    CHK_Z(reopen(store));
    CHK_Z(verify_store(store, model, {make_key(1), "z"}));
    CHK_Z(verify_seq_tree(fops, store, model));
    return 0;
}

int multi_level_test() {
    MemFileOps fops;
    PackedBtreeStoreOptions opt = make_options(fops, 256);
    PackedBtreeStore store(opt);
    CHK_Z(store.open(FILE_NAME));

    Model model;
    std::mt19937 rng(1234);
    for (size_t round = 0; round < 5; ++round) {
        for (size_t ii = 0; ii < 1000; ++ii) {
            size_t idx = rng() % 3000;
            MetaValue mv{0, std::string(rng() % 8, 'm'),
                         std::to_string(rng())};
            CHK_Z(set_model(store, model, make_key(idx), mv));
        }
        for (size_t ii = 0; ii < 200; ++ii) {
            std::string key = make_key(rng() % 3000);
            PackedBtreeStatus s = store.del(SizedBuf(key));
            if (model.erase(key)) {
                CHK_Z(s);
            } else {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            }
        }
        CHK_Z(store.commit());
        CHK_Z(verify_store(store, model));
        CHK_Z(verify_seq_tree(fops, store, model));

        // A new store instance on the same file.
        PackedBtreeStore store2(opt);
        CHK_Z(store2.open(FILE_NAME));
        CHK_EQ(store.getLastMarkerOffset(), store2.getLastMarkerOffset());
        CHK_Z(verify_store(store2, model));
        CHK_Z(store2.close());

        CHK_Z(reopen(store));
        CHK_Z(verify_store(store, model));
    }
    return 0;
}

// Iterate all keys forward and backward against `model`.
static int verify_iteration(PackedBtreeStore& store, const Model& model) {
    StoreItr itr;
    CHK_Z(itr.init(&store, SizedBuf(), SizedBuf()));
    if (model.empty()) {
        CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
               itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());
        CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
        return 0;
    }

    for (auto entry = model.begin(); entry != model.end(); ++entry) {
        if (entry != model.begin()) CHK_Z(itr.next());
        CHK_Z(check_cursor(itr, model, entry->first));
    }
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.next().getValue());

    CHK_Z(itr.gotoEnd());
    for (auto entry = model.rbegin(); entry != model.rend(); ++entry) {
        if (entry != model.rbegin()) CHK_Z(itr.prev());
        CHK_Z(check_cursor(itr, model, entry->first));
    }
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.prev().getValue());
    return 0;
}

int iterator_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops, 256));

    StoreItr itr;
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           itr.init(nullptr, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           itr.init(&store, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.next().getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
           itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.seekSN(1).getValue());
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           itr.initSN(nullptr, 0, UINT64_MAX).getValue());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           itr.initSN(&store, 0, UINT64_MAX).getValue());

    CHK_Z(store.open(FILE_NAME));
    CHK_Z(verify_iteration(store, Model()));
    CHK_Z(itr.init(&store, SizedBuf(), SizedBuf()));
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS, itr.seekSN(1).getValue());

    Model model;
    for (size_t ii = 0; ii < 1000; ii += 2) {
        MetaValue mv{0, "m" + std::to_string(ii), "v" + std::to_string(ii)};
        CHK_Z(set_model(store, model, make_key(ii), mv));
    }
    // Not visible before commit.
    CHK_Z(verify_iteration(store, Model()));
    CHK_Z(store.commit());
    CHK_Z(verify_iteration(store, model));

    // Range and seek.
    CHK_Z(itr.init(&store, SizedBuf(make_key(101)), SizedBuf(make_key(200))));
    CHK_Z(check_cursor(itr, model, make_key(102)));
    CHK_Z(itr.gotoEnd());
    CHK_Z(check_cursor(itr, model, make_key(200)));
    CHK_Z(itr.seek(SizedBuf(make_key(151))));
    CHK_Z(check_cursor(itr, model, make_key(152)));
    CHK_Z(itr.seek(SizedBuf(make_key(151)), StoreItr::SMALLER));
    CHK_Z(check_cursor(itr, model, make_key(150)));
    CHK_Z(itr.seek(SizedBuf(make_key(500))));
    CHK_Z(check_cursor(itr, model, make_key(200)));
    CHK_Z(itr.seek(SizedBuf(make_key(0)), StoreItr::SMALLER));
    CHK_Z(check_cursor(itr, model, make_key(102)));
    CHK_Z(itr.init(&store, SizedBuf(make_key(101)), SizedBuf(make_key(101))));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE,
           itr.seek(SizedBuf(make_key(101))).getValue());

    // Snapshot of the last commit at `init()`.
    CHK_Z(itr.init(&store, SizedBuf(), SizedBuf()));
    CHK_Z(itr.seek(SizedBuf(make_key(500))));
    Model old_model = model;
    for (size_t ii = 0; ii < 1000; ii += 6) {
        CHK_Z(store.del(SizedBuf(make_key(ii))));
        model.erase(make_key(ii));
    }
    for (size_t ii = 1; ii < 1000; ii += 10) {
        CHK_Z(set_model(store, model, make_key(ii), MetaValue{0, "", "new"}));
    }
    CHK_Z(store.commit());
    CHK_Z(verify_iteration(store, model));
    CHK_Z(check_cursor(itr, old_model, make_key(500)));
    CHK_Z(itr.next());
    CHK_Z(check_cursor(itr, old_model, make_key(502)));
    CHK_Z(itr.close());

    CHK_Z(reopen(store));
    CHK_Z(verify_iteration(store, model));

    // Not initialized after close.
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.gotoBegin().getValue());
    CHK_Z(store.close());
    CHK_EQ(PackedBtreeStatus::NOT_OPENED,
           itr.init(&store, SizedBuf(), SizedBuf()).getValue());
    return 0;
}

int iterator_read_failure_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops, 256));
    CHK_Z(store.open(FILE_NAME));

    Model model;
    for (size_t ii = 0; ii < 1000; ++ii) {
        CHK_Z(set_model(store, model, make_key(ii),
                        MetaValue{0, "", std::to_string(ii)}));
    }
    CHK_Z(store.commit());
    CHK_Z(reopen(store));

    // Fail at each read of init.
    StoreItr itr;
    size_t num_failures = 0;
    for (size_t ii = 0; ; ++ii) {
        fops.readsBeforeFailure = ii;
        PackedBtreeStatus s = itr.init(&store, SizedBuf(), SizedBuf());
        fops.readsBeforeFailure = SIZE_MAX;
        if (s) break;
        CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
        CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
               itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
        num_failures++;
    }
    CHK_GTEQ(num_failures, (size_t)2);
    CHK_Z(check_cursor(itr, model, make_key(0)));

    // Fail at each move crossing terminal nodes. The cursor stays.
    num_failures = 0;
    for (size_t ii = 1; ii < 1000; ++ii) {
        fops.readsBeforeFailure = 0;
        PackedBtreeStatus s = itr.next();
        fops.readsBeforeFailure = SIZE_MAX;
        if (!s) {
            CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
            CHK_Z(check_cursor(itr, model, make_key(ii - 1)));
            CHK_Z(itr.next());
            num_failures++;
        }
        CHK_Z(check_cursor(itr, model, make_key(ii)));
    }
    CHK_GT(num_failures, (size_t)0);

    fops.readsBeforeFailure = 0;
    PackedBtreeStatus s = itr.seek(SizedBuf(make_key(10)));
    fops.readsBeforeFailure = SIZE_MAX;
    CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
    CHK_Z(check_cursor(itr, model, make_key(999)));
    CHK_Z(itr.close());

    // Same for the iteration by sequence number, where the sequence number
    // of `make_key(ii)` is `ii + 1`.
    num_failures = 0;
    for (size_t ii = 0; ; ++ii) {
        fops.readsBeforeFailure = ii;
        s = itr.initSN(&store, 0, UINT64_MAX);
        fops.readsBeforeFailure = SIZE_MAX;
        if (s) break;
        CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
        CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED,
               itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
        num_failures++;
    }
    CHK_GTEQ(num_failures, (size_t)2);

    // Also fail at each get, which reads the terminal node of the key tree
    // only when the record is in another node than the previous one.
    num_failures = 0;
    size_t num_get_failures = 0;
    for (size_t ii = 0; ii < 1000; ++ii) {
        if (ii > 0) {
            fops.readsBeforeFailure = 0;
            s = itr.next();
            fops.readsBeforeFailure = SIZE_MAX;
            if (!s) {
                CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
                CHK_Z(check_cursor(itr, model, make_key(ii - 1)));
                CHK_Z(itr.next());
                num_failures++;
            }
        }
        fops.readsBeforeFailure = 0;
        s = itr.get(nullptr, nullptr, nullptr, nullptr);
        fops.readsBeforeFailure = SIZE_MAX;
        if (!s) {
            CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
            num_get_failures++;
        }
        CHK_Z(check_cursor(itr, model, make_key(ii)));
    }
    CHK_GT(num_failures, (size_t)0);
    CHK_GT(num_get_failures, (size_t)1);
    CHK_GT((size_t)1000 / 4, num_get_failures);

    fops.readsBeforeFailure = 0;
    s = itr.seekSN(11);
    fops.readsBeforeFailure = SIZE_MAX;
    CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
    CHK_Z(check_cursor(itr, model, make_key(999)));
    CHK_Z(itr.close());
    return 0;
}

int seq_iterator_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops, 256));
    CHK_Z(store.open(FILE_NAME));
    CHK_Z(verify_seq_lookup(store, Model()));

    // Sequence numbers 10, 20, ..., 3000, in the reverse order of keys.
    Model model;
    for (size_t ii = 1; ii <= 300; ++ii) {
        CHK_Z(set_model(store, model, make_key(1000 - ii),
                        MetaValue{ii * 10, "m", std::to_string(ii)}));
    }
    // Not visible before commit.
    CHK_Z(verify_seq_lookup(store, Model()));
    CHK_Z(store.commit());
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));

    // Range and seek.
    StoreItr itr;
    CHK_Z(itr.initSN(&store, 1001, 2000));
    CHK_Z(check_cursor(itr, model, make_key(1000 - 101)));
    CHK_Z(itr.gotoEnd());
    CHK_Z(check_cursor(itr, model, make_key(1000 - 200)));
    CHK_Z(itr.gotoBegin());
    CHK_Z(check_cursor(itr, model, make_key(1000 - 101)));
    CHK_Z(itr.seekSN(1505));
    CHK_Z(check_cursor(itr, model, make_key(1000 - 151)));
    CHK_Z(itr.seekSN(1505, StoreItr::SMALLER));
    CHK_Z(check_cursor(itr, model, make_key(1000 - 150)));
    CHK_Z(itr.seekSN(1500));
    CHK_Z(check_cursor(itr, model, make_key(1000 - 150)));
    CHK_Z(itr.seekSN(5000));
    CHK_Z(check_cursor(itr, model, make_key(1000 - 200)));
    CHK_Z(itr.seekSN(0, StoreItr::SMALLER));
    CHK_Z(check_cursor(itr, model, make_key(1000 - 101)));

    // Not by key. The cursor stays.
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           itr.seek(SizedBuf(make_key(1))).getValue());
    CHK_Z(check_cursor(itr, model, make_key(1000 - 101)));

    CHK_Z(itr.initSN(&store, 1001, 1009));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
    CHK_EQ(PackedBtreeStatus::OUT_OF_RANGE, itr.seekSN(1005).getValue());

    // Snapshot of the last commit at `initSN()`.
    CHK_Z(itr.initSN(&store, 0, UINT64_MAX));
    CHK_Z(itr.seekSN(1500));
    Model old_model = model;
    for (size_t ii = 1; ii <= 300; ii += 3) {
        CHK_Z(store.del(SizedBuf(make_key(1000 - ii))));
        model.erase(make_key(1000 - ii));
    }
    for (size_t ii = 2; ii <= 300; ii += 3) {
        CHK_Z(set_model(store, model, make_key(1000 - ii),
                        MetaValue{0, "", "new"}));
    }
    CHK_Z(store.commit());
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));
    CHK_Z(check_cursor(itr, old_model, make_key(1000 - 150)));
    CHK_Z(itr.next());
    CHK_Z(check_cursor(itr, old_model, make_key(1000 - 151)));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.getSN(1510, nullptr, nullptr, nullptr).getValue());
    CHK_Z(itr.next());
    CHK_Z(check_cursor(itr, old_model, make_key(1000 - 152)));
    CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND,
           store.getSN(1520, nullptr, nullptr, nullptr).getValue());

    // Switch to the iteration by key.
    CHK_Z(itr.init(&store, SizedBuf(), SizedBuf()));
    CHK_Z(check_cursor(itr, model, model.begin()->first));
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS, itr.seekSN(1).getValue());
    CHK_Z(itr.close());
    CHK_EQ(PackedBtreeStatus::NOT_INITIALIZED, itr.seekSN(1).getValue());

    CHK_Z(reopen(store));
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));
    return 0;
}

static std::string make_seq_value(uint64_t node_offset, uint64_t idx) {
    uint8_t buf[18];
    RwSerializer rws(buf, sizeof(buf));
    rws.putUVar(node_offset);
    rws.putUVar(idx);
    return std::string(reinterpret_cast<char*>(buf), rws.pos());
}

// Replace the value of `seq_num` in the sequence number tree, whose root
// should be a terminal node, by appending a new root and a marker.
static int replace_seq_value(std::vector<uint8_t>& file,
                             uint64_t marker_offset,
                             uint64_t seq_num,
                             const std::string& value)
{
    const uint8_t* marker = file.data() + marker_offset;
    uint64_t last_seq_num = read_u64(marker + MARKER_SEQ_NUM_POS);
    uint64_t key_root = read_u64(marker + MARKER_ROOTS_POS);
    uint64_t seq_root = read_u64(marker + MARKER_ROOTS_POS + 8);

    PackedBtreeNode node;
    CHK_Z(decode_node(file, seq_root, node));
    CHK_EQ(1, (int)node.getHeight());
    uint8_t key_buf[9];
    RwSerializer rws(key_buf, sizeof(key_buf));
    rws.putUVar(seq_num);
    SizedBuf value_buf(value);
    CHK_Z(node.update(SizedBuf(rws.pos(), key_buf), 0, nullptr, &value_buf));
    SizedBuf encoded;
    CHK_Z(node.encode(encoded));

    uint64_t new_root = file.size();
    file.insert(file.end(), encoded.data, encoded.data + encoded.size);
    uint64_t new_marker = (file.size() + MARKER_SIZE - 1) / MARKER_SIZE *
                          MARKER_SIZE;
    file.resize(new_marker + MARKER_SIZE);
    write_marker(file, new_marker, PackedBtreeStore::MARKER_FORMAT_VERSION,
                 last_seq_num, {key_root, new_root});
    return 0;
}

int corrupted_seq_tree_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops, 256));
    CHK_Z(store.open(FILE_NAME));

    // Big values, so that the key tree has more than one level, while the
    // sequence number tree has its root only.
    Model model;
    for (size_t ii = 0; ii < 10; ++ii) {
        CHK_Z(set_model(store, model, make_key(ii),
                        MetaValue{0, "", std::string(100, 'a' + ii)}));
    }
    CHK_Z(store.commit());
    uint64_t marker_offset = store.getLastMarkerOffset();
    CHK_Z(store.close());

    std::vector<uint8_t>& file = fops.files[FILE_NAME];
    const std::vector<uint8_t> org_file = file;
    uint64_t key_root = read_u64(file.data() + marker_offset +
                                 MARKER_ROOTS_POS);
    SeqTree seq_tree;
    CHK_Z(read_seq_tree(file,
                        read_u64(file.data() + marker_offset +
                                 MARKER_ROOTS_POS + 8),
                        seq_tree));
    CHK_EQ((size_t)10, seq_tree.size());
    Location loc_1 = seq_tree[1];
    Location loc_2 = seq_tree[2];

    // Broken values of sequence number 2.
    std::vector<std::string> values = {
        // The record of sequence number 1.
        make_seq_value(loc_1.first, loc_1.second),
        // Out of range index.
        make_seq_value(loc_2.first, 200),
        // Not a terminal node.
        make_seq_value(key_root, 0),
        // Trailing garbage.
        make_seq_value(loc_2.first, loc_2.second) + "x",
        // Truncated.
        make_seq_value(loc_2.first, loc_2.second).substr(0, 2),
    };
    for (const std::string& value: values) {
        file = org_file;
        CHK_Z(replace_seq_value(file, marker_offset, 2, value));
        CHK_Z(store.open(FILE_NAME));
        CHK_GT(store.getLastMarkerOffset(), marker_offset);

        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               store.getSN(2, nullptr, nullptr, nullptr).getValue());
        CHK_Z(store.getSN(1, nullptr, nullptr, nullptr));
        CHK_Z(store.getSN(3, nullptr, nullptr, nullptr));

        StoreItr itr;
        CHK_Z(itr.initSN(&store, 0, UINT64_MAX));
        CHK_Z(check_cursor(itr, model, make_key(0)));
        CHK_Z(itr.next());
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               itr.get(nullptr, nullptr, nullptr, nullptr).getValue());
        size_t value_size = 0;
        CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
               itr.getMeta(nullptr, nullptr, nullptr,
                           &value_size).getValue());
        CHK_Z(itr.prev());
        CHK_Z(check_cursor(itr, model, make_key(0)));
        CHK_Z(itr.seekSN(3));
        CHK_Z(check_cursor(itr, model, make_key(2)));
        CHK_Z(itr.close());
        CHK_Z(store.close());
    }
    return 0;
}

int big_node_test() {
    MemFileOps fops;
    // Nodes are read by 256 bytes first.
    PackedBtreeStore store(make_options(fops, 256));
    CHK_Z(store.open(FILE_NAME));

    Model model;
    CHK_Z(set_model(store, model, "k1",
                    MetaValue{1, "", std::string(100000, 'a')}));
    CHK_Z(set_model(store, model, "k2",
                    MetaValue{2, "m", std::string(10, 'b')}));
    CHK_Z(set_model(store, model, "k3",
                    MetaValue{3, "", std::string(5000, 'c')}));
    CHK_Z(store.commit());
    CHK_Z(reopen(store));

    // The rest of a node bigger than 256 bytes is read separately.
    fops.resetCounters();
    CHK_Z(verify_store(store, Model{{"k1", model["k1"]}}));
    CHK_EQ((size_t)2, fops.numReads);
    CHK_Z(verify_store(store, model, {"k0", "k4"}));
    return 0;
}

int seq_num_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));
    CHK_Z(store.open(FILE_NAME));
    CHK_EQ((uint64_t)0, store.getLastSeqNum());

    // Assigned from 1.
    Model model;
    uint64_t seq_num_out = 0;
    CHK_Z(store.set(SizedBuf("a"), SizedBuf("m"), SizedBuf("v"),
                    &seq_num_out));
    CHK_EQ((uint64_t)1, seq_num_out);
    CHK_EQ((uint64_t)1, store.getLastSeqNum());
    model["a"] = MetaValue{1, "m", "v"};

    // Explicit ones should be bigger than the last one.
    CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
           store.set(SizedBuf("b"), 0, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
           store.set(SizedBuf("b"), 1, SizedBuf(), SizedBuf()).getValue());
    CHK_EQ((uint64_t)1, store.getLastSeqNum());
    CHK_Z(set_model(store, model, "b", MetaValue{10, "", "vb"}));
    CHK_EQ((uint64_t)10, store.getLastSeqNum());

    // Continues from the explicit one.
    CHK_Z(set_model(store, model, "a", MetaValue{0, "", "va"}));
    CHK_EQ((uint64_t)11, model["a"].seqNum);
    CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
           store.set(SizedBuf("c"), 11, SizedBuf(), SizedBuf()).getValue());

    // A failed set does not consume the sequence number.
    std::string long_key(PackedBtreeNode::MAX_KEY_SIZE + 1, 'k');
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           store.set(SizedBuf(long_key), SizedBuf(), SizedBuf()).getValue());
    CHK_EQ(PackedBtreeStatus::INVALID_PARAMETERS,
           store.set(SizedBuf(long_key), 100, SizedBuf(), SizedBuf())
               .getValue());
    CHK_EQ((uint64_t)11, store.getLastSeqNum());

    // Remove does not consume a sequence number.
    CHK_Z(set_model(store, model, "c", MetaValue{0, "", ""}));
    CHK_Z(store.del(SizedBuf("c")));
    model.erase("c");
    CHK_EQ((uint64_t)12, store.getLastSeqNum());

    // Uncommitted sequence numbers are lost at close.
    CHK_Z(reopen(store));
    CHK_EQ((uint64_t)0, store.getLastSeqNum());
    CHK_Z(verify_store(store, Model(), {"a", "b", "c"}));

    CHK_Z(set_model(store, model, "a", MetaValue{1, "m", "v"}));
    CHK_Z(set_model(store, model, "b", MetaValue{10, "", "vb"}));
    CHK_Z(set_model(store, model, "a", MetaValue{0, "", "va"}));
    CHK_Z(set_model(store, model, "c", MetaValue{0, "", ""}));
    CHK_Z(store.del(SizedBuf("c")));
    model.erase("c");
    CHK_Z(store.commit());
    CHK_Z(verify_store(store, model, {"c"}));

    // Saved in the marker.
    CHK_Z(reopen(store));
    CHK_EQ((uint64_t)12, store.getLastSeqNum());
    CHK_Z(verify_store(store, model, {"c"}));
    CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
           store.set(SizedBuf("d"), 12, SizedBuf(), SizedBuf()).getValue());
    CHK_Z(set_model(store, model, "d", MetaValue{0, "", "vd"}));
    CHK_EQ((uint64_t)13, model["d"].seqNum);

    // Rolled back to the last commit.
    CHK_Z(reopen(store));
    CHK_EQ((uint64_t)12, store.getLastSeqNum());

    // The max sequence number.
    CHK_Z(set_model(store, model, "d", MetaValue{UINT64_MAX, "", "vd"}));
    CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
           store.set(SizedBuf("e"), SizedBuf(), SizedBuf()).getValue());
    CHK_Z(store.commit());
    CHK_Z(reopen(store));
    CHK_EQ(UINT64_MAX, store.getLastSeqNum());
    CHK_Z(verify_store(store, model, {"c", "e"}));
    return 0;
}

int backward_scan_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));
    CHK_Z(store.open(FILE_NAME));
    std::vector<uint8_t>& file = fops.files[FILE_NAME];

    Model model_a;
    CHK_Z(set_model(store, model_a, "a", MetaValue{1, "", "va"}));
    CHK_Z(store.commit());
    uint64_t marker_a = store.getLastMarkerOffset();

    Model model_b = model_a;
    CHK_Z(set_model(store, model_b, "b", MetaValue{2, "", "vb"}));
    CHK_Z(store.commit());
    uint64_t marker_b = store.getLastMarkerOffset();
    CHK_Z(store.close());
    size_t file_size = file.size();

    // Garbage after the last marker, e.g., an incomplete commit.
    // Including more than a single read of the scan.
    std::mt19937 rng(1234);
    for (size_t size: {1, 7, 511, 512, 513, 1024, 100000}) {
        file.resize(file_size);
        for (size_t ii = 0; ii < size; ++ii) file.push_back(rng());
        CHK_Z(store.open(FILE_NAME));
        CHK_EQ(marker_b, store.getLastMarkerOffset());
        CHK_Z(verify_store(store, model_b, {"c"}));
        CHK_Z(store.close());
    }

    // Data written after the garbage.
    Model model_c = model_b;
    CHK_Z(store.open(FILE_NAME));
    CHK_Z(set_model(store, model_c, "c", MetaValue{3, "", "vc"}));
    CHK_Z(store.commit());
    uint64_t marker_c = store.getLastMarkerOffset();
    CHK_GT(marker_c, file_size + 100000);
    CHK_Z(reopen(store));
    CHK_EQ(marker_c, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, model_c));
    CHK_Z(store.close());

    // Corrupted markers are skipped.
    file[marker_c + 100] ^= 0xff;
    CHK_Z(store.open(FILE_NAME));
    CHK_EQ(marker_b, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, model_b, {"c"}));
    CHK_Z(store.close());

    file[marker_b] = 'X';
    CHK_Z(store.open(FILE_NAME));
    CHK_EQ(marker_a, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, model_a, {"b", "c"}));
    CHK_Z(store.close());

    // No marker.
    file[marker_a + 4] ^= 0xff;
    CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
           store.open(FILE_NAME).getValue());
    CHK_FALSE(store.isOpened());

    // Smaller than a marker.
    file.resize(MARKER_SIZE - 1);
    CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
           store.open(FILE_NAME).getValue());
    CHK_FALSE(store.isOpened());
    return 0;
}

int invalid_marker_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));
    CHK_Z(store.open(FILE_NAME));
    std::vector<uint8_t>& file = fops.files[FILE_NAME];

    Model model_a;
    CHK_Z(set_model(store, model_a, "a", MetaValue{1, "", "va"}));
    CHK_Z(store.commit());
    CHK_Z(set_model(store, model_a, "b", MetaValue{2, "", "vb"}));
    CHK_Z(store.commit());
    uint64_t marker_offset = store.getLastMarkerOffset();
    uint64_t root_offset =
        read_u64(file.data() + marker_offset + MARKER_ROOTS_POS);
    uint64_t seq_root_offset =
        read_u64(file.data() + marker_offset + MARKER_ROOTS_POS + 8);
    CHK_Z(store.close());
    std::vector<uint8_t> file_copy = file;

    // Valid CRC, but unknown version. It should not fall back to an older
    // marker.
    write_marker(file, marker_offset, 1, 2, {root_offset, seq_root_offset});
    CHK_EQ(PackedBtreeStatus::UNSUPPORTED_VERSION,
           store.open(FILE_NAME).getValue());
    CHK_FALSE(store.isOpened());

    // Invalid number of trees.
    write_marker(file, marker_offset, 0, 2,
                 {root_offset, seq_root_offset, seq_root_offset});
    CHK_EQ(PackedBtreeStatus::CORRUPTED_MARKER,
           store.open(FILE_NAME).getValue());
    write_marker(file, marker_offset, 0, 2, {});
    CHK_EQ(PackedBtreeStatus::CORRUPTED_MARKER,
           store.open(FILE_NAME).getValue());

    // Reserved bytes are ignored.
    write_marker(file, marker_offset, 0, 2, {root_offset, seq_root_offset});
    file[marker_offset + MARKER_SIZE - 1] = 0xab;
    RwSerializer rws(file.data() + marker_offset, MARKER_SIZE);
    rws.pos(4);
    rws.putU32(crc32_8(file.data() + marker_offset + 8, MARKER_SIZE - 8, 0));
    CHK_Z(store.open(FILE_NAME));
    CHK_EQ((uint64_t)2, store.getLastSeqNum());
    CHK_Z(verify_store(store, model_a));
    CHK_Z(store.close());

    // Root offset pointing to a wrong place.
    write_marker(file, marker_offset, 0, 2,
                 {root_offset + 1, seq_root_offset});
    CHK_EQ(PackedBtreeStatus::INVALID_MAGIC,
           store.open(FILE_NAME).getValue());
    write_marker(file, marker_offset, 0, 2, {file.size(), seq_root_offset});
    CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
           store.open(FILE_NAME).getValue());
    write_marker(file, marker_offset, 0, 2, {root_offset, file.size()});
    CHK_EQ(PackedBtreeStatus::CORRUPTED_NODE,
           store.open(FILE_NAME).getValue());
    CHK_FALSE(store.isOpened());

    // Non-empty file without any marker.
    file.assign(100, 0x0);
    CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
           store.open(FILE_NAME).getValue());
    file.assign(MARKER_SIZE * 10, 'x');
    CHK_EQ(PackedBtreeStatus::MARKER_NOT_FOUND,
           store.open(FILE_NAME).getValue());
    CHK_FALSE(store.isOpened());

    file = file_copy;
    CHK_Z(store.open(FILE_NAME));
    CHK_Z(verify_store(store, model_a));
    return 0;
}

int seq_tree_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops, 256));
    CHK_Z(store.open(FILE_NAME));

    Model model;
    for (size_t ii = 0; ii < 300; ++ii) {
        CHK_Z(set_model(store, model, make_key(ii),
                        MetaValue{0, "m", std::to_string(ii)}));
    }
    CHK_Z(store.commit());
    SeqTree seq_tree_a;
    CHK_Z(verify_seq_tree(fops, store, model, &seq_tree_a));
    CHK_Z(verify_seq_lookup(store, model));
    uint64_t seq_num_a = store.getLastSeqNum();

    // Overwrite, remove, remove and set again, and set twice. Nodes are
    // rewritten and split, but other records stay where they were.
    for (size_t ii = 0; ii < 300; ii += 10) {
        CHK_Z(set_model(store, model, make_key(ii),
                        MetaValue{0, "", std::string(ii % 50, 'x')}));
    }
    for (size_t ii = 5; ii < 300; ii += 10) {
        CHK_Z(store.del(SizedBuf(make_key(ii))));
        model.erase(make_key(ii));
    }
    for (size_t ii = 1; ii < 300; ii += 10) {
        CHK_Z(store.del(SizedBuf(make_key(ii))));
        CHK_Z(set_model(store, model, make_key(ii), MetaValue{0, "", "a"}));
        CHK_Z(set_model(store, model, make_key(ii), MetaValue{0, "", "b"}));
    }
    // New keys, which are removed again.
    for (size_t ii = 1000; ii < 1100; ++ii) {
        CHK_Z(store.set(SizedBuf(make_key(ii)), SizedBuf(), SizedBuf()));
        if (ii % 2) continue;
        CHK_Z(store.del(SizedBuf(make_key(ii))));
    }
    for (size_t ii = 1001; ii < 1100; ii += 2) {
        CHK_Z(store.del(SizedBuf(make_key(ii))));
    }
    CHK_Z(store.commit());

    SeqTree seq_tree_b;
    CHK_Z(verify_seq_tree(fops, store, model, &seq_tree_b));
    CHK_Z(verify_seq_lookup(store, model));
    size_t num_kept = 0;
    for (auto& entry: seq_tree_b) {
        auto prev = seq_tree_a.find(entry.first);
        if (prev == seq_tree_a.end()) {
            CHK_GT(entry.first, seq_num_a);
            continue;
        }
        CHK_TRUE(prev->second == entry.second);
        num_kept++;
    }
    CHK_EQ((size_t)300 - 30 * 3, num_kept);

    // Nothing to commit.
    uint64_t marker_offset = store.getLastMarkerOffset();
    CHK_Z(store.commit());
    CHK_EQ(marker_offset, store.getLastMarkerOffset());

    CHK_Z(reopen(store));
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));

    // Remove all.
    for (auto& entry: model) CHK_Z(store.del(SizedBuf(entry.first)));
    model.clear();
    CHK_Z(store.commit());
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));
    return 0;
}

int seq_tree_option_test() {
    MemFileOps fops;
    PackedBtreeStoreOptions opt = make_options(fops);
    CHK_TRUE(opt.useSeqTree);

    // A new file without the sequence number tree.
    opt.useSeqTree = false;
    PackedBtreeStore store(opt);
    CHK_FALSE(store.hasSeqTree());
    CHK_Z(store.open(FILE_NAME));
    CHK_FALSE(store.hasSeqTree());

    Model model;
    for (size_t ii = 0; ii < 100; ++ii) {
        CHK_Z(set_model(store, model, make_key(ii), MetaValue{0, "", "v"}));
    }
    CHK_Z(store.del(SizedBuf(make_key(0))));
    model.erase(make_key(0));
    CHK_Z(store.commit());
    CHK_Z(verify_store(store, model));
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));

    // Not turned on by the option for an existing file.
    PackedBtreeStoreOptions opt_on = make_options(fops);
    PackedBtreeStore store_on(opt_on);
    CHK_Z(store.close());
    CHK_Z(store_on.open(FILE_NAME));
    CHK_FALSE(store_on.hasSeqTree());
    CHK_Z(verify_store(store_on, model));
    CHK_Z(set_model(store_on, model, make_key(1), MetaValue{0, "", "v2"}));
    CHK_Z(store_on.commit());
    CHK_Z(verify_store(store_on, model));
    CHK_Z(verify_seq_tree(fops, store_on, model));
    CHK_Z(verify_seq_lookup(store_on, model));
    CHK_Z(store_on.close());
    CHK_FALSE(store_on.hasSeqTree());

    // A new file with the sequence number tree, which is forced on for the
    // store without the option.
    fops.files.clear();
    model.clear();
    CHK_Z(store_on.open(FILE_NAME));
    CHK_TRUE(store_on.hasSeqTree());
    for (size_t ii = 0; ii < 100; ++ii) {
        CHK_Z(set_model(store_on, model, make_key(ii),
                        MetaValue{0, "", "v"}));
    }
    CHK_Z(store_on.commit());
    CHK_Z(store_on.close());

    CHK_Z(store.open(FILE_NAME));
    CHK_TRUE(store.hasSeqTree());
    CHK_Z(verify_seq_tree(fops, store, model));
    CHK_Z(verify_seq_lookup(store, model));
    CHK_Z(store.del(SizedBuf(make_key(0))));
    model.erase(make_key(0));
    CHK_Z(set_model(store, model, make_key(1), MetaValue{0, "", "v2"}));
    CHK_Z(store.commit());
    CHK_Z(verify_store(store, model));
    CHK_Z(verify_seq_tree(fops, store, model));
    return 0;
}

int seq_tree_failure_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops, 256));
    CHK_Z(store.open(FILE_NAME));

    Model committed_model;
    for (size_t ii = 0; ii < 300; ++ii) {
        CHK_Z(set_model(store, committed_model, make_key(ii * 2),
                        MetaValue{0, "", std::to_string(ii)}));
    }
    CHK_Z(store.commit());
    CHK_Z(reopen(store));

    // Fail at each write of commit (the key tree, the sequence number tree,
    // and the marker), or each read of commit (the sequence number tree
    // nodes to apply the changes to). Then modify keys of both the
    // committed and the failed ones before the retry.
    for (bool fail_reads: {false, true}) {
        size_t& before_failure = fail_reads ? fops.readsBeforeFailure
                                            : fops.writesBeforeFailure;
        size_t num_failures = 0;
        for (size_t ii = 0; ; ++ii) {
            Model model = committed_model;
            for (size_t jj = 0; jj < 50; ++jj) {
                size_t idx = (ii * 50 + jj) * 7 % 1000;
                CHK_Z(set_model(store, model, make_key(idx),
                                MetaValue{0, "m", "v"}));
            }

            before_failure = ii;
            PackedBtreeStatus s = store.commit();
            before_failure = SIZE_MAX;
            if (s) {
                CHK_Z(verify_seq_tree(fops, store, model));
                committed_model = model;
                CHK_Z(reopen(store));
                break;
            }
            CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
            num_failures++;

            // Remove some keys, and overwrite some others.
            size_t cnt = 0;
            for (auto it = model.begin(); it != model.end(); ++cnt) {
                if (cnt % 7 == 0) {
                    CHK_Z(store.del(SizedBuf(it->first)));
                    it = model.erase(it);
                    continue;
                }
                if (cnt % 5 == 0) {
                    CHK_Z(set_model(store, model, it->first,
                                    MetaValue{0, "", "retry"}));
                }
                ++it;
            }

            CHK_Z(store.commit());
            CHK_Z(verify_store(store, model));
            CHK_Z(verify_seq_tree(fops, store, model));
            committed_model = model;
            CHK_Z(reopen(store));
            CHK_Z(verify_seq_tree(fops, store, committed_model));
            CHK_Z(verify_seq_lookup(store, committed_model));
        }
        // Writes: key tree, sequence number tree, and the marker.
        // Reads: a path of the sequence number tree, at least.
        CHK_GTEQ(num_failures, (size_t)2);
    }
    return 0;
}

int read_failure_test() {
    MemFileOps fops;
    PackedBtreeStoreOptions opt = make_options(fops, 256);
    PackedBtreeStore store(opt);
    CHK_Z(store.open(FILE_NAME));

    Model model;
    for (size_t ii = 0; ii < 500; ++ii) {
        CHK_Z(set_model(store, model, make_key(ii),
                        MetaValue{ii + 1, "", std::to_string(ii)}));
    }
    CHK_Z(store.commit());
    CHK_Z(store.close());

    // Garbage after the last marker, so that open reads more than once.
    std::vector<uint8_t>& file = fops.files[FILE_NAME];
    file.resize(file.size() + 100000, 0xab);

    // Fail at each read of open.
    size_t num_failures = 0;
    for (size_t ii = 0; ; ++ii) {
        fops.readsBeforeFailure = ii;
        PackedBtreeStatus s = store.open(FILE_NAME);
        fops.readsBeforeFailure = SIZE_MAX;
        if (s) break;
        CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
        CHK_FALSE(store.isOpened());
        num_failures++;
    }
    CHK_GTEQ(num_failures, (size_t)3);
    CHK_Z(verify_store(store, model));

    // Fail at each read of get.
    num_failures = 0;
    std::string key = make_key(250);
    for (size_t ii = 0; ; ++ii) {
        fops.readsBeforeFailure = ii;
        PackedBtreeStatus s =
            store.get(SizedBuf(key), nullptr, nullptr, nullptr);
        fops.readsBeforeFailure = SIZE_MAX;
        if (s) break;
        CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
        num_failures++;
    }
    CHK_GTEQ(num_failures, (size_t)2);

    // Fail at each read of getSN: the sequence number tree, and then the
    // terminal node of the key tree.
    num_failures = 0;
    for (size_t ii = 0; ; ++ii) {
        fops.readsBeforeFailure = ii;
        SizedBuf key_out;
        PackedBtreeStatus s = store.getSN(251, &key_out, nullptr, nullptr);
        SizedBuf::Holder h_key(key_out);
        fops.readsBeforeFailure = SIZE_MAX;
        if (s) {
            CHK_EQ(key, key_out.toString());
            break;
        }
        CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
        CHK_EQ((size_t)0, key_out.size);
        num_failures++;
    }
    CHK_GTEQ(num_failures, (size_t)2);
    return 0;
}

int write_failure_test(bool use_seq_tree) {
    MemFileOps fops;
    PackedBtreeStoreOptions opt = make_options(fops, 256);
    opt.useSeqTree = use_seq_tree;
    PackedBtreeStore store(opt);
    CHK_Z(store.open(FILE_NAME));

    Model committed_model;
    for (size_t ii = 0; ii < 300; ++ii) {
        CHK_Z(set_model(store, committed_model, make_key(ii * 2),
                        MetaValue{ii + 1, "", std::to_string(ii)}));
    }
    CHK_Z(store.commit());

    // Fail at each write of commit, and then
    //   1) retry, or
    //   2) close without retry, as if it crashed.
    for (bool retry: {true, false}) {
        size_t num_failures = 0;
        for (size_t ii = 0; ; ++ii) {
            Model model = committed_model;
            for (size_t jj = 0; jj < 100; ++jj) {
                size_t idx = (ii * 100 + jj) * 7 % 1000;
                CHK_Z(set_model(store, model, make_key(idx),
                                MetaValue{0, "m", "v"}));
            }

            uint64_t prev_marker = store.getLastMarkerOffset();
            fops.writesBeforeFailure = ii;
            PackedBtreeStatus s = store.commit();
            fops.writesBeforeFailure = SIZE_MAX;
            if (s) {
                committed_model = model;
                CHK_Z(reopen(store));
                CHK_Z(verify_store(store, committed_model));
                CHK_Z(verify_seq_tree(fops, store, committed_model));
                CHK_Z(verify_seq_lookup(store, committed_model));
                break;
            }
            CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
            CHK_EQ(prev_marker, store.getLastMarkerOffset());
            num_failures++;

            if (retry) {
                CHK_Z(store.commit());
                CHK_GT(store.getLastMarkerOffset(), prev_marker);
                committed_model = model;
            }
            CHK_Z(reopen(store));
            CHK_Z(verify_store(store, committed_model));
            CHK_Z(verify_seq_tree(fops, store, committed_model));
        }
        // Including the marker.
        CHK_GTEQ(num_failures, (size_t)3);
    }
    return 0;
}

int sync_failure_test() {
    MemFileOps fops;
    PackedBtreeStore store(make_options(fops));
    CHK_Z(store.open(FILE_NAME));

    Model model_a;
    CHK_Z(set_model(store, model_a, "a", MetaValue{1, "", "va"}));
    CHK_Z(store.commit());

    // Before the marker: the marker is not written.
    Model model_b = model_a;
    CHK_Z(set_model(store, model_b, "b", MetaValue{2, "", "vb"}));
    uint64_t marker_a = store.getLastMarkerOffset();
    size_t file_size = fops.files[FILE_NAME].size();
    fops.syncsBeforeFailure = 0;
    CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, store.commit().getValue());
    fops.syncsBeforeFailure = SIZE_MAX;
    CHK_EQ(marker_a, store.getLastMarkerOffset());
    CHK_GT(fops.files[FILE_NAME].size(), file_size);
    CHK_GT(file_size + MARKER_SIZE, fops.files[FILE_NAME].size());

    // Retry writes the marker only.
    fops.resetCounters();
    CHK_Z(store.commit());
    CHK_EQ((size_t)1, fops.numWrites);
    CHK_Z(reopen(store));
    CHK_Z(verify_store(store, model_b));

    // After the marker: the marker has been written, so it is seen after
    // a crash, even though the commit failed.
    Model model_c = model_b;
    CHK_Z(set_model(store, model_c, "c", MetaValue{3, "", "vc"}));
    uint64_t marker_b = store.getLastMarkerOffset();
    fops.syncsBeforeFailure = 1;
    CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, store.commit().getValue());
    fops.syncsBeforeFailure = SIZE_MAX;
    CHK_EQ(marker_b, store.getLastMarkerOffset());

    // Retry writes another marker.
    CHK_Z(store.commit());
    uint64_t marker_c = store.getLastMarkerOffset();
    CHK_EQ(marker_c, fops.files[FILE_NAME].size() - MARKER_SIZE);
    CHK_Z(reopen(store));
    CHK_EQ(marker_c, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, model_c));

    // Crash without retry.
    Model model_d = model_c;
    CHK_Z(set_model(store, model_d, "d", MetaValue{4, "", "vd"}));
    fops.syncsBeforeFailure = 1;
    CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, store.commit().getValue());
    fops.syncsBeforeFailure = SIZE_MAX;
    CHK_Z(reopen(store));
    CHK_GT(store.getLastMarkerOffset(), marker_c);
    CHK_Z(verify_store(store, model_d));
    CHK_Z(verify_seq_tree(fops, store, model_d));
    CHK_Z(verify_seq_lookup(store, model_d));
    return 0;
}

int random_ops_test(bool use_seq_tree) {
    MemFileOps fops;
    PackedBtreeStoreOptions opt = make_options(fops, 512);
    opt.useSeqTree = use_seq_tree;
    PackedBtreeStore store(opt);
    CHK_Z(store.open(FILE_NAME));

    Model model;
    Model committed_model;
    uint64_t committed_seq_num = 0;
    std::vector<std::string> keys;
    for (size_t ii = 0; ii < 3000; ++ii) keys.push_back(make_key(ii));

    std::mt19937 rng(1234);
    size_t num_crashes = 0;
    size_t num_retries = 0;
    for (size_t ii = 0; ii < 30000; ++ii) {
        const std::string& key = keys[rng() % keys.size()];
        switch (rng() % 4) {
        case 0:
        case 1: {
            MetaValue mv{0,
                         (rng() % 2) ? std::string(rng() % 8, 'm') : "",
                         (rng() % 4) ? "" : std::to_string(rng())};
            uint64_t last_seq_num = store.getLastSeqNum();
            switch (rng() % 5) {
            case 0: {
                // Not bigger than the last one.
                uint64_t seq_num = rng() % (last_seq_num + 1);
                CHK_EQ(PackedBtreeStatus::INVALID_SEQNUM,
                       store.set(SizedBuf(key), seq_num, SizedBuf(mv.meta),
                                 SizedBuf(mv.value)).getValue());
                CHK_EQ(last_seq_num, store.getLastSeqNum());
                break;
            }
            case 1:
                // Explicit, with a gap.
                mv.seqNum = last_seq_num + 1 + rng() % 10;
                CHK_Z(set_model(store, model, key, mv));
                CHK_EQ(mv.seqNum, store.getLastSeqNum());
                break;
            default:
                CHK_Z(set_model(store, model, key, mv));
                CHK_EQ(last_seq_num + 1, store.getLastSeqNum());
                break;
            }
            break;
        }
        case 2: {
            PackedBtreeStatus s = store.del(SizedBuf(key));
            if (model.erase(key)) {
                CHK_Z(s);
            } else {
                CHK_EQ(PackedBtreeStatus::KEY_NOT_FOUND, s.getValue());
            }
            break;
        }
        default: {
            uint64_t seq_num_out = 0;
            PackedBtreeStatus s =
                store.get(SizedBuf(key), &seq_num_out, nullptr, nullptr);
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

        if ((ii + 1) % 1000 != 0) continue;

        // Fail in the middle of commit from time to time, and then
        // retry, or crash and lose uncommitted changes.
        fops.writesBeforeFailure = rng() % 20;
        PackedBtreeStatus s = store.commit();
        fops.writesBeforeFailure = SIZE_MAX;
        if (!s) {
            CHK_EQ(PackedBtreeStatus::FILE_IO_ERROR, s.getValue());
            if (rng() % 2) {
                CHK_Z(store.commit());
                num_retries++;
            } else {
                // Uncommitted sequence numbers are lost too.
                CHK_Z(reopen(store));
                CHK_EQ(committed_seq_num, store.getLastSeqNum());
                model = committed_model;
                num_crashes++;
            }
        }
        committed_model = model;
        committed_seq_num = store.getLastSeqNum();
        CHK_Z(verify_store(store, committed_model));
        CHK_Z(verify_seq_tree(fops, store, committed_model));

        if ((ii + 1) % 4000 == 0) {
            CHK_Z(reopen(store));
            CHK_EQ(committed_seq_num, store.getLastSeqNum());
            CHK_Z(verify_store(store, committed_model));
            CHK_Z(verify_seq_tree(fops, store, committed_model));
            CHK_Z(verify_seq_lookup(store, committed_model));
        }
    }
    CHK_GT(num_retries, (size_t)0);
    CHK_GT(num_crashes, (size_t)0);
    return 0;
}

int posix_file_test() {
    std::string filename;
    TEST_SUITE_PREPARE_PATH(filename);

    FileOpsPosix fops;
    PackedBtreeStoreOptions opt;
    opt.fileOps = &fops;
    PackedBtreeStore store(opt);
    CHK_Z(store.open(filename));

    Model model;
    for (size_t ii = 0; ii < 10000; ++ii) {
        CHK_Z(set_model(store, model, make_key(ii),
                        MetaValue{ii + 1, "m", "v" + std::to_string(ii)}));
    }
    CHK_Z(store.commit());
    CHK_Z(store.close());

    CHK_Z(store.open(filename));
    CHK_Z(verify_store(store, model));
    for (size_t ii = 0; ii < 10000; ii += 3) {
        CHK_Z(store.del(SizedBuf(make_key(ii))));
        model.erase(make_key(ii));
    }
    CHK_Z(store.commit());
    uint64_t marker_offset = store.getLastMarkerOffset();
    CHK_EQ((uint64_t)0, marker_offset % MARKER_SIZE);
    CHK_Z(store.close());

    CHK_Z(store.open(filename));
    CHK_EQ(marker_offset, store.getLastMarkerOffset());
    CHK_Z(verify_store(store, model));
    CHK_Z(store.close());

    TEST_SUITE_CLEANUP_PATH();
    return 0;
}

} // namespace packed_btree_store_test
using namespace packed_btree_store_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.doTest("empty store test", empty_store_test);
    ts.doTest("marker format test", marker_format_test);
    ts.doTest("set del get test", set_del_get_test);
    ts.doTest("multi level test", multi_level_test);
    ts.doTest("iterator test", iterator_test);
    ts.doTest("iterator read failure test", iterator_read_failure_test);
    ts.doTest("seq iterator test", seq_iterator_test);
    ts.doTest("corrupted seq tree test", corrupted_seq_tree_test);
    ts.doTest("big node test", big_node_test);
    ts.doTest("seq num test", seq_num_test);
    ts.doTest("backward scan test", backward_scan_test);
    ts.doTest("invalid marker test", invalid_marker_test);
    ts.doTest("seq tree test", seq_tree_test);
    ts.doTest("seq tree option test", seq_tree_option_test);
    ts.doTest("seq tree failure test", seq_tree_failure_test);
    ts.doTest("read failure test", read_failure_test);
    ts.doTest("write failure test", write_failure_test,
              TestRange<bool>({true, false}));
    ts.doTest("sync failure test", sync_failure_test);
    ts.doTest("random ops test", random_ops_test,
              TestRange<bool>({true, false}));
    ts.doTest("posix file test", posix_file_test);

    return 0;
}

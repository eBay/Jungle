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

#include "packed_btree.h"
#include "packed_btree_store.h"

#include <assert.h>

namespace jungle {

// Index in the given node to start from:
//   non-terminal: the child where `key` belongs, or the first (`forward`)
//                 or last child if `key` is `nullptr`.
//   terminal:     the first key >= `key` if `forward`, or one past the last
//                 key <= `key` otherwise. If `key` is `nullptr`, the first
//                 key, or one past the last key.
static PackedBtreeStatus select_idx(const PackedBtreeNode& node,
                                    const SizedBuf* key,
                                    bool forward,
                                    size_t& idx_out)
{
    size_t num_keys = node.getNumBinaryKeys();
    if (node.getHeight() == 1) {
        if (key) {
            idx_out = forward ? node.lowerBound(*key) : node.upperBound(*key);
        } else {
            idx_out = forward ? 0 : num_keys;
        }
        return PackedBtreeStatus::OK;
    }

    // A non-terminal node cannot be empty.
    if (!num_keys) return PackedBtreeStatus::CORRUPTED_NODE;
    if (key) {
        size_t upper = node.upperBound(*key);
        idx_out = upper ? upper - 1 : 0;
    } else {
        idx_out = forward ? 0 : num_keys - 1;
    }
    return PackedBtreeStatus::OK;
}

static std::string key_at(const PackedBtreeNode& node, size_t idx) {
    std::string key;
    PackedBtreeStatus s = node.getAt(idx, &key, nullptr, nullptr, nullptr);
    (void)s;
    assert(s);
    return key;
}

// === PackedBtree::Iterator =================================================

PackedBtree::Iterator::Iterator()
    : tree(nullptr)
    , hasEndKey(false)
    {}

PackedBtree::Iterator::~Iterator() {
    close();
}

PackedBtreeStatus PackedBtree::Iterator::init(PackedBtree* btree,
                                              const SizedBuf& start_key,
                                              const SizedBuf& end_key)
{
    close();
    if (!btree) return PackedBtreeStatus::INVALID_PARAMETERS;

    tree = btree;
    // Snapshot: later commits replace the committed root of the tree,
    // but this one is kept as it is.
    root = btree->committedRoot;
    startKey = start_key.toString();
    endKey = end_key.toString();
    hasEndKey = !end_key.empty();

    PackedBtreeStatus s = gotoBegin();
    if (!s) {
        close();
        return s;
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::descend(Path& path,
                                                 const SizedBuf* key,
                                                 bool forward)
{
    // From the node at the end of `path`, whose index is already set,
    // down to a terminal node.
    while (path.back().node->getHeight() > 1) {
        const Level& parent = path.back();
        std::shared_ptr<PackedBtreeNode> child(new PackedBtreeNode());
        PackedBtreeStatus s =
            tree->readChildAt(*parent.node, parent.idx, *child);
        if (!s) return s;

        Level level;
        level.node = child;
        s = select_idx(*child, key, forward, level.idx);
        if (!s) return s;
        path.push_back(std::move(level));
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::locate(const SizedBuf* key,
                                                bool forward,
                                                Path& path_out)
{
    path_out.clear();
    // Never committed.
    if (!root) return PackedBtreeStatus::OUT_OF_RANGE;

    Level level;
    level.node = root;
    PackedBtreeStatus s = select_idx(*root, key, forward, level.idx);
    if (!s) return s;
    path_out.push_back(std::move(level));
    return descend(path_out, key, forward);
}

PackedBtreeStatus PackedBtree::Iterator::normalizeForward(Path& path) {
    // If the index of the terminal node is past its last key, move to the
    // first key of the next terminal node. Terminal nodes can be empty,
    // as nodes are never merged.
    while (path.back().idx >= path.back().node->getNumBinaryKeys()) {
        // Go up to the nearest node that has a next child.
        do {
            path.pop_back();
            if (path.empty()) return PackedBtreeStatus::OUT_OF_RANGE;
        } while (path.back().idx + 1 >= path.back().node->getNumBinaryKeys());

        path.back().idx++;
        PackedBtreeStatus s = descend(path, nullptr, true);
        if (!s) return s;
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::normalizeBackward(Path& path) {
    // The index of the terminal node is one past the key to move to.
    // If it is 0, move to the last key of the previous terminal node.
    while (path.back().idx == 0) {
        // Go up to the nearest node that has a previous child.
        do {
            path.pop_back();
            if (path.empty()) return PackedBtreeStatus::OUT_OF_RANGE;
        } while (path.back().idx == 0);

        path.back().idx--;
        PackedBtreeStatus s = descend(path, nullptr, false);
        if (!s) return s;
    }
    path.back().idx--;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::seekInRange(const SizedBuf* key,
                                                     bool forward,
                                                     bool& found_out)
{
    // If `forward`, the first key >= max(`key`, start key).
    // Otherwise, the last key <= min(`key`, end key).
    // `key` can be `nullptr`, which means the first or last key in the range.
    found_out = false;
    SizedBuf start_key(startKey);
    SizedBuf end_key(endKey);
    const SizedBuf* target = key;
    if (forward) {
        if (!key || SizedBuf::cmp(*key, start_key) < 0) target = &start_key;
    } else if (hasEndKey) {
        if (!key || SizedBuf::cmp(*key, end_key) > 0) target = &end_key;
    }

    Path new_path;
    PackedBtreeStatus s = locate(target, forward, new_path);
    if (s) {
        s = forward ? normalizeForward(new_path)
                    : normalizeBackward(new_path);
    }
    if (s == PackedBtreeStatus::OUT_OF_RANGE) return PackedBtreeStatus::OK;
    if (!s) return s;

    const Level& leaf = new_path.back();
    std::string found_key = key_at(*leaf.node, leaf.idx);
    if (forward ? afterEnd(found_key) : beforeStart(found_key)) {
        return PackedBtreeStatus::OK;
    }
    path.swap(new_path);
    found_out = true;
    return PackedBtreeStatus::OK;
}

bool PackedBtree::Iterator::afterEnd(const std::string& key) const {
    return hasEndKey && key > endKey;
}

bool PackedBtree::Iterator::beforeStart(const std::string& key) const {
    return key < startKey;
}

PackedBtreeStatus PackedBtree::Iterator::get(SizedBuf* key_out,
                                             uint64_t* seq_num_out,
                                             SizedBuf* meta_out,
                                             SizedBuf* value_out)
{
    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;
    if (path.empty()) return PackedBtreeStatus::KEY_NOT_FOUND;

    const Level& leaf = path.back();
    std::string key;
    SizedBuf meta, value;
    PackedBtreeStatus s = leaf.node->getAt(leaf.idx,
                                           key_out ? &key : nullptr,
                                           seq_num_out, &meta, &value);
    if (!s) return s;

    if (key_out) key_out->alloc(key);
    if (meta_out) meta_out->alloc(meta);
    if (value_out) value_out->alloc(value);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::getMeta(SizedBuf* key_out,
                                                 uint64_t* seq_num_out,
                                                 SizedBuf* meta_out,
                                                 size_t* value_size_out)
{
    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;
    if (path.empty()) return PackedBtreeStatus::KEY_NOT_FOUND;

    const Level& leaf = path.back();
    std::string key;
    SizedBuf meta, value;
    PackedBtreeStatus s = leaf.node->getAt(leaf.idx,
                                           key_out ? &key : nullptr,
                                           seq_num_out, &meta, &value);
    if (!s) return s;

    if (key_out) key_out->alloc(key);
    if (meta_out) meta_out->alloc(meta);
    if (value_size_out) *value_size_out = value.size;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::prev() {
    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;
    if (path.empty()) return PackedBtreeStatus::OUT_OF_RANGE;

    // Within the same terminal node.
    Level& leaf = path.back();
    if (leaf.idx > 0) {
        if (beforeStart(key_at(*leaf.node, leaf.idx - 1))) {
            return PackedBtreeStatus::OUT_OF_RANGE;
        }
        leaf.idx--;
        return PackedBtreeStatus::OK;
    }

    // Otherwise, on a copy of the path, so that the cursor stays
    // where it was if it fails.
    Path new_path = path;
    PackedBtreeStatus s = normalizeBackward(new_path);
    if (!s) return s;
    const Level& new_leaf = new_path.back();
    if (beforeStart(key_at(*new_leaf.node, new_leaf.idx))) {
        return PackedBtreeStatus::OUT_OF_RANGE;
    }
    path.swap(new_path);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::next() {
    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;
    if (path.empty()) return PackedBtreeStatus::OUT_OF_RANGE;

    // Within the same terminal node.
    Level& leaf = path.back();
    if (leaf.idx + 1 < leaf.node->getNumBinaryKeys()) {
        if (afterEnd(key_at(*leaf.node, leaf.idx + 1))) {
            return PackedBtreeStatus::OUT_OF_RANGE;
        }
        leaf.idx++;
        return PackedBtreeStatus::OK;
    }

    // Otherwise, on a copy of the path, same as `prev()`.
    Path new_path = path;
    new_path.back().idx++;
    PackedBtreeStatus s = normalizeForward(new_path);
    if (!s) return s;
    const Level& new_leaf = new_path.back();
    if (afterEnd(key_at(*new_leaf.node, new_leaf.idx))) {
        return PackedBtreeStatus::OUT_OF_RANGE;
    }
    path.swap(new_path);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::seek(const SizedBuf& key,
                                              SeekOption opt)
{
    if (key.empty()) return gotoBegin();

    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;

    bool forward = (opt == GREATER);
    bool found = false;
    PackedBtreeStatus s = seekInRange(&key, forward, found);
    if (!s) return s;
    if (!found) {
        // No such key in the range: the last key for `GREATER`,
        // and the first key for `SMALLER`.
        s = seekInRange(nullptr, !forward, found);
        if (!s) return s;
    }
    if (!found) return PackedBtreeStatus::OUT_OF_RANGE;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::Iterator::gotoBegin() {
    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;

    // If the range is empty, there is nothing to do.
    bool found = false;
    return seekInRange(nullptr, true, found);
}

PackedBtreeStatus PackedBtree::Iterator::gotoEnd() {
    if (!tree) return PackedBtreeStatus::NOT_INITIALIZED;

    bool found = false;
    return seekInRange(nullptr, false, found);
}

PackedBtreeStatus PackedBtree::Iterator::close() {
    tree = nullptr;
    root.reset();
    startKey.clear();
    endKey.clear();
    hasEndKey = false;
    path.clear();
    return PackedBtreeStatus::OK;
}

// === PackedBtreeStore::Iterator ============================================

static PackedBtree::Iterator::SeekOption to_tree_seek_opt(
    PackedBtreeStore::Iterator::SeekOption opt)
{
    return (opt == PackedBtreeStore::Iterator::GREATER)
           ? PackedBtree::Iterator::GREATER
           : PackedBtree::Iterator::SMALLER;
}

PackedBtreeStore::Iterator::Iterator()
    : mode(NONE)
    , store(nullptr)
    , seqNodeOffset(PackedBtree::INVALID_OFFSET)
    {}

PackedBtreeStore::Iterator::~Iterator() {
    close();
}

PackedBtreeStatus PackedBtreeStore::Iterator::init(PackedBtreeStore* store,
                                                   const SizedBuf& start_key,
                                                   const SizedBuf& end_key)
{
    close();
    if (!store) return PackedBtreeStatus::INVALID_PARAMETERS;
    if (!store->isOpened()) return PackedBtreeStatus::NOT_OPENED;
    PackedBtreeStatus s =
        keyItr.init(store->trees[KEY_TREE].get(), start_key, end_key);
    if (!s) return s;
    mode = BY_KEY;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::Iterator::initSN(PackedBtreeStore* store,
                                                     uint64_t min_seq,
                                                     uint64_t max_seq)
{
    close();
    if (!store) return PackedBtreeStatus::INVALID_PARAMETERS;
    if (!store->isOpened()) return PackedBtreeStatus::NOT_OPENED;
    if (!store->hasSeqTree()) return PackedBtreeStatus::NO_SEQ_TREE;

    uint8_t min_buf[MAX_UVAR_SIZE];
    uint8_t max_buf[MAX_UVAR_SIZE];
    PackedBtreeStatus s =
        seqItr.init(store->trees[SEQ_TREE].get(),
                    encodeSeqKey(min_seq, min_buf),
                    encodeSeqKey(max_seq, max_buf));
    if (!s) return s;
    mode = BY_SEQ;
    this->store = store;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::Iterator::get(SizedBuf* key_out,
                                                  uint64_t* seq_num_out,
                                                  SizedBuf* meta_out,
                                                  SizedBuf* value_out)
{
    if (mode == BY_SEQ) {
        return getSeqRecord(key_out, seq_num_out, meta_out, value_out,
                            nullptr);
    }
    return keyItr.get(key_out, seq_num_out, meta_out, value_out);
}

PackedBtreeStatus PackedBtreeStore::Iterator::getMeta(SizedBuf* key_out,
                                                      uint64_t* seq_num_out,
                                                      SizedBuf* meta_out,
                                                      size_t* value_size_out)
{
    if (mode == BY_SEQ) {
        return getSeqRecord(key_out, seq_num_out, meta_out, nullptr,
                            value_size_out);
    }
    return keyItr.getMeta(key_out, seq_num_out, meta_out, value_size_out);
}

PackedBtreeStatus PackedBtreeStore::Iterator::prev() {
    if (mode == BY_SEQ) return seqItr.prev();
    return keyItr.prev();
}

PackedBtreeStatus PackedBtreeStore::Iterator::next() {
    if (mode == BY_SEQ) return seqItr.next();
    return keyItr.next();
}

PackedBtreeStatus PackedBtreeStore::Iterator::seek(const SizedBuf& key,
                                                   SeekOption opt)
{
    if (mode == BY_SEQ) return PackedBtreeStatus::INVALID_PARAMETERS;
    return keyItr.seek(key, to_tree_seek_opt(opt));
}

PackedBtreeStatus PackedBtreeStore::Iterator::seekSN(uint64_t seqnum,
                                                     SeekOption opt)
{
    if (mode == BY_KEY) return PackedBtreeStatus::INVALID_PARAMETERS;
    uint8_t buf[MAX_UVAR_SIZE];
    return seqItr.seek(encodeSeqKey(seqnum, buf), to_tree_seek_opt(opt));
}

PackedBtreeStatus PackedBtreeStore::Iterator::gotoBegin() {
    if (mode == BY_SEQ) return seqItr.gotoBegin();
    return keyItr.gotoBegin();
}

PackedBtreeStatus PackedBtreeStore::Iterator::gotoEnd() {
    if (mode == BY_SEQ) return seqItr.gotoEnd();
    return keyItr.gotoEnd();
}

PackedBtreeStatus PackedBtreeStore::Iterator::close() {
    keyItr.close();
    seqItr.close();
    mode = NONE;
    store = nullptr;
    seqNodeOffset = PackedBtree::INVALID_OFFSET;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::Iterator::getSeqRecord(
    SizedBuf* key_out,
    uint64_t* seq_num_out,
    SizedBuf* meta_out,
    SizedBuf* value_out,
    size_t* value_size_out)
{
    SizedBuf seq_key, seq_value;
    PackedBtreeStatus s = seqItr.get(&seq_key, nullptr, nullptr, &seq_value);
    if (!s) return s;
    SizedBuf::Holder h_seq_key(seq_key);
    SizedBuf::Holder h_seq_value(seq_value);

    size_t idx = 0;
    s = store->readSeqRecord(seq_key, seq_value, seqNode, seqNodeOffset, idx);
    if (!s) return s;

    std::string key;
    SizedBuf meta, value;
    s = seqNode.getAt(idx, key_out ? &key : nullptr, seq_num_out,
                      &meta, &value);
    if (!s) return s;

    if (key_out) key_out->alloc(key);
    if (meta_out) meta_out->alloc(meta);
    if (value_out) value_out->alloc(value);
    if (value_size_out) *value_size_out = value.size;
    return PackedBtreeStatus::OK;
}

} // namespace jungle

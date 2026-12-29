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

namespace jungle {

static const size_t MAX_OFFSET_SIZE = 8;

// Child offset in the value of a non-terminal node: big endian without
// leading zero bytes, so that offset 0 is an empty value.
static SizedBuf encode_offset(uint64_t offset,
                              uint8_t (&buf)[MAX_OFFSET_SIZE])
{
    size_t len = 0;
    for (uint64_t val = offset; val; val >>= 8) len++;
    for (size_t ii = 0; ii < len; ++ii) {
        buf[ii] = (offset >> (8 * (len - 1 - ii))) & 0xff;
    }
    return SizedBuf(len, buf);
}

// Offset of a child that has not been appended yet, set at commit.
// The longest one, so that the node size is not underestimated.
static SizedBuf unset_offset() {
    static uint8_t buf[MAX_OFFSET_SIZE] = {
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
    };
    return SizedBuf(MAX_OFFSET_SIZE, buf);
}

static bool decode_offset(const SizedBuf& value, uint64_t& offset_out) {
    if (value.size > MAX_OFFSET_SIZE) return false;
    uint64_t offset = 0;
    for (size_t ii = 0; ii < value.size; ++ii) {
        offset = (offset << 8) | value.data[ii];
    }
    offset_out = offset;
    return true;
}

// Find the child of the given non-terminal node where `key` belongs:
// the one whose separator key is the largest one <= `key`, or the first
// one if `key` is smaller than all separator keys.
//
// If `latest` is true, uncommitted entries are also seen, for the writer.
// Otherwise, only committed entries are seen, for readers.
static PackedBtreeStatus find_child(const PackedBtreeNode& node,
                                    const SizedBuf& key,
                                    bool latest,
                                    std::string& sep_key_out,
                                    uint64_t& offset_out)
{
    SizedBuf value;
    PackedBtreeStatus s =
        latest
        ? node.getFloorLatest(key, &sep_key_out, nullptr, nullptr, &value)
        : node.getFloor(key, &sep_key_out, nullptr, nullptr, &value);
    if (s == PackedBtreeStatus::KEY_NOT_FOUND) {
        s = latest
            ? node.getFirstLatest(&sep_key_out, nullptr, nullptr, &value)
            : node.getFirst(&sep_key_out, nullptr, nullptr, &value);
    }
    // A non-terminal node cannot be empty.
    if (s == PackedBtreeStatus::KEY_NOT_FOUND) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }
    if (!s) return s;

    if (!decode_offset(value, offset_out)) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }
    return PackedBtreeStatus::OK;
}

PackedBtree::PackedBtree(const PackedBtreeOptions& options)
    : opt(options)
    , root(new MemNode())
    , rootDirty(true)
    {}

PackedBtree::~PackedBtree() {}

PackedBtreeStatus PackedBtree::open(uint64_t root_offset) {
    std::unique_ptr<PackedBtreeNode> new_committed_root(new PackedBtreeNode());
    PackedBtreeStatus s =
        opt.fileOps->read(root_offset, *new_committed_root);
    if (!s) return s;

    // The writer starts from the same root.
    std::unique_ptr<MemNode> new_root(new MemNode());
    s = new_root->node.decode(new_committed_root->getBinary());
    if (!s) return s;

    committedRoot = std::move(new_committed_root);
    root = std::move(new_root);
    header.rootOffset = root_offset;
    rootDirty = false;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::findTerminal(const SizedBuf& key,
                                            std::vector<PathStep>& path_out)
{
    path_out.clear();
    path_out.emplace_back();
    path_out.back().memNode = root.get();

    while (path_out.back().memNode->node.getHeight() > 1) {
        MemNode* parent = path_out.back().memNode;
        PathStep step;
        uint64_t child_offset = 0;
        PackedBtreeStatus s =
            find_child(parent->node, key, true, step.sepKey, child_offset);
        if (!s) return s;

        auto dirty = parent->dirtyChildren.find(step.sepKey);
        if (dirty != parent->dirtyChildren.end()) {
            step.memNode = dirty->second.get();
        } else {
            step.loaded.reset(new MemNode());
            s = opt.fileOps->read(child_offset, step.loaded->node);
            if (!s) return s;
            step.memNode = step.loaded.get();
        }

        // Also guarantees that the traversal ends.
        if (step.memNode->node.getHeight() !=
                parent->node.getHeight() - 1) {
            return PackedBtreeStatus::CORRUPTED_NODE;
        }
        path_out.push_back(std::move(step));
    }
    return PackedBtreeStatus::OK;
}

void PackedBtree::markDirty(std::vector<PathStep>& path) {
    // Keep the nodes read from the file in memory, so that they are not
    // read again until the next commit.
    for (size_t ii = 1; ii < path.size(); ++ii) {
        if (!path[ii].loaded) continue;
        path[ii - 1].memNode->dirtyChildren[path[ii].sepKey] =
            std::move(path[ii].loaded);
    }
    rootDirty = true;
}

PackedBtreeStatus PackedBtree::splitIfNeeded(std::vector<PathStep>& path) {
    // From the terminal node, as a split adds a new entry to the parent.
    for (size_t ii = path.size(); ii-- > 0; ) {
        MemNode& mem_node = *path[ii].memNode;
        PackedBtreeNode& node = mem_node.node;
        size_t max_size = (node.getHeight() > 1)
                          ? opt.maxNonTerminalNodeSize
                          : opt.maxTerminalNodeSize;
        if (node.getEstimatedSize() <= max_size || node.getNumKeys() < 2) {
            break;
        }
        // The root cannot grow any more.
        if (ii == 0 && node.getHeight() == UINT8_MAX) break;

        std::unique_ptr<MemNode> right(new MemNode());
        std::string middle_key;
        PackedBtreeStatus s = node.split(right->node, middle_key);
        if (!s) return s;

        // Dirty children follow their entries.
        auto child = mem_node.dirtyChildren.lower_bound(middle_key);
        while (child != mem_node.dirtyChildren.end()) {
            right->dirtyChildren.insert(
                mem_node.dirtyChildren.extract(child++));
        }

        if (ii == 0) {
            return growRoot(std::move(right), middle_key);
        }
        s = addToParent(*path[ii - 1].memNode, std::move(right), middle_key);
        if (!s) return s;
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::lowerSepKeys(std::vector<PathStep>& path,
                                            const SizedBuf& key)
{
    // A key smaller than the separator key can come only through the first
    // child. Replace the separator key with it, so that the separator key
    // stays equal to or smaller than all keys of the child.
    std::string new_sep_key = key.toString();
    for (size_t ii = 1; ii < path.size(); ++ii) {
        if (path[ii].sepKey <= new_sep_key) continue;

        MemNode& parent = *path[ii - 1].memNode;
        const std::string& old_sep_key = path[ii].sepKey;
        SizedBuf value;
        PackedBtreeStatus s = parent.node.getLatest(SizedBuf(old_sep_key),
                                                    nullptr, nullptr, &value);
        if (!s) return s;
        std::string value_copy = value.toString();
        s = parent.node.remove(SizedBuf(old_sep_key));
        if (!s) return s;
        s = parent.node.insert(SizedBuf(new_sep_key), 0,
                               SizedBuf(), SizedBuf(value_copy));
        if (!s) return s;

        auto child = parent.dirtyChildren.extract(old_sep_key);
        if (child.empty()) return PackedBtreeStatus::ERROR;
        child.key() = new_sep_key;
        parent.dirtyChildren.insert(std::move(child));
        path[ii].sepKey = new_sep_key;
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::addToParent(MemNode& parent,
                                           std::unique_ptr<MemNode> right,
                                           const std::string& middle_key)
{
    // Since the separator key of the split node is equal to or smaller than
    // its first key, the middle key is always bigger than that.
    PackedBtreeStatus s = parent.node.insert(SizedBuf(middle_key), 0,
                                             SizedBuf(), unset_offset());
    if (!s) return s;
    parent.dirtyChildren[middle_key] = std::move(right);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::growRoot(std::unique_ptr<MemNode> right,
                                        const std::string& middle_key)
{
    std::string left_key;
    PackedBtreeStatus s =
        root->node.getFirstLatest(&left_key, nullptr, nullptr, nullptr);
    if (!s) return s;

    std::unique_ptr<MemNode> new_root(new MemNode());
    s = new_root->node.setHeight(root->node.getHeight() + 1);
    if (!s) return s;

    s = new_root->node.insert(SizedBuf(left_key), 0,
                              SizedBuf(), unset_offset());
    if (!s) return s;
    s = new_root->node.insert(SizedBuf(middle_key), 0,
                              SizedBuf(), unset_offset());
    if (!s) return s;

    new_root->dirtyChildren[left_key] = std::move(root);
    new_root->dirtyChildren[middle_key] = std::move(right);
    root = std::move(new_root);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::insert(const SizedBuf& key,
                                      uint64_t seq_num,
                                      const SizedBuf& meta,
                                      const SizedBuf& value)
{
    std::vector<PathStep> path;
    PackedBtreeStatus s = findTerminal(key, path);
    if (!s) return s;

    s = path.back().memNode->node.insert(key, seq_num, meta, value);
    if (!s) return s;

    markDirty(path);
    s = lowerSepKeys(path, key);
    if (!s) return s;
    return splitIfNeeded(path);
}

PackedBtreeStatus PackedBtree::update(const SizedBuf& key,
                                      uint64_t seq_num,
                                      const SizedBuf* meta,
                                      const SizedBuf* value)
{
    std::vector<PathStep> path;
    PackedBtreeStatus s = findTerminal(key, path);
    if (!s) return s;

    s = path.back().memNode->node.update(key, seq_num, meta, value);
    if (!s) return s;

    markDirty(path);
    return splitIfNeeded(path);
}

PackedBtreeStatus PackedBtree::upsert(const SizedBuf& key,
                                      uint64_t seq_num,
                                      const SizedBuf& meta,
                                      const SizedBuf& value,
                                      bool* modified_out,
                                      uint64_t* prev_seq_num_out)
{
    if (modified_out) *modified_out = false;

    std::vector<PathStep> path;
    PackedBtreeStatus s = findTerminal(key, path);
    if (!s) return s;

    PackedBtreeNode& node = path.back().memNode->node;
    uint64_t prev_seq_num = 0;
    s = node.getLatest(key, &prev_seq_num, nullptr, nullptr);
    bool exists = s.ok();
    if (exists) {
        s = node.update(key, seq_num, &meta, &value);
    } else if (s == PackedBtreeStatus::KEY_NOT_FOUND) {
        prev_seq_num = 0;
        s = node.insert(key, seq_num, meta, value);
    }
    if (!s) return s;

    markDirty(path);
    if (modified_out) *modified_out = true;
    if (prev_seq_num_out) *prev_seq_num_out = prev_seq_num;
    if (!exists) {
        s = lowerSepKeys(path, key);
        if (!s) return s;
    }
    return splitIfNeeded(path);
}

PackedBtreeStatus PackedBtree::remove(const SizedBuf& key,
                                      uint64_t* prev_seq_num_out)
{
    std::vector<PathStep> path;
    PackedBtreeStatus s = findTerminal(key, path);
    if (!s) return s;

    PackedBtreeNode& node = path.back().memNode->node;
    uint64_t prev_seq_num = 0;
    s = node.getLatest(key, &prev_seq_num, nullptr, nullptr);
    if (!s) return s;
    s = node.remove(key);
    if (!s) return s;

    markDirty(path);
    if (prev_seq_num_out) *prev_seq_num_out = prev_seq_num;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::get(const SizedBuf& key,
                                   uint64_t* seq_num_out,
                                   SizedBuf* meta_out,
                                   SizedBuf* value_out)
{
    // Never committed.
    if (!committedRoot) return PackedBtreeStatus::KEY_NOT_FOUND;

    // Start from the committed root, and read the committed children from
    // the file. Nodes of the writer in memory are not used, since they may
    // have uncommitted changes.
    const PackedBtreeNode* node = committedRoot.get();
    std::unique_ptr<PackedBtreeNode> loaded;
    while (node->getHeight() > 1) {
        std::string sep_key;
        uint64_t child_offset = 0;
        PackedBtreeStatus s =
            find_child(*node, key, false, sep_key, child_offset);
        if (!s) return s;

        std::unique_ptr<PackedBtreeNode> child(new PackedBtreeNode());
        s = readChild(*node, child_offset, *child);
        if (!s) return s;
        loaded = std::move(child);
        node = loaded.get();
    }

    SizedBuf meta, value;
    PackedBtreeStatus s = node->get(key, seq_num_out, &meta, &value);
    if (!s) return s;

    // The node may be freed on return, so copy them.
    if (meta_out) meta_out->alloc(meta);
    if (value_out) value_out->alloc(value);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::readChild(const PackedBtreeNode& parent,
                                         uint64_t offset,
                                         PackedBtreeNode& child_out) const
{
    PackedBtreeStatus s = opt.fileOps->read(offset, child_out);
    if (!s) return s;
    // Also guarantees that the traversal ends.
    if (child_out.getHeight() != parent.getHeight() - 1) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::readChildAt(const PackedBtreeNode& parent,
                                           size_t idx,
                                           PackedBtreeNode& child_out) const
{
    SizedBuf value;
    PackedBtreeStatus s = parent.getAt(idx, nullptr, nullptr, nullptr, &value);
    if (!s) return s;

    uint64_t offset = 0;
    if (!decode_offset(value, offset)) {
        return PackedBtreeStatus::CORRUPTED_NODE;
    }
    return readChild(parent, offset, child_out);
}

PackedBtreeStatus PackedBtree::commitNode(
    MemNode& mem_node,
    uint64_t after_seq_num,
    std::vector<RecordLocation>* new_records,
    uint64_t& offset_out)
{
    // Children first, to reflect their new offsets in this node.
    for (auto& entry: mem_node.dirtyChildren) {
        uint64_t child_offset = 0;
        PackedBtreeStatus s = commitNode(*entry.second, after_seq_num,
                                         new_records, child_offset);
        if (!s) return s;

        uint8_t buf[MAX_OFFSET_SIZE];
        SizedBuf offset_buf = encode_offset(child_offset, buf);
        s = mem_node.node.update(SizedBuf(entry.first), 0,
                                 nullptr, &offset_buf);
        if (!s) return s;
    }

    SizedBuf encoded;
    PackedBtreeStatus s = mem_node.node.encode(encoded);
    if (!s) return s;
    s = opt.fileOps->append(encoded, offset_out);
    if (!s) return s;

    if (!new_records || mem_node.node.getHeight() > 1) {
        return PackedBtreeStatus::OK;
    }
    for (size_t ii = 0; ii < mem_node.node.getNumBinaryKeys(); ++ii) {
        uint64_t seq_num = 0;
        s = mem_node.node.getAt(ii, nullptr, &seq_num, nullptr, nullptr);
        if (!s) return s;
        if (seq_num > after_seq_num) {
            new_records->push_back(RecordLocation{seq_num, offset_out, ii});
        }
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::commit(
    std::vector<RecordLocation>* new_records_out,
    uint64_t after_seq_num)
{
    if (new_records_out) new_records_out->clear();
    if (!rootDirty) return PackedBtreeStatus::OK;

    // If it fails in the middle, children committed so far remain in
    // memory, and are appended again at the next commit. Their records
    // are collected again too, at their new locations.
    uint64_t root_offset = INVALID_OFFSET;
    std::vector<RecordLocation> new_records;
    PackedBtreeStatus s =
        commitNode(*root, after_seq_num,
                   new_records_out ? &new_records : nullptr, root_offset);
    if (!s) return s;

    // Make the new root visible to readers.
    std::unique_ptr<PackedBtreeNode> new_committed_root(new PackedBtreeNode());
    s = new_committed_root->decode(root->node.getBinary());
    if (!s) return s;
    committedRoot = std::move(new_committed_root);

    // Free all nodes except for the root.
    root->dirtyChildren.clear();
    header.rootOffset = root_offset;
    rootDirty = false;
    if (new_records_out) *new_records_out = std::move(new_records);
    return PackedBtreeStatus::OK;
}

} // namespace jungle

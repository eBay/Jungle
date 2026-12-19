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
static PackedBtreeStatus find_child(const PackedBtreeNode& node,
                                    const SizedBuf& key,
                                    std::string& sep_key_out,
                                    uint64_t& offset_out)
{
    SizedBuf value;
    PackedBtreeStatus s =
        node.getFloor(key, &sep_key_out, nullptr, nullptr, &value);
    if (s == PackedBtreeStatus::KEY_NOT_FOUND) {
        s = node.getFirst(&sep_key_out, nullptr, nullptr, &value);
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
    std::unique_ptr<MemNode> new_root(new MemNode());
    PackedBtreeStatus s = opt.fileOps->read(root_offset, new_root->node);
    if (!s) return s;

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
            find_child(parent->node, key, step.sepKey, child_offset);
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
        PackedBtreeStatus s =
            parent.node.get(SizedBuf(old_sep_key), nullptr, nullptr, &value);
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
        root->node.getFirst(&left_key, nullptr, nullptr, nullptr);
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

PackedBtreeStatus PackedBtree::remove(const SizedBuf& key) {
    std::vector<PathStep> path;
    PackedBtreeStatus s = findTerminal(key, path);
    if (!s) return s;

    s = path.back().memNode->node.remove(key);
    if (!s) return s;

    markDirty(path);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::get(const SizedBuf& key,
                                   uint64_t* seq_num_out,
                                   SizedBuf* meta_out,
                                   SizedBuf* value_out)
{
    std::vector<PathStep> path;
    PackedBtreeStatus s = findTerminal(key, path);
    if (!s) return s;

    SizedBuf meta, value;
    s = path.back().memNode->node.get(key, seq_num_out, &meta, &value);
    if (!s) return s;

    // The node may be freed on return, so copy them.
    if (meta_out) meta_out->alloc(meta);
    if (value_out) value_out->alloc(value);
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtree::commitNode(MemNode& mem_node,
                                          uint64_t& offset_out)
{
    // Children first, to reflect their new offsets in this node.
    for (auto& entry: mem_node.dirtyChildren) {
        uint64_t child_offset = 0;
        PackedBtreeStatus s = commitNode(*entry.second, child_offset);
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
    return opt.fileOps->append(encoded, offset_out);
}

PackedBtreeStatus PackedBtree::commit() {
    if (!rootDirty) return PackedBtreeStatus::OK;

    // If it fails in the middle, children committed so far remain in
    // memory, and are appended again at the next commit.
    uint64_t root_offset = INVALID_OFFSET;
    PackedBtreeStatus s = commitNode(*root, root_offset);
    if (!s) return s;

    // Free all nodes except for the root.
    root->dirtyChildren.clear();
    header.rootOffset = root_offset;
    rootDirty = false;
    return PackedBtreeStatus::OK;
}

} // namespace jungle

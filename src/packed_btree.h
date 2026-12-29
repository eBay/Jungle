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

#pragma once

#include "packed_btree_node.h"
#include "packed_btree_status.h"

#include <libjungle/sized_buf.h>

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <stdint.h>

namespace jungle {

/**
 * File operations of Packed B+tree, to read and append nodes.
 */
class PackedBtreeFileOps {
public:
    virtual ~PackedBtreeFileOps() {}

    /**
     * Read the node at the given offset, and decode it into `node_out`.
     */
    virtual PackedBtreeStatus read(uint64_t offset,
                                   PackedBtreeNode& node_out) = 0;

    /**
     * Append the given encoded node.
     *
     * @param[out] offset_out Offset where the node starts.
     */
    virtual PackedBtreeStatus append(const SizedBuf& encoded,
                                     uint64_t& offset_out) = 0;
};

struct PackedBtreeOptions {
    static const size_t DEFAULT_MAX_NODE_SIZE = 4096;

    PackedBtreeOptions()
        : fileOps(nullptr)
        , maxTerminalNodeSize(DEFAULT_MAX_NODE_SIZE)
        , maxNonTerminalNodeSize(DEFAULT_MAX_NODE_SIZE)
        {}

    // File operations to read and append nodes.
    // Not owned, should outlive the tree.
    PackedBtreeFileOps* fileOps;

    // A terminal node is split if its estimated size exceeds this,
    // and it has at least 2 keys.
    size_t maxTerminalNodeSize;

    // A non-terminal node is split if its estimated size exceeds this,
    // and it has at least 2 keys.
    size_t maxNonTerminalNodeSize;
};

/**
 * Append-only B+tree consisting of `PackedBtreeNode`s.
 *
 * Terminal nodes (height 1) have records, and non-terminal nodes
 * (height > 1) have the offsets of their children:
 *   key        separator key, equal to or smaller than all keys of the child
 *   seq num    0
 *   meta       empty
 *   value      offset of the child, big endian without leading zero bytes
 *
 * A key goes to the child whose separator key is the largest one
 * equal to or smaller than the key, or the first child if the key is
 * smaller than all separator keys. In the latter case, insert replaces the
 * separator key of the first child with the new key.
 *
 * Modified nodes are kept in memory until `commit()`, which appends them
 * and their ancestors up to the root. The root node is always in memory.
 *
 * Since the tree is append-only, each commit is a version of the tree
 * (MVCC). Uncommitted changes are seen only by the writer (insert, update,
 * and remove), and readers (`get()`) see the last commit only.
 *
 * If a node gets bigger than the max node size by insert or update, it is
 * split into two, and the new node is added to its parent, which may also
 * be split. If the root is split, a new root is added on top of them.
 * Nodes are never merged; compaction (rewriting the tree) does that.
 *
 * Not thread-safe.
 */
class PackedBtree {
public:
    static const uint64_t INVALID_OFFSET = UINT64_MAX;

    struct Header {
        Header() : rootOffset(INVALID_OFFSET) {}

        // Offset of the root node of the last commit,
        // `INVALID_OFFSET` if never committed.
        uint64_t rootOffset;
    };

    /**
     * Create an empty tree, which has an empty root node (height 1)
     * in memory. It is appended at the first `commit()`.
     */
    PackedBtree(const PackedBtreeOptions& options);

    ~PackedBtree();

    /**
     * Open the tree whose root node is at the given offset.
     * All uncommitted changes are discarded.
     *
     * If reading the root node fails, nothing is changed.
     */
    PackedBtreeStatus open(uint64_t root_offset);

    const Header& getHeader() const { return header; }

    /**
     * Height of the tree, which is the height of the root node.
     */
    uint8_t getHeight() const { return root->node.getHeight(); }

    /**
     * Same as `PackedBtreeNode::insert()`, on the terminal node of the key.
     * Then split nodes if needed.
     */
    PackedBtreeStatus insert(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf& meta,
                             const SizedBuf& value);

    /**
     * Same as `PackedBtreeNode::update()`, on the terminal node of the key.
     * Then split nodes if needed, since the node can get bigger.
     */
    PackedBtreeStatus update(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf* meta,
                             const SizedBuf* value);

    /**
     * Insert the key if it does not exist, or update it otherwise
     * (replacing both meta and value), with a single traversal.
     * Then split nodes if needed.
     */
    PackedBtreeStatus upsert(const SizedBuf& key,
                             uint64_t seq_num,
                             const SizedBuf& meta,
                             const SizedBuf& value);

    /**
     * Same as `PackedBtreeNode::remove()`, on the terminal node of the key.
     */
    PackedBtreeStatus remove(const SizedBuf& key);

    /**
     * Find the given key in the last commit, for readers.
     * Uncommitted changes are not seen. Returns `KEY_NOT_FOUND` if never
     * committed.
     *
     * It starts from the root of the last commit, and reads its children
     * from the file, without using the nodes of the writer in memory.
     *
     * Unlike `PackedBtreeNode::get()`, meta and value are copied into
     * newly allocated memory, since the node is freed on return.
     * The caller is responsible for freeing them, by using
     * `SizedBuf::free()` or `SizedBuf::Holder`.
     *
     * @param[out] seq_num_out Can be `nullptr`.
     * @param[out] meta_out Can be `nullptr`.
     * @param[out] value_out Can be `nullptr`.
     */
    PackedBtreeStatus get(const SizedBuf& key,
                          uint64_t* seq_num_out,
                          SizedBuf* meta_out,
                          SizedBuf* value_out);

    /**
     * Encode and append all nodes modified after the last commit,
     * children first, and reflect their new offsets in their parents,
     * up to the root. Then update the root offset in the header, make the
     * new root visible to readers, and free all nodes in memory except for
     * the root.
     *
     * Does nothing if nothing has been modified.
     *
     * If it fails, the header is not changed and all uncommitted changes
     * are kept, so that it can be retried. Nodes appended so far are
     * left unreferenced.
     */
    PackedBtreeStatus commit();

private:
    struct MemNode {
        PackedBtreeNode node;

        // Children modified after the last commit,
        // keyed by their separator keys in `node`.
        std::map<std::string, std::unique_ptr<MemNode>, std::less<>>
            dirtyChildren;
    };

    // A node on the path from the root to a terminal node.
    struct PathStep {
        PathStep() : memNode(nullptr) {}

        // Either a node in memory, or `loaded`.
        MemNode* memNode;

        // Set if the node has been read from the file, and is not
        // attached to its parent yet.
        std::unique_ptr<MemNode> loaded;

        // Separator key of this node in its parent. Empty for the root.
        std::string sepKey;
    };

    PackedBtreeStatus findTerminal(const SizedBuf& key,
                                   std::vector<PathStep>& path_out);

    void markDirty(std::vector<PathStep>& path);

    PackedBtreeStatus splitIfNeeded(std::vector<PathStep>& path);

    PackedBtreeStatus lowerSepKeys(std::vector<PathStep>& path,
                                   const SizedBuf& key);

    PackedBtreeStatus addToParent(MemNode& parent,
                                  std::unique_ptr<MemNode> right,
                                  const std::string& middle_key);

    PackedBtreeStatus growRoot(std::unique_ptr<MemNode> right,
                               const std::string& middle_key);

    PackedBtreeStatus commitNode(MemNode& mem_node, uint64_t& offset_out);

    PackedBtreeOptions opt;

    Header header;

    // Root of the writer, which may have uncommitted changes.
    std::unique_ptr<MemNode> root;

    // Root of the last commit, for readers. Never modified, but replaced
    // at commit. `nullptr` if never committed.
    std::unique_ptr<PackedBtreeNode> committedRoot;

    // True if the root has been modified after the last commit,
    // which means there is something to commit.
    bool rootDirty;
};

} // namespace jungle

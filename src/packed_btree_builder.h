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

#include "packed_btree.h"
#include "packed_btree_node.h"
#include "packed_btree_status.h"

#include <libjungle/sized_buf.h>

#include <memory>
#include <string>
#include <vector>

#include <stdint.h>

namespace jungle {

class FileOps;
class FileHandle;

struct PackedBtreeBuilderOptions {
    PackedBtreeBuilderOptions()
        : fileOps(nullptr)
        , useSeqTree(true)
        {}

    // Jungle file operations to access the file.
    // Not owned, should outlive the builder.
    FileOps* fileOps;

    // Max node sizes of the trees. `fileOps` in it is ignored.
    // The file should be opened by `PackedBtreeStore` with the same ones.
    PackedBtreeOptions treeOptions;

    // Build the sequence number tree.
    bool useSeqTree;
};

/**
 * Builds a file of `PackedBtreeStore` from records sorted by key, bottom-up,
 * without reading any node back.
 *
 * `set()` packs records into a terminal node in memory. If the next record
 * does not fit in the max node size, the node is appended to the file, and
 * a new node starts with the record. The first key and offset of each
 * appended node are kept in memory, as well as the location of each record
 * (offset of its terminal node, and index in the node) by its sequence
 * number if `useSeqTree` is set.
 *
 * `commit()` appends the last terminal node, and then the non-terminal
 * nodes over them level by level, until a level has a single node, which
 * is the root. Then the sequence number tree in the same way, from the
 * locations of the records sorted by sequence number. Lastly, a marker,
 * the same as `PackedBtreeStore::commit()`.
 *
 * Not thread-safe.
 */
class PackedBtreeBuilder {
public:
    PackedBtreeBuilder();

    ~PackedBtreeBuilder();

    /**
     * Create the file at the given path. An existing file is truncated.
     *
     * Returns `INVALID_PARAMETERS` if `fileOps` is not given, or
     * `ALREADY_OPENED` if already initialized.
     * If it fails, the builder is not initialized.
     */
    PackedBtreeStatus init(const std::string& path,
                           const PackedBtreeBuilderOptions& options);

    /**
     * Add a record. Keys should be given in increasing order, without
     * duplicates; otherwise `INVALID_PARAMETERS` is returned.
     *
     * With the sequence number tree, sequence numbers should be unique,
     * but can be in any order. `0` is `INVALID_SEQNUM`, and duplicates are
     * `INVALID_SEQNUM` at `commit()`, as they are sorted there. Without it,
     * they are just written to the records, and can be anything.
     *
     * If it fails, nothing is added, and it can be retried.
     */
    PackedBtreeStatus set(const SizedBuf& key,
                          uint64_t seq_num,
                          const SizedBuf& meta,
                          const SizedBuf& value);

    /**
     * Append the rest of the trees and a marker, which has the biggest
     * sequence number given to `set()` as the last sequence number.
     * The file is synced before and after the marker.
     *
     * Once it is called, `set()` returns `ALREADY_COMMITTED`, even if it
     * fails. If it fails, it can be retried, which continues from the
     * failed step. After it succeeds, it does nothing.
     */
    PackedBtreeStatus commit();

    /**
     * Close the file. If not committed, records are discarded, and the
     * file has no marker. Also called by the destructor.
     */
    PackedBtreeStatus close();

private:
    // An appended node: its first key, and offset.
    struct Child {
        std::string firstKey;
        uint64_t offset;
    };

    // Nodes of the same height, being built in key order.
    struct Level {
        Level(uint8_t _height, size_t _max_node_size);

        void newNode();

        uint8_t height;
        size_t maxNodeSize;

        // The node not appended yet.
        std::unique_ptr<PackedBtreeNode> node;

        // First key of `node`.
        std::string firstKey;

        // Appended nodes.
        std::vector<Child> appended;
    };

    PackedBtreeStatus add(Level& level,
                          const SizedBuf& key,
                          uint64_t seq_num,
                          const SizedBuf& meta,
                          const SizedBuf& value);

    PackedBtreeStatus append(Level& level);

    PackedBtreeStatus finish(Level& level);

    PackedBtreeStatus appendParents(const std::vector<Child>& children,
                                    uint64_t& root_offset_out);

    void fillRecordOffsets();

    PackedBtreeStatus buildSeqTree(uint64_t& root_offset_out);

    PackedBtreeStatus writeFile(const void* buf,
                                size_t size,
                                uint64_t& offset_out);

    PackedBtreeStatus syncFile();

    void reset();

    PackedBtreeBuilderOptions opt;

    FileHandle* fHandle;

    // Offset where the next write goes. Data after this, written by a
    // failed write, is overwritten by the next write.
    uint64_t endOffset;

    // Terminal nodes of the key tree.
    std::unique_ptr<Level> keyLevel;

    // The last key given to `set()`, valid if `hasLastKey` is set.
    std::string lastKey;
    bool hasLastKey;

    // The biggest sequence number given to `set()`.
    uint64_t maxSeqNum;

    // Locations of all records, with the sequence number tree. Records in
    // `keyLevel->node` are at the end, from `numLocatedRecords`, whose
    // node offsets are set when the node is appended.
    std::vector<PackedBtree::RecordLocation> records;
    size_t numLocatedRecords;

    // Progress of `commit()`, so that the retry continues from the failed
    // step: root offsets of the trees appended so far in the order of
    // `PackedBtreeStore::TreeId`, and whether the marker has been written.
    std::vector<uint64_t> roots;
    bool markerWritten;

    // Set by `commit()`, even if it fails.
    bool commitCalled;

    // Set if `commit()` succeeds.
    bool committed;
};

} // namespace jungle

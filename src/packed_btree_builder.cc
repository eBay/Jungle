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

#include "packed_btree_builder.h"

#include "fileops_base.h"
#include "packed_btree_store.h"

#include <algorithm>

namespace jungle {

PackedBtreeBuilder::Level::Level(uint8_t _height, size_t _max_node_size)
    : height(_height)
    , maxNodeSize(_max_node_size)
{
    newNode();
}

void PackedBtreeBuilder::Level::newNode() {
    node.reset(new PackedBtreeNode());
    node->setHeight(height);
    firstKey.clear();
}

PackedBtreeBuilder::PackedBtreeBuilder()
    : fHandle(nullptr)
{
    reset();
}

PackedBtreeBuilder::~PackedBtreeBuilder() {
    close();
}

void PackedBtreeBuilder::reset() {
    endOffset = 0;
    keyLevel.reset();
    lastKey.clear();
    hasLastKey = false;
    maxSeqNum = 0;
    records.clear();
    numLocatedRecords = 0;
    roots.clear();
    markerWritten = false;
    commitCalled = false;
    committed = false;
}

PackedBtreeStatus PackedBtreeBuilder::init(
    const std::string& path,
    const PackedBtreeBuilderOptions& options)
{
    if (fHandle) return PackedBtreeStatus::ALREADY_OPENED;
    if (!options.fileOps) return PackedBtreeStatus::INVALID_PARAMETERS;

    FileHandle* new_handle = nullptr;
    Status fs = options.fileOps->open(&new_handle, path);
    if (!fs) return PackedBtreeStatus::FILE_IO_ERROR;

    // Old data after the new marker would be taken as the last marker.
    if (options.fileOps->eof(new_handle) != 0) {
        fs = options.fileOps->ftruncate(new_handle, 0);
        if (!fs) {
            options.fileOps->close(new_handle);
            delete new_handle;
            return PackedBtreeStatus::FILE_IO_ERROR;
        }
    }

    opt = options;
    fHandle = new_handle;
    reset();
    keyLevel.reset(new Level(PackedBtreeNode::DEFAULT_HEIGHT,
                             opt.treeOptions.maxTerminalNodeSize));
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeBuilder::set(const SizedBuf& key,
                                          uint64_t seq_num,
                                          const SizedBuf& meta,
                                          const SizedBuf& value)
{
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;
    if (commitCalled) return PackedBtreeStatus::ALREADY_COMMITTED;
    if (hasLastKey && SizedBuf(lastKey) >= key) {
        return PackedBtreeStatus::INVALID_PARAMETERS;
    }
    if (opt.useSeqTree && seq_num == 0) {
        return PackedBtreeStatus::INVALID_SEQNUM;
    }

    // Even if it fails, a node may have been appended before that.
    size_t num_appended = keyLevel->appended.size();
    PackedBtreeStatus s = add(*keyLevel, key, seq_num, meta, value);
    if (keyLevel->appended.size() != num_appended) fillRecordOffsets();
    if (!s) return s;

    lastKey = key.toString();
    hasLastKey = true;
    maxSeqNum = std::max(maxSeqNum, seq_num);
    if (opt.useSeqTree) {
        records.push_back(
            PackedBtree::RecordLocation{seq_num,
                                        PackedBtree::INVALID_OFFSET,
                                        keyLevel->node->getNumKeys() - 1});
    }
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeBuilder::add(Level& level,
                                          const SizedBuf& key,
                                          uint64_t seq_num,
                                          const SizedBuf& meta,
                                          const SizedBuf& value)
{
    PackedBtreeStatus s;
    if (level.node->getNumKeys() >= PackedBtreeNode::MAX_NUM_KEYS) {
        s = append(level);
        if (!s) return s;
    }

    s = level.node->insert(key, seq_num, meta, value);
    if (!s) return s;

    // If it does not fit, append the node without it, and start a new node
    // with it. A non-terminal node keeps at least 2 children, so that each
    // level has fewer nodes than the one below.
    size_t min_keys = (level.height == PackedBtreeNode::DEFAULT_HEIGHT)
                      ? 1 : 2;
    if (level.node->getEstimatedSize() > level.maxNodeSize &&
        level.node->getNumKeys() > min_keys) {
        level.node->remove(key);
        s = append(level);
        if (!s) return s;
        s = level.node->insert(key, seq_num, meta, value);
        if (!s) return s;
    }

    if (level.node->getNumKeys() == 1) level.firstKey = key.toString();
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeBuilder::append(Level& level) {
    // If it fails, the node stays as it is, and is encoded again by the
    // retry with the same result.
    SizedBuf encoded;
    PackedBtreeStatus s = level.node->encode(encoded);
    if (!s) return s;

    uint64_t offset = 0;
    s = writeFile(encoded.data, encoded.size, offset);
    if (!s) return s;

    level.appended.push_back(Child{level.firstKey, offset});
    level.newNode();
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeBuilder::finish(Level& level) {
    // An empty tree has an empty root.
    if (level.node->getNumKeys() == 0 && !level.appended.empty()) {
        return PackedBtreeStatus::OK;
    }
    return append(level);
}

PackedBtreeStatus PackedBtreeBuilder::appendParents(
    const std::vector<Child>& children,
    uint64_t& root_offset_out)
{
    const std::vector<Child>* cur = &children;
    std::vector<Child> parents;
    uint8_t height = PackedBtreeNode::DEFAULT_HEIGHT;
    while (cur->size() > 1) {
        Level level(++height, opt.treeOptions.maxNonTerminalNodeSize);
        for (const Child& child: *cur) {
            uint8_t buf[PackedBtree::MAX_OFFSET_SIZE];
            SizedBuf offset_buf = PackedBtree::encodeOffset(child.offset, buf);
            PackedBtreeStatus s = add(level, SizedBuf(child.firstKey), 0,
                                      SizedBuf(), offset_buf);
            if (!s) return s;
        }
        PackedBtreeStatus s = finish(level);
        if (!s) return s;
        parents = std::move(level.appended);
        cur = &parents;
    }
    root_offset_out = cur->front().offset;
    return PackedBtreeStatus::OK;
}

void PackedBtreeBuilder::fillRecordOffsets() {
    if (!opt.useSeqTree) return;
    uint64_t offset = keyLevel->appended.back().offset;
    for (size_t ii = numLocatedRecords; ii < records.size(); ++ii) {
        records[ii].nodeOffset = offset;
    }
    numLocatedRecords = records.size();
}

PackedBtreeStatus PackedBtreeBuilder::buildSeqTree(uint64_t& root_offset_out) {
    std::sort(records.begin(), records.end(),
              [](const PackedBtree::RecordLocation& ll,
                 const PackedBtree::RecordLocation& rr) {
                  return ll.seqNum < rr.seqNum;
              });

    Level level(PackedBtreeNode::DEFAULT_HEIGHT,
                opt.treeOptions.maxTerminalNodeSize);
    for (size_t ii = 0; ii < records.size(); ++ii) {
        const PackedBtree::RecordLocation& rec = records[ii];
        if (ii && records[ii - 1].seqNum == rec.seqNum) {
            return PackedBtreeStatus::INVALID_SEQNUM;
        }

        uint8_t buf[PackedBtreeStore::MAX_UVAR_SIZE];
        SizedBuf seq_key = PackedBtreeStore::encodeSeqKey(rec.seqNum, buf);
        std::string seq_value =
            PackedBtreeStore::encodeSeqValue(rec.nodeOffset, rec.idx);
        PackedBtreeStatus s = add(level, seq_key, 0, SizedBuf(),
                                  SizedBuf(seq_value));
        if (!s) return s;
    }

    PackedBtreeStatus s = finish(level);
    if (!s) return s;
    return appendParents(level.appended, root_offset_out);
}

PackedBtreeStatus PackedBtreeBuilder::commit() {
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;
    if (committed) return PackedBtreeStatus::OK;
    commitCalled = true;

    // Once the last terminal node is appended, the retry does not append
    // it again.
    size_t num_appended = keyLevel->appended.size();
    PackedBtreeStatus s = finish(*keyLevel);
    if (keyLevel->appended.size() != num_appended) fillRecordOffsets();
    if (!s) return s;

    // Nodes appended by a failed tree are not referenced by anything, so
    // that the retry overwrites them.
    size_t num_trees = opt.useSeqTree ? PackedBtreeStore::MAX_NUM_TREES : 1;
    while (roots.size() < num_trees) {
        uint64_t start_offset = endOffset;
        uint64_t root_offset = PackedBtree::INVALID_OFFSET;
        s = (roots.size() == PackedBtreeStore::KEY_TREE)
            ? appendParents(keyLevel->appended, root_offset)
            : buildSeqTree(root_offset);
        if (!s) {
            endOffset = start_offset;
            return s;
        }
        roots.push_back(root_offset);
    }

    if (!markerWritten) {
        // The nodes should be durable before the marker pointing to them.
        s = syncFile();
        if (!s) return s;

        PackedBtreeStore::Marker marker;
        marker.lastSeqNum = maxSeqNum;
        marker.roots = roots;

        // Zero padding up to the next aligned offset, and then the marker.
        const size_t MARKER_SIZE = PackedBtreeStore::MARKER_SIZE;
        uint64_t marker_offset =
            (endOffset + MARKER_SIZE - 1) / MARKER_SIZE * MARKER_SIZE;
        size_t padding = marker_offset - endOffset;
        std::vector<uint8_t> buf(padding + MARKER_SIZE, 0x0);
        PackedBtreeStore::encodeMarker(marker, buf.data() + padding);

        uint64_t write_offset = 0;
        s = writeFile(buf.data(), buf.size(), write_offset);
        if (!s) return s;
        markerWritten = true;
    }

    s = syncFile();
    if (!s) return s;

    committed = true;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeBuilder::close() {
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;

    Status fs = opt.fileOps->close(fHandle);
    delete fHandle;
    fHandle = nullptr;
    reset();
    return fs ? PackedBtreeStatus::OK : PackedBtreeStatus::FILE_IO_ERROR;
}

PackedBtreeStatus PackedBtreeBuilder::writeFile(const void* buf,
                                                size_t size,
                                                uint64_t& offset_out)
{
    // Write at `endOffset` rather than the end of the file, so that the
    // next write overwrites anything partially written by a failed write.
    Status fs = opt.fileOps->pwrite(fHandle, buf, size, endOffset);
    if (!fs) return PackedBtreeStatus::FILE_IO_ERROR;
    offset_out = endOffset;
    endOffset += size;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeBuilder::syncFile() {
    Status fs = opt.fileOps->fsync(fHandle);
    if (!fs) return PackedBtreeStatus::FILE_IO_ERROR;
    return PackedBtreeStatus::OK;
}

} // namespace jungle

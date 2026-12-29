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

#include "packed_btree_store.h"

#include "crc32.h"
#include "fileops_base.h"
#include "internal_helper.h"

#include <algorithm>

#include <string.h>

namespace jungle {

static const uint8_t MARKER_MAGIC[4] = {'M', 'A', 'R', 'K'};

static const size_t MARKER_CRC_OFFSET = 4;

// CRC covers everything after the magic number and CRC itself.
static const size_t MARKER_CRC_COVERAGE_START = 8;

// Magic (4) + CRC (4) + version (1) + last sequence number (8) +
// number of trees (1).
static const size_t MARKER_HEADER_SIZE = 18;

static_assert(MARKER_HEADER_SIZE +
                  PackedBtreeStore::NUM_TREES * sizeof(uint64_t) <=
              PackedBtreeStore::MARKER_SIZE,
              "root offsets should fit in a marker");

// Size of each read for the backward scan of markers.
static const size_t MARKER_SCAN_CHUNK_SIZE = 64 * 1024;

static_assert(MARKER_SCAN_CHUNK_SIZE % PackedBtreeStore::MARKER_SIZE == 0,
              "scan chunk should be aligned to the marker size");

static uint64_t align_down(uint64_t offset) {
    return offset - (offset % PackedBtreeStore::MARKER_SIZE);
}

static uint64_t align_up(uint64_t offset) {
    return align_down(offset + PackedBtreeStore::MARKER_SIZE - 1);
}

void PackedBtreeStore::encodeMarker(const Marker& marker, uint8_t* buf) {
    // Reserved bytes are zero.
    memset(buf, 0x0, MARKER_SIZE);

    RwSerializer rws(buf, MARKER_SIZE);
    rws.put(MARKER_MAGIC, sizeof(MARKER_MAGIC));
    rws.putU32(0);  // CRC, filled below.
    rws.putU8(MARKER_FORMAT_VERSION);
    rws.putU64(marker.lastSeqNum);
    rws.putU8(marker.roots.size());
    for (uint64_t root: marker.roots) rws.putU64(root);

    rws.pos(MARKER_CRC_OFFSET);
    rws.putU32(crc32_8(buf + MARKER_CRC_COVERAGE_START,
                       MARKER_SIZE - MARKER_CRC_COVERAGE_START,
                       0));
}

// Returns `INVALID_MAGIC` or `CHECKSUM_ERROR` if it is not a marker.
PackedBtreeStatus PackedBtreeStore::decodeMarker(const uint8_t* buf,
                                                 Marker& marker_out)
{
    if (memcmp(buf, MARKER_MAGIC, sizeof(MARKER_MAGIC)) != 0) {
        return PackedBtreeStatus::INVALID_MAGIC;
    }

    Status s;
    RwSerializer rws(const_cast<uint8_t*>(buf), MARKER_SIZE);
    rws.pos(MARKER_CRC_OFFSET);
    uint32_t crc = rws.getU32(s);
    uint32_t crc_chk = crc32_8(buf + MARKER_CRC_COVERAGE_START,
                               MARKER_SIZE - MARKER_CRC_COVERAGE_START,
                               0);
    if (crc != crc_chk) {
        return PackedBtreeStatus::CHECKSUM_ERROR;
    }

    if (rws.getU8(s) != MARKER_FORMAT_VERSION) {
        return PackedBtreeStatus::UNSUPPORTED_VERSION;
    }

    Marker marker;
    marker.lastSeqNum = rws.getU64(s);

    size_t num_trees = rws.getU8(s);
    if (num_trees != NUM_TREES) {
        return PackedBtreeStatus::CORRUPTED_MARKER;
    }

    // Reserved bytes are ignored.
    marker.roots.resize(num_trees);
    for (uint64_t& root: marker.roots) root = rws.getU64(s);
    marker_out = marker;
    return PackedBtreeStatus::OK;
}

// Reads and appends nodes of the trees through the file of the store.
class PackedBtreeStore::TreeFileOps : public PackedBtreeFileOps {
public:
    TreeFileOps(PackedBtreeStore& _store, size_t _read_size)
        : store(_store)
        , readSize(_read_size)
        {}

    PackedBtreeStatus read(uint64_t offset,
                           PackedBtreeNode& node_out) override
    {
        if (offset >= store.endOffset) {
            return PackedBtreeStatus::CORRUPTED_NODE;
        }

        // The node length is not known until its header is read, so read
        // `readSize` first, which has the entire node in most cases.
        uint64_t max_size = store.endOffset - offset;
        size_t size = std::min(max_size, (uint64_t)readSize);
        std::vector<uint8_t> buf(size);
        PackedBtreeStatus s = store.readFile(offset, size, buf.data());
        if (!s) return s;

        size_t node_length = 0;
        s = PackedBtreeNode::getNodeLength(SizedBuf(size, buf.data()),
                                           node_length);
        if (!s) return s;
        if (node_length > max_size) {
            return PackedBtreeStatus::CORRUPTED_NODE;
        }

        // Read the rest of the node.
        if (node_length > size) {
            buf.resize(node_length);
            s = store.readFile(offset + size, node_length - size,
                               buf.data() + size);
            if (!s) return s;
        }
        return node_out.decode(SizedBuf(node_length, buf.data()));
    }

    PackedBtreeStatus append(const SizedBuf& encoded,
                             uint64_t& offset_out) override
    {
        return store.writeFile(encoded.data, encoded.size, offset_out);
    }

private:
    PackedBtreeStore& store;
    size_t readSize;
};

PackedBtreeStore::PackedBtreeStore(const PackedBtreeStoreOptions& options)
    : opt(options)
    , fHandle(nullptr)
    , endOffset(0)
    , lastMarkerOffset(PackedBtree::INVALID_OFFSET)
    , lastSeqNum(0)
{
    size_t read_size = std::max(opt.treeOptions.maxTerminalNodeSize,
                                opt.treeOptions.maxNonTerminalNodeSize);
    treeFileOps.reset(new TreeFileOps(*this, read_size));
}

PackedBtreeStore::~PackedBtreeStore() {
    close();
}

void PackedBtreeStore::createTrees() {
    PackedBtreeOptions tree_opt = opt.treeOptions;
    tree_opt.fileOps = treeFileOps.get();
    trees.clear();
    for (size_t ii = 0; ii < NUM_TREES; ++ii) {
        trees.emplace_back(new PackedBtree(tree_opt));
    }
}

PackedBtreeStatus PackedBtreeStore::open(const std::string& path) {
    if (fHandle) return PackedBtreeStatus::ALREADY_OPENED;

    FileHandle* new_handle = nullptr;
    Status fs = opt.fileOps->open(&new_handle, path);
    if (!fs) return PackedBtreeStatus::FILE_IO_ERROR;

    cs_off_t eof = opt.fileOps->eof(new_handle);
    if (eof < 0) {
        opt.fileOps->close(new_handle);
        delete new_handle;
        return PackedBtreeStatus::FILE_IO_ERROR;
    }

    // Anything after the last marker is left as it is, and new data is
    // appended after that.
    fHandle = new_handle;
    endOffset = eof;
    lastMarkerOffset = PackedBtree::INVALID_OFFSET;
    lastMarker = Marker();
    lastSeqNum = 0;
    createTrees();

    // New file.
    if (endOffset == 0) return PackedBtreeStatus::OK;

    uint64_t marker_offset = PackedBtree::INVALID_OFFSET;
    Marker marker;
    PackedBtreeStatus s = findLastMarker(marker_offset, marker);
    for (size_t ii = 0; s && ii < NUM_TREES; ++ii) {
        s = trees[ii]->open(marker.roots[ii]);
    }
    if (!s) {
        close();
        return s;
    }

    lastMarkerOffset = marker_offset;
    lastMarker = marker;
    lastSeqNum = marker.lastSeqNum;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::close() {
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;

    Status fs = opt.fileOps->close(fHandle);
    delete fHandle;
    fHandle = nullptr;
    trees.clear();
    endOffset = 0;
    lastMarkerOffset = PackedBtree::INVALID_OFFSET;
    lastMarker = Marker();
    lastSeqNum = 0;
    return fs ? PackedBtreeStatus::OK : PackedBtreeStatus::FILE_IO_ERROR;
}

PackedBtreeStatus PackedBtreeStore::findLastMarker(
    uint64_t& marker_offset_out,
    Marker& marker_out)
{
    // From the last aligned offset where an entire marker fits, backward.
    // Read in chunks, rather than a single marker at a time.
    std::vector<uint8_t> buf(MARKER_SCAN_CHUNK_SIZE);
    uint64_t chunk_end = align_down(endOffset);
    while (chunk_end > 0) {
        uint64_t chunk_start = (chunk_end > MARKER_SCAN_CHUNK_SIZE)
                               ? chunk_end - MARKER_SCAN_CHUNK_SIZE
                               : 0;
        PackedBtreeStatus s = readFile(chunk_start,
                                       chunk_end - chunk_start,
                                       buf.data());
        if (!s) return s;

        for (uint64_t pos = chunk_end; pos > chunk_start; ) {
            pos -= MARKER_SIZE;
            s = decodeMarker(buf.data() + (pos - chunk_start), marker_out);
            if (s) {
                marker_offset_out = pos;
                return PackedBtreeStatus::OK;
            }
            // Not a marker, keep scanning. Otherwise, it is a marker that
            // cannot be used, and an older marker should not be used
            // instead, as it would silently roll back the data.
            if (s != PackedBtreeStatus::INVALID_MAGIC &&
                s != PackedBtreeStatus::CHECKSUM_ERROR) {
                return s;
            }
        }
        chunk_end = chunk_start;
    }
    return PackedBtreeStatus::MARKER_NOT_FOUND;
}

PackedBtreeStatus PackedBtreeStore::readFile(uint64_t offset,
                                             size_t size,
                                             void* buf)
{
    Status fs = opt.fileOps->pread(fHandle, buf, size, offset);
    if (!fs) return PackedBtreeStatus::FILE_IO_ERROR;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::writeFile(const void* buf,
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

PackedBtreeStatus PackedBtreeStore::syncFile() {
    Status fs = opt.fileOps->fsync(fHandle);
    if (!fs) return PackedBtreeStatus::FILE_IO_ERROR;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::set(const SizedBuf& key,
                                        const SizedBuf& meta,
                                        const SizedBuf& value,
                                        uint64_t* seq_num_out)
{
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;
    if (lastSeqNum == UINT64_MAX) return PackedBtreeStatus::INVALID_SEQNUM;

    uint64_t seq_num = lastSeqNum + 1;
    PackedBtreeStatus s = set(key, seq_num, meta, value);
    if (!s) return s;
    if (seq_num_out) *seq_num_out = seq_num;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::set(const SizedBuf& key,
                                        uint64_t seq_num,
                                        const SizedBuf& meta,
                                        const SizedBuf& value)
{
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;
    if (seq_num <= lastSeqNum) return PackedBtreeStatus::INVALID_SEQNUM;

    // The sequence number is consumed only if it succeeds.
    PackedBtreeStatus s = trees[KEY_TREE]->upsert(key, seq_num, meta, value);
    if (!s) return s;
    lastSeqNum = seq_num;
    return PackedBtreeStatus::OK;
}

PackedBtreeStatus PackedBtreeStore::del(const SizedBuf& key) {
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;
    return trees[KEY_TREE]->remove(key);
}

PackedBtreeStatus PackedBtreeStore::get(const SizedBuf& key,
                                        uint64_t* seq_num_out,
                                        SizedBuf* meta_out,
                                        SizedBuf* value_out)
{
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;
    return trees[KEY_TREE]->get(key, seq_num_out, meta_out, value_out);
}

PackedBtreeStatus PackedBtreeStore::commit() {
    if (!fHandle) return PackedBtreeStatus::NOT_OPENED;

    Marker marker;
    marker.lastSeqNum = lastSeqNum;
    for (auto& tree: trees) {
        PackedBtreeStatus s = tree->commit();
        if (!s) return s;
        marker.roots.push_back(tree->getHeader().rootOffset);
    }

    // Nothing has been modified after the last marker. If the trees have
    // been committed but the marker has not been written by a failed
    // commit, the marker is different, so that it is written.
    if (marker == lastMarker) return PackedBtreeStatus::OK;

    // The nodes should be durable before the marker pointing to them.
    PackedBtreeStatus s = syncFile();
    if (!s) return s;

    // Zero padding up to the next aligned offset, and then the marker.
    uint64_t marker_offset = align_up(endOffset);
    size_t padding = marker_offset - endOffset;
    std::vector<uint8_t> buf(padding + MARKER_SIZE, 0x0);
    encodeMarker(marker, buf.data() + padding);

    uint64_t write_offset = 0;
    s = writeFile(buf.data(), buf.size(), write_offset);
    if (!s) return s;

    s = syncFile();
    if (!s) return s;

    lastMarkerOffset = marker_offset;
    lastMarker = marker;
    return PackedBtreeStatus::OK;
}

} // namespace jungle

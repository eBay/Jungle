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

#include "fileops_base.h"

#include <map>
#include <string>
#include <vector>

#include <stdint.h>
#include <string.h>

using namespace jungle;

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

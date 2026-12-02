/************************************************************************
Copyright 2017-2019 eBay Inc.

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

#include "fileops_posix.h"

#include "fileops_retry.h"
#include "internal_helper.h"

#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

namespace jungle {

class FileHandlePosix : public FileHandle {
public:
    FileHandlePosix(int _fd, FileOps* _ops)
        : fd(_fd) {
        fOps = _ops;
    }

    ~FileHandlePosix() {
        if (isOpened()) {
            ::close(fd);
        }
    }

    bool isOpened() { return (fd > 0); }

    int fd;
};


static FileHandlePosix* get_handle(FileHandle* fhandle) {
    return static_cast<FileHandlePosix*>(fhandle);
}

FileOpsPosix::FileOpsPosix() { }
FileOpsPosix::~FileOpsPosix() { }

Status FileOpsPosix::open(FileHandle** fhandle_out,
                          const std::string& pathname,
                          FileOps::Mode mode)
{
    int flags = getFlags(mode);

    int r = ::open(pathname.c_str(), flags, 0644);
    if (r <= 0) return Status::ERROR;

    FileHandlePosix* fhandle = new FileHandlePosix(r, this);
    *fhandle_out = fhandle;

    return Status();
}

Status FileOpsPosix::close(FileHandle* fhandle) {
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;

    int r = ::close(phandle->fd);
    if (r < 0) return Status::ERROR;

    phandle->fd = -1;
    return Status();
}

Status FileOpsPosix::pread(FileHandle* fhandle,
                           void *buf,
                           size_t count,
                           cs_off_t offset)
{
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;
    if (count == 0) return Status::OK;

    if (!buf) return Status::INVALID_PARAMETERS;

    auto* bytes = static_cast<uint8_t*>(buf);
    const TransferResult r =
        transfer_all(count, true, 0, [&](size_t done, size_t remaining) {
            return ::pread(phandle->fd, bytes + done, remaining, offset + done);
        });
    if (!r.ok) return Status::FILE_READ_SIZE_MISMATCH;

    return Status();
}

Status FileOpsPosix::pwrite(FileHandle* fhandle,
                            const void *buf,
                            size_t count,
                            cs_off_t offset)
{
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;
    if (count == 0) return Status::OK;

    const auto* bytes = static_cast<const uint8_t*>(buf);
    const TransferResult r =
        transfer_all(count, false, 0, [&](size_t done, size_t remaining) {
            return ::pwrite(phandle->fd, bytes + done, remaining, offset + done);
        });
    if (!r.ok) return Status::FILE_WRITE_SIZE_MISMATCH;

    return Status();
}

Status FileOpsPosix::append(FileHandle* fhandle,
                            const void* buf,
                            size_t count)
{
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;
    if (count == 0) return Status::OK;

    const off_t offset = ::lseek(phandle->fd, 0, SEEK_END);
    if (offset < 0) return Status::FILE_WRITE_SIZE_MISMATCH;
    return pwrite(fhandle, buf, count, offset);
}

cs_off_t FileOpsPosix::eof(FileHandle* fhandle) {
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return -1;
    if (phandle->fd <= 0) return -1;

    return ::lseek(phandle->fd, 0, SEEK_END);
}

Status FileOpsPosix::flush(FileHandle* fhandle) {
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;
    return Status();
}

Status FileOpsPosix::fsync(FileHandle* fhandle) {
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;

    int r = ::fsync(phandle->fd);
    if (r < 0) return Status::ERROR;

    return Status();
}

Status FileOpsPosix::ftruncate(FileHandle* fhandle,
                               cs_off_t length)
{
    FileHandlePosix* phandle = get_handle(fhandle);
    if (!phandle) return Status::NULL_FILEOPS_HANDLE;
    if (phandle->fd <= 0) return Status::INVALID_FILE_DESCRIPTOR;

    int r = ::ftruncate(phandle->fd, length);
    if (r < 0) return Status::ERROR;

    return Status();
}

Status FileOpsPosix::mkdir(const std::string& path) {
    int r = ::mkdir(path.c_str(), 0755);
    if (r < 0) return Status::ERROR;

    return Status();
}

Status FileOpsPosix::remove(const std::string& path) {
    int r = ::remove(path.c_str());
    if (r < 0) return Status::ERROR;

    return Status();
}

bool FileOpsPosix::exist(const std::string& path) {
    struct stat st;
    int result = stat(path.c_str(), &st);
    return (result == 0);
}


} // namespace jungle

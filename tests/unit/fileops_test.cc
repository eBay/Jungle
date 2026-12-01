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

#include <stdio.h>
#include <string.h>

#include <cerrno>
#include <functional>
#include <utility>
#include <vector>

#ifdef __linux__
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "fileops_posix.h"
#include "fileops_retry.h"

#include "test_common.h"

using namespace jungle;

int read_write_without_open_test()
{
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle = nullptr;

    Status s;
    char buf[256];

    s = ops->pread(fhandle, buf, 256, 0);
    CHK_NOT(s);

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_NOT(s);

    s = ops->flush(fhandle);
    CHK_NOT(s);

    s = ops->close(fhandle);
    CHK_NOT(s);

    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

int normal_read_write_test()
{
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);

    Status s;
    FileOps* ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);
    CHK_OK(fhandle->isOpened());

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_OK(s);

    s = ops->flush(fhandle);
    CHK_OK(s);

    memset(buf, 'a', 256);
    s = ops->pread(fhandle,buf, 256, 0);
    CHK_OK(s);

    char buf_chk[256];
    memset(buf_chk, 'x', 256);
    CHK_EQ(0, memcmp(buf_chk, buf, 256));

    s = ops->ftruncate(fhandle, 111);
    CHK_OK(s);
    cs_off_t file_size = ops->eof(fhandle);
    CHK_EQ(111, file_size);

    s = ops->close(fhandle);
    CHK_OK(s);
    CHK_NOT(fhandle->isOpened());

    delete fhandle;
    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

int eof_test()
{
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);

    Status s;
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_OK(s);

    s = ops->flush(fhandle);
    CHK_OK(s);

    cs_off_t offset = ops->eof(fhandle);
    CHK_EQ(256, offset);

    s = ops->close(fhandle);
    CHK_OK(s);

    delete fhandle;
    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

int read_past_eof_test()
{
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);

    Status s;
    FileOps* ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    memset(buf, 'x', 128);
    s = ops->pwrite(fhandle, buf, 128, 0);
    CHK_OK(s);

    // A read crossing EOF cannot complete, so it should fail
    // immediately instead of retrying.
    TestSuite::Timer timer;
    s = ops->pread(fhandle, buf, 256, 0);
    CHK_EQ(Status::FILE_READ_SIZE_MISMATCH, s.getValue());
    s = ops->pread(fhandle, buf, 1, 128);
    CHK_EQ(Status::FILE_READ_SIZE_MISMATCH, s.getValue());
    CHK_SM(timer.getTimeUs(), 100000);

    s = ops->close(fhandle);
    CHK_OK(s);

    delete fhandle;
    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

// Returns the scripted results of `io` calls in order, and records the
// `(done, remaining)` arguments of each call.
struct ScriptedIo {
    struct Result {
        ssize_t ret;
        int err;
    };

    explicit ScriptedIo(std::vector<Result> _results)
        : results(std::move(_results)) {}

    ssize_t operator()(size_t done, size_t remaining) {
        calls.emplace_back(done, remaining);
        const Result& res = results[std::min(calls.size(), results.size()) - 1];
        errno = res.err;
        return res.ret;
    }

    std::vector<Result> results;
    std::vector<std::pair<size_t, size_t>> calls;
};

int transfer_all_aligned_resume_test()
{
    using Calls = std::vector<std::pair<size_t, size_t>>;

    // A partial transfer resumes from the last aligned boundary.
    ScriptedIo io({{700, 0}, {1536, 0}});
    TransferResult r = transfer_all(2048, false, 512, std::ref(io));
    CHK_OK(r.ok);
    CHK_EQ(0, r.numRetries);
    CHK_OK(io.calls == Calls({{0, 2048}, {512, 1536}}));

    // Without alignment, it resumes exactly where it stopped.
    io = ScriptedIo({{700, 0}, {1348, 0}});
    r = transfer_all(2048, false, 0, std::ref(io));
    CHK_OK(r.ok);
    CHK_OK(io.calls == Calls({{0, 2048}, {700, 1348}}));

    // The end of the transfer may be unaligned.
    io = ScriptedIo({{700, 0}});
    r = transfer_all(700, true, 512, std::ref(io));
    CHK_OK(r.ok);
    CHK_EQ(1, io.calls.size());

    // Transferring less than one aligned unit is no progress,
    // so it should give up after the retry limit.
    io = ScriptedIo({{100, 0}});
    r = transfer_all(2048, false, 512, std::ref(io));
    CHK_NOT(r.ok);
    CHK_EQ(0, r.lastErrno);
    CHK_EQ(FILEOPS_MAX_TRIES, io.calls.size());
    for (auto& entry: io.calls) CHK_EQ(0, entry.first);

    return 0;
}

int transfer_all_retry_policy_test()
{
    // EINTR: retry immediately, without backoff.
    ScriptedIo io({{-1, EINTR}, {256, 0}});
    TransferResult r = transfer_all(256, false, 0, std::ref(io));
    CHK_OK(r.ok);
    CHK_EQ(0, r.numRetries);
    CHK_EQ(2, io.calls.size());

    // EAGAIN, EBUSY, EIO: retry with backoff.
    for (int err: {EAGAIN, EBUSY, EIO}) {
        io = ScriptedIo({{-1, err}, {256, 0}});
        r = transfer_all(256, false, 0, std::ref(io));
        CHK_OK(r.ok);
        CHK_EQ(1, r.numRetries);

        io = ScriptedIo({{-1, err}});
        r = transfer_all(256, false, 0, std::ref(io));
        CHK_NOT(r.ok);
        CHK_EQ(err, r.lastErrno);
        CHK_EQ(FILEOPS_MAX_TRIES, io.calls.size());
    }

    // ENOSPC, EBADF, EINVAL: fail immediately.
    for (int err: {ENOSPC, EBADF, EINVAL}) {
        io = ScriptedIo({{-1, err}, {256, 0}});
        r = transfer_all(256, false, 0, std::ref(io));
        CHK_NOT(r.ok);
        CHK_EQ(err, r.lastErrno);
        CHK_EQ(1, io.calls.size());
    }

    // 0 means EOF for reads, but no progress for writes.
    io = ScriptedIo({{0, 0}, {256, 0}});
    r = transfer_all(256, true, 0, std::ref(io));
    CHK_NOT(r.ok);
    CHK_EQ(1, io.calls.size());

    io = ScriptedIo({{0, 0}, {256, 0}});
    r = transfer_all(256, false, 0, std::ref(io));
    CHK_OK(r.ok);
    CHK_EQ(1, r.numRetries);

    return 0;
}

#ifdef __linux__
int partial_write_limit_test()
{
    const std::string prefix = "file_posix_size_limit_test";
    TestSuite::clearTestFile(prefix);
    const std::string filename = TestSuite::getTestFileName(prefix);
    const pid_t child = fork();
    CHK_OK(child >= 0);
    if (child == 0) {
        // Isolate the limit and signal handler from the other file tests.
        const struct rlimit limit = {128, 128};
        if (signal(SIGXFSZ, SIG_IGN) == SIG_ERR ||
            setrlimit(RLIMIT_FSIZE, &limit) != 0) {
            _exit(1);
        }

        FileOpsPosix ops;
        FileHandle* handle = nullptr;
        if (!ops.open(&handle, filename, FileOps::NORMAL)) _exit(2);
        char buf[256];
        memset(buf, 'x', sizeof(buf));

        // The first syscall writes 128 bytes. Subsequent calls beyond the
        // file limit fail with EFBIG. Retrying the same prefix must not hang.
        alarm(5);
        if (ops.pwrite(handle, buf, sizeof(buf), 0) !=
                Status::FILE_WRITE_SIZE_MISMATCH ||
            ops.eof(handle) != 128 ||
            ops.append(handle, buf, 1) != Status::FILE_WRITE_SIZE_MISMATCH) {
            _exit(3);
        }
        alarm(0);
        if (!ops.close(handle)) _exit(4);
        delete handle;
        _exit(0);
    }

    int status = 0;
    const pid_t finished = waitpid(child, &status, 0);
    TestSuite::clearTestFile(prefix);
    CHK_EQ(child, finished);
    CHK_EQ(0, status);
    return 0;
}
#endif

int fsync_test()
{
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);

    Status s;
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_OK(s);

    s = ops->flush(fhandle);
    CHK_OK(s);

    s = ops->fsync(fhandle);
    CHK_OK(s);

    s = ops->close(fhandle);
    CHK_OK(s);

    delete fhandle;
    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

int exist_test() {
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);
    std::string not_exist_filename = "not_exist";

    Status s;
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    // Open, write something, close.
    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_OK(s);

    s = ops->flush(fhandle);
    CHK_OK(s);

    s = ops->close(fhandle);
    CHK_OK(s);

    // Should exist.
    CHK_OK(ops->exist(filename.c_str()));

    // Should not exist.
    CHK_NOT(ops->exist(not_exist_filename.c_str()));

    delete fhandle;
    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

int remove_test() {
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);

    Status s;
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    // Open, write something, close.
    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_OK(s);

    s = ops->flush(fhandle);
    CHK_OK(s);

    s = ops->close(fhandle);
    CHK_OK(s);

    // Remove it.
    s = ops->remove(filename.c_str());
    CHK_OK(s);

    // Should not exist.
    CHK_NOT(ops->exist(filename.c_str()));

    delete fhandle;
    delete ops;

    return 0;
}

int mkdir_test() {
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string dirname = TestSuite::getTestFileName(prefix);
    std::string filename = dirname + "/file";

    Status s;
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle;
    char buf[256];

    // Directory should not exist
    CHK_NOT(ops->exist(dirname.c_str()));

    // Make a directory
    s = ops->mkdir(dirname.c_str());
    CHK_OK(s);

    // Open, write something, close.
    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    memset(buf, 'x', 256);
    s = ops->pwrite(fhandle, buf, 256, 0);
    CHK_OK(s);

    s = ops->flush(fhandle);
    CHK_OK(s);

    s = ops->close(fhandle);
    CHK_OK(s);

    // Remove file.
    s = ops->remove(filename.c_str());
    CHK_OK(s);

    // Remove directory.
    s = ops->remove(dirname.c_str());
    CHK_OK(s);

    // Directory should not exist
    CHK_NOT(ops->exist(dirname.c_str()));

    delete fhandle;
    delete ops;

    return 0;
}

int get_ops_test() {
    const std::string prefix = "file_posix_test";
    TestSuite::clearTestFile(prefix);
    std::string filename = TestSuite::getTestFileName(prefix);

    Status s;
    FileOps *ops = new FileOpsPosix();
    FileHandle* fhandle;

    s = ops->open(&fhandle, filename.c_str(), FileOps::NORMAL);
    CHK_OK(s);

    // Return value of ops() should be same to the original ops.
    CHK_EQ(ops, fhandle->ops());

    // Call close() using ops() member function,
    // instead of ops pointer.
    s = fhandle->ops()->close(fhandle);
    CHK_OK(s);

    delete fhandle;
    delete ops;
    TestSuite::clearTestFile(prefix);

    return 0;
}

int main(int argc, char** argv) {
    TestSuite test(argc, argv);

    test.doTest("read write without open test", read_write_without_open_test);
    test.doTest("normal read write test", normal_read_write_test);
    test.doTest("file EOF test", eof_test);
    test.doTest("read past EOF test", read_past_eof_test);
    test.doTest("transfer all aligned resume test",
                transfer_all_aligned_resume_test);
    test.doTest("transfer all retry policy test",
                transfer_all_retry_policy_test);
#ifdef __linux__
    test.doTest("partial write at the file size limit", partial_write_limit_test);
#endif
    test.doTest("file fsync test", fsync_test);
    test.doTest("file exist test", exist_test);
    test.doTest("file remove test", remove_test);
    test.doTest("file mkdir test", mkdir_test);
    test.doTest("get ops test", get_ops_test);

    return 0;
}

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

#pragma once

#include "internal_helper.h"

#include <algorithm>
#include <cerrno>
#include <sys/types.h>

namespace jungle {

static const size_t FILEOPS_MAX_TRIES = 10;
static const size_t FILEOPS_MAX_SLEEP_US = 500000; // 500 ms

enum class RetryPolicy {
    IMMEDIATELY,
    WITH_BACKOFF,
    NEVER,
};

inline RetryPolicy get_retry_policy(int err) {
    switch (err) {
    case EINTR:
        // Interrupted by a signal before any data was transferred.
        return RetryPolicy::IMMEDIATELY;
    case EAGAIN:
#if EWOULDBLOCK != EAGAIN
    case EWOULDBLOCK:
#endif
    case EBUSY:
        // Resource is temporarily unavailable or busy.
    case EIO:
        // May be transient, but repeated failures usually indicate
        // a persistent device or filesystem error, hence the retry limit.
        return RetryPolicy::WITH_BACKOFF;
    default:
        // ENOSPC, EBADF, EINVAL, EFBIG, etc.: retrying will not help
        // until the underlying condition is resolved by the caller.
        return RetryPolicy::NEVER;
    }
}

struct TransferResult {
    bool ok = true;
    // `errno` of the last failed call, or 0 if it was EOF.
    int lastErrno = 0;
    // Total number of retries with backoff.
    size_t numRetries = 0;
};

// Calls `io(done, remaining)` until `count` bytes are transferred in total,
// continuing from where a partial transfer left off. Failed calls are
// retried according to `get_retry_policy()`, and `on_retry(err, num_retries)`
// is invoked before each backoff. If `zero_is_eof` is set, `io` returning 0
// is treated as EOF and fails immediately.
//
// If `align_size` is non-zero, a partial transfer resumes from the last
// `align_size` boundary instead, so that `done` passed to `io` is always
// aligned (as required by direct I/O). The bytes after that boundary are
// transferred again, which is harmless as they are the same data at the
// same offset. Only the end of the transfer (`count`) may be unaligned.
template<typename IoFunc, typename RetryFunc>
TransferResult transfer_all(size_t count,
                            bool zero_is_eof,
                            size_t align_size,
                            IoFunc io,
                            RetryFunc on_retry)
{
    TransferResult result;
    size_t done = 0;
    size_t num_tries = 0;
    size_t sleep_time_us = 1;
    while (done < count) {
        const ssize_t r = io(done, count - done);
        size_t new_done = done;
        if (r > 0) {
            new_done += r;
            if (align_size && new_done < count) {
                new_done -= new_done % align_size;
            }
        }
        if (new_done > done) {
            done = new_done;
            // Progress was made, reset the backoff.
            num_tries = 0;
            sleep_time_us = 1;
            continue;
        }

        RetryPolicy policy = RetryPolicy::WITH_BACKOFF;
        result.lastErrno = (r < 0) ? errno : 0;
        if (r < 0) {
            policy = get_retry_policy(result.lastErrno);
        } else if (r == 0 && zero_is_eof) {
            result.ok = false;
            return result;
        }
        // Otherwise, no progress was made without setting `errno` (0 returned
        // for a write, or less than `align_size` transferred), so treat it as
        // a transient condition.

        if (policy == RetryPolicy::IMMEDIATELY) continue;

        if (policy == RetryPolicy::NEVER || ++num_tries >= FILEOPS_MAX_TRIES) {
            result.ok = false;
            return result;
        }

        on_retry(result.lastErrno, ++result.numRetries);
        Timer::sleepUs(sleep_time_us);
        sleep_time_us = std::min(sleep_time_us * 2, FILEOPS_MAX_SLEEP_US);
    }
    return result;
}

template<typename IoFunc>
TransferResult transfer_all(size_t count,
                            bool zero_is_eof,
                            size_t align_size,
                            IoFunc io)
{
    return transfer_all(count, zero_is_eof, align_size, io, [](int, size_t) {});
}

} // namespace jungle

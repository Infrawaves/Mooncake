#pragma once

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace mooncake::detail {

struct UringSubmitResult {
    unsigned submitted = 0;
    unsigned pending = 0;
    int error = 0;
};

template <typename PendingFn, typename SubmitFn, typename YieldFn>
UringSubmitResult submit_all_pending(PendingFn&& pending_fn,
                                     SubmitFn&& submit_fn, YieldFn&& yield_fn,
                                     unsigned max_transient_retries = 64) {
    UringSubmitResult result;
    unsigned transient_retries = 0;

    while ((result.pending = pending_fn()) != 0) {
        int ret = submit_fn(result.pending);
        if (ret > 0) {
            if (static_cast<unsigned>(ret) > result.pending) {
                result.error = -EIO;
                return result;
            }
            result.submitted += static_cast<unsigned>(ret);
            transient_retries = 0;
            continue;
        }

        if (ret == -EINTR || ret == -EAGAIN || ret == -ENOMEM) {
            if (transient_retries++ < max_transient_retries) {
                yield_fn();
                continue;
            }
        }

        result.error = ret == 0 ? -EIO : ret;
        result.pending = pending_fn();
        return result;
    }

    return result;
}

// The re-read that resumes an O_DIRECT read short of its end. The part not
// yet delivered is [off + done, off + len); an O_DIRECT read must start and
// end on the alignment boundary, so the re-read starts at the boundary at or
// below off + done and ends at the boundary at or above off + len. Its first
// `skip` bytes were delivered already and are only read to stay aligned.
struct DirectResumeRange {
    int64_t off = 0;
    size_t len = 0;
    size_t skip = 0;
};

inline DirectResumeRange direct_resume_range(int64_t off, size_t len,
                                             size_t done, size_t align) {
    const int64_t a = static_cast<int64_t>(align);
    const int64_t resume = off + static_cast<int64_t>(done);
    const int64_t end = off + static_cast<int64_t>(len);
    DirectResumeRange range;
    range.off = resume / a * a;
    range.len = static_cast<size_t>((end + a - 1) / a * a - range.off);
    range.skip = static_cast<size_t>(resume - range.off);
    return range;
}

// How many new bytes a re-read of `got` bytes delivers: those past the part
// delivered already, up to the `remaining` bytes the caller still wants.
inline size_t direct_resume_new_bytes(const DirectResumeRange& range,
                                      size_t got, size_t remaining) {
    if (got <= range.skip) return 0;
    return std::min(got - range.skip, remaining);
}

}  // namespace mooncake::detail

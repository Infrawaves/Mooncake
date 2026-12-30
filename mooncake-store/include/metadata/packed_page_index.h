#pragma once

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <iterator>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>

#include "common/transparent_string_hash.h"

namespace mooncake::route {

inline constexpr size_t kDefaultPackedPageWidth = 2;
inline constexpr size_t kMinPackedPageWidth = 2;
inline constexpr size_t kMaxPackedPageWidth = 32;
inline constexpr size_t kPackedPageDigestSize = 64;
inline constexpr std::string_view kPackedPageTag = "sglp";
inline constexpr std::string_view kPackedPageVersion = "v1:";

// Only sglp<digits>v1: reserves a namespace, even if its width or suffix
// is malformed. Ordinary names that happen to start with sglp stay usable.
inline std::string_view PackedPageWidthToken(std::string_view key) {
    if (!key.starts_with(kPackedPageTag)) return {};
    key.remove_prefix(kPackedPageTag.size());
    const auto end = key.find_first_not_of("0123456789");
    if (end == key.npos || !key.substr(end).starts_with(kPackedPageVersion)) {
        return {};
    }
    return key.substr(0, end);
}

// Zero denotes an invalid width. Reject leading zeroes and stop before
// another digit could overflow, even on arbitrarily long input.
inline size_t ParsePackedPageWidth(std::string_view token) {
    if (token.empty() || token.front() == '0') return 0;
    size_t width = 0;
    for (char digit : token) {
        if (digit < '0' || digit > '9') return 0;
        width = width * 10 + (digit - '0');
        if (width > kMaxPackedPageWidth) return 0;
    }
    return width >= kMinPackedPageWidth ? width : 0;
}

// sglp<N>v1:<layout>:<H1>[:...:<HN>]. Short tails retain the group's
// width in their name. The client and index can parse it without a config.
inline std::string_view PackedPageHead(std::string_view key,
                                       size_t expected_width = 0) {
    const auto token = PackedPageWidthToken(key);
    const size_t width = ParsePackedPageWidth(token);
    if (!width || (expected_width && width != expected_width)) return {};
    constexpr size_t digest = kPackedPageDigestSize;
    const size_t prefix =
        kPackedPageTag.size() + token.size() + kPackedPageVersion.size();
    const size_t head_size = prefix + 2 * digest + 1;
    if (key.size() < head_size ||
        key.size() > head_size + (width - 1) * (digest + 1) ||
        (key.size() - head_size) % (digest + 1) != 0) {
        return {};
    }
    for (size_t start = prefix; start < key.size(); start += digest + 1) {
        if (key[start - 1] != ':') return {};
        for (const char c : key.substr(start, digest)) {
            if (!(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f')) return {};
        }
    }
    return key.substr(0, head_size);
}

// One view per immutable, address-stable slot key. Shard by head so that
// every key sharing a prefix is in one contiguous interval of the same set.
class PackedPageIndex {
   public:
    // The caller holds the slot exclusively from publication through Add,
    // and removes its entry before the slot can be reclaimed.
    void Add(const std::string& key) {
        auto head = PackedPageHead(key);
        if (head.empty()) return;
        auto& stripe = stripes_[StripeIndex(head)];
        std::unique_lock lock(stripe.mutex);
        [[maybe_unused]] const bool inserted =
            stripe.members.insert(key).second;
        assert(inserted);
    }

    void Remove(const std::string& key) {
        auto head = PackedPageHead(key);
        if (head.empty()) return;
        auto& stripe = stripes_[StripeIndex(head)];
        std::unique_lock lock(stripe.mutex);
        [[maybe_unused]] const auto removed = stripe.members.erase(key);
        assert(removed == 1);
    }

    // Matching lengths never increase as we walk away from lower_bound(key)
    // on either side. Merge the two walks, trying the better neighbor first.
    // The first true callback commits the selection and may grant a lease.
    template <class Readable>
    [[nodiscard]] std::optional<std::string> BestReadable(
        std::string_view key, Readable&& readable) const {
        const auto head = PackedPageHead(key);
        if (head.empty()) return std::nullopt;
        const auto& stripe = stripes_[StripeIndex(head)];
        const auto& keys = stripe.members;
        auto match = [&](std::string_view other) -> size_t {
            if (!other.starts_with(head)) return 0;
            constexpr size_t step = 1 + kPackedPageDigestSize;
            size_t end = head.size();
            const auto limit = std::min(key.size(), other.size());
            while (end + step <= limit &&
                   key.substr(end, step) == other.substr(end, step)) {
                end += step;
            }
            return end;
        };
        std::string left, right;
        for (;;) {
            bool take_left;
            {
                std::shared_lock lock(stripe.mutex);
                // One lookup on the first attempt. After a failed check,
                // resume strictly outside the keys already tried.
                const auto hi = right.empty() ? keys.lower_bound(key)
                                              : keys.upper_bound(right);
                const std::string_view bound =
                    left.empty() ? key : std::string_view(left);
                const auto lo = left.empty() && right.empty()
                                    ? hi
                                    : keys.lower_bound(bound);
                const size_t left_match =
                    lo == keys.begin() ? 0 : match(*std::prev(lo));
                const size_t right_match = hi == keys.end() ? 0 : match(*hi);
                if (!left_match && !right_match) return std::nullopt;
                take_left = left_match > right_match;
                if (take_left) {
                    left.assign(*std::prev(lo));
                } else {
                    right.assign(*hi);
                }
            }
            // Writers lock the slot before the index. Drop the index lock
            // before looking up a slot, and retain only owned cursor strings.
            auto& candidate = take_left ? left : right;
            if (readable(candidate)) return std::move(candidate);
        }
    }

   private:
    struct Stripe {
        mutable std::shared_mutex mutex;
        std::set<std::string_view> members;
    };
    static constexpr size_t kStripes = 64;
    static size_t StripeIndex(std::string_view head) {
        return TransparentStringHash{}(head) % kStripes;
    }
    std::array<Stripe, kStripes> stripes_;
};

}  // namespace mooncake::route

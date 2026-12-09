#pragma once

// One placement rule for copies of an object that must not share a machine.
//
// A caller declares which existing copies a new copy must be kept apart from
// (PlacementConstraint::must_differ_from); CheckPlacement decides, for one
// candidate location, whether that holds. The same call is used to choose a
// target and, once the copy is written, to check the actual holder against
// the copies the object has then. What counts as "the same machine" (same
// client, same host) and what an unknown host means are decided here only.

#include <algorithm>
#include <string>
#include <tuple>
#include <vector>

#include "types.h"

namespace mooncake {

// Where a copy is, or would be: the client that owns it and that client's
// physical host. An empty host means the host is not known.
struct ReplicaLocation {
    UUID client{};
    std::string host;

    bool operator==(const ReplicaLocation&) const = default;
    bool operator<(const ReplicaLocation& o) const {
        return std::tie(client, host) < std::tie(o.client, o.host);
    }
};

struct PlacementConstraint {
    // The new copy must not be on the client or the host of any of these.
    std::vector<ReplicaLocation> must_differ_from;

    void Add(ReplicaLocation location) {
        must_differ_from.push_back(std::move(location));
    }
    // Sorted and without duplicates, so equal constraints compare equal
    // whatever order their copies were listed in.
    void Normalize() {
        std::sort(must_differ_from.begin(), must_differ_from.end());
        must_differ_from.erase(
            std::unique(must_differ_from.begin(), must_differ_from.end()),
            must_differ_from.end());
    }
    bool operator==(const PlacementConstraint&) const = default;
};

enum class PlacementVerdict {
    kAllowed,   // provably on another client and another host than every copy
    kConflict,  // on the client or the host of some copy
    kUnknown,   // a host involved is unknown, so neither can be shown
};

// kConflict if the candidate shares a (non-zero) client with a copy, or a
// known host with one. Otherwise kUnknown if the candidate's host or any copy's
// host is unknown. Otherwise kAllowed. Callers must treat kUnknown as "not
// allowed": an unknown host is never taken to mean a different machine.
inline PlacementVerdict CheckPlacement(const ReplicaLocation& candidate,
                                       const PlacementConstraint& constraint) {
    bool unknown = candidate.host.empty();
    for (const auto& copy : constraint.must_differ_from) {
        // A zero client marks a copy whose owner is unknown: it matches no
        // candidate by client, and its empty host makes the verdict unknown.
        if (copy.client != UUID{} && copy.client == candidate.client) {
            return PlacementVerdict::kConflict;
        }
        if (copy.host.empty()) {
            unknown = true;
        } else if (!candidate.host.empty() && copy.host == candidate.host) {
            return PlacementVerdict::kConflict;
        }
    }
    return unknown ? PlacementVerdict::kUnknown : PlacementVerdict::kAllowed;
}

inline bool PlacementAllowed(const ReplicaLocation& candidate,
                             const PlacementConstraint& constraint) {
    return CheckPlacement(candidate, constraint) == PlacementVerdict::kAllowed;
}

}  // namespace mooncake

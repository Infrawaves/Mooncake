#pragma once

// OffloadingReclaimer: a Reclaimer that keeps an object's data on local disk
// before its memory goes. Layered over the reclaimer that does the releasing:
//
// - An object that already has a completed local-disk replica loses nothing,
//   so its memory goes through the inner reclaimer as it is. One being
//   removed does not count: once its removal is durable it is gone.
// - An object with an offload already in flight keeps its data through the
//   replica that offload pinned, which no plan names while pinned, so its
//   memory goes through the inner reclaimer too. Another offload would pin a
//   replica nothing unpins: an object tracks one offload at a time.
// - Otherwise one memory replica the plan names is pinned and queued for
//   offload, and the rest are released now: the data survives through the
//   pinned one, which a later run frees once the copy lands.
// - When no offload can be queued, the object waits for a later run, unless
//   force_evict lets it go without one. With force_evict, a run that has
//   queued `cap` offloads lets the rest go without one too.
//
// Two options change this for a master that offloads at PutEnd too:
//
// - Without offload_missing, an object with no local-disk replica goes
//   through the inner reclaimer as it is: only the PutEnd offload keeps it.
// - With refresh_disk, an object whose completed local-disk replica it
//   leaves alone, and that was read since its put, has that replica's owner
//   asked to refresh its LRU time, so data still in use is not the first the
//   disk evicts.

#include <chrono>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "eviction/reclaimer.h"
#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {
namespace eviction {

// Where offloads are queued.
class OffloadQueue {
   public:
    // Queues `source`, a memory replica of the object `key` names, for a copy
    // to its host's local disk. True when it was queued, in which case the
    // destinations are appended to `mirror_clients`.
    virtual bool Push(const TenantId& tenant_id, const std::string& key,
                      Replica& source, std::vector<UUID>* mirror_clients) = 0;
    // Asks `disk_client`, which holds the object's local-disk replica, to
    // refresh its LRU time. Best effort: a refresh that cannot be queued is
    // dropped.
    virtual void Refresh(const TenantId& tenant_id, const std::string& key,
                         const UUID& disk_client) {
        (void)tenant_id;
        (void)key;
        (void)disk_client;
    }

   protected:
    ~OffloadQueue() = default;
};

class OffloadingReclaimer final : public Reclaimer {
   public:
    struct Options {
        // How many offloads one run may queue; enforced with force_evict.
        long cap = 0;
        // Let an object go without its offload rather than keep it.
        bool force_evict = false;
        // Offload an object that has no local-disk replica.
        bool offload_missing = true;
        // Refresh the local-disk replica of an object read since its put.
        bool refresh_disk = false;
        // An object counts as read since its put when its lease runs out
        // later than this after the put started. PutEnd leaves the lease at
        // the put's end; any read or existence check extends it by the
        // lease TTL, and so do the queries of the primary offload and of the
        // SSD backup shortly after the put, which this gap must outlast.
        std::chrono::milliseconds read_gap{0};
    };

    // `inner` and `queue` outlive the reclaimer.
    OffloadingReclaimer(Reclaimer& inner, OffloadQueue& queue, Options options)
        : inner_(inner), queue_(queue), options_(options) {}

    tl::expected<Effect, ErrorCode> Apply(metadata::Namespace& ns,
                                          const route::WriteGuard& hold,
                                          const Plan& plan,
                                          const Report& so_far) override;
    void TearDown(metadata::Namespace& ns,
                  const route::WriteGuard& hold) override {
        inner_.TearDown(ns, hold);
    }

   private:
    // The plan carried out by the inner reclaimer, without an offload.
    tl::expected<Effect, ErrorCode> WithoutOffload(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const Plan& plan, const Report& so_far, DropReason reason);

    Reclaimer& inner_;
    OffloadQueue& queue_;
    const Options options_;
};

}  // namespace eviction
}  // namespace mooncake

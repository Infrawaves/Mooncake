#pragma once

#include <boost/functional/hash.hpp>
#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "mutex.h"
#include "placement/placement_constraint.h"
#include "types.h"

namespace mooncake {

// Master-side bookkeeping for SSD backups: a second, SSD-only copy of each
// object kept on a client other than the one holding its DRAM copy, so that
// losing one client does not break every prefix that touched it.
//
// The coordinator only decides *where* backups go and queues the work. It
// never touches object metadata and never holds a reference on the source
// DRAM copy: a backup client reads the source with an ordinary leased read,
// and a source evicted before that read simply yields no backup.
//
// Thread-safe. All methods take one internal mutex for a short, bounded time
// and never call back into the master, so they are safe to call while a key
// lock is held.
class SsdBackupCoordinator {
   public:
    using Clock = std::chrono::steady_clock;

    struct Config {
        bool enabled = false;
        // A batch is dispatched once it reaches either limit (one bucket).
        uint64_t batch_bytes = 256ULL << 20;
        uint32_t batch_keys = 500;
        // A partial batch older than this is dispatched anyway.
        std::chrono::milliseconds batch_max_age{10000};
        // A batch delivered to its holder (handed out in a heartbeat
        // response) and not acknowledged within this time has its
        // reservation released and counts as a timeout towards the holder's
        // cooldown. Its objects are counted as unconfirmed, not as lost: a
        // late acknowledgement can still register them.
        std::chrono::milliseconds task_timeout{30000};
        // A client whose last backup heartbeat is older than this gets no new
        // batches, and its batches not yet handed out are moved back to the
        // waiting queue for another client (they were never delivered, so
        // moving them cannot duplicate a backup). It stays registered, and
        // counts as busy rather than gone, until the master removes it
        // (RemoveClient). Backup heartbeats come only between a holder's
        // rounds, so a busy holder can pass this without being down.
        std::chrono::milliseconds candidate_stale_after{30000};
        // Dispatched-but-unacknowledged bytes allowed per backup client.
        uint64_t max_inflight_bytes_per_client = 2ULL << 30;
        // A client whose backup usage reaches this fraction of its backup
        // capacity receives no new batches until it reports less (its
        // batches wait meanwhile, see defer_max_age). Clients demote pinned
        // backups from a lower high watermark (FileStorage::BackupConfig::
        // pin_high_ratio, which must stay below this).
        double max_usage_ratio = 0.98;
        // Upper bounds on queued work, so an absent client cannot grow
        // master memory without limit. Overflow drops the newest work.
        size_t max_pending_batches_per_client = 64;
        size_t max_refreshes_per_client = 200000;
        // Refreshes handed to one client per heartbeat; the rest wait for its
        // next heartbeat (bounds the response and the client's work per
        // round). Refreshes past max_refreshes_per_client are dropped and
        // counted (refreshes_dropped). 0: no per-heartbeat limit.
        size_t max_refreshes_per_heartbeat = 50000;
        // Batches handed to one client per heartbeat. Must match Hybrid's
        // FileStorage::kFullBackupRoundBatches because the response does not
        // carry this cap; Hybrid uses it to detect a full round.
        size_t max_batches_per_heartbeat = 4;
        // A batch whose eligible clients are all busy (usage limit, inflight
        // budget or queue full) waits on the master for up to defer_max_age
        // and is placed on a later heartbeat instead of being dropped: in
        // order within a source, oldest first across sources. A write burst
        // faster than the backup clients then delays its backups rather than
        // losing them. 0 drops busy batches at once. The age counts from the
        // first time a batch had to wait or was queued, and is not reset when
        // the batch is moved off a stale or removed client.
        std::chrono::milliseconds defer_max_age{600000};
        // Waiting limits, per source client (all its batches, whatever other
        // client they must also avoid) and in total. Tasks bound master
        // memory (each holds a tenant and a key string); bytes bound the
        // backup work queued behind one source.
        uint64_t max_deferred_bytes_per_source = 16ULL << 30;
        uint64_t max_deferred_tasks_per_source = 1000000;
        uint64_t max_deferred_tasks_total = 4000000;
        // A client whose last `max_consecutive_timeouts` batches all timed
        // out is skipped for `failure_cooldown`; any completed batch resets.
        uint32_t max_consecutive_timeouts = 3;
        std::chrono::milliseconds failure_cooldown{60000};
        // Interval of the INFO summary line (per-dispatch detail is VLOG(1)).
        std::chrono::milliseconds summary_interval{60000};

        static Config FromEnvironment();
    };

    struct Stats {
        uint64_t batches_dispatched = 0;
        uint64_t batches_completed = 0;
        uint64_t batches_timed_out = 0;
        uint64_t batches_unplaced = 0;  // no eligible backup client
        uint64_t refreshes_dropped = 0;
        uint64_t candidates_cooling_down = 0;  // skipped for timeouts
        uint64_t batches_unknown_host = 0;     // source host unknown
        // Objects whose backup was dropped (not placed): no eligible
        // target, unknown host, or target queue full. Best effort: these
        // stay without a backup until written or promoted again.
        uint64_t objects_unplaced = 0;
        // Batches that waited because every eligible client was busy.
        uint64_t batches_deferred = 0;
        // Full passes over sources_ to retry waiting batches; useful for
        // verifying conditional retry frequency under load.
        uint64_t deferred_retry_passes = 0;
        // Batches not kept or dropped while waiting, by cause (their objects
        // are also counted in objects_unplaced): a waiting limit was full,
        // the wait reached defer_max_age, no eligible client was left when
        // retried, or the source client was removed.
        uint64_t deferred_overflow = 0;
        uint64_t deferred_expired = 0;
        uint64_t deferred_no_candidate = 0;
        uint64_t deferred_removed = 0;
        // Batches (and their objects) taken back from a client before it
        // received them, because it went stale or was removed, to be placed
        // again. Each move counts once.
        uint64_t batches_requeued = 0;
        uint64_t objects_requeued = 0;
        // Objects of delivered batches that timed out (task_timeout): their
        // outcome is unknown, a late acknowledgement may still register
        // them. Not part of objects_unplaced.
        uint64_t objects_unconfirmed = 0;
        // Delivered batches of a removed client: its acknowledgement cannot
        // register anything, so their objects are counted in
        // objects_unplaced.
        uint64_t inflight_removed = 0;
        // Objects skipped by OnPut because the same (tenant, key, version)
        // already has an active queued/waiting/dispatched backup task.
        uint64_t dedup_skipped = 0;
        // Now (not counters): batches, bytes and tasks waiting, and the age
        // of the oldest waiting batch (0 when none).
        uint64_t waiting_batches = 0;
        uint64_t waiting_bytes = 0;
        uint64_t waiting_tasks = 0;
        double waiting_oldest_age_seconds = 0;
        // Put-to-backup latency of batches that registered objects: from
        // the first put of the batch to the registration of its holder's ACK
        // (an upper bound for every object of the batch). Sum and count since
        // start, maximum since start and over the current summary interval
        // (reset by the summary log line).
        // Successful registration calls (RecordBackedUp), not distinct
        // batches: concurrent ACKs of one batch may each register some keys.
        uint64_t backed_up_batches = 0;
        // Of those, the ones that took a latency sample, and the ones that
        // found no timing (already claimed, or dropped after
        // kBatchTimingHorizon). Timing records dropped unclaimed are counted
        // apart (batch_timing_dropped): they are records, not batches, and
        // overlap with later untimed registrations of the same batch.
        uint64_t put_to_backup_timed = 0;
        uint64_t backed_up_untimed = 0;
        uint64_t batch_timing_dropped = 0;
        // Delivered batches that timed out and later had a late ACK register
        // at least one backup object (counted once per batch).
        uint64_t late_confirmed_batches = 0;
        double put_to_backup_seconds_sum = 0;
        double put_to_backup_seconds_max = 0;
        double put_to_backup_seconds_window_max = 0;
    };

    explicit SsdBackupCoordinator(Config config);

    [[nodiscard]] bool Enabled() const { return config_.enabled; }
    [[nodiscard]] const Config& GetConfig() const { return config_; }

    // Record a newly written object whose DRAM copy lives on `source`.
    // `apart_from`: the object's other copies the backup must not share a
    // machine with (see placement/placement_constraint.h), e.g. its primary
    // SSD copy. The source itself is always added. A copy whose host is
    // empty here is looked up when the batch is placed; one still unknown
    // then fails the batch closed. Items are batched per (source, the
    // clients in `apart_from`).
    void OnPut(const UUID& source, const std::string& source_host,
               BackupTaskItem item, Clock::time_point now,
               PlacementConstraint apart_from);
    // Same, with at most one other client to stay apart from.
    void OnPut(const UUID& source, const std::string& source_host,
               BackupTaskItem item, Clock::time_point now = Clock::now(),
               std::optional<UUID> also_avoid = std::nullopt);

    // Backup heartbeat from `client`: refresh its usage, expire this
    // client's own timed-out reservations, retry waiting batches if room
    // freed up, and hand out queued batches and refreshes.
    BackupHeartbeatResponse OnHeartbeat(const UUID& client,
                                        const std::string& client_host,
                                        const std::string& endpoint,
                                        int64_t backup_used_bytes,
                                        int64_t backup_capacity_bytes,
                                        Clock::time_point now = Clock::now());

    // Periodic cluster-wide maintenance: expire timed-out inflight batches
    // across all clients, drop expired deferred batches, requeue undelivered
    // batches from stale holders, retry deferred work, flush aged partial
    // source batches, prune empty sources, and log periodic summaries.
    void Maintain(Clock::time_point now = Clock::now());

    // The backup client finished (successfully or not) a dispatched batch.
    // Returns true if this call claimed an active inflight entry for
    // (client, batch_id), giving the caller ownership of batch-level fallback
    // cleanup on early return.
    bool OnBatchDone(const UUID& client, uint64_t batch_id);
    // Release active-task index entries for one object version if they still
    // belong to `batch_id` (and `holder` when known). Call under the object
    // lock once the batch's entry for the object is settled: its backup
    // registered, or its registration refused (before queueing a successor,
    // which this entry would otherwise deduplicate).
    void CompleteActiveTask(const std::string& tenant_id,
                            const std::string& key, int64_t version,
                            uint64_t batch_id,
                            std::optional<UUID> holder = std::nullopt);
    // Fallback cleanup when the winning NotifyBackupDone call returns early or
    // skips tasks: releases active entries still owned by `(holder, batch_id)`.
    void ReleaseBatchActiveTasks(const UUID& holder, uint64_t batch_id);
    // Batch `batch_id` registered backups now (for `client`, if known). The
    // first call for a batch claims its timing (kept from dispatch on, apart
    // from the inflight reservation, so a late ACK after a timeout or the
    // winner of two concurrent ACKs still finds it) and returns the seconds
    // since the batch's first put; later calls, or a batch whose timing is
    // gone, return none (counted as untimed). If the batch previously timed
    // out, its first confirmed registration increments late_confirmed_batches.
    std::optional<double> RecordBackedUp(
        uint64_t batch_id, Clock::time_point now = Clock::now(),
        std::optional<UUID> client = std::nullopt);

    // Transport endpoint a reader uses to fetch `client`'s backups. Backup
    // replicas do not store it (saves ~32 B per backup on the master); it is
    // filled in when a backup descriptor is handed to a reader. Empty when
    // the client has not sent a backup heartbeat to this master yet.
    [[nodiscard]] std::string GetEndpoint(const UUID& client) const;
    // Physical host of `client` as known here (segment mount or backup
    // heartbeat); empty when unknown. Safe under a key lock.
    [[nodiscard]] std::string GetHost(const UUID& client) const;

    // Ask the holder of a backup to refresh its LRU time.
    void EnqueueRefresh(const UUID& holder, BackupRefreshItem item);
    // The same for many (holder, item) pairs under one lock, e.g. all the
    // refreshes of one batch of reads.
    void EnqueueRefreshes(
        std::vector<std::pair<UUID, BackupRefreshItem>> items);

    // Physical host of `client`, from its segment mount (host_id). Batches
    // from a source whose host is unknown are not placed (fail closed), and
    // candidates with an unknown host are not chosen.
    void SetClientHost(const UUID& client, const std::string& host,
                       Clock::time_point now = Clock::now());

    // Forget a client (unregistered or offboarded): drop its queued work and
    // its pending source batch.
    void RemoveClient(const UUID& client, Clock::time_point now = Clock::now());

    // Stop using a client as a backup holder (its SSD was unmounted) while
    // its DRAM stays: as RemoveClient for the batches it holds, but the
    // batches it is the source of and its host are kept.
    void RemoveBackupHolder(const UUID& client,
                            Clock::time_point now = Clock::now());

    // Drain: stop placing new backup batches on `clients` and on every other
    // client of their hosts, and move their batches not yet handed out to
    // other clients. Batches already handed out still complete and their
    // backups stay readable. Tracked per `job_id`: a client stays blocked
    // until every active `job_id` that blocked it calls UnblockClients, or
    // the client is removed (RemoveClient).
    void BlockClients(const UUID& job_id, const std::vector<UUID>& clients,
                      Clock::time_point now = Clock::now());
    // Undo `job_id`'s block for `clients`. Clients not blocked by `job_id`
    // (including ones removed and later blocked by another job) are skipped.
    void UnblockClients(const UUID& job_id, const std::vector<UUID>& clients);
    // Whether `client` (or its known host, or `host` if given) is blocked by
    // any drain job.
    [[nodiscard]] bool IsClientBlocked(const UUID& client,
                                       const std::string& host = {}) const;
    // Point-in-time snapshot of blocked clients/hosts and known client hosts,
    // taken once per drain round so per-key checks need not lock mutex_.
    struct BlockSnapshot {
        std::unordered_set<UUID, boost::hash<UUID>> blocked_clients;
        std::unordered_set<std::string> blocked_hosts;
        std::unordered_map<UUID, std::string, boost::hash<UUID>> hosts;

        [[nodiscard]] const std::string* HostOf(const UUID& client) const {
            auto it = hosts.find(client);
            return it == hosts.end() ? nullptr : &it->second;
        }
        [[nodiscard]] bool IsBlocked(const UUID& client,
                                     const std::string* host = nullptr) const {
            if (blocked_clients.empty()) return false;
            if (blocked_clients.contains(client)) return true;
            const std::string* h =
                (host != nullptr && !host->empty()) ? host : HostOf(client);
            return h != nullptr && !h->empty() && blocked_hosts.contains(*h);
        }
    };
    [[nodiscard]] BlockSnapshot SnapshotBlocked() const;

    [[nodiscard]] Stats GetStats() const;

    // Tests: one candidate's reservation state (nullopt: not a candidate).
    struct ClientSnapshot {
        uint64_t inflight_bytes = 0;
        std::vector<uint64_t> inflight_batches;  // sorted
        size_t queued_batches = 0;
        bool operator==(const ClientSnapshot&) const = default;
    };
    [[nodiscard]] std::optional<ClientSnapshot> SnapshotForTest(
        const UUID& client) const;
    // Tests: number of PendingSource entries currently held in sources_.
    [[nodiscard]] size_t PendingSourceCountForTest() const;

   private:
    // Batches of one source that share one constraint: the source plus the
    // clients its backups must stay apart from.
    using SourceKey = std::string;
    static SourceKey MakeSourceKey(const UUID& source,
                                   const PlacementConstraint& apart_from);

    struct PendingSource {
        uint64_t group_id = 0;
        UUID source{};
        std::string host;
        // The other copies, as given to OnPut (hosts may be empty).
        PlacementConstraint apart_from;
        // At flush: the source and apart_from with every host filled in.
        PlacementConstraint resolved;
        std::vector<BackupTaskItem> items;
        // Position in `items` of each pending tenant/key: a later put of the
        // same key replaces its task (one task identity per key and batch).
        std::unordered_map<std::string, size_t> index;
        uint64_t bytes = 0;
        Clock::time_point first_item_time{};
        Clock::time_point migrated_since{};
        // Formed batches waiting for a client that is not busy, oldest
        // first (see Config::defer_max_age).
        struct Deferred {
            uint64_t group_id = 0;
            std::vector<BackupTaskItem> items;
            uint64_t bytes = 0;
            Clock::time_point since{};
            Clock::time_point oldest_put{};
        };
        std::deque<Deferred> deferred;
    };

    struct ActiveTask {
        int64_t version = 0;
        UUID source{};
        SourceKey source_key;
        uint64_t batch_id = 0;   // > 0 when placed/dispatched, else 0
        uint64_t group_id = 0;   // > 0 while forming or deferred, else 0
        UUID holder{};           // set once placed on a candidate
        bool delivered = false;  // true once handed out in heartbeat
    };
    // Active tasks keyed by ScopedKey(tenant_id, key), tracking tasks from
    // OnPut through batching, deferred waiting, candidate queue, inflight, and
    // NotifyBackupDone registration/cleanup.
    std::unordered_map<std::string, ActiveTask> active_tasks_
        GUARDED_BY(mutex_);
    // Authoritative member list of dispatched batches (by batch_id) so
    // ReleaseBatchActiveTasks does not trust client-supplied tasks and
    // cleans up only entries still owned by (holder, batch_id).
    struct DispatchedMembers {
        UUID holder{};
        std::vector<std::pair<std::string, int64_t>>
            members;  // scoped_key, ver
    };
    std::unordered_map<uint64_t, DispatchedMembers> dispatched_members_
        GUARDED_BY(mutex_);
    uint64_t next_group_id_ GUARDED_BY(mutex_) = 1;

    void ReleaseActiveItemsLocked(const std::vector<BackupTaskItem>& items,
                                  uint64_t group_id, uint64_t batch_id);
    struct WaitingTaskMeta {
        Clock::time_point since{};
        Clock::time_point oldest_put{};
    };
    bool RemoveTaskFromWaitingSourceLocked(const std::string& sk,
                                           int64_t version,
                                           const SourceKey& source_key,
                                           uint64_t group_id,
                                           WaitingTaskMeta* meta = nullptr);
    bool RemoveTaskFromQueuedBatchLocked(const std::string& sk, int64_t version,
                                         const UUID& holder, uint64_t batch_id,
                                         WaitingTaskMeta* meta = nullptr);
    void ReleaseDispatchedMembersLocked(uint64_t batch_id);
    void TrackDispatchedMembersLocked(uint64_t batch_id, const UUID& holder,
                                      const std::vector<BackupTaskItem>& items);

    struct Inflight {
        uint64_t bytes = 0;
        uint64_t tasks = 0;
        // Enqueue time until delivered, then the delivery time.
        Clock::time_point dispatched_at{};
        // Handed to the holder in a heartbeat response. Only delivered
        // batches time out (R8-Q2); a queued one waits for its heartbeat, or
        // is moved to another client if this one goes stale or is removed.
        bool delivered = false;
        // To place a queued batch again: its source entry, when it first
        // waited or was queued (its age), and its oldest put (latency
        // measurement).
        SourceKey source_key;
        Clock::time_point since{};
        Clock::time_point oldest_put{};
    };
    void RequeueBatch(uint64_t old_batch_id, std::vector<BackupTaskItem> items,
                      const Inflight& info, Clock::time_point now);
    struct UndeliveredBatch {
        uint64_t batch_id = 0;
        std::vector<BackupTaskItem> tasks;
        Inflight info;
    };
    // Drop `client` as a holder: its delivered batches are counted as
    // removed, the ones not yet handed out are returned for re-placement.
    std::vector<UndeliveredBatch> RemoveHolderLocked(const UUID& client);
    void RequeueRemovedHolderLocked(std::vector<UndeliveredBatch> undelivered,
                                    Clock::time_point now);

    struct Candidate {
        std::string host;
        std::string endpoint;
        int64_t used_bytes = 0;
        int64_t capacity_bytes = 0;
        Clock::time_point last_heartbeat{};
        uint64_t inflight_bytes = 0;
        uint32_t consecutive_timeouts = 0;
        Clock::time_point cooldown_until{};
        std::deque<BackupBatch> queued;
        std::unordered_map<uint64_t, Inflight> inflight;
        std::vector<BackupRefreshItem> refreshes;
        std::unordered_set<std::string> refresh_keys;  // dedup
    };

    using ClientMap = std::unordered_map<UUID, Candidate, boost::hash<UUID>>;

    // Requires mutex_.
    void FlushSource(PendingSource& pending, Clock::time_point now);
    // `busy` (optional): set when no client is eligible but some would be
    // if it were not busy (usage limit, inflight budget or queue full).
    std::optional<UUID> PickBackupClient(const PendingSource& pending,
                                         uint64_t batch_bytes,
                                         Clock::time_point now,
                                         bool* busy = nullptr);
    bool Eligible(const UUID& id, const Candidate& c,
                  const PendingSource& pending, uint64_t batch_bytes,
                  Clock::time_point now, bool* busy = nullptr) const;
    enum class PlaceResult { kPlaced, kBusy, kNoCandidate };
    // Queues `items` on a picked client (moved from on success). `since`:
    // when the batch first waited or was queued (kept when it moves).
    PlaceResult PlaceBatch(PendingSource& pending,
                           std::vector<BackupTaskItem>& items, uint64_t bytes,
                           Clock::time_point now, Clock::time_point oldest_put,
                           Clock::time_point since);
    // Takes every batch queued on `c` and not yet handed out back from it,
    // releasing its reservation and timing, and places it again
    // (RequeueBatch).
    void RequeueUndelivered(Candidate& c, Clock::time_point now);
    // Whether a batch of `bytes` / `tasks` from `source` fits the waiting
    // limits, and the accounting of a batch entering or leaving the wait.
    bool DeferFits(const UUID& source, uint64_t bytes, uint64_t tasks) const;
    void AccountDeferred(const UUID& source, uint64_t bytes, uint64_t tasks,
                         bool add);
    // Drops the oldest waiting batch of `pending`, counted under `cause`.
    void DropDeferredFront(PendingSource& pending, uint64_t* cause);
    double Load(const Candidate& c) const;
    void FlushAgedSources(Clock::time_point now);
    void MaybeLogSummary(Clock::time_point now);
    void ExpireInflight(const UUID& id, Candidate& c, Clock::time_point now);
    void EnqueueRefreshLocked(Candidate& c, BackupRefreshItem item);

    const Config config_;
    mutable Mutex mutex_;
    std::unordered_map<SourceKey, PendingSource> sources_ GUARDED_BY(mutex_);
    ClientMap clients_ GUARDED_BY(mutex_);
    uint64_t next_batch_id_ GUARDED_BY(mutex_) = 1;
    Stats stats_ GUARDED_BY(mutex_);
    Stats last_summary_stats_ GUARDED_BY(mutex_);
    Clock::time_point last_summary_ GUARDED_BY(mutex_){};
    std::unordered_map<UUID, std::string, boost::hash<UUID>> hosts_
        GUARDED_BY(mutex_);
    // Retry waiting batches when placement capacity may have changed.
    // OnHeartbeat only retries after a room-change notification.
    // FlushSource and periodic Maintain additionally handle expiry
    // and fallback retries for changes not explicitly signalled.
    // Delivering a queued batch keeps its inflight byte reservation;
    // only popping a full queue signals newly available queue capacity.
    struct DeferredUsage {
        uint64_t bytes = 0;
        uint64_t tasks = 0;
    };
    std::unordered_map<UUID, DeferredUsage, boost::hash<UUID>> deferred_usage_
        GUARDED_BY(mutex_);
    // Timing of dispatched batches (first put, dispatch time, holder, timeout
    // marker) by batch id, until a registration claims it; ids grow with
    // dispatch, so the oldest are dropped from the front after
    // kBatchTimingHorizon (and beyond kMaxBatchTimings entries).
    struct BatchTiming {
        Clock::time_point oldest_put{};
        Clock::time_point dispatched_at{};
        UUID holder{};
        bool timed_out = false;
    };
    std::map<uint64_t, BatchTiming> batch_timing_ GUARDED_BY(mutex_);
    static constexpr std::chrono::minutes kBatchTimingHorizon{30};
    static constexpr size_t kMaxBatchTimings = 1000000;
    void PruneBatchTimingLocked(Clock::time_point now);
    size_t deferred_batches_ GUARDED_BY(mutex_) = 0;
    uint64_t deferred_tasks_total_ GUARDED_BY(mutex_) = 0;
    bool deferred_room_changed_ GUARDED_BY(mutex_) = false;
    Clock::time_point next_deferred_expiry_ GUARDED_BY(mutex_){
        Clock::time_point::max()};
    Clock::time_point last_deferred_retry_ GUARDED_BY(mutex_){};
    // Earliest time a forming source batch reaches batch_max_age.
    Clock::time_point next_flush_time_ GUARDED_BY(mutex_){
        Clock::time_point::max()};
    static constexpr std::chrono::milliseconds kDeferredRetryFallback{1000};
    // One pass over all waiting batches: the oldest first across sources,
    // in order within a source; a source whose next batch is busy is
    // skipped for the rest of the pass.
    void RetryAllDeferred(Clock::time_point now);
    // Drop waiting batches whose age has reached defer_max_age across all
    // sources, updating next_deferred_expiry_.
    void ExpireDeferredLocked(Clock::time_point now);
    // Run ExpireInflight across all candidates and ExpireDeferredLocked so
    // timed-out inflight reservations and expired waiting batches release
    // capacity before any re-queueing runs.
    void ExpireAllLocked(Clock::time_point now);
    uint64_t WaitingBytesLocked() const;
    // GetHost for a caller holding mutex_.
    std::string HostOfLocked(const UUID& client) const;
    // Clients blocked by BlockClients: active drain job IDs holding a block
    // on the client, and its latest known host (empty: block the client only).
    struct BlockedClient {
        std::unordered_set<UUID, boost::hash<UUID>> jobs;
        std::string host;
    };
    std::unordered_map<UUID, BlockedClient, boost::hash<UUID>> blocked_clients_
        GUARDED_BY(mutex_);
    // Whether `id` (on `host`) must not take new batches: blocked itself or
    // on the host of a blocked client.
    bool BlockedLocked(const UUID& id, const std::string& host) const;
    // Expire stale reservations/waiting batches once, then requeue every
    // undelivered queued batch sitting on a blocked candidate.
    void RequeueBlockedCandidatesLocked(Clock::time_point now);
    // Keep `blocked_clients_` and queued batches consistent after `client`'s
    // host changed from `old_host` to `new_host`.
    void SyncBlockedHostLocked(const UUID& client, const std::string& old_host,
                               const std::string& new_host,
                               Clock::time_point now);
    // Drop empty PendingSource entries that are no longer referenced by any
    // undelivered queued batch, bounding sources_ growth across cross-node
    // promotions and client churn.
    void PruneEmptySourcesLocked();
    // `source` (at `source_host`, if known) and `apart_from`, with each
    // empty host looked up. Some hosts may still be empty.
    PlacementConstraint ResolveLocked(
        const UUID& source, const std::string& source_host,
        const PlacementConstraint& apart_from) const;
};

}  // namespace mooncake

#include "local_ssd/backup_coordinator.h"

#include "bool_parser.h"
#include "random.h"

#include <glog/logging.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <queue>
#include <string>
#include <string_view>
#include <utility>

namespace mooncake {

namespace {

// Same parser as FileStorage::BackupConfig so master and worker agree on
// MC_SSD_BACKUP_ENABLE (1/true/yes/on/enable, any case).
bool EnvBool(const char* name, bool fallback) {
    const char* v = std::getenv(name);
    if (v == nullptr) return fallback;
    return TryParseBool(v).value_or(false);
}

// Non-negative decimal no larger than `max`; anything else (sign, garbage,
// overflow) falls back with a warning. strtoull alone would accept "-1" as
// 2^64-1, which then wraps into a negative duration.
uint64_t EnvU64(const char* name, uint64_t fallback,
                uint64_t max = std::numeric_limits<int64_t>::max()) {
    const char* v = std::getenv(name);
    if (v == nullptr || *v == '\0') return fallback;
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = std::strtoull(v, &end, 10);
    if (*v < '0' || *v > '9' || end == v || *end != '\0' || errno == ERANGE ||
        parsed > max) {
        LOG(WARNING) << "Ignoring invalid " << name << "=" << v;
        return fallback;
    }
    return parsed;
}

// Durations are capped so later time arithmetic cannot overflow.
constexpr uint64_t kMaxDurationMs = 24ULL * 3600 * 1000;

std::string ScopedKey(const std::string& tenant, const std::string& key) {
    std::string out;
    out.reserve(tenant.size() + key.size() + 1);
    out.append(tenant).push_back('\0');
    out.append(key);
    return out;
}

}  // namespace

SsdBackupCoordinator::Config SsdBackupCoordinator::Config::FromEnvironment() {
    Config c;
    c.enabled = EnvBool("MC_SSD_BACKUP_ENABLE", false);
    c.batch_bytes = EnvU64("MC_SSD_BACKUP_BATCH_BYTES", c.batch_bytes);
    c.batch_keys =
        static_cast<uint32_t>(EnvU64("MC_SSD_BACKUP_BATCH_KEYS", c.batch_keys,
                                     std::numeric_limits<uint32_t>::max()));
    if (c.batch_keys == 0) c.batch_keys = 1;
    c.batch_max_age = std::chrono::milliseconds(
        EnvU64("MC_SSD_BACKUP_BATCH_MAX_AGE_MS", c.batch_max_age.count(),
               kMaxDurationMs));
    c.task_timeout = std::chrono::milliseconds(
        EnvU64("MC_SSD_BACKUP_TASK_TIMEOUT_MS", c.task_timeout.count(),
               kMaxDurationMs));
    c.max_inflight_bytes_per_client = EnvU64("MC_SSD_BACKUP_MAX_INFLIGHT_BYTES",
                                             c.max_inflight_bytes_per_client);
    c.defer_max_age = std::chrono::milliseconds(
        EnvU64("MC_SSD_BACKUP_DEFER_MAX_AGE_MS", c.defer_max_age.count(),
               kMaxDurationMs));
    c.max_deferred_bytes_per_source =
        EnvU64("MC_SSD_BACKUP_MAX_DEFERRED_BYTES_PER_SOURCE",
               c.max_deferred_bytes_per_source);
    c.max_deferred_tasks_per_source =
        EnvU64("MC_SSD_BACKUP_MAX_DEFERRED_TASKS_PER_SOURCE",
               c.max_deferred_tasks_per_source);
    c.max_deferred_tasks_total =
        EnvU64("MC_SSD_BACKUP_MAX_DEFERRED_TASKS", c.max_deferred_tasks_total);
    c.max_refreshes_per_heartbeat =
        EnvU64("MC_SSD_BACKUP_MAX_REFRESHES_PER_HEARTBEAT",
               c.max_refreshes_per_heartbeat);
    return c;
}

SsdBackupCoordinator::SsdBackupCoordinator(Config config)
    : config_(std::move(config)) {
    if (config_.enabled) {
        LOG(INFO) << "SSD backup enabled: batch_bytes=" << config_.batch_bytes
                  << ", batch_keys=" << config_.batch_keys
                  << ", batch_max_age_ms=" << config_.batch_max_age.count()
                  << ", task_timeout_ms=" << config_.task_timeout.count()
                  << ", max_inflight_bytes_per_client="
                  << config_.max_inflight_bytes_per_client
                  << ", defer_max_age_ms=" << config_.defer_max_age.count()
                  << ", max_deferred_bytes_per_source="
                  << config_.max_deferred_bytes_per_source
                  << ", max_deferred_tasks_per_source="
                  << config_.max_deferred_tasks_per_source
                  << ", max_deferred_tasks_total="
                  << config_.max_deferred_tasks_total;
    }
}

bool SsdBackupCoordinator::RemoveTaskFromWaitingSourceLocked(
    const std::string& sk, int64_t version, const SourceKey& source_key,
    uint64_t group_id, WaitingTaskMeta* meta) {
    auto sit = sources_.find(source_key);
    if (sit == sources_.end()) return false;
    PendingSource& pending = sit->second;
    // Check forming batch first.
    if (pending.group_id == group_id) {
        auto idx_it = pending.index.find(sk);
        if (idx_it != pending.index.end()) {
            const size_t pos = idx_it->second;
            const auto& old = pending.items[pos];
            if (old.version == version) {
                if (meta != nullptr) {
                    meta->since = pending.migrated_since;
                    meta->oldest_put = pending.first_item_time;
                }
                pending.bytes -= static_cast<uint64_t>(old.size);
                const size_t last = pending.items.size() - 1;
                if (pos != last) {
                    pending.items[pos] = std::move(pending.items[last]);
                    const std::string moved_sk = ScopedKey(
                        pending.items[pos].tenant_id, pending.items[pos].key);
                    pending.index[moved_sk] = pos;
                }
                pending.items.pop_back();
                pending.index.erase(idx_it);
                return true;
            }
        }
    }
    // Check deferred batches of that source.
    for (auto dit = pending.deferred.begin(); dit != pending.deferred.end();
         ++dit) {
        if (dit->group_id != group_id) continue;
        for (size_t i = 0; i < dit->items.size(); ++i) {
            if (ScopedKey(dit->items[i].tenant_id, dit->items[i].key) == sk &&
                dit->items[i].version == version) {
                if (meta != nullptr) {
                    meta->since = dit->since;
                    meta->oldest_put = dit->oldest_put;
                }
                const uint64_t item_bytes =
                    static_cast<uint64_t>(dit->items[i].size);
                AccountDeferred(pending.source, item_bytes, 1, /*add=*/false);
                dit->bytes -= std::min(dit->bytes, item_bytes);
                dit->items.erase(dit->items.begin() +
                                 static_cast<ptrdiff_t>(i));
                if (dit->items.empty()) {
                    pending.deferred.erase(dit);
                } else {
                    ++deferred_batches_;
                }
                return true;
            }
        }
    }
    return false;
}

bool SsdBackupCoordinator::RemoveTaskFromQueuedBatchLocked(
    const std::string& sk, int64_t version, const UUID& holder,
    uint64_t batch_id, WaitingTaskMeta* meta) {
    auto cit = clients_.find(holder);
    if (cit == clients_.end()) return false;
    auto& c = cit->second;
    for (auto qit = c.queued.begin(); qit != c.queued.end(); ++qit) {
        if (qit->batch_id != batch_id) continue;
        for (size_t i = 0; i < qit->tasks.size(); ++i) {
            if (ScopedKey(qit->tasks[i].tenant_id, qit->tasks[i].key) == sk &&
                qit->tasks[i].version == version) {
                const uint64_t item_bytes =
                    static_cast<uint64_t>(qit->tasks[i].size);
                auto iit = c.inflight.find(batch_id);
                if (iit != c.inflight.end()) {
                    if (meta != nullptr) {
                        meta->since = iit->second.since;
                        meta->oldest_put = iit->second.oldest_put;
                    }
                    c.inflight_bytes -= std::min(c.inflight_bytes, item_bytes);
                    iit->second.bytes -=
                        std::min(iit->second.bytes, item_bytes);
                    if (iit->second.tasks > 0) --iit->second.tasks;
                }
                qit->tasks.erase(qit->tasks.begin() +
                                 static_cast<ptrdiff_t>(i));
                if (auto dmit = dispatched_members_.find(batch_id);
                    dmit != dispatched_members_.end()) {
                    auto& mems = dmit->second.members;
                    mems.erase(std::remove_if(mems.begin(), mems.end(),
                                              [&](const auto& m) {
                                                  return m.first == sk &&
                                                         m.second == version;
                                              }),
                               mems.end());
                    if (mems.empty()) {
                        dispatched_members_.erase(dmit);
                    }
                }
                if (qit->tasks.empty()) {
                    if (iit != c.inflight.end()) c.inflight.erase(iit);
                    batch_timing_.erase(batch_id);
                    c.queued.erase(qit);
                }
                deferred_room_changed_ = true;
                return true;
            }
        }
        return false;
    }
    return false;
}

void SsdBackupCoordinator::ReleaseActiveItemsLocked(
    const std::vector<BackupTaskItem>& items, uint64_t group_id,
    uint64_t batch_id) {
    for (const auto& item : items) {
        const std::string sk = ScopedKey(item.tenant_id, item.key);
        auto it = active_tasks_.find(sk);
        if (it == active_tasks_.end()) continue;
        if (it->second.version != item.version) continue;
        if (batch_id != 0 && it->second.batch_id != batch_id) continue;
        if (group_id != 0 && it->second.group_id != group_id) continue;
        active_tasks_.erase(it);
    }
}

void SsdBackupCoordinator::TrackDispatchedMembersLocked(
    uint64_t batch_id, const UUID& holder,
    const std::vector<BackupTaskItem>& items) {
    DispatchedMembers dm;
    dm.holder = holder;
    dm.members.reserve(items.size());
    for (const auto& item : items) {
        const std::string sk = ScopedKey(item.tenant_id, item.key);
        dm.members.emplace_back(sk, item.version);
        auto it = active_tasks_.find(sk);
        if (it != active_tasks_.end() && it->second.version == item.version) {
            it->second.batch_id = batch_id;
            it->second.group_id = 0;
            it->second.holder = holder;
            it->second.delivered = false;
        }
    }
    dispatched_members_[batch_id] = std::move(dm);
}

void SsdBackupCoordinator::ReleaseDispatchedMembersLocked(uint64_t batch_id) {
    auto dmit = dispatched_members_.find(batch_id);
    if (dmit == dispatched_members_.end()) return;
    for (const auto& [sk, ver] : dmit->second.members) {
        auto ait = active_tasks_.find(sk);
        if (ait != active_tasks_.end() && ait->second.batch_id == batch_id &&
            ait->second.version == ver) {
            active_tasks_.erase(ait);
        }
    }
    dispatched_members_.erase(dmit);
}

SsdBackupCoordinator::SourceKey SsdBackupCoordinator::MakeSourceKey(
    const UUID& source, const PlacementConstraint& apart_from) {
    // The clients identify the constraint: a client's host is a fact looked
    // up when the batch is placed, not part of what was asked.
    std::vector<UUID> clients;
    clients.reserve(apart_from.must_differ_from.size());
    for (const auto& copy : apart_from.must_differ_from) {
        if (copy.client != source) clients.push_back(copy.client);
    }
    std::sort(clients.begin(), clients.end());
    clients.erase(std::unique(clients.begin(), clients.end()), clients.end());
    SourceKey key =
        std::to_string(source.first) + ":" + std::to_string(source.second);
    for (const auto& c : clients) {
        key += "|" + std::to_string(c.first) + ":" + std::to_string(c.second);
    }
    return key;
}

PlacementConstraint SsdBackupCoordinator::ResolveLocked(
    const UUID& source, const std::string& source_host,
    const PlacementConstraint& apart_from) const {
    auto host_for = [&](const UUID& client, const std::string& saved) {
        if (std::string current = HostOfLocked(client); !current.empty()) {
            return current;
        }
        return saved;
    };
    PlacementConstraint resolved;
    resolved.Add({source, host_for(source, source_host)});
    for (const auto& copy : apart_from.must_differ_from) {
        resolved.Add({copy.client, host_for(copy.client, copy.host)});
    }
    resolved.Normalize();
    return resolved;
}

void SsdBackupCoordinator::OnPut(const UUID& source,
                                 const std::string& source_host,
                                 BackupTaskItem item, Clock::time_point now,
                                 std::optional<UUID> also_avoid) {
    PlacementConstraint apart_from;
    if (also_avoid) apart_from.Add({*also_avoid, std::string()});
    OnPut(source, source_host, std::move(item), now, std::move(apart_from));
}

void SsdBackupCoordinator::OnPut(const UUID& source,
                                 const std::string& source_host,
                                 BackupTaskItem item, Clock::time_point now,
                                 PlacementConstraint apart_from) {
    if (!config_.enabled || item.size <= 0) return;
    // The source is always added at placement; listing it here too changes
    // nothing, so it is not part of the key.
    std::erase_if(apart_from.must_differ_from,
                  [&](const ReplicaLocation& l) { return l.client == source; });
    apart_from.Normalize();
    const SourceKey source_key = MakeSourceKey(source, apart_from);
    MutexLocker lock(&mutex_);
    const std::string sk = ScopedKey(item.tenant_id, item.key);
    auto& pending = sources_[source_key];
    if (pending.group_id == 0) {
        pending.group_id = next_group_id_++;
    }
    const uint64_t forming_group_id = pending.group_id;

    std::optional<WaitingTaskMeta> migrated_meta;
    if (auto ait = active_tasks_.find(sk); ait != active_tasks_.end()) {
        const auto& prev = ait->second;
        if (prev.version == item.version) {
            if (prev.source_key == source_key) {
                ++stats_.dedup_skipped;
                return;
            }
            if (prev.group_id != 0 && prev.batch_id == 0) {
                // Waiting/forming task whose source or placement constraint
                // changed: migrate it to the new source while preserving its
                // original age/oldest_put.
                WaitingTaskMeta meta;
                if (RemoveTaskFromWaitingSourceLocked(sk, prev.version,
                                                      prev.source_key,
                                                      prev.group_id, &meta)) {
                    migrated_meta = meta;
                }
            } else if (prev.batch_id != 0 && !prev.delivered) {
                // Queued on a holder but not yet handed out in heartbeat:
                // pull it back and migrate to the new source/constraints while
                // preserving its original age/oldest_put.
                WaitingTaskMeta meta;
                if (RemoveTaskFromQueuedBatchLocked(
                        sk, prev.version, prev.holder, prev.batch_id, &meta)) {
                    migrated_meta = meta;
                }
            } else {
                // Already delivered to a holder: keep deduplicating unless the
                // old source is gone or the chosen holder now conflicts with
                // the new placement (the DRAM copy moved onto its client or
                // host, e.g. by a promotion, or another copy is there): such
                // a backup would be refused at registration, so this task
                // takes over now instead of waiting for that holder's answer.
                // An unknown host is not a conflict here; registration
                // checks again. The old batch keeps its own reservation; it
                // settles on ACK or timeout.
                const PlacementConstraint now_apart =
                    ResolveLocked(source, source_host, apart_from);
                const bool holder_conflicts =
                    CheckPlacement({prev.holder, HostOfLocked(prev.holder)},
                                   now_apart) == PlacementVerdict::kConflict;
                const bool prev_source_alive =
                    hosts_.find(prev.source) != hosts_.end() ||
                    clients_.find(prev.source) != clients_.end();
                if (prev_source_alive && !holder_conflicts) {
                    ++stats_.dedup_skipped;
                    return;
                }
            }
        }
        // Newer version of the same key, or migrated/invalidated same-version
        // task: do not block the new enqueue.
    }
    active_tasks_[sk] = ActiveTask{
        .version = item.version,
        .source = source,
        .source_key = source_key,
        .batch_id = 0,
        .group_id = forming_group_id,
        .holder = UUID{},
        .delivered = false,
    };

    pending.source = source;
    // Same key, same clients: keep a host an earlier OnPut knew and this one
    // does not.
    for (auto& copy : apart_from.must_differ_from) {
        if (!copy.host.empty()) continue;
        for (const auto& known : pending.apart_from.must_differ_from) {
            if (known.client == copy.client && !known.host.empty()) {
                copy.host = known.host;
                break;
            }
        }
    }
    apart_from.Normalize();
    pending.apart_from = std::move(apart_from);
    if (pending.items.empty()) {
        pending.first_item_time =
            migrated_meta ? migrated_meta->oldest_put : now;
        pending.migrated_since =
            migrated_meta ? migrated_meta->since : Clock::time_point{};
    } else if (migrated_meta) {
        pending.first_item_time =
            std::min(pending.first_item_time, migrated_meta->oldest_put);
        if (migrated_meta->since != Clock::time_point{}) {
            pending.migrated_since =
                pending.migrated_since != Clock::time_point{}
                    ? std::min(pending.migrated_since, migrated_meta->since)
                    : migrated_meta->since;
        }
    }
    if (!source_host.empty()) pending.host = source_host;
    // A later put of a key still pending here (Remove + Put within the batch
    // window) replaces the older task: puts of one key reach OnPut in order,
    // so the last one is the version the source holds now. Two tasks of one
    // key in a batch would have the holder read the new bytes once and ACK
    // them under one of the two versions.
    auto [slot, fresh] = pending.index.try_emplace(sk, pending.items.size());
    if (!fresh) {
        auto& old = pending.items[slot->second];
        pending.bytes -= static_cast<uint64_t>(old.size);
        pending.bytes += static_cast<uint64_t>(item.size);
        old = std::move(item);
    } else {
        pending.bytes += static_cast<uint64_t>(item.size);
        pending.items.push_back(std::move(item));
    }
    if (pending.bytes >= config_.batch_bytes ||
        pending.items.size() >= config_.batch_keys) {
        FlushSource(pending, now);
    } else {
        next_flush_time_ = std::min(
            next_flush_time_, pending.first_item_time + config_.batch_max_age);
    }
}

void SsdBackupCoordinator::FlushSource(PendingSource& pending,
                                       Clock::time_point now) {
    if (pending.items.empty()) return;
    const UUID& source = pending.source;
    const uint64_t bytes = pending.bytes;
    const Clock::time_point oldest_put = pending.first_item_time;
    const Clock::time_point since =
        pending.migrated_since != Clock::time_point{} ? pending.migrated_since
                                                      : now;
    pending.migrated_since = Clock::time_point{};
    // The source's host comes from its own backup heartbeat when the caller
    // did not know it (PutEnd runs under a key lock and does not look it up).
    if (pending.host.empty()) {
        auto hit = hosts_.find(source);
        if (hit != hosts_.end()) pending.host = hit->second;
    }
    if (pending.host.empty()) {
        auto sit = clients_.find(source);
        if (sit != clients_.end()) pending.host = sit->second.host;
    }
    std::vector<BackupTaskItem> items;
    items.swap(pending.items);
    pending.index.clear();
    pending.bytes = 0;
    const uint64_t group_id = pending.group_id;
    pending.group_id = next_group_id_++;
    if (pending.host.empty()) {
        // Fail closed: without the source's host we cannot keep the backup
        // off the source's machine.
        ReleaseActiveItemsLocked(items, group_id, 0);
        ++stats_.batches_unknown_host;
        stats_.objects_unplaced += items.size();
        LOG_EVERY_N(WARNING, 100)
            << "ssd_backup_unknown_source_host source=" << source
            << " dropped_batch_keys=" << items.size();
        return;
    }
    // Every copy the backup must stay apart from needs a known host too:
    // same fail-closed rule as for the source host. Validate into a local
    // first so a failed flush does not clobber historical hosts kept in
    // `pending.resolved` for earlier deferred batches.
    auto resolved = ResolveLocked(source, pending.host, pending.apart_from);
    if (std::any_of(resolved.must_differ_from.begin(),
                    resolved.must_differ_from.end(),
                    [](const ReplicaLocation& l) { return l.host.empty(); })) {
        ReleaseActiveItemsLocked(items, group_id, 0);
        ++stats_.batches_unknown_host;
        stats_.objects_unplaced += items.size();
        return;
    }
    pending.resolved = std::move(resolved);
    // A batch larger than the per-client inflight budget can never fit any
    // holder: drop it before checking waiting queues so it never clogs
    // deferred capacity ahead of valid batches.
    if (bytes > config_.max_inflight_bytes_per_client) {
        ReleaseActiveItemsLocked(items, group_id, 0);
        ++stats_.batches_unplaced;
        stats_.objects_unplaced += items.size();
        return;
    }
    // Room freed since the last pass goes to waiting batches first (oldest
    // first, any source): a new batch must not take it from them. What is
    // still free afterwards (e.g. a client the waiting batches cannot use)
    // the new batch may take.
    if (deferred_batches_ > 0 &&
        (deferred_room_changed_ || now >= next_deferred_expiry_ ||
         now - last_deferred_retry_ >= kDeferredRetryFallback)) {
        RetryAllDeferred(now);
    }
    // Later batches wait behind earlier waiting ones (dispatch in put order).
    PlaceResult placed =
        pending.deferred.empty()
            ? PlaceBatch(pending, items, bytes, now, oldest_put, since)
            : PlaceResult::kBusy;
    if (placed == PlaceResult::kPlaced) return;
    if (placed == PlaceResult::kBusy && config_.defer_max_age.count() > 0) {
        if (now - since >= config_.defer_max_age) {
            ReleaseActiveItemsLocked(items, group_id, 0);
            ++stats_.batches_unplaced;
            ++stats_.deferred_expired;
            stats_.objects_unplaced += items.size();
            return;
        }
        if (DeferFits(source, bytes, items.size())) {
            AccountDeferred(source, bytes, items.size(), /*add=*/true);
            auto& deferred = pending.deferred;
            const auto pos = std::upper_bound(
                deferred.begin(), deferred.end(), since,
                [](Clock::time_point t, const PendingSource::Deferred& d) {
                    return t < d.since;
                });
            deferred.insert(
                pos, PendingSource::Deferred{group_id, std::move(items), bytes,
                                             since, oldest_put});
            next_deferred_expiry_ =
                std::min(next_deferred_expiry_, since + config_.defer_max_age);
            ++stats_.batches_deferred;
            return;
        }
        ++stats_.deferred_overflow;  // busy, and no room left to wait
    }
    // Best effort: no eligible backup client right now (or no room to wait).
    ReleaseActiveItemsLocked(items, group_id, 0);
    ++stats_.batches_unplaced;
    stats_.objects_unplaced += items.size();
}

bool SsdBackupCoordinator::DeferFits(const UUID& source, uint64_t bytes,
                                     uint64_t tasks) const {
    if (deferred_tasks_total_ + tasks > config_.max_deferred_tasks_total) {
        return false;
    }
    DeferredUsage u;
    if (auto it = deferred_usage_.find(source); it != deferred_usage_.end()) {
        u = it->second;
    }
    return u.bytes + bytes <= config_.max_deferred_bytes_per_source &&
           u.tasks + tasks <= config_.max_deferred_tasks_per_source;
}

void SsdBackupCoordinator::AccountDeferred(const UUID& source, uint64_t bytes,
                                           uint64_t tasks, bool add) {
    if (add) {
        auto& u = deferred_usage_[source];
        u.bytes += bytes;
        u.tasks += tasks;
        deferred_tasks_total_ += tasks;
        ++deferred_batches_;
        return;
    }
    auto it = deferred_usage_.find(source);
    if (it != deferred_usage_.end()) {
        it->second.bytes -= std::min(it->second.bytes, bytes);
        it->second.tasks -= std::min(it->second.tasks, tasks);
        if (it->second.tasks == 0) deferred_usage_.erase(it);
    }
    deferred_tasks_total_ -= std::min(deferred_tasks_total_, tasks);
    --deferred_batches_;
}

void SsdBackupCoordinator::DropDeferredFront(PendingSource& pending,
                                             uint64_t* cause) {
    auto& d = pending.deferred.front();
    ReleaseActiveItemsLocked(d.items, d.group_id, 0);
    AccountDeferred(pending.source, d.bytes, d.items.size(), /*add=*/false);
    ++stats_.batches_unplaced;
    ++*cause;
    stats_.objects_unplaced += d.items.size();
    pending.deferred.pop_front();
}

SsdBackupCoordinator::PlaceResult SsdBackupCoordinator::PlaceBatch(
    PendingSource& pending, std::vector<BackupTaskItem>& items, uint64_t bytes,
    Clock::time_point now, Clock::time_point oldest_put,
    Clock::time_point since) {
    const UUID& source = pending.source;
    // Hosts as known now, not when the batch was formed: a deferred or
    // requeued batch may be placed much later, after a client moved. A host
    // no longer known (its client was removed) keeps its last known value:
    // that machine is still avoided. One never known fails the batch closed.
    PlacementConstraint now_resolved =
        ResolveLocked(source, pending.host, pending.apart_from);
    for (auto& copy : now_resolved.must_differ_from) {
        if (!copy.host.empty()) continue;
        for (const auto& last : pending.resolved.must_differ_from) {
            if (last.client == copy.client && !last.host.empty()) {
                copy.host = last.host;
                break;
            }
        }
    }
    pending.resolved = std::move(now_resolved);
    if (std::any_of(pending.resolved.must_differ_from.begin(),
                    pending.resolved.must_differ_from.end(),
                    [](const ReplicaLocation& l) { return l.host.empty(); })) {
        ++stats_.batches_unknown_host;
        return PlaceResult::kNoCandidate;
    }
    bool busy = false;
    auto target = PickBackupClient(pending, bytes, now, &busy);
    if (!target) {
        return busy ? PlaceResult::kBusy : PlaceResult::kNoCandidate;
    }
    auto& c = clients_[*target];
    BackupBatch batch;
    batch.batch_id = next_batch_id_++;
    batch.source_client_id = source;
    batch.tasks = std::move(items);
    TrackDispatchedMembersLocked(batch.batch_id, *target, batch.tasks);
    // Reserve the bytes now so concurrent selections see this load before
    // the client's next heartbeat reports it.
    c.inflight_bytes += bytes;
    Inflight info;
    info.bytes = bytes;
    info.tasks = batch.tasks.size();
    info.dispatched_at = now;
    info.source_key = MakeSourceKey(source, pending.apart_from);
    info.since = since;
    info.oldest_put = oldest_put;
    c.inflight[batch.batch_id] = info;
    batch_timing_[batch.batch_id] =
        BatchTiming{oldest_put, now, *target, false};
    PruneBatchTimingLocked(now);
    c.queued.push_back(std::move(batch));
    ++stats_.batches_dispatched;
    VLOG(1) << "ssd_backup_dispatch batch=" << c.queued.back().batch_id
            << " source=" << source << " target=" << *target
            << " bytes=" << bytes;
    return PlaceResult::kPlaced;
}

void SsdBackupCoordinator::ExpireDeferredLocked(Clock::time_point now) {
    if (deferred_batches_ == 0 || config_.defer_max_age.count() <= 0 ||
        now < next_deferred_expiry_) {
        return;
    }
    next_deferred_expiry_ = Clock::time_point::max();
    for (auto& [key, pending] : sources_) {
        while (!pending.deferred.empty() &&
               now - pending.deferred.front().since >= config_.defer_max_age) {
            DropDeferredFront(pending, &stats_.deferred_expired);
        }
        if (!pending.deferred.empty()) {
            next_deferred_expiry_ =
                std::min(next_deferred_expiry_, pending.deferred.front().since +
                                                    config_.defer_max_age);
        }
    }
}

void SsdBackupCoordinator::ExpireAllLocked(Clock::time_point now) {
    for (auto& [id, cand] : clients_) {
        if (cand.queued.empty() && cand.inflight.empty()) continue;
        ExpireInflight(id, cand, now);
    }
    ExpireDeferredLocked(now);
}

void SsdBackupCoordinator::RetryAllDeferred(Clock::time_point now) {
    ++stats_.deferred_retry_passes;
    deferred_room_changed_ = false;
    last_deferred_retry_ = now;
    next_deferred_expiry_ = Clock::time_point::max();
    // Oldest waiting batch first across sources (a fixed source order would
    // let the first sources take every freed slot while later ones starve),
    // in order within a source: each source enters with its oldest batch and
    // re-enters with the next one once that is placed or dropped.
    using Entry = std::pair<Clock::time_point, PendingSource*>;
    auto later = [](const Entry& a, const Entry& b) {
        return a.first > b.first;
    };
    std::priority_queue<Entry, std::vector<Entry>, decltype(later)> heap(later);
    for (auto& [key, pending] : sources_) {
        if (!pending.deferred.empty()) {
            heap.emplace(pending.deferred.front().since, &pending);
        }
    }
    while (!heap.empty()) {
        PendingSource& pending = *heap.top().second;
        heap.pop();
        auto& d = pending.deferred.front();
        if (now - d.since >= config_.defer_max_age) {
            DropDeferredFront(pending, &stats_.deferred_expired);
        } else {
            const uint64_t bytes = d.bytes;
            const uint64_t tasks = d.items.size();
            const auto r =
                PlaceBatch(pending, d.items, bytes, now, d.oldest_put, d.since);
            if (r == PlaceResult::kBusy) {
                // Keep the order: this source waits for the next pass.
                next_deferred_expiry_ = std::min(
                    next_deferred_expiry_, d.since + config_.defer_max_age);
                continue;
            }
            if (r == PlaceResult::kNoCandidate) {
                // e.g. the only candidate left or went stale
                DropDeferredFront(pending, &stats_.deferred_no_candidate);
            } else {
                AccountDeferred(pending.source, bytes, tasks, /*add=*/false);
                pending.deferred.pop_front();
            }
        }
        if (!pending.deferred.empty()) {
            heap.emplace(pending.deferred.front().since, &pending);
        }
    }
}

double SsdBackupCoordinator::Load(const Candidate& c) const {
    if (c.capacity_bytes <= 0) return 1.0;
    return (static_cast<double>(c.used_bytes) +
            static_cast<double>(c.inflight_bytes)) /
           static_cast<double>(c.capacity_bytes);
}

bool SsdBackupCoordinator::Eligible(const UUID& id, const Candidate& c,
                                    const PendingSource& pending,
                                    uint64_t batch_bytes, Clock::time_point now,
                                    bool* busy) const {
    // Placement can also exclude an evicted holder. Registration checks
    // the replicas present when the holder acknowledges the write.
    if (!PlacementAllowed({id, c.host}, pending.resolved)) return false;
    // Draining (BlockClients): not a candidate while blocked.
    if (!blocked_clients_.empty() && BlockedLocked(id, c.host)) return false;
    if (c.capacity_bytes <= 0) return false;
    // A batch larger than the whole inflight budget never fits any client:
    // check this before temporary busy conditions (stale / cooldown) so an
    // oversized batch is never deferred into the waiting queue.
    if (batch_bytes > config_.max_inflight_bytes_per_client) return false;
    // Not heard from lately (a holder heartbeats only between its rounds)
    // or cooling down after timeouts: still registered, so it may take the
    // batch later. Busy, not absent: the batch waits instead of being
    // dropped. A client that is really gone is removed (RemoveClient).
    if (now - c.last_heartbeat > config_.candidate_stale_after ||
        now < c.cooldown_until) {
        if (busy) *busy = true;
        return false;
    }
    // Busy: room frees up as dispatched batches complete, and a client at
    // the usage limit demotes pinned backups below it within a heartbeat
    // (its pin high watermark is under max_usage_ratio) and reports less.
    const uint64_t budget = config_.max_inflight_bytes_per_client;
    if (Load(c) >= config_.max_usage_ratio ||
        c.inflight_bytes + batch_bytes > budget ||
        c.queued.size() >= config_.max_pending_batches_per_client) {
        if (busy) *busy = true;
        return false;
    }
    return true;
}

std::optional<UUID> SsdBackupCoordinator::PickBackupClient(
    const PendingSource& pending, uint64_t batch_bytes, Clock::time_point now,
    bool* busy) {
    const UUID& source = pending.source;
    // Power of two choices among eligible clients: sample two at random and
    // keep the less loaded one. Load counts bytes already dispatched but not
    // yet acknowledged, which the master tracks without heartbeat delay.
    std::vector<const ClientMap::value_type*> eligible;
    eligible.reserve(clients_.size());
    for (const auto& entry : clients_) {
        if (Eligible(entry.first, entry.second, pending, batch_bytes, now,
                     busy)) {
            eligible.push_back(&entry);
        }
    }
    if (eligible.empty()) return std::nullopt;
    const auto* a = eligible[randomIndex(eligible.size())];
    const auto* b = eligible[randomIndex(eligible.size())];
    const auto* pick = Load(a->second) <= Load(b->second) ? a : b;
    VLOG(1) << "ssd_backup_pick source=" << source << " cand1=" << a->first
            << " load1=" << Load(a->second) << " cand2=" << b->first
            << " load2=" << Load(b->second) << " picked=" << pick->first
            << " eligible=" << eligible.size();
    return pick->first;
}

void SsdBackupCoordinator::FlushAgedSources(Clock::time_point now) {
    if (now < next_flush_time_) return;
    next_flush_time_ = Clock::time_point::max();
    for (auto& [key, pending] : sources_) {
        if (pending.items.empty()) continue;
        const auto due = pending.first_item_time + config_.batch_max_age;
        if (now >= due) {
            FlushSource(pending, now);
        } else {
            next_flush_time_ = std::min(next_flush_time_, due);
        }
    }
}

void SsdBackupCoordinator::ExpireInflight(const UUID& id, Candidate& c,
                                          Clock::time_point now) {
    // Drop undelivered queued batches that have already passed defer_max_age
    // since their original queueing time, even when this holder itself
    // heartbeats first (so total wait age is enforced regardless of heartbeat
    // order).
    if (!c.queued.empty() && config_.defer_max_age.count() > 0) {
        std::deque<BackupBatch> kept;
        for (auto& batch : c.queued) {
            auto it = c.inflight.find(batch.batch_id);
            if (it != c.inflight.end() &&
                now - it->second.since >= config_.defer_max_age) {
                c.inflight_bytes -=
                    std::min(c.inflight_bytes, it->second.bytes);
                c.inflight.erase(it);
                batch_timing_.erase(batch.batch_id);
                ReleaseDispatchedMembersLocked(batch.batch_id);
                ++stats_.batches_unplaced;
                ++stats_.deferred_expired;
                stats_.objects_unplaced += batch.tasks.size();
                deferred_room_changed_ = true;
            } else {
                kept.push_back(std::move(batch));
            }
        }
        c.queued.swap(kept);
    }
    // Delivered batches time out from delivery (R8-Q2); queued ones are
    // never timed out here.
    for (auto it = c.inflight.begin(); it != c.inflight.end();) {
        if (!it->second.delivered ||
            now - it->second.dispatched_at < config_.task_timeout) {
            ++it;
            continue;
        }
        c.inflight_bytes -= std::min(c.inflight_bytes, it->second.bytes);
        ++stats_.batches_timed_out;
        stats_.objects_unconfirmed += it->second.tasks;
        if (auto tit = batch_timing_.find(it->first);
            tit != batch_timing_.end()) {
            tit->second.timed_out = true;
        }
        ReleaseDispatchedMembersLocked(it->first);
        if (++c.consecutive_timeouts >= config_.max_consecutive_timeouts) {
            c.cooldown_until = now + config_.failure_cooldown;
            c.consecutive_timeouts = 0;
            ++stats_.candidates_cooling_down;
            LOG(WARNING) << "ssd_backup_cooldown client=" << id
                         << " after repeated batch timeouts";
        }
        it = c.inflight.erase(it);
        deferred_room_changed_ = true;
    }
}

void SsdBackupCoordinator::RequeueUndelivered(Candidate& c,
                                              Clock::time_point now) {
    std::deque<BackupBatch> queued;
    queued.swap(c.queued);
    for (auto& batch : queued) {
        auto it = c.inflight.find(batch.batch_id);
        if (it == c.inflight.end()) continue;  // not reserved: nothing owed
        const Inflight info = it->second;
        c.inflight_bytes -= std::min(c.inflight_bytes, info.bytes);
        c.inflight.erase(it);
        // Re-created with the same oldest put when the batch is placed again.
        batch_timing_.erase(batch.batch_id);
        dispatched_members_.erase(batch.batch_id);
        RequeueBatch(batch.batch_id, std::move(batch.tasks), info, now);
    }
    deferred_room_changed_ = true;
}

void SsdBackupCoordinator::RequeueBatch(uint64_t old_batch_id,
                                        std::vector<BackupTaskItem> items,
                                        const Inflight& info,
                                        Clock::time_point now) {
    const uint64_t tasks = items.size();
    const auto drop = [&](uint64_t* cause) {
        ++stats_.batches_unplaced;
        if (cause != nullptr) ++*cause;
        stats_.objects_unplaced += tasks;
    };
    auto sit = sources_.find(info.source_key);
    if (sit == sources_.end()) {
        // Source removed: its DRAM copies are gone, nothing left to read.
        ReleaseActiveItemsLocked(items, 0, old_batch_id);
        drop(&stats_.deferred_removed);
        return;
    }
    PendingSource& pending = sit->second;
    const uint64_t group_id = next_group_id_++;
    std::vector<BackupTaskItem> still_owned;
    still_owned.reserve(items.size());
    for (auto& item : items) {
        const std::string sk = ScopedKey(item.tenant_id, item.key);
        auto ait = active_tasks_.find(sk);
        if (ait != active_tasks_.end() &&
            ait->second.batch_id == old_batch_id &&
            ait->second.version == item.version) {
            ait->second.source = pending.source;
            ait->second.source_key = info.source_key;
            ait->second.batch_id = 0;
            ait->second.group_id = group_id;
            ait->second.holder = UUID{};
            ait->second.delivered = false;
            still_owned.push_back(std::move(item));
        }
    }
    if (still_owned.empty()) {
        // All items were superseded by newer versions or migrated elsewhere.
        return;
    }
    items = std::move(still_owned);
    const uint64_t owned_tasks = items.size();
    uint64_t owned_bytes = 0;
    for (const auto& item : items) {
        owned_bytes += static_cast<uint64_t>(item.size);
    }
    ++stats_.batches_requeued;
    stats_.objects_requeued += owned_tasks;
    if (config_.defer_max_age.count() == 0) {
        // No waiting: one placement attempt now, as for a new batch.
        const auto r = PlaceBatch(pending, items, owned_bytes, now,
                                  info.oldest_put, info.since);
        if (r == PlaceResult::kNoCandidate) {
            ReleaseActiveItemsLocked(items, group_id, 0);
            ++stats_.batches_unplaced;
            ++stats_.deferred_no_candidate;
            stats_.objects_unplaced += owned_tasks;
        } else if (r == PlaceResult::kBusy) {
            ReleaseActiveItemsLocked(items, group_id, 0);
            ++stats_.batches_unplaced;
            stats_.objects_unplaced += owned_tasks;
        }
        return;
    }
    if (now - info.since >= config_.defer_max_age) {
        ReleaseActiveItemsLocked(items, group_id, 0);
        ++stats_.batches_unplaced;
        ++stats_.deferred_expired;
        stats_.objects_unplaced += owned_tasks;
        return;
    }
    if (!DeferFits(pending.source, owned_bytes, owned_tasks)) {
        ReleaseActiveItemsLocked(items, group_id, 0);
        ++stats_.batches_unplaced;
        ++stats_.deferred_overflow;
        stats_.objects_unplaced += owned_tasks;
        return;
    }
    AccountDeferred(pending.source, owned_bytes, owned_tasks, /*add=*/true);
    // Keep the source's waiting batches in order of age: an older batch
    // taken back goes before younger ones that waited meanwhile.
    auto& deferred = pending.deferred;
    const auto pos = std::upper_bound(
        deferred.begin(), deferred.end(), info.since,
        [](Clock::time_point t, const PendingSource::Deferred& d) {
            return t < d.since;
        });
    deferred.insert(
        pos, PendingSource::Deferred{group_id, std::move(items), owned_bytes,
                                     info.since, info.oldest_put});
    next_deferred_expiry_ =
        std::min(next_deferred_expiry_, info.since + config_.defer_max_age);
    deferred_room_changed_ = true;
}

BackupHeartbeatResponse SsdBackupCoordinator::OnHeartbeat(
    const UUID& client, const std::string& client_host,
    const std::string& endpoint, int64_t backup_used_bytes,
    int64_t backup_capacity_bytes, Clock::time_point now) {
    BackupHeartbeatResponse response;
    if (!config_.enabled) return response;
    MutexLocker lock(&mutex_);
    auto& c = clients_[client];
    const bool has_blocks = !blocked_clients_.empty();
    std::string old_host;
    if (has_blocks) old_host = c.host;
    const bool host_was_empty = c.host.empty();
    if (!client_host.empty()) {
        c.host = client_host;
    } else if (auto hit = hosts_.find(client); hit != hosts_.end()) {
        c.host = hit->second;
    }
    if (!endpoint.empty()) c.endpoint = endpoint;
    // A client that becomes able to take waiting batches: new, back from a
    // stale heartbeat or a cooldown, with more capacity, or with less backup
    // in use. (Anything missed here is retried on FlushSource or periodic
    // Maintain fallback.)
    if (c.last_heartbeat == Clock::time_point{} ||
        now - c.last_heartbeat > config_.candidate_stale_after ||
        (c.cooldown_until != Clock::time_point{} && now >= c.cooldown_until) ||
        backup_capacity_bytes > c.capacity_bytes ||
        backup_used_bytes < c.used_bytes ||
        (host_was_empty && !c.host.empty())) {
        deferred_room_changed_ = true;
    }
    if (c.cooldown_until != Clock::time_point{} && now >= c.cooldown_until) {
        c.cooldown_until = Clock::time_point{};  // over: noticed once
    }
    c.used_bytes = backup_used_bytes;
    c.capacity_bytes = backup_capacity_bytes;
    c.last_heartbeat = now;
    // Release this client's own timed-out reservations and aged queued
    // batches first; cluster-wide expiry, stale requeueing, aged source
    // flushing, and source pruning run on the periodic maintenance tick.
    ExpireInflight(client, c, now);
    if (has_blocks && c.host != old_host) {
        SyncBlockedHostLocked(client, old_host, c.host, now);
    }
    if (deferred_batches_ > 0 && deferred_room_changed_) {
        RetryAllDeferred(now);
    }
    while (!c.queued.empty() &&
           response.batches.size() < config_.max_batches_per_heartbeat) {
        // The timeout clock starts when the client actually receives it.
        auto it = c.inflight.find(c.queued.front().batch_id);
        if (it != c.inflight.end()) {
            it->second.dispatched_at = now;
            it->second.delivered = true;
            if (auto dmit = dispatched_members_.find(it->first);
                dmit != dispatched_members_.end()) {
                for (const auto& [sk, ver] : dmit->second.members) {
                    auto ait = active_tasks_.find(sk);
                    if (ait != active_tasks_.end() &&
                        ait->second.batch_id == it->first &&
                        ait->second.version == ver) {
                        ait->second.delivered = true;
                    }
                }
            }
        }
        response.batches.push_back(std::move(c.queued.front()));
        // Delivering a batch keeps its inflight-byte reservation; only a full
        // queue gains room for new work when the batch is popped.
        if (c.queued.size() >= config_.max_pending_batches_per_client) {
            deferred_room_changed_ = true;
        }
        c.queued.pop_front();
    }
    const size_t cap = config_.max_refreshes_per_heartbeat;
    if (cap == 0 || c.refreshes.size() <= cap) {
        response.refreshes.swap(c.refreshes);
        c.refresh_keys.clear();
    } else {
        // Oldest first; the rest stay queued (and deduplicated) for the
        // client's next heartbeat.
        const auto split = c.refreshes.begin() + static_cast<ptrdiff_t>(cap);
        response.refreshes.assign(std::make_move_iterator(c.refreshes.begin()),
                                  std::make_move_iterator(split));
        c.refreshes.erase(c.refreshes.begin(), split);
        for (const auto& item : response.refreshes) {
            c.refresh_keys.erase(ScopedKey(item.tenant_id, item.key));
        }
    }
    return response;
}

void SsdBackupCoordinator::Maintain(Clock::time_point now) {
    if (!config_.enabled) return;
    MutexLocker lock(&mutex_);
    // Release all timed-out reservations and aged queued/deferred batches
    // first, then requeue undelivered batches from stale holders: freed
    // inflight and waiting-queue capacity must be visible to re-queued batches
    // regardless of clients_ iteration order.
    ExpireAllLocked(now);
    for (auto& [id, cand] : clients_) {
        if (!cand.queued.empty() &&
            cand.last_heartbeat != Clock::time_point{} &&
            now - cand.last_heartbeat > config_.candidate_stale_after) {
            RequeueUndelivered(cand, now);
        }
    }
    PruneBatchTimingLocked(now);
    // Waiting batches before aged partial ones (FlushAgedSources), which
    // would otherwise take room freed for older work.
    if (deferred_batches_ > 0 &&
        (deferred_room_changed_ || now >= next_deferred_expiry_ ||
         now - last_deferred_retry_ >= kDeferredRetryFallback)) {
        RetryAllDeferred(now);
    }
    FlushAgedSources(now);
    PruneEmptySourcesLocked();
    MaybeLogSummary(now);
}

bool SsdBackupCoordinator::OnBatchDone(const UUID& client, uint64_t batch_id) {
    if (!config_.enabled) return false;
    MutexLocker lock(&mutex_);
    auto cit = clients_.find(client);
    if (cit == clients_.end()) return false;
    auto& c = cit->second;
    auto it = c.inflight.find(batch_id);
    if (it == c.inflight.end()) return false;
    c.inflight_bytes -= std::min(c.inflight_bytes, it->second.bytes);
    c.inflight.erase(it);
    c.consecutive_timeouts = 0;
    deferred_room_changed_ = true;
    ++stats_.batches_completed;
    return true;
}

void SsdBackupCoordinator::CompleteActiveTask(const std::string& tenant_id,
                                              const std::string& key,
                                              int64_t version,
                                              uint64_t batch_id,
                                              std::optional<UUID> holder) {
    if (!config_.enabled) return;
    MutexLocker lock(&mutex_);
    const std::string sk = ScopedKey(tenant_id, key);
    auto ait = active_tasks_.find(sk);
    if (ait == active_tasks_.end()) return;
    if (ait->second.version != version || ait->second.batch_id != batch_id) {
        return;
    }
    if (holder && ait->second.holder != *holder) return;
    active_tasks_.erase(ait);
}

void SsdBackupCoordinator::ReleaseBatchActiveTasks(const UUID& holder,
                                                   uint64_t batch_id) {
    if (!config_.enabled) return;
    MutexLocker lock(&mutex_);
    auto dmit = dispatched_members_.find(batch_id);
    if (dmit == dispatched_members_.end() || dmit->second.holder != holder) {
        return;
    }
    for (const auto& [sk, ver] : dmit->second.members) {
        auto ait = active_tasks_.find(sk);
        if (ait != active_tasks_.end() && ait->second.batch_id == batch_id &&
            ait->second.holder == holder && ait->second.version == ver) {
            active_tasks_.erase(ait);
        }
    }
    dispatched_members_.erase(dmit);
}

std::optional<double> SsdBackupCoordinator::RecordBackedUp(
    uint64_t batch_id, Clock::time_point now, std::optional<UUID> client) {
    if (!config_.enabled) return std::nullopt;
    MutexLocker lock(&mutex_);
    PruneBatchTimingLocked(now);
    ++stats_.backed_up_batches;
    auto it = batch_timing_.find(batch_id);
    if (it == batch_timing_.end()) {
        ++stats_.backed_up_untimed;
        return std::nullopt;
    }
    if (client && it->second.holder != *client) {
        ++stats_.backed_up_untimed;
        return std::nullopt;
    }
    if (it->second.timed_out) {
        ++stats_.late_confirmed_batches;
    }
    std::optional<double> sample;
    if (it->second.oldest_put != Clock::time_point{}) {
        const double s =
            std::chrono::duration<double>(now - it->second.oldest_put).count();
        ++stats_.put_to_backup_timed;
        stats_.put_to_backup_seconds_sum += s;
        stats_.put_to_backup_seconds_max =
            std::max(stats_.put_to_backup_seconds_max, s);
        stats_.put_to_backup_seconds_window_max =
            std::max(stats_.put_to_backup_seconds_window_max, s);
        sample = s;
    } else {
        ++stats_.backed_up_untimed;
    }
    batch_timing_.erase(it);
    return sample;
}

void SsdBackupCoordinator::PruneBatchTimingLocked(Clock::time_point now) {
    while (!batch_timing_.empty()) {
        const auto& front = batch_timing_.begin()->second;
        if (batch_timing_.size() <= kMaxBatchTimings &&
            now - front.dispatched_at < kBatchTimingHorizon) {
            break;
        }
        batch_timing_.erase(batch_timing_.begin());
        ++stats_.batch_timing_dropped;
    }
}

void SsdBackupCoordinator::MaybeLogSummary(Clock::time_point now) {
    if (now - last_summary_ < config_.summary_interval) return;
    last_summary_ = now;
    const auto& s = stats_;
    const auto& p = last_summary_stats_;
    size_t queued = 0;
    uint64_t inflight = 0;
    for (const auto& [id, c] : clients_) {
        queued += c.queued.size();
        inflight += c.inflight_bytes;
    }
    LOG(INFO)
        << "ssd_backup_summary clients=" << clients_.size()
        << " dispatched=" << s.batches_dispatched - p.batches_dispatched
        << " completed=" << s.batches_completed - p.batches_completed
        << " timed_out=" << s.batches_timed_out - p.batches_timed_out
        << " unplaced=" << s.batches_unplaced - p.batches_unplaced
        << " unknown_host=" << s.batches_unknown_host - p.batches_unknown_host
        << " objects_unplaced=" << s.objects_unplaced - p.objects_unplaced
        << " refreshes_dropped=" << s.refreshes_dropped - p.refreshes_dropped
        << " deferred=" << s.batches_deferred - p.batches_deferred
        << " deferred_overflow=" << s.deferred_overflow - p.deferred_overflow
        << " deferred_expired=" << s.deferred_expired - p.deferred_expired
        << " deferred_no_candidate="
        << s.deferred_no_candidate - p.deferred_no_candidate
        << " deferred_removed=" << s.deferred_removed - p.deferred_removed
        << " requeued=" << s.batches_requeued - p.batches_requeued
        << " objects_unconfirmed="
        << s.objects_unconfirmed - p.objects_unconfirmed
        << " inflight_removed=" << s.inflight_removed - p.inflight_removed
        << " queued_batches=" << queued << " inflight_bytes=" << inflight
        << " waiting_batches=" << deferred_batches_
        << " waiting_tasks=" << deferred_tasks_total_
        << " waiting_bytes=" << WaitingBytesLocked()
        << " backed_up=" << s.backed_up_batches - p.backed_up_batches
        << " backed_up_untimed=" << s.backed_up_untimed - p.backed_up_untimed
        << " late_confirmed="
        << s.late_confirmed_batches - p.late_confirmed_batches
        << " batch_timing_dropped="
        << s.batch_timing_dropped - p.batch_timing_dropped
        << " put_to_backup_avg_s="
        << (s.put_to_backup_timed > p.put_to_backup_timed
                ? (s.put_to_backup_seconds_sum - p.put_to_backup_seconds_sum) /
                      static_cast<double>(s.put_to_backup_timed -
                                          p.put_to_backup_timed)
                : 0.0)
        << " put_to_backup_max_s=" << s.put_to_backup_seconds_window_max;
    stats_.put_to_backup_seconds_window_max = 0;
    last_summary_stats_ = stats_;
}

void SsdBackupCoordinator::EnqueueRefreshLocked(Candidate& c,
                                                BackupRefreshItem item) {
    if (c.refreshes.size() >= config_.max_refreshes_per_client) {
        ++stats_.refreshes_dropped;
        return;
    }
    if (c.refresh_keys.insert(ScopedKey(item.tenant_id, item.key)).second) {
        c.refreshes.push_back(std::move(item));
    }
}

void SsdBackupCoordinator::EnqueueRefresh(const UUID& holder,
                                          BackupRefreshItem item) {
    if (!config_.enabled) return;
    MutexLocker lock(&mutex_);
    auto cit = clients_.find(holder);
    if (cit == clients_.end()) return;
    EnqueueRefreshLocked(cit->second, std::move(item));
}

void SsdBackupCoordinator::EnqueueRefreshes(
    std::vector<std::pair<UUID, BackupRefreshItem>> items) {
    if (!config_.enabled || items.empty()) return;
    MutexLocker lock(&mutex_);
    for (auto& [holder, item] : items) {
        auto cit = clients_.find(holder);
        if (cit == clients_.end()) continue;
        EnqueueRefreshLocked(cit->second, std::move(item));
    }
}

void SsdBackupCoordinator::SetClientHost(const UUID& client,
                                         const std::string& host,
                                         Clock::time_point now) {
    if (!config_.enabled || host.empty()) return;
    MutexLocker lock(&mutex_);
    const bool has_blocks = !blocked_clients_.empty();
    std::string old_host;
    if (has_blocks) old_host = HostOfLocked(client);
    hosts_[client] = host;
    auto it = clients_.find(client);
    if (it != clients_.end()) it->second.host = host;
    if (has_blocks && host != old_host) {
        SyncBlockedHostLocked(client, old_host, host, now);
    }
}

std::string SsdBackupCoordinator::GetEndpoint(const UUID& client) const {
    MutexLocker lock(&mutex_);
    auto it = clients_.find(client);
    return it == clients_.end() ? std::string() : it->second.endpoint;
}

std::vector<SsdBackupCoordinator::UndeliveredBatch>
SsdBackupCoordinator::RemoveHolderLocked(const UUID& client) {
    // As a holder: batches it received can no longer register (its
    // acknowledgement is refused), so their objects are lost; the ones it
    // never received go to another client once it is gone.
    std::vector<UndeliveredBatch> undelivered;
    auto cit = clients_.find(client);
    if (cit == clients_.end()) return undelivered;
    auto& c = cit->second;
    for (auto& batch : c.queued) {
        auto it = c.inflight.find(batch.batch_id);
        if (it == c.inflight.end()) continue;
        undelivered.push_back(UndeliveredBatch{
            batch.batch_id, std::move(batch.tasks), it->second});
        batch_timing_.erase(batch.batch_id);
        dispatched_members_.erase(batch.batch_id);
        c.inflight.erase(it);
    }
    for (const auto& [batch_id, info] : c.inflight) {
        ++stats_.inflight_removed;
        ++stats_.batches_unplaced;
        stats_.objects_unplaced += info.tasks;
        batch_timing_.erase(batch_id);
        ReleaseDispatchedMembersLocked(batch_id);
    }
    clients_.erase(cit);
    return undelivered;
}

void SsdBackupCoordinator::RequeueRemovedHolderLocked(
    std::vector<UndeliveredBatch> undelivered, Clock::time_point now) {
    // Expire timed-out reservations on remaining holders and aged waiting
    // batches before re-queueing the removed holder's undelivered work, so
    // stale entries do not block re-placement or cause false overflow.
    ExpireAllLocked(now);
    for (auto& batch : undelivered) {
        RequeueBatch(batch.batch_id, std::move(batch.tasks), batch.info, now);
    }
    // A waiting batch may have been held back by this client's busy queue
    // or now have no candidate left: let the next heartbeat look again.
    deferred_room_changed_ = true;
}

void SsdBackupCoordinator::RemoveBackupHolder(const UUID& client,
                                              Clock::time_point now) {
    if (!config_.enabled) return;
    MutexLocker lock(&mutex_);
    // Only the SSD is gone: its DRAM still serves reads, so the batches it is
    // the source of and its host (for placing them and later re-protection)
    // stay.
    RequeueRemovedHolderLocked(RemoveHolderLocked(client), now);
}

bool SsdBackupCoordinator::BlockedLocked(const UUID& id,
                                         const std::string& host) const {
    if (blocked_clients_.contains(id)) return true;
    if (host.empty()) return false;
    for (const auto& [blocked, entry] : blocked_clients_) {
        if (entry.host == host) return true;
    }
    return false;
}

void SsdBackupCoordinator::RequeueBlockedCandidatesLocked(
    Clock::time_point now) {
    if (blocked_clients_.empty()) return;
    bool expired = false;
    for (auto& [id, cand] : clients_) {
        if (cand.queued.empty() || !BlockedLocked(id, cand.host)) continue;
        if (!expired) {
            // Expire timed-out reservations on remaining holders and aged
            // waiting batches before re-queueing blocked candidates'
            // undelivered work, so stale entries do not block re-placement
            // or cause false overflow. ExpireAllLocked never mutates clients_
            // structure.
            ExpireAllLocked(now);
            expired = true;
        }
        if (!cand.queued.empty()) {
            RequeueUndelivered(cand, now);
        }
    }
}

void SsdBackupCoordinator::SyncBlockedHostLocked(const UUID& client,
                                                 const std::string& old_host,
                                                 const std::string& new_host,
                                                 Clock::time_point now) {
    const bool was_blocked = BlockedLocked(client, old_host);
    if (auto bit = blocked_clients_.find(client);
        bit != blocked_clients_.end() && !new_host.empty() &&
        bit->second.host != new_host) {
        if (!bit->second.host.empty()) deferred_room_changed_ = true;
        bit->second.host = new_host;
        RequeueBlockedCandidatesLocked(now);
    } else if (BlockedLocked(client, new_host)) {
        RequeueBlockedCandidatesLocked(now);
    } else if (was_blocked) {
        deferred_room_changed_ = true;
    }
}

void SsdBackupCoordinator::BlockClients(const UUID& job_id,
                                        const std::vector<UUID>& clients,
                                        Clock::time_point now) {
    if (!config_.enabled || clients.empty()) return;
    MutexLocker lock(&mutex_);
    for (const auto& id : clients) {
        auto& entry = blocked_clients_[id];
        entry.jobs.insert(job_id);
        if (const std::string host = HostOfLocked(id); !host.empty()) {
            if (!entry.host.empty() && entry.host != host) {
                deferred_room_changed_ = true;
            }
            entry.host = host;
        }
    }
    // Every client is blocked before any batch moves, so none moves onto
    // another client blocked by this call.
    RequeueBlockedCandidatesLocked(now);
}

void SsdBackupCoordinator::UnblockClients(const UUID& job_id,
                                          const std::vector<UUID>& clients) {
    if (!config_.enabled || clients.empty()) return;
    MutexLocker lock(&mutex_);
    for (const auto& id : clients) {
        auto it = blocked_clients_.find(id);
        if (it == blocked_clients_.end()) continue;
        if (it->second.jobs.erase(job_id) > 0 && it->second.jobs.empty()) {
            blocked_clients_.erase(it);
            // Waiting batches may be placed on it again.
            deferred_room_changed_ = true;
        }
    }
}

bool SsdBackupCoordinator::IsClientBlocked(const UUID& client,
                                           const std::string& host) const {
    if (!config_.enabled) return false;
    MutexLocker lock(&mutex_);
    if (blocked_clients_.empty()) return false;
    const std::string resolved_host =
        host.empty() ? HostOfLocked(client) : host;
    return BlockedLocked(client, resolved_host);
}

SsdBackupCoordinator::BlockSnapshot SsdBackupCoordinator::SnapshotBlocked()
    const {
    BlockSnapshot snap;
    if (!config_.enabled) return snap;
    MutexLocker lock(&mutex_);
    snap.hosts = hosts_;
    for (const auto& [id, cand] : clients_) {
        if (!cand.host.empty()) snap.hosts.try_emplace(id, cand.host);
    }
    for (const auto& [id, entry] : blocked_clients_) {
        snap.blocked_clients.insert(id);
        if (!entry.host.empty()) snap.blocked_hosts.insert(entry.host);
    }
    return snap;
}

std::string SsdBackupCoordinator::HostOfLocked(const UUID& client) const {
    if (auto hit = hosts_.find(client); hit != hosts_.end()) {
        return hit->second;
    }
    auto cit = clients_.find(client);
    return cit == clients_.end() ? std::string() : cit->second.host;
}

std::string SsdBackupCoordinator::GetHost(const UUID& client) const {
    MutexLocker lock(&mutex_);
    return HostOfLocked(client);
}

void SsdBackupCoordinator::RemoveClient(const UUID& client,
                                        Clock::time_point now) {
    if (!config_.enabled) return;
    MutexLocker lock(&mutex_);
    auto undelivered = RemoveHolderLocked(client);
    // As a source: its DRAM copies are gone with it, so neither its waiting
    // batches nor the one it is still forming can be read. Counted as
    // dropped (removed).
    for (auto it = sources_.begin(); it != sources_.end();) {
        if (it->second.source == client) {
            while (!it->second.deferred.empty()) {
                DropDeferredFront(it->second, &stats_.deferred_removed);
            }
            if (!it->second.items.empty()) {
                ReleaseActiveItemsLocked(it->second.items, it->second.group_id,
                                         0);
                ++stats_.batches_unplaced;
                ++stats_.deferred_removed;
                stats_.objects_unplaced += it->second.items.size();
            }
            it = sources_.erase(it);
        } else {
            ++it;
        }
    }
    hosts_.erase(client);
    // Gone: it no longer blocks its host, and a later UnblockClients for it
    // is a no-op.
    blocked_clients_.erase(client);
    // After both: a batch whose source was this client too is dropped, and
    // the client cannot be picked again.
    RequeueRemovedHolderLocked(std::move(undelivered), now);
    PruneEmptySourcesLocked();
}

void SsdBackupCoordinator::PruneEmptySourcesLocked() {
    if (sources_.empty()) return;
    // Collect source_keys still referenced by undelivered queued batches:
    // RequeueBatch looks them up if their holder stalls or is removed.
    std::unordered_set<SourceKey> referenced;
    for (const auto& [id, cand] : clients_) {
        for (const auto& batch : cand.queued) {
            if (auto it = cand.inflight.find(batch.batch_id);
                it != cand.inflight.end()) {
                referenced.insert(it->second.source_key);
            }
        }
    }
    for (auto it = sources_.begin(); it != sources_.end();) {
        const auto& pending = it->second;
        if (pending.items.empty() && pending.deferred.empty() &&
            referenced.find(it->first) == referenced.end()) {
            it = sources_.erase(it);
        } else {
            ++it;
        }
    }
}

size_t SsdBackupCoordinator::PendingSourceCountForTest() const {
    MutexLocker lock(&mutex_);
    return sources_.size();
}

uint64_t SsdBackupCoordinator::WaitingBytesLocked() const {
    uint64_t bytes = 0;
    for (const auto& [id, u] : deferred_usage_) bytes += u.bytes;
    return bytes;
}

SsdBackupCoordinator::Stats SsdBackupCoordinator::GetStats() const {
    MutexLocker lock(&mutex_);
    Stats s = stats_;
    s.waiting_batches = deferred_batches_;
    s.waiting_tasks = deferred_tasks_total_;
    s.waiting_bytes = WaitingBytesLocked();
    if (deferred_batches_ > 0) {
        auto oldest = Clock::time_point::max();
        for (const auto& [key, pending] : sources_) {
            if (!pending.deferred.empty()) {
                oldest = std::min(oldest, pending.deferred.front().since);
            }
        }
        s.waiting_oldest_age_seconds =
            std::chrono::duration<double>(Clock::now() - oldest).count();
    }
    return s;
}

std::optional<SsdBackupCoordinator::ClientSnapshot>
SsdBackupCoordinator::SnapshotForTest(const UUID& client) const {
    MutexLocker lock(&mutex_);
    auto it = clients_.find(client);
    if (it == clients_.end()) return std::nullopt;
    ClientSnapshot s;
    s.inflight_bytes = it->second.inflight_bytes;
    for (const auto& [id, inflight] : it->second.inflight) {
        s.inflight_batches.push_back(id);
    }
    std::sort(s.inflight_batches.begin(), s.inflight_batches.end());
    s.queued_batches = it->second.queued.size();
    return s;
}

}  // namespace mooncake

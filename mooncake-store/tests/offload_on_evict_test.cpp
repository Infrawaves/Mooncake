#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "types.h"

namespace mooncake::test {

class OffloadOnEvictTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OffloadOnEvictTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;

    Segment MakeSegment(std::string name, size_t base, size_t size) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        return segment;
    }

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    MountedSegmentContext PrepareSegment(MasterService& service,
                                         std::string name, size_t base,
                                         size_t size) const {
        Segment segment = MakeSegment(std::move(name), base, size);
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    // Put an object and complete it.
    void PutObject(MasterService& service, const UUID& client_id,
                   const std::string& key, size_t size = 1024) {
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start =
            service.PutStart(client_id, key, TenantId::Default(), size, config);
        ASSERT_TRUE(put_start.has_value()) << "PutStart failed for key=" << key;
        auto put_end = service.PutEnd(client_id, key, TenantId::Default(),
                                      ReplicaType::MEMORY);
        ASSERT_TRUE(put_end.has_value()) << "PutEnd failed for key=" << key;
    }

    // Drain the offload queue via OffloadObjectHeartbeat.
    std::unordered_map<std::string, int64_t> DrainOffloadQueue(
        MasterService& service, const UUID& client_id) {
        auto res = service.OffloadObjectHeartbeat(client_id, true);
        if (!res) {
            return {};
        }
        std::unordered_map<std::string, int64_t> queued;
        for (const auto& task : res.value()) {
            queued[task.key] = task.size;
        }
        return queued;
    }
};

// =============================================================================
// UpsertStart interaction with an outstanding offload task.
//
// The object's offloading task passes through two observable states:
//   QUEUED    - mirror entry still present in offloading_objects; the store
//               worker has not observed the task. UpsertStart cancels the
//               task in place and allocates a fresh replica.
//   IN-FLIGHT - mirror already drained by OffloadObjectHeartbeat; the worker
//               is reading the source buffer for SSD write. UpsertStart
//               returns OBJECT_HAS_REPLICATION_TASK; the caller retries
//               after NotifyOffloadSuccess clears the marker.
// =============================================================================

TEST_F(OffloadOnEvictTest, UpsertPreemptsQueuedOffloadWithOffloadOnEvict) {
    // With offload_on_evict the task is queued by eviction rather than by
    // PutEnd.
    const uint64_t kv_lease_ttl = 500;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.default_kv_lease_ttl = kv_lease_ttl;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    std::vector<std::string> keys;
    for (int i = 0; i < 8; ++i) {
        keys.push_back("evict_upsert_" + std::to_string(i));
        PutObject(*service, ctx.client_id, keys.back(), object_size);
    }

    // PutEnd does not queue offloads in this mode; eviction does.
    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    ASSERT_TRUE(queued.empty())
        << "offload_on_evict: PutEnd must not queue offloads";

    // Let leases expire so the keys are evictable, then run one eviction
    // cycle to queue their offloads without draining the mirrors.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    MasterServiceTestPeer(*service).RunBatchEvictForTesting(1.0, 1.0);

    std::string offloading_key;
    for (const auto& k : keys) {
        auto upsert =
            service->UpsertStart(ctx.client_id, k, TenantId::Default(),
                                 object_size, ReplicateConfig{});
        if (upsert.has_value()) {
            offloading_key = k;
            EXPECT_EQ(upsert->size(), 1u);
            EXPECT_EQ(upsert->at(0).status, ReplicaStatus::PROCESSING);
            ASSERT_TRUE(service
                            ->PutEnd(ctx.client_id, k, TenantId::Default(),
                                     ReplicaType::MEMORY)
                            .has_value());
            break;
        }
    }
    ASSERT_FALSE(offloading_key.empty())
        << "expected UpsertStart to preempt an offload queued by eviction";

    // Preempt cleared the marker and the mirror, so no stale entry is handed
    // to the store worker for the preempted key.
    auto stale = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_EQ(stale.count(offloading_key), 0u)
        << "preempted key must not remain queued";

    service->RemoveAll();
}

// =============================================================================
// offload_on_evict_if_missing / refresh_disk_on_evict: PutEnd still offloads;
// eviction re-offloads what has no disk replica and asks the disk owner to
// refresh what was read since its put.
// =============================================================================

class EvictDiskFollowUpTest : public OffloadOnEvictTest {
   protected:
    static constexpr uint64_t kLeaseTtlMs = 200;
    static constexpr size_t kObjectSize = 1024 * 1024;

    std::unique_ptr<MasterService> MakeService(bool if_missing, bool refresh) {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.offload_on_evict_if_missing = if_missing;
        config.refresh_disk_on_evict = refresh;
        config.default_kv_lease_ttl = kLeaseTtlMs;
        auto service = std::make_unique<MasterService>(config);
        ctx_ = PrepareSegment(*service, "seg", kDefaultSegmentBase,
                              16 * kObjectSize);
        EXPECT_TRUE(service->MountLocalDiskSegment(ctx_.client_id, true));
        return service;
    }

    // Completes (or, with ack=false, NACKs) every task the PutEnd queued.
    void FinishOffloads(MasterService& service, bool ack) {
        auto tasks = service.OffloadObjectHeartbeat(ctx_.client_id, true);
        ASSERT_TRUE(tasks.has_value());
        std::vector<StorageObjectMetadata> metas;
        for (size_t i = 0; i < tasks->size(); ++i) {
            StorageObjectMetadata meta{};
            meta.bucket_id = 1;
            meta.data_size = ack ? static_cast<int64_t>(kObjectSize) : -1;
            meta.transport_endpoint = "disk";
            metas.push_back(meta);
        }
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(ctx_.client_id, *tasks, metas));
    }

    void EvictAll(MasterService& service) {
        std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseTtlMs * 2));
        MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    }

    bool Readable(MasterService& service, const std::string& key) {
        return service.GetReplicaList(key, TenantId::Default()).has_value();
    }

    MountedSegmentContext ctx_;
};

TEST_F(EvictDiskFollowUpTest, IfMissingReoffloadsObjectWithoutDiskReplica) {
    for (const bool if_missing : {false, true}) {
        SCOPED_TRACE(if_missing ? "if_missing" : "baseline");
        auto service = MakeService(if_missing, /*refresh=*/false);
        PutObject(*service, ctx_.client_id, "k", kObjectSize);
        FinishOffloads(*service, /*ack=*/false);  // no disk replica left
        EvictAll(*service);

        auto queued = DrainOffloadQueue(*service, ctx_.client_id);
        if (if_missing) {
            ASSERT_EQ(queued.count("k"), 1u);
            EXPECT_EQ(queued["k"], static_cast<int64_t>(kObjectSize));
            EXPECT_TRUE(Readable(*service, "k"))
                << "memory is kept until the offload lands";
        } else {
            EXPECT_TRUE(queued.empty());
            EXPECT_FALSE(Readable(*service, "k"));
        }
        service->RemoveAll();
    }
}

TEST_F(EvictDiskFollowUpTest, IfMissingLeavesObjectWithDiskReplicaAlone) {
    auto service = MakeService(/*if_missing=*/true, /*refresh=*/false);
    PutObject(*service, ctx_.client_id, "k", kObjectSize);
    FinishOffloads(*service, /*ack=*/true);
    EvictAll(*service);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
    EXPECT_TRUE(Readable(*service, "k")) << "still on disk";
    service->RemoveAll();
}

TEST_F(EvictDiskFollowUpTest, RefreshQueuedOnlyForObjectsReadSincePut) {
    for (const bool refresh : {false, true}) {
        SCOPED_TRACE(refresh ? "refresh" : "baseline");
        auto service = MakeService(/*if_missing=*/false, refresh);
        PutObject(*service, ctx_.client_id, "read", kObjectSize);
        PutObject(*service, ctx_.client_id, "cold", kObjectSize);
        FinishOffloads(*service, /*ack=*/true);
        // Only "read" is read; "cold" is only written and offloaded.
        ASSERT_TRUE(Readable(*service, "read"));
        EvictAll(*service);

        auto queued = DrainOffloadQueue(*service, ctx_.client_id);
        if (refresh) {
            ASSERT_EQ(queued.size(), 1u);
            ASSERT_EQ(queued.count("read"), 1u);
            EXPECT_EQ(queued["read"], kLocalDiskRefreshTaskSize);
        } else {
            EXPECT_TRUE(queued.empty());
        }
        // Both live on through their disk replicas either way.
        EXPECT_TRUE(Readable(*service, "read"));
        EXPECT_TRUE(Readable(*service, "cold"));
        service->RemoveAll();
    }
}

// Every foreground read path marks the object right away: there is no blind
// window after the put. The reads come before the offload lands, so a later
// completion step does not clear what they marked.
TEST_F(EvictDiskFollowUpTest, ForegroundReadsSoonAfterPutQueueRefresh) {
    auto service = MakeService(/*if_missing=*/false, /*refresh=*/true);
    const std::vector<std::string> keys = {"get",         "batch_get", "exist",
                                           "batch_exist", "put_again", "cold"};
    for (const auto& key : keys) {
        PutObject(*service, ctx_.client_id, key, kObjectSize);
    }
    const TenantId& tenant = TenantId::Default();
    ASSERT_TRUE(service->GetReplicaList("get", tenant).has_value());
    auto batch = service->BatchGetReplicaList({"batch_get"}, tenant);
    ASSERT_EQ(batch.size(), 1u);
    ASSERT_TRUE(batch[0].has_value());
    auto exist = service->ExistKey("exist", tenant);
    ASSERT_TRUE(exist.has_value() && *exist);
    auto batch_exist = service->BatchExistKey({"batch_exist"}, tenant);
    ASSERT_EQ(batch_exist.size(), 1u);
    ASSERT_TRUE(batch_exist[0].has_value() && *batch_exist[0]);
    ReplicateConfig config;
    config.replica_num = 1;
    auto again = service->PutStart(ctx_.client_id, "put_again", tenant,
                                   kObjectSize, config);
    ASSERT_FALSE(again.has_value());
    ASSERT_EQ(again.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    FinishOffloads(*service, /*ack=*/true);

    EvictAll(*service);  // past every read lease

    auto queued = DrainOffloadQueue(*service, ctx_.client_id);
    for (const auto& key : keys) {
        SCOPED_TRACE(key);
        if (key == "cold") {
            EXPECT_EQ(queued.count(key), 0u);
        } else {
            ASSERT_EQ(queued.count(key), 1u);
            EXPECT_EQ(queued[key], kLocalDiskRefreshTaskSize);
        }
    }
    service->RemoveAll();
}

// The leased source query that background copies use (the primary SSD
// offload and the SSD backup) does not count as a foreground read.
TEST_F(EvictDiskFollowUpTest, BackgroundSourceQueryQueuesNoRefresh) {
    auto service = MakeService(/*if_missing=*/false, /*refresh=*/true);
    PutObject(*service, ctx_.client_id, "k", kObjectSize);
    auto source =
        service->BatchGetReplicaListForBackup({"k"}, TenantId::Default());
    ASSERT_EQ(source.size(), 1u);
    ASSERT_TRUE(source[0].has_value());
    FinishOffloads(*service, /*ack=*/true);
    EXPECT_EQ(MasterServiceTestPeer(*service).UserReadSincePutForTesting("k"),
              std::optional<bool>(false));

    EvictAll(*service);

    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
    service->RemoveAll();
}

// An in-place upsert writes a new version, so reads of the old one no longer
// count.
TEST_F(EvictDiskFollowUpTest, InPlaceUpsertClearsUserRead) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = kLeaseTtlMs;
    auto service = std::make_unique<MasterService>(config);
    auto ctx =
        PrepareSegment(*service, "seg", kDefaultSegmentBase, 16 * kObjectSize);
    MasterServiceTestPeer peer(*service);
    PutObject(*service, ctx.client_id, "k", kObjectSize);
    EXPECT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(false));
    ASSERT_TRUE(Readable(*service, "k"));
    EXPECT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(true));

    // In place needs the read lease gone and the size unchanged.
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseTtlMs * 2));
    ReplicateConfig replicate;
    replicate.replica_num = 1;
    ASSERT_TRUE(service
                    ->UpsertStart(ctx.client_id, "k", TenantId::Default(),
                                  kObjectSize, replicate)
                    .has_value());
    EXPECT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(false));
    ASSERT_TRUE(service
                    ->UpsertEnd(ctx.client_id, "k", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(false))
        << "the end of the write does not mark it either";
    service->RemoveAll();
}

// A put can finish in stages: with root_fs_dir, MEMORY ends first and the
// DISK replica later. A read between the two stays counted.
TEST_F(EvictDiskFollowUpTest, StagedPutEndKeepsUserRead) {
    MasterServiceConfig config;
    config.root_fs_dir = "/mnt/ssd";
    config.default_kv_lease_ttl = kLeaseTtlMs;
    auto service = std::make_unique<MasterService>(config);
    auto ctx =
        PrepareSegment(*service, "seg", kDefaultSegmentBase, 16 * kObjectSize);
    MasterServiceTestPeer peer(*service);
    const TenantId& tenant = TenantId::Default();
    ReplicateConfig replicate;
    replicate.replica_num = 1;
    auto start =
        service->PutStart(ctx.client_id, "k", tenant, kObjectSize, replicate);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->size(), 2u) << "expected a MEMORY and a DISK replica";
    ASSERT_TRUE(service->PutEnd(ctx.client_id, "k", tenant, ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(false));

    ASSERT_TRUE(Readable(*service, "k"));
    ASSERT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(true));

    ASSERT_TRUE(service->PutEnd(ctx.client_id, "k", tenant, ReplicaType::DISK)
                    .has_value());
    EXPECT_EQ(peer.UserReadSincePutForTesting("k"), std::optional<bool>(true))
        << "the DISK stage must not clear a read of the MEMORY stage";
    service->RemoveAll();
}

// With refresh_disk_on_evict alone and eviction_worker_threads=4, the master's
// memory eviction runs on several threads and every marked object reaches the
// disk owner's real mailbox exactly once as a refresh task.
TEST_F(EvictDiskFollowUpTest, ParallelEvictionQueuesRefreshesInRealMailbox) {
    constexpr size_t kSmall = 4096;
    constexpr int kKeys = 2000;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.refresh_disk_on_evict = true;
    config.default_kv_lease_ttl = kLeaseTtlMs;
    config.eviction_worker_threads = 4;
    auto service = std::make_unique<MasterService>(config);
    auto ctx =
        PrepareSegment(*service, "seg", kDefaultSegmentBase, 16 * kObjectSize);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    std::vector<std::string> keys;
    for (int i = 0; i < kKeys; ++i) {
        keys.push_back("p" + std::to_string(i));
        PutObject(*service, ctx.client_id, keys.back(), kSmall);
    }
    auto tasks = service->OffloadObjectHeartbeat(ctx.client_id, true);
    ASSERT_TRUE(tasks.has_value());
    ASSERT_EQ(tasks->size(), static_cast<size_t>(kKeys));
    std::vector<StorageObjectMetadata> metas(tasks->size());
    for (auto& meta : metas) {
        meta.bucket_id = 1;
        meta.data_size = static_cast<int64_t>(kSmall);
        meta.transport_endpoint = "disk";
    }
    ASSERT_TRUE(service->NotifyOffloadSuccess(ctx.client_id, *tasks, metas));
    for (const auto& result :
         service->BatchGetReplicaList(keys, TenantId::Default())) {
        ASSERT_TRUE(result.has_value());
    }

    // The first refresh waits (bounded) for a second thread to show up, so a
    // serial round fails instead of passing by luck.
    std::mutex mutex;
    std::condition_variable cv;
    std::set<std::thread::id> threads;
    std::atomic<int> refreshes{0};
    service->SetLockOrderHookForTest([&](const char* stage) {
        if (std::strcmp(stage, "evict_refresh_key_locked") != 0) {
            return;
        }
        refreshes.fetch_add(1);
        std::unique_lock lock(mutex);
        const bool first = threads.empty();
        threads.insert(std::this_thread::get_id());
        cv.notify_all();
        if (first) {
            cv.wait_for(lock, std::chrono::seconds(5),
                        [&] { return threads.size() >= 2; });
        }
    });
    EvictAll(*service);
    service->SetLockOrderHookForTest(nullptr);

    EXPECT_GE(threads.size(), 2u) << "eviction ran on one thread";
    EXPECT_EQ(refreshes.load(), kKeys);
    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_EQ(queued.size(), static_cast<size_t>(kKeys));
    for (const auto& key : keys) {
        auto it = queued.find(key);
        ASSERT_NE(it, queued.end()) << key;
        EXPECT_EQ(it->second, kLocalDiskRefreshTaskSize) << key;
    }
    service->RemoveAll();
}

TEST_F(EvictDiskFollowUpTest, DisabledOffloadingIgnoresQueuedRefresh) {
    auto service = MakeService(/*if_missing=*/false, /*refresh=*/true);
    PutObject(*service, ctx_.client_id, "k", kObjectSize);
    FinishOffloads(*service, /*ack=*/true);
    ASSERT_TRUE(Readable(*service, "k"));
    EvictAll(*service);
    // Draining with offloading off walks pending tasks to release their pins;
    // a refresh pins nothing and must not touch the object.
    auto drained = service->OffloadObjectHeartbeat(ctx_.client_id, false);
    ASSERT_TRUE(drained.has_value());
    EXPECT_TRUE(drained->empty());
    EXPECT_TRUE(Readable(*service, "k"));
    service->RemoveAll();
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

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

    std::unique_ptr<MasterService> MakeService(
        bool if_missing, bool refresh, bool force = false,
        uint64_t lease_ms = kLeaseTtlMs) {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.offload_on_evict_if_missing = if_missing;
        config.refresh_disk_on_evict = refresh;
        config.offload_force_evict = force;
        config.default_kv_lease_ttl = lease_ms;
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

// Exercise real mailboxes and refcounts, without relying on the periodic
// eviction worker. PutEnd's initial attempt is separate from eviction retries.
TEST_F(EvictDiskFollowUpTest, RetryLimitEvictsWhenForcedAndPreservesNonForced) {
    for (bool force : {false, true}) {
        SCOPED_TRACE(force);
        auto service = MakeService(true, false, force, /*lease_ms=*/0);
        const auto& tenant = TenantId::Default();
        MasterServiceTestPeer peer(*service);
        PutObject(*service, ctx_.client_id, "retry", kObjectSize);
        for (int attempt = 0; attempt <= 3; ++attempt) {
            if (attempt) peer.RunBatchEvictForTesting(1.0, 1.0);
            auto tasks = service->OffloadObjectHeartbeat(ctx_.client_id, true);
            ASSERT_TRUE(tasks);
            ASSERT_EQ(tasks->size(), 1u);
            // A second sweep while the worker holds the source cannot drop it.
            peer.RunBatchEvictForTesting(1.0, 1.0);
            EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
            StorageObjectMetadata nack{-1, 0, 0, -1, ""};
            ASSERT_TRUE(
                service->NotifyOffloadSuccess(ctx_.client_id, *tasks, {nack}));
            auto held = peer.ReadObject(*service, {tenant, "retry"});
            ASSERT_TRUE(held);
            EXPECT_FALSE(held->state().offloading_task);
            EXPECT_EQ(held->state().eviction_offloads, force ? attempt : 0);
        }
        EXPECT_TRUE(service->GetReplicaListForAdmin("retry", tenant));
        ::testing::internal::CaptureStderr();
        peer.RunBatchEvictForTesting(1.0, 1.0);
        const auto log = ::testing::internal::GetCapturedStderr();
        if (force) {
            EXPECT_NE(log.find("offload_retry_exhausted_drops=1"),
                      std::string::npos);
            EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
            EXPECT_FALSE(Readable(*service, "retry"));
        } else {
            EXPECT_EQ(log.find("offload_retry_exhausted_drops="),
                      std::string::npos);
            // Non-forced mode does not cap retries, so transient SSD faults
            // still recover on a later sweep.
            auto tasks = service->OffloadObjectHeartbeat(ctx_.client_id, true);
            ASSERT_TRUE(tasks);
            ASSERT_EQ(tasks->size(), 1u);
            StorageObjectMetadata ack{
                1, 0, 0, static_cast<int64_t>(kObjectSize), "disk"};
            ASSERT_TRUE(
                service->NotifyOffloadSuccess(ctx_.client_id, *tasks, {ack}));
            peer.RunBatchEvictForTesting(1.0, 1.0);
            EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
            auto admin = service->GetReplicaListForAdmin("retry", tenant);
            ASSERT_TRUE(admin);
            ASSERT_EQ(admin->replicas.size(), 1u);
            EXPECT_TRUE(admin->replicas[0].is_local_disk_replica());
        }
        service->RemoveAll();
    }
}

TEST_F(EvictDiskFollowUpTest, RetryLimitBoundsExpiredTasksAndRespectsLease) {
    auto service = MakeService(true, false, true, /*lease_ms=*/0);
    const auto& tenant = TenantId::Default();
    MasterServiceTestPeer peer(*service);
    PutObject(*service, ctx_.client_id, "expired", kObjectSize);
    FinishOffloads(*service, false);
    for (int i = 1; i <= 3; ++i) {
        peer.RunBatchEvictForTesting(1.0, 1.0);
        ASSERT_EQ(DrainOffloadQueue(*service, ctx_.client_id).size(), 1u);
        peer.DiscardExpiredProcessingReplicas(
            tenant, std::chrono::system_clock::now() + std::chrono::hours(1));
        auto held = peer.ReadObject(*service, {tenant, "expired"});
        ASSERT_TRUE(held);
        EXPECT_FALSE(held->state().offloading_task);
        EXPECT_EQ(held->state().eviction_offloads, i);
    }
    {
        auto held = peer.ReadObject(*service, {tenant, "expired"});
        ASSERT_TRUE(held);
        held->metadata().GrantReadLease(std::chrono::seconds(30));
    }
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(service->GetReplicaListForAdmin("expired", tenant));
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());

    // Once the lease expires, the already-exhausted object is evicted without
    // queuing a fourth offload.
    {
        auto held = peer.WriteObject(*service, {tenant, "expired"});
        ASSERT_TRUE(held);
        SpinLocker locker(&held->metadata().lock);
        held->metadata().lease_->SetDeadline(std::chrono::system_clock::now() -
                                             std::chrono::seconds(1));
    }
    ::testing::internal::CaptureStderr();
    peer.RunBatchEvictForTesting(1.0, 1.0);
    const auto log = ::testing::internal::GetCapturedStderr();
    EXPECT_NE(log.find("offload_retry_exhausted_drops=1"), std::string::npos);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
    EXPECT_FALSE(Readable(*service, "expired"));
    service->RemoveAll();
}

TEST_F(EvictDiskFollowUpTest,
       RetryLimitResetsOnPrimaryRegistrationAndInPlaceUpsert) {
    auto service = MakeService(true, false, true, /*lease_ms=*/0);
    const auto& tenant = TenantId::Default();
    MasterServiceTestPeer peer(*service);
    PutObject(*service, ctx_.client_id, "k", kObjectSize);
    FinishOffloads(*service, false);

    // Cycle 0: primary ACK hits NotifyOffloadSuccess's active-task path.
    // Cycle 1: task expires first, so late ACK lands via
    // AddReplicaForRetainedClient.
    // Cycle 2: three NACKs exhaust the budget before an in-place Upsert.
    for (int cycle = 0; cycle < 3; ++cycle) {
        for (int i = 1; i <= 3; ++i) {
            peer.RunBatchEvictForTesting(1.0, 1.0);
            auto held = peer.ReadObject(*service, {tenant, "k"});
            ASSERT_TRUE(held);
            ASSERT_TRUE(held->state().offloading_task);
            EXPECT_EQ(held->state().eviction_offloads, i);
            held.reset();
            if (cycle == 1 && i == 3) {
                auto tasks =
                    service->OffloadObjectHeartbeat(ctx_.client_id, true);
                ASSERT_TRUE(tasks);
                ASSERT_EQ(tasks->size(), 1u);
                peer.DiscardExpiredProcessingReplicas(
                    tenant,
                    std::chrono::system_clock::now() + std::chrono::hours(1));
                StorageObjectMetadata ack{
                    1, 0, 0, static_cast<int64_t>(kObjectSize), "disk"};
                ASSERT_TRUE(service->NotifyOffloadSuccess(ctx_.client_id,
                                                          *tasks, {ack}));
            } else {
                FinishOffloads(*service, /*ack=*/cycle == 0 && i == 3);
            }
        }
        if (cycle < 2) {
            {
                auto held = peer.ReadObject(*service, {tenant, "k"});
                ASSERT_TRUE(held);
                EXPECT_EQ(held->state().eviction_offloads, 0);
            }
            ASSERT_TRUE(service->EvictDiskReplica(ctx_.client_id, "k", tenant,
                                                  ReplicaType::LOCAL_DISK));
        }
    }

    auto before = peer.ReadObject(*service, {tenant, "k"});
    ASSERT_TRUE(before);
    const auto generation = before->generation();
    EXPECT_EQ(before->state().eviction_offloads, 3);
    before.reset();

    ASSERT_TRUE(service->UpsertStart(ctx_.client_id, "k", tenant, kObjectSize,
                                     ReplicateConfig{}));
    ASSERT_TRUE(
        service->UpsertEnd(ctx_.client_id, "k", tenant, ReplicaType::MEMORY));
    {
        auto after = peer.ReadObject(*service, {tenant, "k"});
        ASSERT_TRUE(after);
        EXPECT_EQ(after->generation(), generation);
        EXPECT_EQ(after->state().eviction_offloads, 0);
    }
    FinishOffloads(*service, false);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(DrainOffloadQueue(*service, ctx_.client_id).size(), 1u);
    service->RemoveAll();
}

TEST_F(EvictDiskFollowUpTest,
       RetryLimitDoesNotTreatBackupAsPrimaryAndDemotesDram) {
    auto service = MakeService(true, false, true, /*lease_ms=*/0);
    const auto& tenant = TenantId::Default();
    MasterServiceTestPeer peer(*service);
    PutObject(*service, ctx_.client_id, "backed_up", kObjectSize);
    FinishOffloads(*service, false);

    for (int i = 1; i <= 3; ++i) {
        peer.RunBatchEvictForTesting(1.0, 1.0);
        FinishOffloads(*service, false);
        if (i == 1) {
            // Adding an SSD backup via AddReplica must neither reset the
            // counter nor satisfy the primary local-disk check.
            Replica backup(ctx_.client_id, kObjectSize, "",
                           ReplicaStatus::COMPLETE);
            backup.set_local_disk_backup(true);
            ASSERT_TRUE(
                service->AddReplica(ctx_.client_id, "backed_up", tenant, backup)
                    .has_value());
        }
        auto held = peer.ReadObject(*service, {tenant, "backed_up"});
        ASSERT_TRUE(held);
        EXPECT_EQ(held->state().eviction_offloads, i);
    }

    ::testing::internal::CaptureStderr();
    peer.RunBatchEvictForTesting(1.0, 1.0);
    const auto log = ::testing::internal::GetCapturedStderr();
    EXPECT_NE(log.find("offload_retry_exhausted_drops=1"), std::string::npos);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());

    auto held = peer.ReadObject(*service, {tenant, "backed_up"});
    ASSERT_TRUE(held);
    EXPECT_FALSE(held->metadata().HasReplica(&Replica::fn_is_memory_replica));
    EXPECT_TRUE(
        held->metadata().HasReplica(&Replica::fn_is_local_disk_backup_replica));
    held.reset();

    // A non-COMPLETE primary local-disk replica added via AddReplica must not
    // reset eviction_offloads either.
    PutObject(*service, ctx_.client_id, "processing_disk", kObjectSize);
    FinishOffloads(*service, false);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    FinishOffloads(*service, false);
    Replica processing(ctx_.client_id, kObjectSize, "disk",
                       ReplicaStatus::PROCESSING);
    ASSERT_TRUE(
        service
            ->AddReplica(ctx_.client_id, "processing_disk", tenant, processing)
            .has_value());
    auto proc_held = peer.ReadObject(*service, {tenant, "processing_disk"});
    ASSERT_TRUE(proc_held);
    EXPECT_EQ(proc_held->state().eviction_offloads, 1);
    proc_held.reset();
    service->RemoveAll();
}

TEST_F(EvictDiskFollowUpTest, RetryLimitAppliesToOffloadOnEvictMode) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.offload_force_evict = true;
    config.default_kv_lease_ttl = 0;
    auto service = std::make_unique<MasterService>(config);
    ctx_ =
        PrepareSegment(*service, "seg", kDefaultSegmentBase, 16 * kObjectSize);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx_.client_id, true));

    const auto& tenant = TenantId::Default();
    MasterServiceTestPeer peer(*service);
    PutObject(*service, ctx_.client_id, "evict_only", kObjectSize);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());

    for (int i = 1; i <= 3; ++i) {
        peer.RunBatchEvictForTesting(1.0, 1.0);
        FinishOffloads(*service, false);
        auto held = peer.ReadObject(*service, {tenant, "evict_only"});
        ASSERT_TRUE(held);
        EXPECT_EQ(held->state().eviction_offloads, i);
    }

    ::testing::internal::CaptureStderr();
    peer.RunBatchEvictForTesting(1.0, 1.0);
    const auto log = ::testing::internal::GetCapturedStderr();
    EXPECT_NE(log.find("offload_retry_exhausted_drops=1"), std::string::npos);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
    EXPECT_FALSE(Readable(*service, "evict_only"));
    service->RemoveAll();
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

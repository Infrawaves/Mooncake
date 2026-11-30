#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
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

    // Acts as if the eviction's read gap (lease TTL + 11 min) had passed
    // since the puts of `keys`.
    void AgePuts(MasterService& service, std::vector<std::string> keys) {
        for (const auto& key : keys) {
            ASSERT_TRUE(
                MasterServiceTestPeer(service).BackdatePutStartForTesting(
                    key, std::chrono::milliseconds(kLeaseTtlMs) +
                             std::chrono::minutes(12)));
        }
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
        // Only "read" is read, as if past the gap; "cold" keeps the lease
        // its put left (backdating it would make that lease look late too).
        AgePuts(*service, {"read"});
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

// A read soon after the put, as the primary offload's and the SSD backup's
// source queries are, does not count as a read since the put.
TEST_F(EvictDiskFollowUpTest, ReadWithinGapAfterPutQueuesNoRefresh) {
    auto service = MakeService(/*if_missing=*/false, /*refresh=*/true);
    PutObject(*service, ctx_.client_id, "k", kObjectSize);
    FinishOffloads(*service, /*ack=*/true);
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseTtlMs));
    ASSERT_TRUE(Readable(*service, "k"));  // leases it, within the gap
    EvictAll(*service);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx_.client_id).empty());
    EXPECT_TRUE(Readable(*service, "k")) << "still on disk";
    service->RemoveAll();
}

TEST_F(EvictDiskFollowUpTest, DisabledOffloadingIgnoresQueuedRefresh) {
    auto service = MakeService(/*if_missing=*/false, /*refresh=*/true);
    PutObject(*service, ctx_.client_id, "k", kObjectSize);
    FinishOffloads(*service, /*ack=*/true);
    AgePuts(*service, {"k"});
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

#include "master_service_test_fixture.h"
#include "rpc_service.h"

#include <algorithm>
#include <barrier>
#include <cstdlib>
#include <future>
#include <limits>
#include <set>
#include <stdexcept>
#include <thread>

namespace mooncake::test {

class BatchProbePolicyTest : public MasterServiceTest {
   protected:
    static constexpr GrantLeasePolicy kLastPair{ProbeLeaseMode::LastHitOnly, 2};

    static std::string PackedKey(std::string_view pages, char layout = 'a',
                                 const std::string& width = "4") {
        std::string key = "sglp" + width + "v1:" + std::string(64, layout);
        for (char page : pages) key += ":" + std::string(64, page);
        return key;
    }

    MasterServiceConfig RefreshConfig(size_t queue_limit = 50000) {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.offload_on_evict = true;  // PutEnd does not fill the mailbox.
        config.default_kv_lease_ttl = 60000;
        config.offloading_queue_limit = queue_limit;
        return config;
    }

    void AddDisk(MasterService& service, const UUID& owner,
                 const std::string& key, bool backup = false,
                 const TenantId& tenant = TenantId::Default()) {
        Replica replica(owner, 1024, "disk-endpoint", ReplicaStatus::COMPLETE);
        replica.set_local_disk_backup(backup);
        ASSERT_TRUE(
            service.AddReplica(owner, key, tenant, replica).has_value());
    }

    std::set<std::string> TakeRefreshes(MasterService& service,
                                        const UUID& owner) {
        auto tasks = service.OffloadObjectHeartbeat(owner, true);
        EXPECT_TRUE(tasks.has_value());
        std::set<std::string> keys;
        if (tasks) {
            for (const auto& task : *tasks) {
                EXPECT_EQ(task.size, kLocalDiskRefreshTaskSize);
                EXPECT_TRUE(
                    keys.insert(
                            TenantId(task.tenant_id).MakeScopedKey(task.key))
                        .second);
            }
        }
        return keys;
    }

    std::chrono::system_clock::time_point Deadline(MasterService& service,
                                                   const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer(service).MakeObjectIdentityForRequest(
                key, TenantId::Default()));
        EXPECT_TRUE(accessor.Exists());
        return accessor.Exists() ? accessor.Get().EvictionDeadline()
                                 : std::chrono::system_clock::time_point{};
    }

    void ExpectResults(const std::vector<tl::expected<bool, ErrorCode>>& result,
                       const std::vector<bool>& expected) {
        ASSERT_EQ(result.size(), expected.size());
        for (size_t i = 0; i < result.size(); ++i) {
            ASSERT_TRUE(result[i].has_value()) << i;
            EXPECT_EQ(result[i].value(), expected[i]) << i;
        }
    }
};

TEST_F(BatchProbePolicyTest, PackedPagesModeRejectsIncompatibleKeys) {
    const auto& tenant = TenantId::Default();
    const auto packed = PackedKey("12", 'a', "2");
    const std::string plain = "regular_key";
    const auto expect_invalid = [](const auto& result) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    };
    for (bool enabled : {false, true}) {
        SCOPED_TRACE(enabled);
        ScopedPackedPagesMode mode(enabled);
        MasterService service(RefreshConfig());
        const auto ctx = PrepareSimpleSegment(service);
        ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
        const auto& allowed = enabled ? packed : plain;
        ExpectResults(service.BatchExistKey({allowed}, tenant), {false});
        if (!enabled) {
            EXPECT_TRUE(
                service.BatchProbePackedPages({packed}, tenant).empty());
        }
        for (const auto& key :
             {enabled ? plain : packed, PackedKey("123", 'a', "2"),
              PackedKey("0", 'A', "2"), PackedKey("1", 'a', "3"),
              PackedKey("1")}) {
            SCOPED_TRACE(key);
            expect_invalid(service.PutStart(ctx.client_id, key, tenant, 1024,
                                            {.replica_num = 1}));
            expect_invalid(service.UpsertStart(ctx.client_id, key, tenant, 1024,
                                               {.replica_num = 1}));
            Replica replica(ctx.client_id, 1024, "disk-endpoint",
                            ReplicaStatus::COMPLETE);
            expect_invalid(
                service.AddReplica(ctx.client_id, key, tenant, replica));
            expect_invalid(service.ExistKey(key, tenant));
            expect_invalid(service.ProbeKey(key, tenant));
            expect_invalid(service.GetReplicaList(key, tenant));
            const auto get = service.BatchGetReplicaList({key}, tenant);
            ASSERT_EQ(get.size(), 1u);
            expect_invalid(get.front());
            const auto batch = service.BatchExistKey({key}, tenant);
            ASSERT_EQ(batch.size(), 1u);
            expect_invalid(batch.front());
        }
    }
}

TEST_F(BatchProbePolicyTest, PackedPageWidthBindsFullObjectsAndShortTails) {
    const auto& tenant = TenantId::Default();
    for (const char* width : {"2", "3", "5", "8", "32"}) {
        SCOPED_TRACE(width);
        ScopedPackedPagesMode mode(true, width);
        MasterService service(RefreshConfig());
        const auto ctx = PrepareSimpleSegment(service);
        const auto full =
            PackedKey(std::string(std::stoul(width), '1'), 'b', width);
        const auto tail = PackedKey("1", 'b', width);
        const auto extra = full + ":" + std::string(64, '2');
        const auto other = PackedKey("1", 'b');
        EXPECT_EQ(route::PackedPageHead(full), tail);
        EXPECT_TRUE(route::PackedPageHead(extra).empty());
        EXPECT_TRUE(
            service.BatchProbePackedPages({tail, other}, tenant).empty());
        EXPECT_TRUE(service.BatchProbePackedPages({extra}, tenant).empty());
        PutCompletedObject(service, ctx.client_id, full, {.replica_num = 1});
        EXPECT_EQ(service.BatchProbePackedPages({tail}, tenant),
                  (std::vector<std::string>{"0", full}));
        ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
        AddDisk(service, ctx.client_id, tail);
        EXPECT_EQ(service.BatchProbePackedPages({full, tail}, tenant),
                  (std::vector<std::string>{"2"}));
        EXPECT_TRUE(service.GetReplicaList(tail, tenant));
    }
}

TEST_F(BatchProbePolicyTest,
       PackedPageWidthRejectsInvalidValuesOnlyWhenEnabled) {
    for (const char* bad : {"", "0", "1", "04", "+4", "-4", " 4", "4 ", "4x",
                            "33", "128", "18446744073709551616"}) {
        SCOPED_TRACE(bad);
        ScopedPackedPagesMode mode(true, bad);
        EXPECT_THROW({ MasterService service; }, std::invalid_argument);
        EXPECT_TRUE(route::PackedPageHead(PackedKey("1", 'a', bad)).empty());
    }
    ScopedPackedPagesMode mode(false, "invalid");
    MasterService service;
    const auto& tenant = TenantId::Default();
    ExpectResults(
        service.BatchExistKey(
            {"sglp", "sglp-client", "sglp8v2:", "sglp3v1", "sglpv1:"}, tenant),
        {false, false, false, false, false});
    for (const char* key :
         {"sglp2v1:", "sglp04v1:x", "sglp32v1:", "sglp128v1:"}) {
        auto result = service.ProbeKey(key, tenant);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(BatchProbePolicyTest, PackedPagesLeaseOnlyExactPrefixAndChosenBranch) {
    ScopedPackedPagesMode mode(true, "4");
    MasterService service(RefreshConfig());
    const auto ctx = PrepareSimpleSegment(service);
    const auto& tenant = TenantId::Default();
    const auto first = PackedKey("0123");
    const auto tail = PackedKey("4");
    const auto branch = PackedKey("4567");
    const auto other = PackedKey("48");
    const auto miss = PackedKey("4569");
    const auto later = PackedKey("89ab");
    const auto writing = PackedKey("456");
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    for (const auto& key : {first, tail, later, PackedKey("4", 'b')}) {
        PutCompletedObject(service, ctx.client_id, key, {.replica_num = 1});
    }
    AddDisk(service, ctx.client_id, first);
    AddDisk(service, ctx.client_id, branch);
    AddDisk(service, ctx.client_id, other);
    ASSERT_TRUE(service.PutStart(ctx.client_id, writing, tenant, 1024,
                                 {.replica_num = 1}));
    const auto first_deadline = Deadline(service, first);
    const auto tail_deadline = Deadline(service, tail);
    const auto branch_deadline = Deadline(service, branch);
    const auto disk_deadline = Deadline(service, other);
    const auto later_deadline = Deadline(service, later);
    const auto writing_deadline = Deadline(service, writing);
    MasterServiceTestPeer peer(service);
    EXPECT_EQ(service.BatchProbePackedPages({first, miss, later}, tenant),
              (std::vector<std::string>{"1", branch}));
    const auto leased_branch = Deadline(service, branch);
    EXPECT_GT(Deadline(service, first), first_deadline);
    EXPECT_GT(leased_branch, branch_deadline);
    for (const auto& key : {first, branch}) {
        EXPECT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(true));
    }
    // Losing siblings, an in-flight write and an exact key beyond the gap
    // must remain untouched. No SSD refresh is queued by either read.
    EXPECT_EQ(service.BatchProbePackedPages({PackedKey("f"), miss}, tenant),
              (std::vector<std::string>{"0"}));
    EXPECT_EQ(Deadline(service, tail), tail_deadline);
    EXPECT_EQ(Deadline(service, writing), writing_deadline);
    EXPECT_EQ(Deadline(service, other), disk_deadline);
    EXPECT_EQ(Deadline(service, later), later_deadline);
    EXPECT_TRUE(TakeRefreshes(service, ctx.client_id).empty());
    for (const auto& key : {tail, writing, other, later}) {
        EXPECT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(false));
    }
    // The same short tail now matches exactly, alongside both full groups.
    EXPECT_EQ(service.BatchProbePackedPages({first, later, tail}, tenant),
              (std::vector<std::string>{"3"}));
    EXPECT_GT(Deadline(service, later), later_deadline);
    EXPECT_GT(Deadline(service, tail), tail_deadline);
    for (const auto& key : {first, later, tail}) {
        EXPECT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(true));
    }
    ASSERT_TRUE(
        service.PutEnd(ctx.client_id, writing, tenant, ReplicaType::MEMORY));
    EXPECT_EQ(service.BatchProbePackedPages({writing}, tenant),
              (std::vector<std::string>{"1"}));

    // Plain write dedup remains lease-free. Only RefreshDisk queues a refresh.
    ExpectResults(service.BatchProbeKey({}, {other, miss}, tenant),
                  {true, false});
    EXPECT_EQ(Deadline(service, other), disk_deadline);
    EXPECT_EQ(peer.UserReadSincePutForTesting(other),
              std::optional<bool>(false));
    EXPECT_TRUE(TakeRefreshes(service, ctx.client_id).empty());
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1},
                                        {other, miss}, tenant),
                  {true, false});
    EXPECT_GT(Deadline(service, other), disk_deadline);
    EXPECT_EQ(peer.UserReadSincePutForTesting(other),
              std::optional<bool>(true));
    EXPECT_EQ(Deadline(service, branch), leased_branch);
    EXPECT_EQ(peer.UserReadSincePutForTesting(branch),
              std::optional<bool>(true));
    EXPECT_EQ(TakeRefreshes(service, ctx.client_id),
              (std::set<std::string>{tenant.MakeScopedKey(other)}));
}

TEST_F(BatchProbePolicyTest,
       PackedPagesFindLongestReadableBranchBeyondNeighbors) {
    ScopedPackedPagesMode mode(true, "4");
    MasterService service(RefreshConfig());
    const auto ctx = PrepareSimpleSegment(service);
    const auto& tenant = TenantId::Default();
    const auto left = PackedKey("abbf"), right = PackedKey("abd0");
    const auto full = PackedKey("abcf"), tail = PackedKey("abc");
    for (const auto& key : {left, full, right}) {
        PutCompletedObject(service, ctx.client_id, key, {.replica_num = 1});
    }
    // Leave abc0..abce published but unreadable throughout the search.
    for (char c : std::string_view("0123456789abcde")) {
        ASSERT_TRUE(service.PutStart(ctx.client_id,
                                     PackedKey(std::string("abc") + c), tenant,
                                     1024, {.replica_num = 1}));
    }
    const auto probe = [&](const std::string& key) {
        return service.BatchProbePackedPages({key}, tenant);
    };
    MasterServiceTestPeer peer(service);
    const auto remove_leased = [&](const std::string& key) {
        EXPECT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(true));
        const auto result = service.Remove(key, tenant);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_HAS_LEASE);
        ASSERT_TRUE(service.Remove(key, tenant, /*force=*/true));
    };
    // The readable predecessor shares only two pages. Search farther right.
    const auto writing = PackedKey("abc0");
    EXPECT_EQ(probe(writing), (std::vector<std::string>{"0", full}));
    EXPECT_EQ(probe(tail), (std::vector<std::string>{"0", full}));
    remove_leased(full);

    // Mirror the search: skip busy predecessors to reach the short tail.
    PutCompletedObject(service, ctx.client_id, tail, {.replica_num = 1});
    EXPECT_EQ(probe(full), (std::vector<std::string>{"0", tail}));
    remove_leased(tail);

    // Both remaining branches match two pages. Only the winner is leased.
    const auto tie = probe(writing);
    ASSERT_EQ(tie.size(), 2u);
    EXPECT_EQ(tie[0], "0");
    ASSERT_TRUE(tie[1] == left || tie[1] == right);
    const auto& loser = tie[1] == left ? right : left;
    EXPECT_EQ(peer.UserReadSincePutForTesting(loser),
              std::optional<bool>(false));
    ASSERT_TRUE(service.Remove(loser, tenant));
    remove_leased(tie[1]);
    EXPECT_EQ(probe(writing), (std::vector<std::string>{"0"}));
    EXPECT_EQ(peer.UserReadSincePutForTesting(writing),
              std::optional<bool>(false));
}

TEST_F(BatchProbePolicyTest, PackedPagesRejectMalformedSuffixesAndEmptyInput) {
    ScopedPackedPagesMode mode(true, "4");
    MasterService service;
    const auto& tenant = TenantId::Default();
    const auto valid = PackedKey("abcd");
    const auto ctx = PrepareSimpleSegment(service);
    PutCompletedObject(service, ctx.client_id, valid, {.replica_num = 1});
    const auto deadline = Deadline(service, valid);
    EXPECT_TRUE(service.BatchProbePackedPages({}, tenant).empty());
    EXPECT_TRUE(
        service.BatchProbePackedPages({valid}, TenantId("_bad")).empty());
    for (const auto& bad : {PackedKey(""), PackedKey("12345"), PackedKey("z"),
                            PackedKey("0", 'A'), valid + ":",
                            valid.substr(0, valid.size() - 1)}) {
        // Validate the whole batch before granting any read leases.
        EXPECT_TRUE(
            service.BatchProbePackedPages({valid, bad}, tenant).empty());
        EXPECT_TRUE(service.BatchProbePackedPages({PackedKey("f"), bad}, tenant)
                        .empty());
    }
    EXPECT_EQ(Deadline(service, valid), deadline);
    EXPECT_EQ(MasterServiceTestPeer(service).UserReadSincePutForTesting(valid),
              std::optional<bool>(false));
}

TEST_F(BatchProbePolicyTest, PackedPageHeadsAreTenantScopedAndEvictable) {
    ScopedPackedPagesMode mode(true, "4");
    auto config = MakeStrictTenantConfig({"left", "right"});
    config.default_kv_lease_ttl = 60000;
    MasterService service(config);
    const auto ctx = PrepareSimpleSegment(service);
    const TenantId left("left"), right("right");
    const auto a = PackedKey("1234"), b = PackedKey("1235");
    PutCompletedObject(service, ctx.client_id, a, left, {.replica_num = 1});
    PutCompletedObject(service, ctx.client_id, b, right, {.replica_num = 1});
    EXPECT_EQ(service.BatchProbePackedPages({b}, left),
              (std::vector<std::string>{"0", a}));
    EXPECT_EQ(service.BatchProbePackedPages({a}, right),
              (std::vector<std::string>{"0", b}));
    const auto removal = service.Remove(a, left);
    ASSERT_FALSE(removal.has_value());
    EXPECT_EQ(removal.error(), ErrorCode::OBJECT_HAS_LEASE);
    ASSERT_TRUE(service.Remove(a, left, /*force=*/true));
    EXPECT_EQ(service.BatchProbePackedPages({b}, left),
              (std::vector<std::string>{"0"}));
    PutCompletedObject(service, ctx.client_id, a, left, {.replica_num = 1});
    EXPECT_EQ(service.BatchProbePackedPages({b}, left),
              (std::vector<std::string>{"0", a}));
    // Both branches survive eviction until their read leases expire.
    MasterServiceTestPeer peer(service);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    for (const auto& tenant : {left, right}) {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service, {tenant, tenant == left ? a : b});
        ASSERT_TRUE(accessor.Exists());
        ASSERT_FALSE(accessor.Get().IsLeaseExpired());
        SpinLocker locker(&accessor.Get().lock);
        accessor.Get().lease_->SetDeadline({});
    }
    peer.RunBatchEvictForTesting(1.0, 1.0);
    for (const auto& tenant : {left, right}) {
        EXPECT_EQ(service.BatchProbePackedPages({a}, tenant),
                  (std::vector<std::string>{"0"}));
    }
}

TEST_F(BatchProbePolicyTest,
       RefreshDiskLeasesAllHitsAndOnlyRefreshesPrimaries) {
    MasterService service(RefreshConfig());
    const auto ctx = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    PutCompletedObject(service, ctx.client_id, "memory", {.replica_num = 1});
    PutCompletedObject(service, ctx.client_id, "both", {.replica_num = 1});
    AddDisk(service, ctx.client_id, "disk");
    AddDisk(service, ctx.client_id, "both");
    AddDisk(service, ctx.client_id, "backup", true);
    ASSERT_TRUE(service.PutStart(ctx.client_id, "writing", TenantId::Default(),
                                 1024, {.replica_num = 1}));
    const auto writing_deadline = Deadline(service, "writing");
    const auto disk_deadline = Deadline(service, "disk");
    const auto memory_deadline = Deadline(service, "memory");
    const auto soft_pin = GetSoftPinDeadline(service, "memory");
    const std::vector<std::string> keys = {
        "disk", "memory", "both", "backup", "writing", "missing", "disk"};

    // The invalid grouping size is ignored, and duplicate keys are deduped.
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 0}, keys,
                                        TenantId::Default()),
                  {true, true, true, true, false, false, true});
    EXPECT_GT(Deadline(service, "disk"), disk_deadline);
    EXPECT_GT(Deadline(service, "memory"), memory_deadline);
    EXPECT_EQ(Deadline(service, "writing"), writing_deadline);
    EXPECT_EQ(GetSoftPinDeadline(service, "memory"), soft_pin);
    EXPECT_EQ(
        TakeRefreshes(service, ctx.client_id),
        (std::set<std::string>{TenantId::Default().MakeScopedKey("disk"),
                               TenantId::Default().MakeScopedKey("both")}));
    ExpectResults(service.BatchExistKey(keys, TenantId::Default()),
                  {true, true, true, true, false, false, true});
    ExpectResults(service.BatchProbeKey({}, {"disk"}, TenantId::Default()),
                  {true});
    ExpectResults(
        service.BatchProbeKey(kLastPair, {"disk", "both"}, TenantId::Default()),
        {true, true});
    EXPECT_TRUE(TakeRefreshes(service, ctx.client_id).empty());
    EXPECT_TRUE(service
                    .BatchProbeKey({ProbeLeaseMode::RefreshDisk, 0}, {},
                                   TenantId::Default())
                    .empty());
}

TEST_F(BatchProbePolicyTest, RefreshDiskRejectsUnreadableAndIncompleteCopies) {
    MasterService service(RefreshConfig());
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true));
    AddDisk(service, owner, "disk");
    const auto deadline = Deadline(service, "disk");
    const auto liveness = FindClientLivenessForTest(service, owner);
    ASSERT_TRUE(liveness);
    ASSERT_EQ(
        liveness->Evaluate(ClientLivenessRecord::Clock::now(),
                           std::chrono::seconds::zero(), std::chrono::hours(1)),
        ClientLivenessTransition::BECAME_SUSPECTED);
    MasterMetricManager::instance().client_liveness_became_suspected();
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 3},
                                        {"disk"}, TenantId::Default()),
                  {false});
    EXPECT_EQ(Deadline(service, "disk"), deadline);
    ASSERT_TRUE(service.Ping(owner));  // Restore ACTIVE before draining.
    EXPECT_TRUE(TakeRefreshes(service, owner).empty());
    {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service, {TenantId::Default(), "disk"});
        ASSERT_TRUE(accessor.Exists());
        accessor.Get().VisitReplicas(&Replica::fn_is_local_disk_replica,
                                     [](Replica& r) { r.mark_processing(); });
    }
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1},
                                        {"disk"}, TenantId::Default()),
                  {false});
    EXPECT_EQ(Deadline(service, "disk"), deadline);
    EXPECT_TRUE(TakeRefreshes(service, owner).empty());
}

TEST_F(BatchProbePolicyTest, RefreshDiskQueueRejectionDoesNotChangeHits) {
    MasterService service(
        RefreshConfig(2));  // Refresh limit is half: one slot.
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true));
    for (const auto& key : {"first", "second"}) AddDisk(service, owner, key);
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1},
                                        {"first", "first", "second"},
                                        TenantId::Default()),
                  {true, true, true});
    EXPECT_EQ(
        TakeRefreshes(service, owner),
        (std::set<std::string>{TenantId::Default().MakeScopedKey("first")}));
    // Isolate the missing-mailbox case without sweeping the live disk record.
    ASSERT_TRUE(MasterServiceTestPeer::LocalSsdManager(service)
                    .UnregisterClient(owner)
                    .has_value());
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1},
                                        {"second"}, TenantId::Default()),
                  {true});
}

TEST_F(BatchProbePolicyTest,
       RefreshDiskPreservesTenantAndSharedLeaseSemantics) {
    auto config = MakeStrictWrappedConfig({"left", "right"});
    config.enable_offload = true;
    config.offload_on_evict = true;
    WrappedMasterService wrapped(config);
    auto& service = wrapped.GetMasterServiceForTest();
    const auto ctx = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    for (const auto& tenant : {TenantId("left"), TenantId("right")}) {
        AddDisk(service, ctx.client_id, "same", false, tenant);
    }
    ExpectResults(wrapped.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 0},
                                        {"same"}, "left"),
                  {true});
    EXPECT_EQ(TakeRefreshes(service, ctx.client_id),
              (std::set<std::string>{TenantId("left").MakeScopedKey("same")}));
    ExpectResults(wrapped.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1},
                                        {"same"}, "unregistered"),
                  {false});
    auto invalid = wrapped.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1},
                                         {"same"}, "_invalid-tenant");
    ASSERT_EQ(invalid.size(), 1u);
    ASSERT_FALSE(invalid[0]);
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(TakeRefreshes(service, ctx.client_id).empty());

    MasterService grouped(RefreshConfig());
    const auto mem = PrepareSimpleSegment(grouped);
    ReplicateConfig rc;
    rc.replica_num = 1;
    rc.group_ids = std::vector<std::string>{"group"};
    rc.soft_pin_action = SoftPinAction::ENABLE;
    for (const auto& key : {"selected", "sibling"}) {
        PutCompletedObject(grouped, mem.client_id, key, rc);
    }
    const auto before = Deadline(grouped, "sibling");
    const auto soft_pin = GetSoftPinDeadline(grouped, "selected");
    ExpectResults(grouped.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 0},
                                        {"selected"}, TenantId::Default()),
                  {true});
    EXPECT_GT(Deadline(grouped, "sibling"), before);
    EXPECT_EQ(Deadline(grouped, "sibling"), Deadline(grouped, "selected"));
    EXPECT_EQ(GetSoftPinDeadline(grouped, "selected"), soft_pin);
}

TEST_F(BatchProbePolicyTest, RefreshDiskOrdersBeforeConcurrentDiskUnmount) {
    using namespace std::chrono_literals;
    MasterService service(RefreshConfig());
    const auto ctx = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    PutCompletedObject(service, ctx.client_id, "both", {.replica_num = 1});
    AddDisk(service, ctx.client_id, "both");
    std::promise<void> key_locked, release, contender_started;
    auto locked = key_locked.get_future();
    auto go = release.get_future();
    auto started = contender_started.get_future();
    const auto bounded_wait = [](auto& future) {
        if (future.wait_for(10s) != std::future_status::ready) {
            ADD_FAILURE() << "RefreshDisk / unmount lock test timed out";
            std::_Exit(1);  // Do not hang CTest while destroying async futures.
        }
    };
    service.SetLockOrderHookForTest([&](const char* stage) {
        if (std::string_view(stage) != "probe_refresh_key_locked") return;
        key_locked.set_value();
        bounded_wait(go);
    });
    auto probe = std::async(std::launch::async, [&] {
        return service.BatchProbeKey({ProbeLeaseMode::RefreshDisk, 1}, {"both"},
                                     TenantId::Default());
    });
    bounded_wait(locked);
    auto unmount = std::async(std::launch::async, [&] {
        // Prove the probe holds the state lock before racing deregistration.
        std::unique_lock state(MasterServiceTestPeer::MasterStateMutex(service),
                               std::try_to_lock);
        EXPECT_FALSE(state.owns_lock());
        if (state.owns_lock()) state.unlock();
        contender_started.set_value();
        return service.UnmountLocalDiskSegment(ctx.client_id);
    });
    bounded_wait(started);
    release.set_value();
    bounded_wait(probe);
    bounded_wait(unmount);
    ExpectResults(probe.get(), {true});
    EXPECT_TRUE(unmount.get());
    service.SetLockOrderHookForTest(nullptr);
    // Unmount leaves the leased DRAM copy available to replacement writes.
    // The unmounted mailbox cannot leak a refresh on remount.
    auto upsert = service.UpsertStart(
        ctx.client_id, "both", TenantId::Default(), 1024, {.replica_num = 1});
    ASSERT_TRUE(upsert.has_value());  // Leased memory uses a fresh allocation.
    ASSERT_TRUE(service.UpsertEnd(ctx.client_id, "both", TenantId::Default(),
                                  ReplicaType::MEMORY));
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    ExpectResults(service.BatchExistKey({"both"}, TenantId::Default()), {true});
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    EXPECT_TRUE(TakeRefreshes(service, ctx.client_id).empty());
}

TEST_F(BatchProbePolicyTest, NonePreservesReadAndSoftPinDeadlines) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(service, context.client_id, "key", config);
    const auto before = Deadline(service, "key");
    const auto soft_pin = GetSoftPinDeadline(service, "key");
    ASSERT_TRUE(soft_pin.has_value());

    // candidate_size is deliberately ignored in None mode.
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::None, 0},
                              {"key", "missing", "key"}, TenantId::Default()),
        {true, false, true});
    EXPECT_EQ(Deadline(service, "key"), before);
    EXPECT_EQ(GetSoftPinDeadline(service, "key"), soft_pin);

    ExpectResults(service.BatchExistKey({"key"}, TenantId::Default()), {true});
    EXPECT_GT(Deadline(service, "key"), before);
    const auto leased = Deadline(service, "key");
    ExpectResults(service.BatchProbeKey({}, {"key"}, TenantId::Default()),
                  {true});
    EXPECT_EQ(Deadline(service, "key"), leased);
}

TEST_F(BatchProbePolicyTest, SelectsLastCompleteSparseCandidate) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    const std::vector<std::string> keys = {"p0-state", "p0-conv",  "p1-state",
                                           "p1-conv",  "p2-state", "p2-conv",
                                           "p3-state", "p3-conv"};
    for (size_t i : {0u, 1u, 4u, 5u, 6u}) {
        PutCompletedObject(service, context.client_id, keys[i], config);
    }
    const auto old = Deadline(service, keys[0]);
    const auto partial = Deadline(service, keys[6]);
    const auto chosen = Deadline(service, keys[4]);
    const auto soft_pin = GetSoftPinDeadline(service, keys[4]);
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, true, false, false, true, true, true, false});
    EXPECT_EQ(Deadline(service, keys[0]), old);
    EXPECT_EQ(Deadline(service, keys[6]), partial);
    EXPECT_GT(Deadline(service, keys[4]), chosen);
    EXPECT_EQ(GetSoftPinDeadline(service, keys[4]), soft_pin);
    for (size_t i : {4u, 5u}) {
        auto removed = service.Remove(keys[i], TenantId::Default());
        ASSERT_FALSE(removed.has_value());
        EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
    }
}

TEST_F(BatchProbePolicyTest, OnlySelectedCandidateSurvivesNormalEviction) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    const std::vector<std::string> keys = {"z", "y", "b", "a"};
    for (const auto& key : keys) {
        PutCompletedObject(service, context.client_id, key, config);
    }
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, true, true, true});
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    ExpectResults(service.BatchProbeKey({}, keys, TenantId::Default()),
                  {false, false, true, true});
}

TEST_F(BatchProbePolicyTest, IncompleteAndUnreadableCandidatesAreNotLeased) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    PutCompletedObject(service, context.client_id, "complete", config);
    ASSERT_TRUE(service
                    .PutStart(context.client_id, "writing", TenantId::Default(),
                              1024, config)
                    .has_value());
    const auto before = Deadline(service, "complete");
    const std::vector<std::string> keys = {"complete", "writing"};
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, false});
    EXPECT_EQ(Deadline(service, "complete"), before);
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, "writing", TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service.UnmountSegment(context.segment_id, context.client_id)
                    .has_value());
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {false, false});
}

TEST_F(BatchProbePolicyTest, ValidationDoesNotLeaseAndEmptyInputIsEmpty) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    PutCompletedObject(service, context.client_id, "key", {.replica_num = 1});
    const auto before = Deadline(service, "key");
    for (const auto& policy :
         std::vector<GrantLeasePolicy>{{ProbeLeaseMode::LastHitOnly, 0},
                                       {ProbeLeaseMode::LastHitOnly, 3},
                                       {ProbeLeaseMode::LastHitOnly,
                                        std::numeric_limits<uint64_t>::max()},
                                       {static_cast<ProbeLeaseMode>(99), 1}}) {
        auto result =
            service.BatchProbeKey(policy, {"key", "key"}, TenantId::Default());
        ASSERT_EQ(result.size(), 2u);
        for (const auto& item : result) {
            ASSERT_FALSE(item.has_value());
            EXPECT_EQ(item.error(), ErrorCode::INVALID_PARAMS);
        }
        EXPECT_EQ(Deadline(service, "key"), before);
    }
    EXPECT_TRUE(
        service.BatchProbeKey(kLastPair, {}, TenantId::Default()).empty());
    EXPECT_TRUE(service.BatchProbeKey({}, {}, TenantId::Default()).empty());
}

TEST_F(BatchProbePolicyTest, DuplicateKeysAndSameStripePreserveExistence) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const std::string first = "same-stripe-first";
    std::string second;
    for (int i = 0; i < 100000; ++i) {
        const std::string candidate = "same-stripe-" + std::to_string(i);
        if (RouteStripeIndex(candidate) == RouteStripeIndex(first)) {
            second = candidate;
            break;
        }
    }
    ASSERT_FALSE(second.empty());
    for (const auto& key : {first, second}) {
        PutCompletedObject(service, context.client_id, key, {.replica_num = 1});
    }
    ExpectResults(
        service.BatchProbeKey(kLastPair, {first, first, first, second},
                              TenantId::Default()),
        {true, true, true, true});
    ExpectResults(
        service.BatchProbeKey(kLastPair, {"missing", first, first, first},
                              TenantId::Default()),
        {false, true, true, true});
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 1},
                              {first, "missing", second}, TenantId::Default()),
        {true, false, true});
}

TEST_F(BatchProbePolicyTest, PreservesExistingSharedGroupLease) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{"shared-group"};
    for (const auto& key : {"old", "selected"}) {
        PutCompletedObject(service, context.client_id, key, config);
    }
    const auto before = Deadline(service, "old");
    ExpectResults(
        service.BatchProbeKey({}, {"old", "selected"}, TenantId::Default()),
        {true, true});
    EXPECT_EQ(Deadline(service, "old"), before);
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 1},
                              {"old", "selected"}, TenantId::Default()),
        {true, true});
    EXPECT_GT(Deadline(service, "old"), before);
    EXPECT_EQ(Deadline(service, "old"), Deadline(service, "selected"));
}

TEST_F(BatchProbePolicyTest, TenantIsolationAndErrorsThroughWrapper) {
    WrappedMasterService service(MakeStrictWrappedConfig({"left", "right"}));
    const auto segment = MakeSegment("tenant-probe-segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    const std::vector<std::string> keys = {"a", "b", "c", "d"};
    for (const auto& tenant : {std::string("left"), std::string("right")}) {
        const size_t offset = tenant == "left" ? 0 : 2;
        const std::vector<std::string> present = {keys[offset],
                                                  keys[offset + 1]};
        auto started = service.BatchPutStart(client_id, present, {1024, 1024},
                                             {.replica_num = 1}, tenant);
        for (const auto& item : started) ASSERT_TRUE(item.has_value());
        auto ended = service.BatchPutEnd(client_id, MakeObjectMetas(present),
                                         ReplicaType::MEMORY, tenant);
        for (const auto& item : ended) ASSERT_TRUE(item.has_value());
    }
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "left"),
                  {true, true, false, false});
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "right"),
                  {false, false, true, true});
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "unregistered"),
                  {false, false, false, false});
    auto invalid = service.BatchProbeKey(kLastPair, keys, "_invalid-tenant");
    ASSERT_EQ(invalid.size(), keys.size());
    for (const auto& item : invalid) {
        ASSERT_FALSE(item.has_value());
        EXPECT_EQ(item.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(BatchProbePolicyTest,
       ConcurrentRemovalPreservesLeasedSelectionOrFallback) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    for (int iteration = 0; iteration < 64; ++iteration) {
        std::vector<std::string> keys;
        for (int part = 0; part < 8; ++part) {
            keys.push_back("race-" + std::to_string(iteration) + "-" +
                           std::to_string(part));
            PutCompletedObject(service, context.client_id, keys.back(),
                               {.replica_num = 1});
        }
        std::barrier start(2);
        std::thread remover([&] {
            start.arrive_and_wait();
            for (size_t i = 4; i < keys.size(); ++i)
                service.Remove(keys[i], TenantId::Default());
        });
        start.arrive_and_wait();
        auto result = service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 4},
                                            keys, TenantId::Default());
        remover.join();
        ASSERT_EQ(result.size(), keys.size());
        for (const auto& item : result) ASSERT_TRUE(item.has_value());
        for (size_t i = 0; i < 4; ++i) EXPECT_TRUE(result[i].value());
        const bool last_complete =
            std::all_of(result.begin() + 4, result.end(),
                        [](const auto& item) { return item.value(); });
        const size_t selected = last_complete ? 4 : 0;
        // Partial results and partial leases on the failed candidate are
        // allowed. The last all-true candidate must nevertheless be protected.
        for (size_t i = selected; i < selected + 4; ++i) {
            auto removed = service.Remove(keys[i], TenantId::Default());
            ASSERT_FALSE(removed.has_value());
            EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
        }
    }
}

}  // namespace mooncake::test

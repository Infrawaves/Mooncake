// Tests for the SSD backup feature (master side): wire compatibility of the
// backup flag, coordinator placement, and the master's backup replica
// lifecycle (register, read fallback, residency, refresh, cleanup).

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <fstream>
#include <malloc.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <future>
#include <memory>
#include <set>
#include <sstream>
#include <map>
#include <thread>
#include <string>
#include <vector>

#include <filesystem>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "placement/placement_constraint.h"
#include "common/network.h"
#include "local_ssd/backup_coordinator.h"
#include "master_client.h"
#include "master_config.h"
#include "master_metric_manager.h"
#include "master_service.h"
#include "rpc_service.h"
#include "tenant/quota_policy_store.h"
#include "master_service/master_service_test_peer.h"
#include "read_fallback_policy.h"
#include "real_client.h"
#include "transfer_task.h"
#include "replica.h"
#include "rpc_types.h"
#include "types.h"

namespace mooncake::test {

// LocalDiskDescriptor as it was before the backup flag.
struct OldLocalDiskDescriptor {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    YLT_REFL(OldLocalDiskDescriptor, client_id, object_size,
             transport_endpoint);
};

TEST(SsdBackupWireTest, TypeCodeUnchanged) {
    EXPECT_EQ(struct_pack::get_type_code<LocalDiskDescriptor>(),
              struct_pack::get_type_code<OldLocalDiskDescriptor>());
}

TEST(SsdBackupWireTest, OldAndNewInterop) {
    const UUID id{7, 9};
    OldLocalDiskDescriptor old_desc{id, 123, "host:1"};
    auto old_bytes = struct_pack::serialize<std::string>(old_desc);
    auto as_new = struct_pack::deserialize<LocalDiskDescriptor>(old_bytes);
    ASSERT_TRUE(as_new.has_value());
    EXPECT_EQ(as_new->client_id, id);
    EXPECT_EQ(as_new->object_size, 123u);
    EXPECT_FALSE(as_new->backup.has_value());

    LocalDiskDescriptor new_desc;
    new_desc.client_id = id;
    new_desc.object_size = 456;
    new_desc.transport_endpoint = "host:2";
    new_desc.backup = true;
    auto new_bytes = struct_pack::serialize<std::string>(new_desc);
    auto as_old = struct_pack::deserialize<OldLocalDiskDescriptor>(new_bytes);
    ASSERT_TRUE(as_old.has_value());
    EXPECT_EQ(as_old->object_size, 456u);
    EXPECT_EQ(as_old->transport_endpoint, "host:2");
    auto round = struct_pack::deserialize<LocalDiskDescriptor>(new_bytes);
    ASSERT_TRUE(round.has_value());
    ASSERT_TRUE(round->backup.has_value());
    EXPECT_TRUE(round->backup.value());
}

// RPC-01: the complete messages as a pre-backup peer defines them: the
// replica descriptor variant with the old LocalDiskDescriptor, and the
// replica-list response that carries a vector of them (b5d79e69 layout).
struct OldDescriptor {
    ReplicaID id{0};
    std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                 OldLocalDiskDescriptor, DistributedFSDescriptor>
        descriptor_variant;
    ReplicaStatus status;
    YLT_REFL(OldDescriptor, id, descriptor_variant, status);
};
struct OldGetReplicaListResponse {
    std::vector<OldDescriptor> replicas;
    uint64_t lease_ttl_ms = 0;
    std::optional<uint64_t> object_checksum;
    struct_pack::compatible<std::string, 1> resolved_tenant_id;
    YLT_REFL(OldGetReplicaListResponse, replicas, lease_ttl_ms, object_checksum,
             resolved_tenant_id);
};

GetReplicaListResponse NewResponseWithBackup() {
    Replica::Descriptor mem;
    mem.id = 11;
    mem.descriptor_variant = MemoryDescriptor{};
    mem.status = ReplicaStatus::COMPLETE;
    LocalDiskDescriptor ld;
    ld.client_id = UUID{3, 4};
    ld.object_size = 4096;
    ld.transport_endpoint = "holder:7";
    ld.backup = true;
    Replica::Descriptor disk;
    disk.id = 12;
    disk.descriptor_variant = ld;
    disk.status = ReplicaStatus::COMPLETE;
    std::vector<Replica::Descriptor> list{mem, disk};
    GetReplicaListResponse r(std::move(list), 5000, uint64_t{77});
    r.resolved_tenant_id = std::string("tenant-a");
    return r;
}

TEST(SsdBackupWireTest, CompleteEnvelopeTypeCodesUnchanged) {
    EXPECT_EQ(struct_pack::get_type_code<Replica::Descriptor>(),
              struct_pack::get_type_code<OldDescriptor>());
    EXPECT_EQ(struct_pack::get_type_code<GetReplicaListResponse>(),
              struct_pack::get_type_code<OldGetReplicaListResponse>());
    EXPECT_EQ(
        struct_pack::get_type_code<std::vector<GetReplicaListResponse>>(),
        struct_pack::get_type_code<std::vector<OldGetReplicaListResponse>>());
}

// New master -> old reader, and old master -> new reader, for the complete
// replica-list response and for a vector of them (batch queries).
TEST(SsdBackupWireTest, CompleteEnvelopeOldAndNewInterop) {
    const auto fresh = NewResponseWithBackup();
    const auto bytes = struct_pack::serialize<std::string>(fresh);
    auto as_old = struct_pack::deserialize<OldGetReplicaListResponse>(bytes);
    ASSERT_TRUE(as_old.has_value());
    ASSERT_EQ(as_old->replicas.size(), 2u);
    EXPECT_EQ(as_old->replicas[0].id, 11u);
    EXPECT_TRUE(std::holds_alternative<MemoryDescriptor>(
        as_old->replicas[0].descriptor_variant));
    ASSERT_TRUE(std::holds_alternative<OldLocalDiskDescriptor>(
        as_old->replicas[1].descriptor_variant));
    const auto& old_ld = std::get<OldLocalDiskDescriptor>(
        as_old->replicas[1].descriptor_variant);
    EXPECT_EQ(old_ld.client_id, (UUID{3, 4}));
    EXPECT_EQ(old_ld.object_size, 4096u);
    EXPECT_EQ(old_ld.transport_endpoint, "holder:7");
    EXPECT_EQ(as_old->replicas[1].status, ReplicaStatus::COMPLETE);
    EXPECT_EQ(as_old->lease_ttl_ms, 5000u);
    ASSERT_TRUE(as_old->object_checksum.has_value());
    EXPECT_EQ(*as_old->object_checksum, 77u);
    ASSERT_TRUE(as_old->resolved_tenant_id.has_value());
    EXPECT_EQ(as_old->resolved_tenant_id.value(), "tenant-a");

    // Old -> new: the backup flag is absent, everything else survives.
    const auto old_bytes = struct_pack::serialize<std::string>(*as_old);
    auto as_new = struct_pack::deserialize<GetReplicaListResponse>(old_bytes);
    ASSERT_TRUE(as_new.has_value());
    ASSERT_EQ(as_new->replicas.size(), 2u);
    ASSERT_TRUE(as_new->replicas[1].is_local_disk_replica());
    const auto& ld = as_new->replicas[1].get_local_disk_descriptor();
    EXPECT_EQ(ld.object_size, 4096u);
    EXPECT_EQ(ld.transport_endpoint, "holder:7");
    EXPECT_FALSE(ld.backup.has_value());
    EXPECT_EQ(as_new->lease_ttl_ms, 5000u);

    // An old master never sets a backup flag and does set the tenant: a new
    // reader must keep the tenant and see no flag on the primary.
    OldGetReplicaListResponse from_old_master;
    OldDescriptor primary_disk;
    primary_disk.id = 21;
    primary_disk.descriptor_variant =
        OldLocalDiskDescriptor{UUID{5, 6}, 8192, "owner:9"};
    primary_disk.status = ReplicaStatus::COMPLETE;
    from_old_master.replicas.push_back(primary_disk);
    from_old_master.lease_ttl_ms = 5000;
    from_old_master.resolved_tenant_id = std::string("default");
    auto read_new = struct_pack::deserialize<GetReplicaListResponse>(
        struct_pack::serialize<std::string>(from_old_master));
    ASSERT_TRUE(read_new.has_value());
    ASSERT_TRUE(read_new->resolved_tenant_id.has_value());
    EXPECT_EQ(read_new->resolved_tenant_id.value(), "default");
    EXPECT_FALSE(
        read_new->replicas[0].get_local_disk_descriptor().backup.has_value());

    // New -> new keeps the flag and the tenant.
    auto round = struct_pack::deserialize<GetReplicaListResponse>(bytes);
    ASSERT_TRUE(round.has_value());
    ASSERT_TRUE(
        round->replicas[1].get_local_disk_descriptor().backup.has_value());
    EXPECT_TRUE(round->replicas[1].get_local_disk_descriptor().backup.value());
    ASSERT_TRUE(round->resolved_tenant_id.has_value());
    EXPECT_EQ(round->resolved_tenant_id.value(), "tenant-a");

    // Vector envelopes, both directions.
    std::vector<GetReplicaListResponse> many{fresh, NewResponseWithBackup()};
    const auto vbytes = struct_pack::serialize<std::string>(many);
    auto vold =
        struct_pack::deserialize<std::vector<OldGetReplicaListResponse>>(
            vbytes);
    ASSERT_TRUE(vold.has_value());
    ASSERT_EQ(vold->size(), 2u);
    EXPECT_EQ((*vold)[1].replicas.size(), 2u);
    const auto vold_bytes = struct_pack::serialize<std::string>(*vold);
    auto vnew = struct_pack::deserialize<std::vector<GetReplicaListResponse>>(
        vold_bytes);
    ASSERT_TRUE(vnew.has_value());
    ASSERT_EQ(vnew->size(), 2u);
    EXPECT_FALSE(
        (*vnew)[0].replicas[1].get_local_disk_descriptor().backup.has_value());
}

// RPC-01 (complete): the actual RPC return types, tl::expected of the
// replica-list response and a vector of them (BatchGetReplicaList,
// BatchGetBackupReplicaList), and the serialized cached query result, with
// elements that differ in every field: success and error, two tenants and
// none, IDs, endpoints, sizes, statuses, checksum present/absent, memory and
// local-disk replicas in both orders, MemoryDescriptor::locality present and
// absent, and the backup flag true, false and absent.
struct OldCachedQueryResultResponse {
    bool success = false;
    OldGetReplicaListResponse value;
    ErrorCode error = ErrorCode::INVALID_PARAMS;
    YLT_REFL(OldCachedQueryResultResponse, success, value, error);
};

namespace wire {
Replica::Descriptor Mem(ReplicaID id, uint64_t size, uintptr_t addr,
                        const std::string& proto, const std::string& ep,
                        std::optional<SegmentLocality> loc, ReplicaStatus st) {
    MemoryDescriptor m;
    m.buffer_descriptor.size_ = size;
    m.buffer_descriptor.buffer_address_ = addr;
    m.buffer_descriptor.protocol_ = proto;
    m.buffer_descriptor.transport_endpoint_ = ep;
    if (loc) m.locality = *loc;
    Replica::Descriptor d;
    d.id = id;
    d.descriptor_variant = m;
    d.status = st;
    return d;
}
Replica::Descriptor Disk(ReplicaID id, UUID client, uint64_t size,
                         const std::string& ep, std::optional<bool> backup,
                         ReplicaStatus st) {
    LocalDiskDescriptor l;
    l.client_id = client;
    l.object_size = size;
    l.transport_endpoint = ep;
    if (backup) l.backup = *backup;
    Replica::Descriptor d;
    d.id = id;
    d.descriptor_variant = l;
    d.status = st;
    return d;
}
std::vector<GetReplicaListResponse> Responses() {
    SegmentLocality loc{1, {"mlx5_0", "mlx5_1"}};
    std::vector<GetReplicaListResponse> out;
    {
        std::vector<Replica::Descriptor> r{
            Disk(21, UUID{1, 2}, 100, "h1:1", true, ReplicaStatus::COMPLETE),
            Mem(22, 100, 0x1000, "tcp", "m1:1", loc, ReplicaStatus::COMPLETE)};
        GetReplicaListResponse e(std::move(r), 1000, uint64_t{5});
        e.resolved_tenant_id = std::string("tenant-a");
        out.push_back(std::move(e));
    }
    {
        std::vector<Replica::Descriptor> r{
            Mem(31, 200, 0x2000, "rdma", "m2:2", std::nullopt,
                ReplicaStatus::PROCESSING),
            Disk(32, UUID{3, 4}, 200, "h2:2", std::nullopt,
                 ReplicaStatus::COMPLETE)};
        GetReplicaListResponse e(std::move(r), 2000, std::nullopt);
        e.resolved_tenant_id = std::string("default");
        out.push_back(std::move(e));
    }
    {
        std::vector<Replica::Descriptor> r{
            Disk(41, UUID{5, 6}, 300, "h3:3", false, ReplicaStatus::COMPLETE)};
        out.emplace_back(std::move(r), 0, uint64_t{0});  // no tenant
    }
    return out;
}
OldGetReplicaListResponse ToOld(const GetReplicaListResponse& n) {
    OldGetReplicaListResponse o;
    for (const auto& d : n.replicas) {
        OldDescriptor od;
        od.id = d.id;
        od.status = d.status;
        if (d.is_local_disk_replica()) {
            const auto& l = d.get_local_disk_descriptor();
            od.descriptor_variant = OldLocalDiskDescriptor{
                l.client_id, l.object_size, l.transport_endpoint};
        } else {
            od.descriptor_variant = d.get_memory_descriptor();
        }
        o.replicas.push_back(std::move(od));
    }
    o.lease_ttl_ms = n.lease_ttl_ms;
    o.object_checksum = n.object_checksum;
    if (n.resolved_tenant_id.has_value()) {
        o.resolved_tenant_id = n.resolved_tenant_id.value();
    }
    return o;
}
void ExpectMemEq(const MemoryDescriptor& a, const MemoryDescriptor& b) {
    EXPECT_EQ(a.buffer_descriptor.size_, b.buffer_descriptor.size_);
    EXPECT_EQ(a.buffer_descriptor.buffer_address_,
              b.buffer_descriptor.buffer_address_);
    EXPECT_EQ(a.buffer_descriptor.protocol_, b.buffer_descriptor.protocol_);
    EXPECT_EQ(a.buffer_descriptor.transport_endpoint_,
              b.buffer_descriptor.transport_endpoint_);
    ASSERT_EQ(a.locality.has_value(), b.locality.has_value());
    if (a.locality.has_value()) {
        EXPECT_TRUE(a.locality.value() == b.locality.value());
    }
}
// Old view of a response against the new one it came from (or went to).
void ExpectOldEq(const OldGetReplicaListResponse& o,
                 const GetReplicaListResponse& n) {
    ASSERT_EQ(o.replicas.size(), n.replicas.size());
    for (size_t i = 0; i < n.replicas.size(); ++i) {
        SCOPED_TRACE(i);
        EXPECT_EQ(o.replicas[i].id, n.replicas[i].id);
        EXPECT_EQ(o.replicas[i].status, n.replicas[i].status);
        if (n.replicas[i].is_local_disk_replica()) {
            ASSERT_TRUE(std::holds_alternative<OldLocalDiskDescriptor>(
                o.replicas[i].descriptor_variant));
            const auto& ol = std::get<OldLocalDiskDescriptor>(
                o.replicas[i].descriptor_variant);
            const auto& nl = n.replicas[i].get_local_disk_descriptor();
            EXPECT_EQ(ol.client_id, nl.client_id);
            EXPECT_EQ(ol.object_size, nl.object_size);
            EXPECT_EQ(ol.transport_endpoint, nl.transport_endpoint);
        } else {
            ASSERT_TRUE(std::holds_alternative<MemoryDescriptor>(
                o.replicas[i].descriptor_variant));
            ExpectMemEq(
                std::get<MemoryDescriptor>(o.replicas[i].descriptor_variant),
                n.replicas[i].get_memory_descriptor());
        }
    }
    EXPECT_EQ(o.lease_ttl_ms, n.lease_ttl_ms);
    EXPECT_EQ(o.object_checksum, n.object_checksum);
    ASSERT_EQ(o.resolved_tenant_id.has_value(),
              n.resolved_tenant_id.has_value());
    if (n.resolved_tenant_id.has_value()) {
        EXPECT_EQ(o.resolved_tenant_id.value(), n.resolved_tenant_id.value());
    }
}
// New against new. `from_old`: the bytes came from an old peer, so every
// backup flag must be absent instead of equal.
void ExpectNewEq(const GetReplicaListResponse& got,
                 const GetReplicaListResponse& want, bool from_old) {
    ExpectOldEq(ToOld(got), want);
    for (size_t i = 0; i < want.replicas.size(); ++i) {
        if (!want.replicas[i].is_local_disk_replica()) continue;
        const auto& g = got.replicas[i].get_local_disk_descriptor().backup;
        const auto& w = want.replicas[i].get_local_disk_descriptor().backup;
        if (from_old) {
            EXPECT_FALSE(g.has_value()) << "replica " << i;
            continue;
        }
        ASSERT_EQ(g.has_value(), w.has_value()) << "replica " << i;
        if (w.has_value()) EXPECT_EQ(g.value(), w.value()) << "replica " << i;
    }
}
}  // namespace wire

TEST(SsdBackupWireTest, RpcEnvelopesAllFieldsBothWays) {
    using NewE = tl::expected<GetReplicaListResponse, ErrorCode>;
    using OldE = tl::expected<OldGetReplicaListResponse, ErrorCode>;
    const auto resp = wire::Responses();
    // Batch RPC result: successes and an error, in one vector.
    std::vector<NewE> batch{resp[0],
                            tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND),
                            resp[1], resp[2]};
    std::vector<OldE> old_batch;
    for (const auto& e : batch) {
        old_batch.push_back(e ? OldE(wire::ToOld(*e))
                              : OldE(tl::make_unexpected(e.error())));
    }
    const auto check_batch = [&](const std::vector<NewE>& got, bool from_old) {
        ASSERT_EQ(got.size(), batch.size());
        for (size_t i = 0; i < batch.size(); ++i) {
            SCOPED_TRACE(i);
            ASSERT_EQ(got[i].has_value(), batch[i].has_value());
            if (!batch[i]) {
                EXPECT_EQ(got[i].error(), batch[i].error());
                continue;
            }
            wire::ExpectNewEq(*got[i], *batch[i], from_old);
        }
    };
    {  // new -> old
        auto got = struct_pack::deserialize<std::vector<OldE>>(
            struct_pack::serialize<std::string>(batch));
        ASSERT_TRUE(got.has_value());
        ASSERT_EQ(got->size(), batch.size());
        for (size_t i = 0; i < batch.size(); ++i) {
            SCOPED_TRACE(i);
            ASSERT_EQ((*got)[i].has_value(), batch[i].has_value());
            if (batch[i]) {
                wire::ExpectOldEq(*(*got)[i], *batch[i]);
            } else {
                EXPECT_EQ((*got)[i].error(), batch[i].error());
            }
        }
    }
    {  // old -> new
        auto got = struct_pack::deserialize<std::vector<NewE>>(
            struct_pack::serialize<std::string>(old_batch));
        ASSERT_TRUE(got.has_value());
        check_batch(*got, /*from_old=*/true);
    }
    {  // new -> new
        auto got = struct_pack::deserialize<std::vector<NewE>>(
            struct_pack::serialize<std::string>(batch));
        ASSERT_TRUE(got.has_value());
        check_batch(*got, /*from_old=*/false);
    }
    // Single RPC result, success and error, both ways.
    for (const NewE& one :
         {NewE(resp[0]),
          NewE(tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY))}) {
        SCOPED_TRACE(one.has_value() ? "success" : "error");
        auto as_old = struct_pack::deserialize<OldE>(
            struct_pack::serialize<std::string>(one));
        ASSERT_TRUE(as_old.has_value());
        ASSERT_EQ(as_old->has_value(), one.has_value());
        const OldE old_one = one ? OldE(wire::ToOld(*one))
                                 : OldE(tl::make_unexpected(one.error()));
        auto as_new = struct_pack::deserialize<NewE>(
            struct_pack::serialize<std::string>(old_one));
        ASSERT_TRUE(as_new.has_value());
        ASSERT_EQ(as_new->has_value(), one.has_value());
        auto as_same = struct_pack::deserialize<NewE>(
            struct_pack::serialize<std::string>(one));
        ASSERT_TRUE(as_same.has_value());
        ASSERT_EQ(as_same->has_value(), one.has_value());
        if (one) {
            wire::ExpectOldEq(**as_old, *one);
            wire::ExpectNewEq(**as_new, *one, /*from_old=*/true);
            wire::ExpectNewEq(**as_same, *one, /*from_old=*/false);
        } else {
            EXPECT_EQ(as_old->error(), one.error());
            EXPECT_EQ(as_new->error(), one.error());
            EXPECT_EQ(as_same->error(), one.error());
        }
    }
    // Cached query result (pyclient), success and error, both ways.
    for (int k = 0; k < 3; ++k) {
        // 0: success without a backup flag, 1: error, 2: success whose
        // local-disk replica carries backup = true.
        SCOPED_TRACE(k == 0 ? "cached success"
                            : (k == 1 ? "cached error" : "cached backup"));
        CachedQueryResultResponse cached =
            k == 0 ? CachedQueryResultResponse(GetReplicaListResponse(resp[1]))
            : k == 1
                ? CachedQueryResultResponse(ErrorCode::OBJECT_NOT_FOUND)
                : CachedQueryResultResponse(GetReplicaListResponse(resp[0]));
        auto as_old = struct_pack::deserialize<OldCachedQueryResultResponse>(
            struct_pack::serialize<std::string>(cached));
        ASSERT_TRUE(as_old.has_value());
        EXPECT_EQ(as_old->success, cached.success);
        EXPECT_EQ(as_old->error, cached.error);
        wire::ExpectOldEq(as_old->value, cached.value);
        OldCachedQueryResultResponse old_cached;
        old_cached.success = cached.success;
        old_cached.value = wire::ToOld(cached.value);
        old_cached.error = cached.error;
        auto as_new = struct_pack::deserialize<CachedQueryResultResponse>(
            struct_pack::serialize<std::string>(old_cached));
        ASSERT_TRUE(as_new.has_value());
        EXPECT_EQ(as_new->success, cached.success);
        EXPECT_EQ(as_new->error, cached.error);
        wire::ExpectNewEq(as_new->value, cached.value, /*from_old=*/true);
        auto round = struct_pack::deserialize<CachedQueryResultResponse>(
            struct_pack::serialize<std::string>(cached));
        ASSERT_TRUE(round.has_value());
        EXPECT_EQ(round->success, cached.success);
        EXPECT_EQ(round->error, cached.error);
        wire::ExpectNewEq(round->value, cached.value, /*from_old=*/false);
        if (k == 2) {
            const auto& disk = round->value.replicas.at(0);
            ASSERT_TRUE(disk.is_local_disk_replica());
            ASSERT_TRUE(disk.get_local_disk_descriptor().backup.has_value());
            EXPECT_TRUE(disk.get_local_disk_descriptor().backup.value());
        }
    }
    EXPECT_EQ(struct_pack::get_type_code<CachedQueryResultResponse>(),
              struct_pack::get_type_code<OldCachedQueryResultResponse>());
    EXPECT_EQ(struct_pack::get_type_code<std::vector<NewE>>(),
              struct_pack::get_type_code<std::vector<OldE>>());
}

struct OldLocalDiskReplicaData {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    std::shared_ptr<ClientLivenessRecord> client_liveness;
};

// Per-backup master memory is one extra Replica in the object's replica
// vector; the flag itself must not grow Replica.
TEST(SsdBackupWireTest, ReplicaSizeReport) {
    printf("SIZE Replica=%zu LocalDiskReplicaData=%zu old=%zu\n",
           sizeof(Replica), sizeof(LocalDiskReplicaData),
           sizeof(OldLocalDiskReplicaData));
    EXPECT_EQ(sizeof(LocalDiskReplicaData), sizeof(OldLocalDiskReplicaData));
}

// ---- Read fallback retry policy (F1, F4) ----

TEST(SsdBackupReadFallbackPolicy, NoRetryWhileOldTransferMayBeInFlight) {
    using E = ErrorCode;
    std::vector<std::optional<E>> err{E::TRANSFER_FAIL, E::RPC_TIMEOUT,
                                      E::RPC_FAIL, std::nullopt,
                                      E::OBJECT_NOT_FOUND};
    std::vector<bool> via(5, false), prim(5, false);
    // Fast terminal failure: retry from backup. RPC_TIMEOUT too: it comes
    // from the SSD restore request, before the reader starts any transfer.
    auto p = PlanReadFallback(err, via, prim, /*may_be_in_flight=*/false);
    EXPECT_EQ(p.to_backup, (std::vector<size_t>{0, 1, 2}));
    EXPECT_EQ(p.mark_suspect, (std::vector<size_t>{0, 1, 2}));
    // Transfer wait hit its timeout: the old DMA may still be running into
    // the same buffer, so no TRANSFER_FAIL retry (suspect marking still
    // happens); the RPC errors are unaffected.
    p = PlanReadFallback(err, via, prim, /*may_be_in_flight=*/true);
    EXPECT_EQ(p.to_backup, (std::vector<size_t>{1, 2}));
    EXPECT_EQ(p.mark_suspect, (std::vector<size_t>{0, 1, 2}));
    EXPECT_TRUE(p.requery.empty());
}

TEST(SsdBackupReadFallbackPolicy, FailedBackupFallsBackToPrimary) {
    using E = ErrorCode;
    // Keys 0..4 were sent to their backup because the primary was suspect.
    std::vector<std::optional<E>> err{
        E::RPC_FAIL,    E::RPC_FAIL, E::FILE_READ_FAIL, E::BUCKET_NOT_FOUND,
        E::RPC_TIMEOUT, E::RPC_FAIL, E::FILE_OPEN_FAIL, E::INVALID_KEY};
    std::vector<bool> via{true, true, true, true, true, false, true, true};
    std::vector<bool> prim{true, false, true, true, true, false, true, true};
    auto p = PlanReadFallback(err, via, prim, false);
    // R2: storage and RPC errors of the backup also go back to the primary
    // (1 has no primary).
    EXPECT_EQ(p.requery, (std::vector<size_t>{0, 2, 3, 4, 6, 7}));
    EXPECT_EQ(p.to_backup, (std::vector<size_t>{5}));
    EXPECT_EQ(p.mark_suspect, (std::vector<size_t>{5}));  // not the backups
}

// G1: a read that completed after its lease ran out is re-queried and read
// once more, whether it came from a primary or a backup.
TEST(SsdBackupReadFallbackPolicy, LeaseExpiredIsReRead) {
    using E = ErrorCode;
    // OBJECT_HAS_LEASE: an SSD (offload) read finished after the holder's
    // buffer lease ran out.
    std::vector<std::optional<E>> err{E::LEASE_EXPIRED, std::nullopt,
                                      E::LEASE_EXPIRED, E::OBJECT_HAS_LEASE,
                                      E::OBJECT_HAS_LEASE};
    std::vector<bool> via{false, false, true, true, false};
    std::vector<bool> prim{false, false, true, true, false};
    auto p = PlanReadFallback(err, via, prim, true);
    EXPECT_EQ(p.requery, (std::vector<size_t>{0, 2, 3, 4}));
    EXPECT_TRUE(p.to_backup.empty());
    EXPECT_TRUE(p.mark_suspect.empty());
}

// R1: the "may still be using the buffers" marker is per thread, so a read
// only sees failures of its own transfers.
TEST(SsdBackupReadFallbackPolicy, UnquiescedMarkerIsPerThread) {
    const uint64_t before = UnquiescedTransferFailureCount();
    std::thread other([] { NoteUnquiescedTransferFailure(); });
    other.join();
    EXPECT_EQ(UnquiescedTransferFailureCount(), before);
    NoteUnquiescedTransferFailure();
    EXPECT_EQ(UnquiescedTransferFailureCount(), before + 1);
}

// ---- Read fallback orchestration with fakes (T3, T4, T5) ----

namespace {

constexpr ErrorCode kPrimaryDiskRestoreErrors[] = {
    ErrorCode::FILE_OPEN_FAIL, ErrorCode::FILE_READ_FAIL,
    ErrorCode::INVALID_KEY, ErrorCode::BUFFER_OVERFLOW};

// A fake per-key query: which endpoint it points at and which address
// (generation of the answer) it carries.
struct FakeQ {
    std::string endpoint;
    std::string addr;
    ReplicaType type = ReplicaType::MEMORY;
    bool backup = false;
};

struct FakeWorld {
    using QV = std::vector<tl::expected<FakeQ, ErrorCode>>;
    std::vector<std::string> keys;
    std::set<std::string> suspect;
    std::vector<std::string> marked;
    // Per address: result of reading it (bytes on success).
    std::map<std::string, tl::expected<int64_t, ErrorCode>> read_result;
    std::map<std::string, std::string> backup_addr;  // key -> addr ("" none)
    std::map<std::string, std::string> fresh_addr;   // key -> addr
    std::vector<std::vector<std::string>> reads;     // addrs per read call
    std::vector<std::string> re_queried, backup_queried;
    uint64_t unquiesced = 0;
    bool bump_unquiesced_on_read = false;

    QV QueryFor(const std::vector<std::string>& ks,
                const std::map<std::string, std::string>& m,
                const std::string& ep) {
        QV out;
        for (const auto& k : ks) {
            auto it = m.find(k);
            if (it == m.end() || it->second.empty()) {
                out.emplace_back(
                    tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY));
            } else {
                out.emplace_back(FakeQ{ep, it->second});
            }
        }
        return out;
    }

    ReadFallbackHooks<FakeQ> Hooks() {
        ReadFallbackHooks<FakeQ> h;
        h.endpoint_of = [](const FakeQ& q) { return q.endpoint; };
        h.is_primary_local_disk = [](const FakeQ& q) {
            return q.type == ReplicaType::LOCAL_DISK && !q.backup;
        };
        h.is_suspect = [this](const std::string& e) {
            return suspect.count(e) > 0;
        };
        h.mark_suspect = [this](const std::string& e) { marked.push_back(e); };
        h.query_backup = [this](const std::vector<std::string>& ks) {
            backup_queried.insert(backup_queried.end(), ks.begin(), ks.end());
            return QueryFor(ks, backup_addr, "B");
        };
        h.requery = [this](const std::vector<std::string>& ks) {
            re_queried.insert(re_queried.end(), ks.begin(), ks.end());
            return QueryFor(ks, fresh_addr, "A");
        };
        h.read = [this](const std::vector<size_t>& idx, const QV& qs) {
            std::vector<tl::expected<int64_t, ErrorCode>> out;
            std::vector<std::string> addrs;
            for (size_t j = 0; j < idx.size(); ++j) {
                const auto& q = qs[j];
                if (!q) {
                    out.emplace_back(tl::make_unexpected(q.error()));
                    addrs.push_back("-");
                    continue;
                }
                addrs.push_back(q->addr);
                auto it = read_result.find(q->addr);
                out.push_back(it == read_result.end()
                                  ? tl::expected<int64_t, ErrorCode>(1)
                                  : it->second);
            }
            if (bump_unquiesced_on_read && reads.empty()) ++unquiesced;
            reads.push_back(addrs);
            return out;
        };
        h.unquiesced_count = [this] { return unquiesced; };
        return h;
    }
};

tl::expected<int64_t, ErrorCode> Fail(ErrorCode e) {
    return tl::make_unexpected(e);
}

}  // namespace

TEST(SsdBackupReadFallback, PrimaryDiskRestoreErrorsUseBackupWithoutSuspect) {
    for (ErrorCode error : kPrimaryDiskRestoreErrors) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeWorld w;
        w.backup_addr = {{"disk", "backup"}};
        w.read_result = {{"primary", Fail(error)}, {"backup", 19}, {"dram", 7}};
        FakeWorld::QV queries;
        queries.emplace_back(
            FakeQ{"same-host", "primary", ReplicaType::LOCAL_DISK});
        queries.emplace_back(FakeQ{"same-host", "dram"});
        ReadFallbackStats stats;
        auto results = RunReadWithBackupFallback<FakeQ>(
            {"disk", "memory"}, std::move(queries), w.Hooks(), &stats);
        ASSERT_EQ(results.size(), 2u);
        ASSERT_TRUE(results[0] && results[1]);
        EXPECT_EQ(*results[0], 19);
        EXPECT_EQ(*results[1], 7);
        EXPECT_EQ(w.backup_queried, (std::vector<std::string>{"disk"}));
        EXPECT_EQ(w.reads, (std::vector<std::vector<std::string>>{
                               {"primary", "dram"}, {"backup"}}));
        EXPECT_TRUE(w.re_queried.empty());
        EXPECT_TRUE(w.marked.empty());
        EXPECT_EQ(stats.to_backup, 1u);
        EXPECT_EQ(stats.retried_ok, 1u);
    }
}

TEST(SsdBackupReadFallback, RestoreErrorsOnOtherReplicaTypesDoNotUseBackup) {
    for (ErrorCode error : kPrimaryDiskRestoreErrors) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeWorld w;
        w.backup_addr = {{"memory", "b0"}, {"dfs", "b1"}, {"backup", "b2"}};
        w.read_result = {{"memory", Fail(error)},
                         {"dfs", Fail(error)},
                         {"backup", Fail(error)}};
        FakeWorld::QV queries;
        queries.emplace_back(FakeQ{"A", "memory", ReplicaType::MEMORY});
        queries.emplace_back(FakeQ{"A", "dfs", ReplicaType::DFS});
        queries.emplace_back(
            FakeQ{"B", "backup", ReplicaType::LOCAL_DISK, true});
        auto results = RunReadWithBackupFallback<FakeQ>(
            {"memory", "dfs", "backup"}, std::move(queries), w.Hooks());
        ASSERT_EQ(results.size(), 3u);
        for (const auto& result : results) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), error);
        }
        EXPECT_EQ(w.reads.size(), 1u);
        EXPECT_TRUE(w.backup_queried.empty());
        EXPECT_TRUE(w.re_queried.empty());
        EXPECT_TRUE(w.marked.empty());
    }
}

TEST(SsdBackupReadFallback, PrimaryDiskRestoreErrorWithoutBackupOrRetryLoop) {
    for (ErrorCode error : kPrimaryDiskRestoreErrors) {
        SCOPED_TRACE(static_cast<int>(error));
        for (bool backup_available : {false, true}) {
            SCOPED_TRACE(backup_available);
            FakeWorld w;
            if (backup_available) w.backup_addr = {{"k", "backup"}};
            w.read_result = {{"primary", Fail(error)},
                             {"backup", Fail(ErrorCode::FILE_READ_FAIL)}};
            FakeWorld::QV queries;
            queries.emplace_back(
                FakeQ{"A", "primary", ReplicaType::LOCAL_DISK});
            auto results = RunReadWithBackupFallback<FakeQ>(
                {"k"}, std::move(queries), w.Hooks());
            ASSERT_FALSE(results[0]);
            EXPECT_EQ(results[0].error(),
                      backup_available ? ErrorCode::FILE_READ_FAIL : error);
            EXPECT_EQ(w.reads.size(), backup_available ? 2u : 1u);
            EXPECT_EQ(w.backup_queried, (std::vector<std::string>{"k"}));
            EXPECT_TRUE(w.re_queried.empty());
            EXPECT_TRUE(w.marked.empty());
        }
    }
}

TEST(SsdBackupReadFallback, UnknownReplicaTypeKeepsRestoreError) {
    for (ErrorCode error : kPrimaryDiskRestoreErrors) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeWorld w;
        w.backup_addr = {{"k", "backup"}};
        w.read_result = {{"primary", Fail(error)}};
        FakeWorld::QV queries;
        queries.emplace_back(FakeQ{"A", "primary", ReplicaType::LOCAL_DISK});
        auto hooks = w.Hooks();
        hooks.is_primary_local_disk = nullptr;
        auto results =
            RunReadWithBackupFallback<FakeQ>({"k"}, std::move(queries), hooks);
        ASSERT_FALSE(results[0]);
        EXPECT_EQ(results[0].error(), error);
        EXPECT_EQ(w.reads.size(), 1u);
        EXPECT_TRUE(w.backup_queried.empty());
        EXPECT_TRUE(w.marked.empty());
    }
}

TEST(SsdBackupReadFallback, PrimaryDiskOtherErrorsDoNotUseBackup) {
    for (ErrorCode error :
         {ErrorCode::INVALID_PARAMS, ErrorCode::INTERNAL_ERROR,
          ErrorCode::CHECKSUM_MISMATCH}) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeWorld w;
        w.backup_addr = {{"k", "backup"}};
        w.read_result = {{"primary", Fail(error)}};
        FakeWorld::QV queries;
        queries.emplace_back(FakeQ{"A", "primary", ReplicaType::LOCAL_DISK});
        auto results = RunReadWithBackupFallback<FakeQ>(
            {"k"}, std::move(queries), w.Hooks());
        ASSERT_FALSE(results[0]);
        EXPECT_EQ(results[0].error(), error);
        EXPECT_EQ(w.reads.size(), 1u);
        EXPECT_TRUE(w.backup_queried.empty());
        EXPECT_TRUE(w.re_queried.empty());
        EXPECT_TRUE(w.marked.empty());
    }
}

TEST(SsdBackupReadFallback, DiskRestoreErrorDoesNotRelaxTransferSafety) {
    for (ErrorCode error : kPrimaryDiskRestoreErrors) {
        SCOPED_TRACE(static_cast<int>(error));
        FakeWorld w;
        w.bump_unquiesced_on_read = true;
        w.backup_addr = {{"restore", "safe-backup"},
                         {"transfer", "unsafe-backup"}};
        w.read_result = {{"restore", Fail(error)},
                         {"transfer", Fail(ErrorCode::TRANSFER_FAIL)},
                         {"safe-backup", 11}};
        FakeWorld::QV queries;
        queries.emplace_back(FakeQ{"A", "restore", ReplicaType::LOCAL_DISK});
        queries.emplace_back(FakeQ{"A", "transfer", ReplicaType::LOCAL_DISK});
        auto results = RunReadWithBackupFallback<FakeQ>(
            {"restore", "transfer"}, std::move(queries), w.Hooks());
        ASSERT_TRUE(results[0]);
        EXPECT_EQ(*results[0], 11);
        ASSERT_FALSE(results[1]);
        EXPECT_EQ(results[1].error(), ErrorCode::TRANSFER_FAIL);
        EXPECT_EQ(w.backup_queried, (std::vector<std::string>{"restore"}));
        ASSERT_EQ(w.reads.size(), 2u);
        EXPECT_EQ(w.reads[1], (std::vector<std::string>{"safe-backup"}));
        EXPECT_TRUE(w.marked.empty());
    }
}

// T3: A was marked suspect but has recovered; the backup on B cannot serve
// the key from its SSD. Every storage error re-queries and reads the healthy
// primary, as does an RPC timeout of B's restore request (nothing was
// written to the reader yet); no primary means no retry; never more than one
// extra read.
TEST(SsdBackupReadFallback, BackupStorageErrorsRetryFreshPrimary) {
    const std::vector<ErrorCode> storage{
        ErrorCode::INVALID_KEY,      ErrorCode::OBJECT_NOT_FOUND,
        ErrorCode::BUCKET_NOT_FOUND, ErrorCode::FILE_READ_FAIL,
        ErrorCode::FILE_OPEN_FAIL,   ErrorCode::RPC_FAIL,
        ErrorCode::RPC_TIMEOUT,      ErrorCode::OBJECT_HAS_LEASE};
    for (ErrorCode e : storage) {
        FakeWorld w;
        w.suspect = {"A"};
        w.backup_addr = {{"k", "b1"}};
        w.fresh_addr = {{"k", "a2"}};
        w.read_result = {
            {"b1", Fail(e)}, {"a1", Fail(ErrorCode::TRANSFER_FAIL)}, {"a2", 7}};
        std::vector<tl::expected<FakeQ, ErrorCode>> q;
        q.emplace_back(FakeQ{"A", "a1"});
        auto r =
            RunReadWithBackupFallback<FakeQ>({"k"}, std::move(q), w.Hooks());
        ASSERT_TRUE(r[0].has_value()) << static_cast<int>(e);
        EXPECT_EQ(r[0].value(), 7);
        ASSERT_EQ(w.reads.size(), 2u) << static_cast<int>(e);
        EXPECT_EQ(w.reads[0], std::vector<std::string>{"b1"});
        EXPECT_EQ(w.reads[1], std::vector<std::string>{"a2"});  // fresh, not a1
        EXPECT_EQ(w.re_queried, std::vector<std::string>{"k"});
        EXPECT_TRUE(w.marked.empty());  // a backup failure blames nobody
    }
    {  // Fresh query finds no primary: one failed retry, no loop.
        FakeWorld w;
        w.suspect = {"A"};
        w.backup_addr = {{"k", "b1"}};
        w.read_result = {{"b1", Fail(ErrorCode::FILE_OPEN_FAIL)}};
        std::vector<tl::expected<FakeQ, ErrorCode>> q;
        q.emplace_back(FakeQ{"A", "a1"});
        auto r =
            RunReadWithBackupFallback<FakeQ>({"k"}, std::move(q), w.Hooks());
        EXPECT_FALSE(r[0].has_value());
        EXPECT_EQ(w.reads.size(), 1u);
        EXPECT_EQ(w.re_queried, std::vector<std::string>{"k"});
    }
}

// T4: a transfer of this read failed without being shown to have stopped.
// Its TRANSFER_FAIL is returned as is: no backup read into the same buffer,
// no suspect marking. A normal terminal failure still falls back.
TEST(SsdBackupReadFallback, UnquiescedFailureIsNotRetried) {
    {
        FakeWorld w;
        w.bump_unquiesced_on_read = true;  // this read hit an unknown stop
        w.backup_addr = {{"k", "b1"}};
        w.read_result = {{"a1", Fail(ErrorCode::TRANSFER_FAIL)}};
        std::vector<tl::expected<FakeQ, ErrorCode>> q;
        q.emplace_back(FakeQ{"A", "a1"});
        auto r =
            RunReadWithBackupFallback<FakeQ>({"k"}, std::move(q), w.Hooks());
        EXPECT_FALSE(r[0].has_value());
        EXPECT_EQ(w.reads.size(), 1u);
        EXPECT_TRUE(w.backup_queried.empty());
        EXPECT_TRUE(w.marked.empty());
    }
    {  // Earlier unquiesced failures (counter already non-zero) do not matter.
        FakeWorld w;
        w.unquiesced = 5;
        w.backup_addr = {{"k", "b1"}};
        w.read_result = {{"a1", Fail(ErrorCode::TRANSFER_FAIL)}, {"b1", 3}};
        std::vector<tl::expected<FakeQ, ErrorCode>> q;
        q.emplace_back(FakeQ{"A", "a1"});
        auto r =
            RunReadWithBackupFallback<FakeQ>({"k"}, std::move(q), w.Hooks());
        ASSERT_TRUE(r[0].has_value());
        EXPECT_EQ(r[0].value(), 3);
        EXPECT_EQ(w.marked, std::vector<std::string>{"A"});
    }
    {  // Elapsed-time backstop.
        FakeWorld w;
        w.backup_addr = {{"k", "b1"}};
        w.read_result = {{"a1", Fail(ErrorCode::TRANSFER_FAIL)}, {"b1", 3}};
        std::vector<tl::expected<FakeQ, ErrorCode>> q;
        q.emplace_back(FakeQ{"A", "a1"});
        auto h = w.Hooks();
        h.unterminated_after = std::chrono::nanoseconds(0);
        auto r = RunReadWithBackupFallback<FakeQ>({"k"}, std::move(q), h);
        EXPECT_FALSE(r[0].has_value());
        EXPECT_EQ(w.reads.size(), 1u);
    }
}

// T5: mixed batch. k0 finished after its lease ran out and is re-read from a
// fresh address; k1 succeeded; k2 failed on A and is read from its backup.
// Results stay with their keys; one extra read covers both retries.
TEST(SsdBackupReadFallback, MixedBatchKeepsResultsPerKey) {
    FakeWorld w;
    w.backup_addr = {{"k2", "b2"}};
    w.fresh_addr = {{"k0", "a0new"}};
    w.read_result = {{"a0", Fail(ErrorCode::LEASE_EXPIRED)},
                     {"a1", 11},
                     {"a2", Fail(ErrorCode::RPC_FAIL)},
                     {"a0new", 10},
                     {"b2", 12}};
    std::vector<tl::expected<FakeQ, ErrorCode>> q;
    q.emplace_back(FakeQ{"A0", "a0"});
    q.emplace_back(FakeQ{"A1", "a1"});
    q.emplace_back(FakeQ{"A2", "a2"});
    auto r = RunReadWithBackupFallback<FakeQ>({"k0", "k1", "k2"}, std::move(q),
                                              w.Hooks());
    ASSERT_TRUE(r[0] && r[1] && r[2]);
    EXPECT_EQ(r[0].value(), 10);
    EXPECT_EQ(r[1].value(), 11);
    EXPECT_EQ(r[2].value(), 12);
    ASSERT_EQ(w.reads.size(), 2u);
    EXPECT_EQ(w.reads[1], (std::vector<std::string>{"b2", "a0new"}));
    EXPECT_EQ(w.marked,
              std::vector<std::string>{"A2"});  // not for LEASE_EXPIRED
}

// ---- Coordinator ----

SsdBackupCoordinator::Config TestConfig() {
    SsdBackupCoordinator::Config c;
    c.enabled = true;
    c.batch_keys = 2;
    c.batch_bytes = 1ULL << 40;
    // Busy batches are dropped at once unless a test turns waiting on.
    c.defer_max_age = std::chrono::milliseconds(0);
    return c;
}

BackupTaskItem Item(const std::string& key, int64_t size = 100) {
    return BackupTaskItem{
        .tenant_id = "default", .key = key, .size = size, .version = 1};
}

TEST(SsdBackupCoordinatorTest, ExcludesSourceAndSameHost) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID a{1, 1}, same_host{2, 2}, other{3, 3};
    coord.OnHeartbeat(a, "h1", "ep_a", 0, 1 << 30);
    coord.OnHeartbeat(same_host, "h1", "ep_same_host", 0, 1 << 30);
    coord.OnHeartbeat(other, "h2", "ep_other", 0, 1 << 30);
    for (int i = 0; i < 20; ++i) {
        coord.OnPut(a, "", Item("k" + std::to_string(2 * i)));
        coord.OnPut(a, "", Item("k" + std::to_string(2 * i + 1)));
    }
    EXPECT_TRUE(coord.OnHeartbeat(a, "h1", "ep_a", 0, 1 << 30).batches.empty());
    EXPECT_TRUE(coord.OnHeartbeat(same_host, "h1", "ep_same_host", 0, 1 << 30)
                    .batches.empty());
    // max_batches_per_heartbeat = 4 per call.
    size_t got = 0;
    for (int i = 0; i < 10; ++i) {
        auto resp = coord.OnHeartbeat(other, "h2", "ep_other", 0, 1 << 30);
        for (const auto& b : resp.batches) {
            EXPECT_EQ(b.source_client_id, a);
            EXPECT_EQ(b.tasks.size(), 2u);
            coord.OnBatchDone(other, b.batch_id);
        }
        got += resp.batches.size();
    }
    EXPECT_EQ(got, 20u);
    EXPECT_EQ(coord.GetStats().batches_completed, 20u);
}

// P2-01 (review 2026-11-25): Remove + Put of a key while its task is still
// pending (default batch window). The later put replaces the pending task:
// one task per tenant/key with the new version and size, the batch's bytes
// counted once, and the same bare key in another tenant kept as its own task.
TEST(SsdBackupCoordinatorTest, LaterPutOfPendingKeyReplacesItsTask) {
    auto cfg = TestConfig();
    cfg.batch_keys = 3;
    SsdBackupCoordinator coord(cfg);
    const UUID a{1, 1}, other{3, 3};
    coord.OnHeartbeat(a, "h1", "ep_a", 0, 1 << 30);
    coord.OnHeartbeat(other, "h2", "ep_other", 0, 1 << 30);
    BackupTaskItem v1 = Item("k", 100);
    BackupTaskItem v2 = Item("k", 300);
    v2.version = 2;
    BackupTaskItem t = Item("k", 50);
    t.tenant_id = "tenant-a";
    coord.OnPut(a, "", v1);
    coord.OnPut(a, "", v2);             // replaces v1: still one pending item
    coord.OnPut(a, "", t);              // two items
    coord.OnPut(a, "", Item("z", 10));  // three: the batch is flushed
    auto resp = coord.OnHeartbeat(other, "h2", "ep_other", 0, 1 << 30);
    ASSERT_EQ(resp.batches.size(), 1u);
    const auto& tasks = resp.batches[0].tasks;
    ASSERT_EQ(tasks.size(), 3u);
    std::map<std::pair<std::string, std::string>, BackupTaskItem> by_key;
    for (const auto& task : tasks) by_key[{task.tenant_id, task.key}] = task;
    ASSERT_EQ(by_key.size(), 3u) << "a tenant/key appears twice";
    const auto& dk =
        by_key[std::make_pair(std::string("default"), std::string("k"))];
    const auto& tk =
        by_key[std::make_pair(std::string("tenant-a"), std::string("k"))];
    const auto& dz =
        by_key[std::make_pair(std::string("default"), std::string("z"))];
    EXPECT_EQ(dk.version, 2);
    EXPECT_EQ(dk.size, 300);
    EXPECT_EQ(tk.size, 50);
    EXPECT_EQ(dz.size, 10);
    // The reservation counts each task once: 300 + 50 + 10.
    auto snap = coord.SnapshotForTest(other);
    ASSERT_TRUE(snap.has_value());
    EXPECT_EQ(snap->inflight_bytes, 360u);
    // A key put again after its batch was flushed starts a new task.
    coord.OnPut(a, "", v1);
    coord.OnPut(a, "", Item("y", 1));
    coord.OnPut(a, "", Item("x", 1));
    resp = coord.OnHeartbeat(other, "h2", "ep_other", 0, 1 << 30);
    ASSERT_EQ(resp.batches.size(), 1u);
    EXPECT_EQ(resp.batches[0].tasks.size(), 3u);
}

TEST(SsdBackupCoordinatorTest, NoCandidateDropsBatch) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID a{1, 1};
    coord.OnHeartbeat(a, "h1", "ep_a", 0, 1 << 30);
    coord.OnPut(a, "", Item("x"));
    coord.OnPut(a, "", Item("y"));
    EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
}

TEST(SsdBackupCoordinatorTest, FullClientNotChosen) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID a{1, 1}, full{2, 2}, free_c{3, 3};
    coord.OnHeartbeat(a, "h1", "ep_a", 0, 1 << 30);
    coord.OnHeartbeat(full, "h2", "ep_full", 99, 100);  // 99% >= 98%
    coord.OnHeartbeat(free_c, "h3", "ep_free_c", 0, 1 << 30);
    for (int i = 0; i < 10; ++i) {
        coord.OnPut(a, "", Item("a" + std::to_string(i)));
    }
    EXPECT_TRUE(
        coord.OnHeartbeat(full, "h2", "ep_full", 99, 100).batches.empty());
    EXPECT_FALSE(coord.OnHeartbeat(free_c, "h3", "ep_free_c", 0, 1 << 30)
                     .batches.empty());
}

TEST(SsdBackupCoordinatorTest, RefreshDedupAndDrain) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID b{2, 2};
    coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30);
    coord.EnqueueRefresh(b, {"default", "k"});
    coord.EnqueueRefresh(b, {"default", "k"});
    coord.EnqueueRefresh(b, {"default", "j"});
    auto resp = coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30);
    EXPECT_EQ(resp.refreshes.size(), 2u);
    EXPECT_TRUE(
        coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30).refreshes.empty());
    // Unknown holder: ignored.
    coord.EnqueueRefresh(UUID{9, 9}, {"default", "k"});
}

// PR #6 review: refreshes are handed out at most max_refreshes_per_heartbeat
// per heartbeat, oldest first; the rest wait (still deduplicated), nothing is
// lost or repeated, and a batched enqueue matches single enqueues.
TEST(SsdBackupCoordinatorTest, RefreshesAreCappedPerHeartbeat) {
    auto cfg = TestConfig();
    cfg.max_refreshes_per_heartbeat = 10000;
    cfg.max_refreshes_per_client = 30000;
    SsdBackupCoordinator coord(cfg);
    const UUID b{2, 2}, unknown{9, 9};
    coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30);
    std::vector<std::pair<UUID, BackupRefreshItem>> batch;
    for (int i = 0; i < 25000; ++i) {
        batch.emplace_back(
            b, BackupRefreshItem{"default", "k" + std::to_string(i)});
    }
    batch.emplace_back(b, BackupRefreshItem{"default", "k0"});  // duplicate
    batch.emplace_back(unknown, BackupRefreshItem{"default", "x"});
    coord.EnqueueRefreshes(std::move(batch));
    std::map<std::string, int> seen;
    std::vector<size_t> sizes;
    for (int beat = 0; beat < 4; ++beat) {
        auto resp = coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30);
        sizes.push_back(resp.refreshes.size());
        for (const auto& r : resp.refreshes) ++seen[r.key];
        if (beat == 0) {
            // Still queued keys stay deduplicated; an already handed out one
            // can be queued again.
            coord.EnqueueRefresh(b, {"default", "k24999"});
            coord.EnqueueRefresh(b, {"default", "k0"});
        }
    }
    EXPECT_EQ(sizes, (std::vector<size_t>{10000, 10000, 5001, 0}));
    EXPECT_EQ(seen.size(), 25000u);
    for (const auto& [key, n] : seen) {
        EXPECT_EQ(n, key == "k0" ? 2 : 1) << key;  // k0 queued again
    }
    EXPECT_EQ(coord.GetStats().refreshes_dropped, 0u);
    // Past max_refreshes_per_client: dropped and counted.
    std::vector<std::pair<UUID, BackupRefreshItem>> over;
    for (int i = 0; i < 30005; ++i) {
        over.emplace_back(
            b, BackupRefreshItem{"default", "o" + std::to_string(i)});
    }
    coord.EnqueueRefreshes(std::move(over));
    EXPECT_EQ(coord.GetStats().refreshes_dropped, 5u);
}

TEST(SsdBackupCoordinatorTest, RepeatedTimeoutsCoolDown) {
    auto cfg = TestConfig();
    cfg.task_timeout = std::chrono::milliseconds(1000);
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.failure_cooldown = std::chrono::milliseconds(60000);
    SsdBackupCoordinator coord(cfg);
    using Clock = SsdBackupCoordinator::Clock;
    const auto t0 = Clock::now();
    const UUID a{1, 1}, slow{2, 2};
    coord.OnHeartbeat(a, "h1", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(slow, "h2", "ep_s", 0, 1 << 30, t0);
    for (int i = 0; i < 6; ++i)
        coord.OnPut(a, "", Item("t" + std::to_string(i)), t0);
    auto got = coord.OnHeartbeat(slow, "h2", "ep_s", 0, 1 << 30, t0);
    ASSERT_EQ(got.batches.size(), 3u);  // never acknowledged
    coord.OnHeartbeat(slow, "h2", "ep_s", 0, 1 << 30,
                      t0 + std::chrono::seconds(2));
    EXPECT_EQ(coord.GetStats().batches_timed_out, 3u);
    EXPECT_EQ(coord.GetStats().candidates_cooling_down, 1u);
    // Timed-out delivered batches are unconfirmed, not lost.
    EXPECT_EQ(coord.GetStats().objects_unconfirmed, 6u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
    // While cooling down, slow is not chosen even though it is the only one
    // (busy; with waiting off, TestConfig, the batch is dropped at once).
    const auto unplaced = coord.GetStats().batches_unplaced;
    coord.OnPut(a, "", Item("u0"), t0 + std::chrono::seconds(3));
    coord.OnPut(a, "", Item("u1"), t0 + std::chrono::seconds(3));
    EXPECT_EQ(coord.GetStats().batches_unplaced, unplaced + 1);
    // After the cooldown it is eligible again.
    const auto later = t0 + std::chrono::seconds(70);
    coord.OnHeartbeat(slow, "h2", "ep_s", 0, 1 << 30, later);
    coord.OnPut(a, "", Item("v0"), later);
    coord.OnPut(a, "", Item("v1"), later);
    EXPECT_EQ(
        coord.OnHeartbeat(slow, "h2", "ep_s", 0, 1 << 30, later).batches.size(),
        1u);
}

TEST(SsdBackupCoordinatorTest, UnknownSourceHostFailsClosed) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, b{2, 2}, nohost{3, 3};
    coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30);
    coord.OnHeartbeat(nohost, "", "ep_n", 0, 1 << 30);  // host unknown
    // Source never reported a host: nothing is placed.
    coord.OnPut(src, "", Item("x0"));
    coord.OnPut(src, "", Item("x1"));
    EXPECT_EQ(coord.GetStats().batches_unknown_host, 1u);
    EXPECT_TRUE(coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30).batches.empty());
    // Once the master learns it (segment mount), placement works, and a
    // candidate without a host is never chosen.
    coord.SetClientHost(src, "h1");
    for (int i = 0; i < 20; ++i)
        coord.OnPut(src, "", Item("y" + std::to_string(i)));
    EXPECT_TRUE(
        coord.OnHeartbeat(nohost, "", "ep_n", 0, 1 << 30).batches.empty());
    EXPECT_FALSE(
        coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30).batches.empty());
}

// F3: a repair backup avoids the primary SSD owner's machine as well as the
// DRAM source's.
TEST(SsdBackupCoordinatorTest, AlsoAvoidExcludesPrimaryHost) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, primary{2, 2}, same_as_primary{3, 3}, free_c{4, 4};
    coord.SetClientHost(src, "h1");
    coord.SetClientHost(primary, "h2");
    coord.OnHeartbeat(same_as_primary, "h2", "ep_s", 0, 1 << 30);
    coord.OnHeartbeat(free_c, "h3", "ep_f", 0, 1 << 30);
    for (int i = 0; i < 20; ++i) {
        coord.OnPut(src, "", Item("r" + std::to_string(i)),
                    SsdBackupCoordinator::Clock::now(), primary);
    }
    EXPECT_TRUE(coord.OnHeartbeat(same_as_primary, "h2", "ep_s", 0, 1 << 30)
                    .batches.empty());
    size_t got = 0;
    for (int i = 0; i < 5; ++i) {
        got +=
            coord.OnHeartbeat(free_c, "h3", "ep_f", 0, 1 << 30).batches.size();
    }
    EXPECT_EQ(got, 10u);
    // Unknown host of the client to avoid: fail closed.
    const UUID unknown{5, 5};
    const auto before = coord.GetStats().batches_unknown_host;
    coord.OnPut(src, "", Item("u0"), SsdBackupCoordinator::Clock::now(),
                unknown);
    coord.OnPut(src, "", Item("u1"), SsdBackupCoordinator::Clock::now(),
                unknown);
    EXPECT_EQ(coord.GetStats().batches_unknown_host, before + 1);
}

// The one placement rule: a shared client or a shared known host is a
// conflict; otherwise any unknown host means it cannot be shown either way.
TEST(PlacementConstraintTest, CheckPlacementVerdicts) {
    const UUID a{1, 1}, b{2, 2}, c{3, 3};
    PlacementConstraint apart;
    apart.Add({a, "h1"});
    apart.Add({b, "h2"});
    EXPECT_EQ(CheckPlacement({c, "h3"}, apart), PlacementVerdict::kAllowed);
    EXPECT_EQ(CheckPlacement({c, "h2"}, apart), PlacementVerdict::kConflict);
    EXPECT_EQ(CheckPlacement({a, "h9"}, apart), PlacementVerdict::kConflict);
    EXPECT_EQ(CheckPlacement({c, ""}, apart), PlacementVerdict::kUnknown);
    // A known conflict wins over an unknown host.
    EXPECT_EQ(CheckPlacement({a, ""}, apart), PlacementVerdict::kConflict);
    apart.Add({c, ""});
    EXPECT_EQ(CheckPlacement({UUID{4, 4}, "h4"}, apart),
              PlacementVerdict::kUnknown);
    EXPECT_EQ(CheckPlacement({UUID{4, 4}, "h1"}, apart),
              PlacementVerdict::kConflict);
    // A copy of unknown owner (zero client, no host) never matches a
    // candidate by client, not even a zero one: the verdict is unknown.
    PlacementConstraint unknown_owner;
    unknown_owner.Add({UUID{}, ""});
    EXPECT_EQ(CheckPlacement({UUID{}, "h3"}, unknown_owner),
              PlacementVerdict::kUnknown);
    EXPECT_EQ(CheckPlacement({c, "h3"}, unknown_owner),
              PlacementVerdict::kUnknown);
    // Nothing to stay apart from: only the candidate's own host matters.
    EXPECT_EQ(CheckPlacement({c, "h3"}, PlacementConstraint{}),
              PlacementVerdict::kAllowed);
    EXPECT_EQ(CheckPlacement({c, ""}, PlacementConstraint{}),
              PlacementVerdict::kUnknown);
    // Order and duplicates do not matter once normalized.
    PlacementConstraint x, y;
    x.Add({a, "h1"});
    x.Add({b, "h2"});
    y.Add({b, "h2"});
    y.Add({a, "h1"});
    y.Add({a, "h1"});
    x.Normalize();
    y.Normalize();
    EXPECT_EQ(x, y);
}

// More than one other copy to stay apart from (e.g. two primary SSD copies):
// dispatch avoids all of them, which a single also_avoid could not express,
// and every holder it picks passes the same rule registration applies.
TEST(SsdBackupCoordinatorTest, ConstraintWithSeveralCopiesAvoidsAll) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, p1{2, 2}, p2{3, 3}, on_p1{4, 4}, on_p2{5, 5},
        free_c{6, 6};
    coord.SetClientHost(src, "h1");
    coord.SetClientHost(p1, "h2");
    coord.SetClientHost(p2, "h3");
    coord.OnHeartbeat(on_p1, "h2", "ep_1", 0, 1 << 30);
    coord.OnHeartbeat(on_p2, "h3", "ep_2", 0, 1 << 30);
    coord.OnHeartbeat(free_c, "h4", "ep_f", 0, 1 << 30);
    PlacementConstraint apart;
    apart.Add({p1, ""});
    apart.Add({p2, ""});
    for (int i = 0; i < 20; ++i) {
        coord.OnPut(src, "", Item("m" + std::to_string(i)),
                    SsdBackupCoordinator::Clock::now(), apart);
    }
    EXPECT_TRUE(
        coord.OnHeartbeat(on_p1, "h2", "ep_1", 0, 1 << 30).batches.empty());
    EXPECT_TRUE(
        coord.OnHeartbeat(on_p2, "h3", "ep_2", 0, 1 << 30).batches.empty());
    PlacementConstraint full = apart;
    full.Add({src, "h1"});
    full.must_differ_from[0].host = "h2";
    full.must_differ_from[1].host = "h3";
    size_t got = 0;
    for (int i = 0; i < 5; ++i) {
        const auto r = coord.OnHeartbeat(free_c, "h4", "ep_f", 0, 1 << 30);
        got += r.batches.size();
        if (!r.batches.empty()) {
            EXPECT_EQ(CheckPlacement({free_c, coord.GetHost(free_c)}, full),
                      PlacementVerdict::kAllowed);
        }
    }
    EXPECT_EQ(got, 10u);
}

// The same rule at dispatch and at registration: whatever holder dispatch
// picks, CheckPlacement against the source and the other copies allows it.
TEST(SsdBackupCoordinatorTest, DispatchedHolderAlwaysPassesTheRule) {
    for (int round = 0; round < 50; ++round) {
        SCOPED_TRACE(round);
        SsdBackupCoordinator coord(TestConfig());
        const UUID src{1, 1}, other{2, 2};
        const std::string src_host = "h" + std::to_string(round % 3);
        const std::string other_host = "h" + std::to_string((round / 3) % 3);
        coord.SetClientHost(src, src_host);
        coord.SetClientHost(other, other_host);
        std::vector<std::pair<UUID, std::string>> holders;
        for (uint64_t i = 0; i < 6; ++i) {
            holders.push_back(
                {UUID{10 + i, 10 + i}, "h" + std::to_string((round + i) % 4)});
            coord.OnHeartbeat(holders.back().first, holders.back().second, "ep",
                              0, 1 << 30);
        }
        PlacementConstraint apart;
        apart.Add({other, ""});
        for (int i = 0; i < 2; ++i) {
            coord.OnPut(src, "", Item("p" + std::to_string(i)),
                        SsdBackupCoordinator::Clock::now(), apart);
        }
        PlacementConstraint full;
        full.Add({src, src_host});
        full.Add({other, other_host});
        for (const auto& [id, host] : holders) {
            if (!coord.OnHeartbeat(id, host, "ep", 0, 1 << 30)
                     .batches.empty()) {
                EXPECT_EQ(CheckPlacement({id, host}, full),
                          PlacementVerdict::kAllowed)
                    << host;
            }
        }
    }
}

// Batches are kept apart per constraint: the same source with different
// other copies forms separate batches.
TEST(SsdBackupCoordinatorTest, DifferentConstraintsBatchSeparately) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, p1{2, 2}, p2{3, 3}, free_c{4, 4};
    coord.SetClientHost(src, "h1");
    coord.SetClientHost(p1, "h2");
    coord.SetClientHost(p2, "h3");
    coord.OnHeartbeat(free_c, "h4", "ep_f", 0, 1 << 30);
    PlacementConstraint one, two;
    one.Add({p1, ""});
    two.Add({p2, ""});
    const auto now = SsdBackupCoordinator::Clock::now();
    coord.OnPut(src, "", Item("a0"), now, one);
    coord.OnPut(src, "", Item("b0"), now, two);
    coord.OnPut(src, "", Item("a1"), now, one);  // fills the first batch
    const auto r = coord.OnHeartbeat(free_c, "h4", "ep_f", 0, 1 << 30);
    ASSERT_EQ(r.batches.size(), 1u);
    ASSERT_EQ(r.batches[0].tasks.size(), 2u);
    EXPECT_EQ(r.batches[0].tasks[0].key.substr(0, 1), "a");
    EXPECT_EQ(r.batches[0].tasks[1].key.substr(0, 1), "a");
}

// A waiting batch is checked against the hosts known when it is placed, not
// those at the time it was formed: here the other copy's client moves onto
// the only candidate's host while the batch waits, so it is not placed there.
TEST(SsdBackupCoordinatorTest, WaitingBatchUsesHostsKnownAtPlacement) {
    auto cfg = TestConfig();
    cfg.defer_max_age = std::chrono::seconds(600);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, other{2, 2}, b{3, 3};
    const auto t0 = SsdBackupCoordinator::Clock::now();
    coord.SetClientHost(src, "h1");
    coord.SetClientHost(other, "h2");
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);  // full: the batch waits
    PlacementConstraint apart;
    apart.Add({other, ""});
    coord.OnPut(src, "", Item("w0"), t0, apart);
    coord.OnPut(src, "", Item("w1"), t0, apart);
    ASSERT_EQ(coord.GetStats().waiting_batches, 1u);
    coord.SetClientHost(other, "h3");
    const auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30,
                                       t0 + std::chrono::seconds(1));
    EXPECT_TRUE(got.batches.empty());
    EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
    EXPECT_EQ(coord.GetStats().deferred_no_candidate, 1u);
}

// Same when the caller passed non-empty hosts to OnPut (as QueueBackupFromDram
// does): updated hosts known to the coordinator supersede the saved ones for
// both the other copy and the DRAM source.
TEST(SsdBackupCoordinatorTest, WaitingBatchPrefersUpdatedHostsOverSavedOnes) {
    for (bool move_source : {false, true}) {
        SCOPED_TRACE(move_source ? "move_source" : "move_other");
        auto cfg = TestConfig();
        cfg.defer_max_age = std::chrono::seconds(600);
        SsdBackupCoordinator coord(cfg);
        const UUID src{1, 1}, other{2, 2}, b{3, 3};
        const auto t0 = SsdBackupCoordinator::Clock::now();
        coord.SetClientHost(src, "h1");
        coord.SetClientHost(other, "h2");
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);  // full: waits
        PlacementConstraint apart;
        apart.Add({other, "h2"});
        coord.OnPut(src, "h1", Item("w0"), t0, apart);
        coord.OnPut(src, "h1", Item("w1"), t0, apart);
        ASSERT_EQ(coord.GetStats().waiting_batches, 1u);
        coord.SetClientHost(move_source ? src : other, "h3");
        const auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30,
                                           t0 + std::chrono::seconds(1));
        EXPECT_TRUE(got.batches.empty());
        EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
        EXPECT_EQ(coord.GetStats().deferred_no_candidate, 1u);
    }
}

// A later put of the same constraint that does not know a copy's host keeps
// the host an earlier put gave, so the batch is still placed off it.
TEST(SsdBackupCoordinatorTest, LaterPutKeepsKnownHostOfACopy) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, other{2, 2}, on_other{3, 3}, free_c{4, 4};
    coord.SetClientHost(src, "h1");  // `other`'s host is known only by caller
    coord.OnHeartbeat(on_other, "h2", "ep_o", 0, 1 << 30);
    coord.OnHeartbeat(free_c, "h4", "ep_f", 0, 1 << 30);
    PlacementConstraint with_host, without_host;
    with_host.Add({other, "h2"});
    without_host.Add({other, ""});
    const auto now = SsdBackupCoordinator::Clock::now();
    coord.OnPut(src, "", Item("k0"), now, with_host);
    coord.OnPut(src, "", Item("k1"), now, without_host);  // flushes the batch
    EXPECT_TRUE(
        coord.OnHeartbeat(on_other, "h2", "ep_o", 0, 1 << 30).batches.empty());
    EXPECT_EQ(
        coord.OnHeartbeat(free_c, "h4", "ep_f", 0, 1 << 30).batches.size(), 1u);
    EXPECT_EQ(coord.GetStats().batches_unknown_host, 0u);
}

// Empty PendingSource entries are pruned once flushed and no longer referenced
// by any undelivered queued batch, bounding sources_ under cross-node churn;
// an entry still referenced by an undelivered batch stays until delivered so
// holder loss can requeue it.
TEST(SsdBackupCoordinatorTest, EmptyPendingSourcesArePruned) {
    auto cfg = TestConfig();
    cfg.defer_max_age = std::chrono::seconds(600);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, b{2, 2}, c{3, 3};
    const auto t0 = SsdBackupCoordinator::Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(b, "h2", "ep_b", 0, 1 << 30, t0);
    coord.OnHeartbeat(c, "h3", "ep_c", 0, 1 << 30, t0);

    // Create 20 distinct (src, primary_i) constraints and flush each of them.
    for (uint64_t i = 0; i < 20; ++i) {
        const UUID primary{100 + i, 100 + i};
        coord.SetClientHost(primary, "hp" + std::to_string(i));
        PlacementConstraint apart;
        apart.Add({primary, ""});
        coord.OnPut(src, "", Item("p" + std::to_string(i) + "_0"), t0, apart);
        coord.OnPut(src, "", Item("p" + std::to_string(i) + "_1"), t0, apart);
    }
    EXPECT_EQ(coord.PendingSourceCountForTest(), 20u);

    // While batches sit undelivered in holders' queues, their source_keys stay
    // so RemoveBackupHolder can still requeue them.
    coord.RemoveBackupHolder(b, t0 + std::chrono::seconds(1));
    EXPECT_EQ(coord.GetStats().deferred_removed, 0u);
    EXPECT_EQ(coord.PendingSourceCountForTest(), 20u);

    // Drain every queued batch via heartbeats: once delivered, empty entries
    // are pruned on Maintain.
    auto t = t0 + std::chrono::seconds(2);
    for (int i = 0; i < 10; ++i) {
        (void)coord.OnHeartbeat(c, "h3", "ep_c", 0, 1 << 30, t);
        t += std::chrono::seconds(1);
    }
    coord.Maintain(t);
    EXPECT_EQ(coord.PendingSourceCountForTest(), 0u);
}

// F5: once removed, a client is never offered as a target again.
TEST(SsdBackupCoordinatorTest, RemovedClientNotChosen) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, gone{2, 2}, live{3, 3};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(gone, "h2", "ep_g", 0, 1 << 30);
    coord.OnHeartbeat(live, "h3", "ep_l", 0, 1 << 30);
    coord.RemoveClient(gone);
    for (int i = 0; i < 20; ++i)
        coord.OnPut(src, "", Item("k" + std::to_string(i)));
    size_t got = 0;
    for (int i = 0; i < 5; ++i) {
        got += coord.OnHeartbeat(live, "h3", "ep_l", 0, 1 << 30).batches.size();
    }
    EXPECT_EQ(got, 10u);
}

// R8-Q2: a healthy holder with a backlog (13 batches queued at once, 4
// delivered per 10 s heartbeat, 30 s timeout) gets every batch: the timeout
// starts at delivery, so nothing queued expires and no cooldown starts. If
// the holder stops heartbeating, its queued batches are released after the
// timeout without counting as its timeouts.
TEST(SsdBackupCoordinatorTest, QueuedBacklogTimesOutOnlyAfterDelivery) {
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.task_timeout = std::chrono::seconds(30);
    cfg.candidate_stale_after = std::chrono::hours(1);
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::seconds;
    const UUID src{1, 1}, holder{2, 2}, other{3, 3};
    {
        SsdBackupCoordinator coord(cfg);
        const auto t0 = Clock::now();
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        for (int i = 0; i < 13; ++i) {
            coord.OnPut(src, "", Item("q" + std::to_string(i)), t0);
        }
        ASSERT_EQ(coord.GetStats().batches_dispatched, 13u);
        size_t delivered = 0;
        for (int beat = 1; beat <= 5; ++beat) {
            auto resp = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                                          t0 + seconds(10 * beat));
            for (const auto& b : resp.batches) {
                coord.OnBatchDone(holder, b.batch_id);
            }
            delivered += resp.batches.size();
        }
        EXPECT_EQ(delivered, 13u);
        EXPECT_EQ(coord.GetStats().batches_completed, 13u);
        EXPECT_EQ(coord.GetStats().batches_timed_out, 0u);
        EXPECT_EQ(coord.GetStats().candidates_cooling_down, 0u);
        auto snap = coord.SnapshotForTest(holder);
        ASSERT_TRUE(snap.has_value());
        EXPECT_EQ(snap->inflight_bytes, 0u);
        EXPECT_EQ(snap->queued_batches, 0u);
    }
    {
        SsdBackupCoordinator coord(cfg);
        const auto t0 = Clock::now();
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        for (int i = 0; i < 13; ++i) {
            coord.OnPut(src, "", Item("s" + std::to_string(i)), t0);
        }
        // holder is silent but not stale (candidate_stale_after 1 h) and
        // still registered: nothing it has not received times out, however
        // long another client's heartbeats run.
        coord.OnHeartbeat(other, "h3", "ep3", 0, 1 << 30, t0 + seconds(30));
        coord.OnHeartbeat(other, "h3", "ep3", 0, 1 << 30, t0 + seconds(600));
        EXPECT_EQ(coord.GetStats().batches_timed_out, 0u);
        EXPECT_EQ(coord.GetStats().candidates_cooling_down, 0u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
        auto snap = coord.SnapshotForTest(holder);
        ASSERT_TRUE(snap.has_value());
        EXPECT_EQ(snap->queued_batches, 13u);
        EXPECT_EQ(snap->inflight_bytes, 13u * 100u);
    }
}

// PR #6 review (holder liveness): a client not heard from for
// candidate_stale_after is busy, not gone. Batches it has not received move
// to another client, keep their age and order, and every drop is counted;
// delivered batches keep their task_timeout and count as unconfirmed.
namespace {
using CoordClock = SsdBackupCoordinator::Clock;
using std::chrono::milliseconds;
using std::chrono::seconds;

SsdBackupCoordinator::Config LivenessConfig() {
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.candidate_stale_after = milliseconds(1000);
    cfg.task_timeout = seconds(30);
    cfg.defer_max_age = seconds(600);
    return cfg;
}

std::set<std::string> Keys(const std::vector<BackupBatch>& batches) {
    std::set<std::string> keys;
    for (const auto& b : batches) {
        for (const auto& task : b.tasks) keys.insert(task.key);
    }
    return keys;
}
}  // namespace

// The only candidate is stale: the batch waits and goes to it when it is
// back, instead of being dropped as having no candidate.
TEST(SsdBackupCoordinatorTest, OnlyCandidateStaleWaits) {
    SsdBackupCoordinator coord(LivenessConfig());
    const UUID src{1, 1}, a{2, 2};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("w0"), t0 + seconds(2));
    EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
    EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
    auto got = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0 + seconds(3));
    EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"w0"}));
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
}

// Batches queued on a holder that goes stale move to a healthy one; a late
// ACK of a moved batch from the old holder changes nothing, and the old
// holder does not get them again.
TEST(SsdBackupCoordinatorTest, StaleHolderUndeliveredMoveToHealthy) {
    SsdBackupCoordinator coord(LivenessConfig());
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);  // full: a is picked
    for (int i = 0; i < 3; ++i) {
        coord.OnPut(src, "", Item("m" + std::to_string(i)), t0);
    }
    auto snap_a = coord.SnapshotForTest(a);
    ASSERT_TRUE(snap_a.has_value());
    ASSERT_EQ(snap_a->queued_batches, 3u);
    std::vector<uint64_t> old_ids = snap_a->inflight_batches;
    // a stays silent; Maintain moves its undelivered batches and b picks them.
    coord.Maintain(t0 + seconds(2));
    auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2));
    EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"m0", "m1", "m2"}));
    const auto st = coord.GetStats();
    EXPECT_EQ(st.batches_requeued, 3u);
    EXPECT_EQ(st.objects_requeued, 3u);
    EXPECT_EQ(st.objects_unplaced, 0u);
    snap_a = coord.SnapshotForTest(a);
    ASSERT_TRUE(snap_a.has_value());
    EXPECT_EQ(snap_a->queued_batches, 0u);
    EXPECT_EQ(snap_a->inflight_bytes, 0u);
    auto snap_b = coord.SnapshotForTest(b);
    ASSERT_TRUE(snap_b.has_value());
    EXPECT_EQ(snap_b->inflight_bytes, 300u);  // reserved once, on b only
    for (uint64_t id : old_ids) coord.OnBatchDone(a, id);
    EXPECT_EQ(coord.GetStats().batches_completed, 0u);
    snap_b = coord.SnapshotForTest(b);
    EXPECT_EQ(snap_b->inflight_bytes, 300u);
    EXPECT_TRUE(coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0 + seconds(3))
                    .batches.empty());
    for (const auto& batch : got.batches) coord.OnBatchDone(b, batch.batch_id);
    EXPECT_EQ(coord.GetStats().batches_completed, 3u);
}

// The source goes away while its batches sit on a stale holder: they are
// dropped as removed, not moved.
TEST(SsdBackupCoordinatorTest, SourceRemovedBeforeMoveDropsCounted) {
    SsdBackupCoordinator coord(LivenessConfig());
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
    for (int i = 0; i < 3; ++i) {
        coord.OnPut(src, "", Item("s" + std::to_string(i)), t0);
    }
    coord.RemoveClient(src);
    coord.Maintain(t0 + seconds(2));
    auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2));
    EXPECT_TRUE(got.batches.empty());
    const auto st = coord.GetStats();
    EXPECT_EQ(st.deferred_removed, 3u);
    EXPECT_EQ(st.objects_unplaced, 3u);
    EXPECT_EQ(st.batches_requeued, 0u);
}

// A removed holder: what it received is lost (counted unplaced), what it
// did not receive goes to another client.
TEST(SsdBackupCoordinatorTest, RemovedHolderDeliveredLostUndeliveredMoved) {
    auto cfg = LivenessConfig();
    cfg.max_batches_per_heartbeat = 1;
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
    coord.OnPut(src, "", Item("d0"), t0);
    coord.OnPut(src, "", Item("u0"), t0);
    auto first = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    ASSERT_EQ(Keys(first.batches), (std::set<std::string>{"d0"}));
    coord.RemoveClient(a);
    auto st = coord.GetStats();
    EXPECT_EQ(st.inflight_removed, 1u);
    EXPECT_EQ(st.objects_unplaced, 1u);
    EXPECT_EQ(st.batches_requeued, 1u);
    auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(1));
    EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"u0"}));
    EXPECT_FALSE(coord.SnapshotForTest(a).has_value());
}

// RemoveBackupHolder (SSD unmounted, DRAM still up) treats the client's
// held batches as RemoveClient does, but keeps the batches it is the source
// of -- waiting and still forming -- and its host for later ones.
TEST(SsdBackupCoordinatorTest, RemoveBackupHolderKeepsSourceWork) {
    for (const bool full_removal : {false, true}) {
        SCOPED_TRACE(full_removal ? "RemoveClient" : "RemoveBackupHolder");
        auto cfg = LivenessConfig();
        cfg.batch_keys = 2;
        cfg.batch_max_age = seconds(5);
        cfg.max_batches_per_heartbeat = 1;
        SsdBackupCoordinator coord(cfg);
        // x: hybrid client, holder for other's backups and a source itself.
        const UUID x{1, 1}, other{2, 2}, y{3, 3};
        const auto t0 = CoordClock::now();
        coord.SetClientHost(x, "h1");
        coord.SetClientHost(other, "h2");
        coord.OnHeartbeat(x, "h1", "ep_x", 0, 1 << 30, t0);
        coord.OnHeartbeat(y, "h3", "ep_y", 99, 100, t0);  // full: busy
        // Held by x: one batch delivered, one still queued.
        coord.OnPut(other, "", Item("d0"), t0);
        coord.OnPut(other, "", Item("d1"), t0);
        coord.OnPut(other, "", Item("u0"), t0);
        coord.OnPut(other, "", Item("u1"), t0);
        auto first = coord.OnHeartbeat(x, "h1", "ep_x", 0, 1 << 30, t0);
        ASSERT_EQ(Keys(first.batches), (std::set<std::string>{"d0", "d1"}));
        // Sourced from x: a full batch waiting for room, one key forming.
        coord.OnPut(x, "", Item("w0"), t0);
        coord.OnPut(x, "", Item("w1"), t0);
        coord.OnPut(x, "", Item("f0"), t0);

        if (full_removal) {
            coord.RemoveClient(x, t0 + milliseconds(1));
        } else {
            coord.RemoveBackupHolder(x, t0 + milliseconds(1));
        }
        EXPECT_FALSE(coord.SnapshotForTest(x).has_value());
        auto st = coord.GetStats();
        EXPECT_EQ(st.inflight_removed, 1u);
        EXPECT_EQ(st.batches_requeued, 1u);
        EXPECT_EQ(st.deferred_removed, full_removal ? 2u : 0u);

        // y gets room; x sends no more backup heartbeats. Ack as we go.
        std::set<std::string> placed;
        auto drain_y = [&](CoordClock::time_point now) {
            for (int i = 0; i < 4; ++i) {
                auto resp = coord.OnHeartbeat(y, "h3", "ep_y", 0, 1 << 30, now);
                for (const auto& b : resp.batches) {
                    for (const auto& t : b.tasks) placed.insert(t.key);
                    coord.OnBatchDone(y, b.batch_id);
                }
            }
        };
        drain_y(t0 + milliseconds(500));
        coord.Maintain(t0 + seconds(6));
        drain_y(t0 + seconds(6));  // f0 flushed by age
        // A later re-protection from x's DRAM, with no host passed.
        const auto unknown_before = coord.GetStats().batches_unknown_host;
        coord.OnPut(x, "", Item("r0"), t0 + seconds(6));
        coord.OnPut(x, "", Item("r1"), t0 + seconds(6));
        drain_y(t0 + seconds(6) + milliseconds(500));
        if (full_removal) {
            EXPECT_EQ(placed, (std::set<std::string>{"u0", "u1"}));
            EXPECT_EQ(coord.GetStats().batches_unknown_host,
                      unknown_before + 1);
        } else {
            EXPECT_EQ(placed, (std::set<std::string>{"u0", "u1", "w0", "w1",
                                                     "f0", "r0", "r1"}));
            EXPECT_EQ(coord.GetStats().batches_unknown_host, unknown_before);
        }
    }
}

// Moving a batch does not reset its age: it expires defer_max_age after it
// was first queued.
TEST(SsdBackupCoordinatorTest, MovedBatchKeepsItsAge) {
    auto cfg = LivenessConfig();
    cfg.defer_max_age = seconds(10);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2}, b{3, 3}, c{4, 4};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
    coord.OnHeartbeat(c, "h4", "ep_c", 99, 100, t0);
    coord.OnPut(src, "", Item("g0"), t0);
    // Maintain moves the stale batch at t0+1.5 s; a and b are stale, so the
    // batch waits instead of being placed.
    coord.Maintain(t0 + milliseconds(1500));
    coord.OnHeartbeat(c, "h4", "ep_c", 99, 100, t0 + milliseconds(1500));
    auto st = coord.GetStats();
    EXPECT_EQ(st.batches_requeued, 1u);
    EXPECT_EQ(st.waiting_batches, 1u);
    // 11 s after the first queueing (9.5 s after the move): expired.
    coord.Maintain(t0 + seconds(11));
    auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(11));
    EXPECT_TRUE(got.batches.empty());
    st = coord.GetStats();
    EXPECT_EQ(st.deferred_expired, 1u);
    EXPECT_EQ(st.objects_unplaced, 1u);
}

// Re-review P2 #1: a queued batch on a holder also respects defer_max_age when
// that holder itself heartbeats first (not only when a third party drives
// RequeueUndelivered first).
TEST(SsdBackupCoordinatorTest, QueuedBatchExpiresOnOwnHolderHeartbeat) {
    auto cfg = LivenessConfig();
    cfg.defer_max_age = seconds(10);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("q0", 100), t0);
    // Holder `a` itself heartbeats at t0 + 11 s (past defer_max_age = 10 s):
    // must expire instead of being delivered, and release its reservation.
    auto got = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0 + seconds(11));
    EXPECT_TRUE(got.batches.empty());
    const auto st = coord.GetStats();
    EXPECT_EQ(st.deferred_expired, 1u);
    EXPECT_EQ(st.batches_unplaced, 1u);
    EXPECT_EQ(st.objects_unplaced, 1u);
    auto snap = coord.SnapshotForTest(a);
    ASSERT_TRUE(snap.has_value());
    EXPECT_EQ(snap->inflight_bytes, 0u);
    EXPECT_EQ(snap->queued_batches, 0u);
}

// Re-review P2 #2: a batch exceeding max_inflight_bytes_per_client can never
// fit any client and must not be deferred as busy when candidates are stale or
// cooling down (otherwise it clogs the waiting queue and causes valid batches
// to overflow).
TEST(SsdBackupCoordinatorTest, OversizedBatchNotDeferredWhenCandidateStale) {
    auto cfg = LivenessConfig();
    cfg.max_inflight_bytes_per_client = 100;
    cfg.max_deferred_tasks_total = 1;
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    // At t0 + 2 s, `a` is stale (> 1 s). A 101 B batch exceeds the 100 B
    // inflight cap and must be dropped immediately, leaving the waiting slot
    // free for a valid 100 B batch.
    coord.OnPut(src, "", Item("too_big", 101), t0 + seconds(2));
    coord.OnPut(src, "", Item("fits", 100), t0 + seconds(2));
    const auto st = coord.GetStats();
    EXPECT_EQ(st.batches_unplaced, 1u);
    EXPECT_EQ(st.objects_unplaced, 1u);
    EXPECT_EQ(st.deferred_overflow, 0u);
    EXPECT_EQ(st.waiting_batches, 1u);
    auto got = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0 + seconds(3));
    EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"fits"}));
}

// Re-review P2 #1 (round 2): an oversized batch arriving while its source
// already has a waiting batch must still be dropped immediately rather than
// entering the deferred queue and causing subsequent valid batches to overflow.
TEST(SsdBackupCoordinatorTest, OversizedBatchNotDeferredBehindWaitingBatch) {
    auto cfg = LivenessConfig();
    cfg.max_inflight_bytes_per_client = 100;
    cfg.max_deferred_tasks_total = 2;
    cfg.max_batches_per_heartbeat = 10;
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    // Fill a's inflight budget (100 B), then queue one valid waiting batch.
    coord.OnPut(src, "", Item("in0", 100), t0);
    coord.OnPut(src, "", Item("w0", 100), t0);
    // Source now has a waiting batch; an oversized 101 B batch must be dropped
    // immediately so the second waiting slot stays free for valid batch w1.
    coord.OnPut(src, "", Item("too_big", 101), t0);
    coord.OnPut(src, "", Item("w1", 100), t0);
    const auto st = coord.GetStats();
    EXPECT_EQ(st.batches_unplaced, 1u);
    EXPECT_EQ(st.objects_unplaced, 1u);
    EXPECT_EQ(st.deferred_overflow, 0u);
    EXPECT_EQ(st.waiting_batches, 2u);
}

// Re-review P2 #2 (round 2): with defer_max_age == 0, requeuing a stale
// holder's undelivered batch must see inflight capacity freed by another
// holder's timed-out delivered batch in the same heartbeat, regardless of
// holder registration order.
TEST(SsdBackupCoordinatorTest,
     ZeroDeferRequeueSeesExpiredCapacityRegardlessOfOrder) {
    for (bool flip : {false, true}) {
        auto cfg = LivenessConfig();
        cfg.defer_max_age = milliseconds(0);
        cfg.candidate_stale_after = seconds(1);
        cfg.task_timeout = seconds(2);
        cfg.max_inflight_bytes_per_client = 100;
        cfg.max_consecutive_timeouts = 10;
        SsdBackupCoordinator coord(cfg);
        const UUID src{1, 1};
        const UUID a = flip ? UUID{200, 200} : UUID{2, 2};
        const UUID b = flip ? UUID{2, 2} : UUID{200, 200};
        const auto t0 = CoordClock::now();
        coord.SetClientHost(src, "h1");
        // Register b first (or a first when flipped) and deliver a 100 B batch
        // to b so b's inflight budget is full until task_timeout (t0 + 2 s).
        if (!flip) {
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        } else {
            coord.OnHeartbeat(a, "h2", "ep_a", 99, 100, t0);
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        }
        coord.OnPut(src, "", Item("on_b", 100), t0);
        auto b_deliv = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        ASSERT_EQ(Keys(b_deliv.batches), (std::set<std::string>{"on_b"}));
        // Now a is free while b is full; queue one undelivered batch on a.
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("on_a", 100), t0);
        // At t0 + 1 s (before task_timeout = 2 s): b stays alive with a
        // fresh heartbeat while its delivered batch is still in flight. At
        // t0 + 2 s: b's delivered batch times out AND a is stale (> 1 s).
        // Maintain must expire b's timed-out batch before requeuing a's
        // undelivered batch, so "on_a" moves to b cleanly in both orders.
        EXPECT_TRUE(
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(1))
                .batches.empty());
        coord.Maintain(t0 + seconds(2));
        auto got =
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"on_a"}))
            << "flip=" << flip;
        EXPECT_EQ(coord.GetStats().objects_unplaced, 0u) << "flip=" << flip;
    }
}

// Re-review P2 (round 3): expired deferred batches must be purged before
// RequeueUndelivered puts a live batch back into the deferred queue, so an
// already-expired waiting batch does not occupy the slot and cause the live
// batch to overflow.
TEST(SsdBackupCoordinatorTest, ExpiredDeferredFreedBeforeStaleRequeue) {
    auto cfg = LivenessConfig();
    cfg.defer_max_age = seconds(10);
    cfg.candidate_stale_after = seconds(1);
    cfg.max_inflight_bytes_per_client = 100;
    cfg.max_deferred_tasks_total = 1;
    SsdBackupCoordinator coord(cfg);
    const UUID src1{1, 1}, src2{2, 2}, a{3, 3}, b{4, 4};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src1, "h1");
    coord.SetClientHost(src2, "h2");
    coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0);
    // Fill a's inflight with src1's first batch, deliver it to a at t0 (still
    // un-ACKed so a's inflight stays full), then put a second batch from src1
    // into the 1-slot deferred queue at t0.
    coord.OnPut(src1, "", Item("in_a", 100), t0);
    auto a_deliv = coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0);
    ASSERT_EQ(Keys(a_deliv.batches), (std::set<std::string>{"in_a"}));
    coord.OnPut(src1, "", Item("old_wait", 100), t0);
    ASSERT_EQ(coord.GetStats().waiting_batches, 1u);
    // At t0 + 2 s, b joins on h1 (same host as src1, so old_wait cannot move
    // to b) and takes a live batch from src2 (on h2, since = t0 + 2 s).
    coord.OnHeartbeat(b, "h1", "ep_b", 0, 1 << 30, t0 + seconds(2));
    coord.OnPut(src2, "", Item("live_on_b", 100), t0 + seconds(2));
    ASSERT_EQ(coord.GetStats().waiting_batches, 1u);  // old_wait still waiting
    // Release a's inflight right before t0 + 11 s (OnBatchDone does not run
    // RetryAllDeferred). At t0 + 11 s:
    // - old_wait is 11 s old (expired >= 10 s), occupying the 1 deferred slot;
    // - live_on_b is 9 s old (valid), queued on stale b (9 s > 1 s);
    // - a heartbeats free.
    // old_wait must expire BEFORE live_on_b is requeued so live_on_b does not
    // hit deferred_overflow and is delivered to a.
    coord.OnBatchDone(a, a_deliv.batches[0].batch_id);
    coord.Maintain(t0 + seconds(11));
    auto got = coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0 + seconds(11));
    EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"live_on_b"}));
    const auto st = coord.GetStats();
    EXPECT_EQ(st.deferred_expired, 1u);
    EXPECT_EQ(st.deferred_overflow, 0u);
    EXPECT_EQ(st.objects_unplaced, 1u);
}

// Re-review P2 (round 4): RemoveClient must also expire aged deferred batches
// and timed-out inflight reservations on remaining holders before re-queueing
// the removed holder's undelivered work (both with defer_max_age > 0 and == 0).
TEST(SsdBackupCoordinatorTest, RemoveClientExpiresBeforeRequeue) {
    // Case 1: defer_max_age > 0 — an expired deferred batch occupying the only
    // waiting slot must be purged before the removed holder's live batch is
    // re-queued, preventing false deferred_overflow.
    {
        auto cfg = LivenessConfig();
        cfg.defer_max_age = seconds(10);
        cfg.candidate_stale_after = seconds(60);
        cfg.max_inflight_bytes_per_client = 100;
        cfg.max_deferred_tasks_total = 1;
        SsdBackupCoordinator coord(cfg);
        const UUID src1{1, 1}, src2{2, 2}, a{3, 3}, b{4, 4};
        const auto t0 = CoordClock::now();
        coord.SetClientHost(src1, "h1");
        coord.SetClientHost(src2, "h2");
        coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0);
        coord.OnPut(src1, "", Item("in_a", 100), t0);
        auto a_deliv = coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0);
        ASSERT_EQ(Keys(a_deliv.batches), (std::set<std::string>{"in_a"}));
        coord.OnPut(src1, "", Item("old_wait", 100), t0);
        ASSERT_EQ(coord.GetStats().waiting_batches, 1u);
        coord.OnHeartbeat(b, "h1", "ep_b", 0, 1 << 30, t0 + seconds(2));
        coord.OnPut(src2, "", Item("live_on_b", 100), t0 + seconds(2));
        // At t0 + 11 s: old_wait is expired (11 s >= 10 s), live_on_b is 9 s
        // old. Removing b must expire old_wait first so live_on_b enters the
        // waiting queue cleanly instead of overflowing.
        coord.RemoveClient(b, t0 + seconds(11));
        const auto st = coord.GetStats();
        EXPECT_EQ(st.deferred_expired, 1u);
        EXPECT_EQ(st.deferred_overflow, 0u);
        EXPECT_EQ(st.waiting_batches, 1u);
        coord.OnBatchDone(a, a_deliv.batches[0].batch_id);
        auto got =
            coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0 + seconds(11));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"live_on_b"}));
    }
    // Case 2: defer_max_age == 0 — another holder's timed-out delivered batch
    // must be expired before RemoveClient immediately re-places the removed
    // holder's undelivered batch onto it.
    {
        auto cfg = LivenessConfig();
        cfg.defer_max_age = milliseconds(0);
        cfg.candidate_stale_after = seconds(60);
        cfg.task_timeout = seconds(2);
        cfg.max_inflight_bytes_per_client = 100;
        cfg.max_consecutive_timeouts = 10;
        SsdBackupCoordinator coord(cfg);
        const UUID src{1, 1}, a{2, 2}, b{3, 3};
        const auto t0 = CoordClock::now();
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("on_b", 100), t0);
        auto b_deliv = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        ASSERT_EQ(Keys(b_deliv.batches), (std::set<std::string>{"on_b"}));
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("on_a", 100), t0);
        // At t0 + 2 s: b's delivered batch has timed out, and a is removed.
        // RemoveClient must expire b's timed-out reservation before re-placing
        // on_a onto b.
        coord.RemoveClient(a, t0 + seconds(2));
        EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
        auto got =
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"on_a"}));
    }
}

// A moved batch is ordered by its age among the source's waiting batches,
// and the waiting limits apply to it (overflow is counted).
TEST(SsdBackupCoordinatorTest, MovedBatchesKeepOrderAndRespectLimits) {
    auto cfg = LivenessConfig();
    cfg.max_deferred_tasks_total = 2;
    cfg.max_batches_per_heartbeat = 10;
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
    coord.OnPut(src, "", Item("o0"), t0);  // queued on a
    coord.OnPut(src, "", Item("o1"), t0);  // queued on a
    // Maintain runs at t0+2 s while b is still full: o0, o1 come back (room
    // for two waiting tasks), and a newer one waits behind them.
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0 + seconds(2));
    coord.Maintain(t0 + seconds(2));
    coord.OnPut(src, "", Item("o2"), t0 + seconds(2));
    auto st = coord.GetStats();
    EXPECT_EQ(st.batches_requeued, 2u);
    EXPECT_EQ(st.deferred_overflow, 1u);  // o2: the waiting limit is full
    EXPECT_EQ(st.objects_unplaced, 1u);
    auto got = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(3));
    ASSERT_EQ(got.batches.size(), 2u);
    EXPECT_EQ(got.batches[0].tasks[0].key, "o0");  // oldest first
    EXPECT_EQ(got.batches[1].tasks[0].key, "o1");
}

// defer_max_age 0: normal dispatch is unaffected; a moved batch is placed at
// once if it can be, else dropped and counted.
TEST(SsdBackupCoordinatorTest, MoveWithoutWaitingQueue) {
    auto cfg = LivenessConfig();
    cfg.defer_max_age = milliseconds(0);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = CoordClock::now();
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("n0"), t0);
        auto got = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"n0"}));
    }
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
        coord.OnPut(src, "", Item("n1"), t0);
        // b refreshes liveness and capacity first; Maintain then moves a's
        // stale batch onto b.
        EXPECT_TRUE(
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2))
                .batches.empty());
        coord.Maintain(t0 + seconds(2));
        auto got =
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"n1"}));
        EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
    }
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
        coord.OnPut(src, "", Item("n2"), t0);
        // b still full: nowhere to go and no waiting allowed.
        coord.Maintain(t0 + seconds(2));
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0 + seconds(2));
        const auto st = coord.GetStats();
        EXPECT_EQ(st.batches_requeued, 1u);
        EXPECT_EQ(st.objects_unplaced, 1u);
        EXPECT_EQ(st.waiting_batches, 0u);
    }
    {
        // TB4: With defer_max_age == 0, if Maintain runs after a goes stale
        // and BEFORE b reports freed capacity, the batch is dropped best-effort
        // and is not resurrected once b recovers.
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
        coord.OnPut(src, "", Item("n3"), t0);
        // b stays alive at t0 + 900 ms but is still full.
        EXPECT_TRUE(
            coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0 + milliseconds(900))
                .batches.empty());
        // At t0 + 1500 ms: a is stale (> 1 s), Maintain requeues and drops.
        coord.Maintain(t0 + milliseconds(1500));
        EXPECT_EQ(coord.GetStats().batches_requeued, 1u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
        EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
        // At t0 + 1600 ms: b recovers capacity, but the dropped batch is gone.
        auto recovered = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30,
                                           t0 + milliseconds(1600));
        EXPECT_TRUE(recovered.batches.empty());
        // Another Maintain must not double-count or leave stale reservations.
        coord.Maintain(t0 + milliseconds(2000));
        EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
        EXPECT_EQ(coord.SnapshotForTest(a)->inflight_bytes, 0u);
        EXPECT_EQ(coord.SnapshotForTest(a)->queued_batches, 0u);
    }
}

// One holder whose rounds take 45 s (> 30 s stale and timeout): delivered
// batches time out (unconfirmed, the documented boundary), but nothing
// queued on it is dropped and every batch is delivered.
TEST(SsdBackupCoordinatorTest, SlowRoundsLoseNoQueuedBatch) {
    auto cfg = LivenessConfig();
    cfg.candidate_stale_after = seconds(30);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2};
    const auto t0 = CoordClock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    for (int i = 0; i < 13; ++i) {
        coord.OnPut(src, "", Item("r" + std::to_string(i)), t0);
    }
    std::set<std::string> delivered;
    std::vector<uint64_t> previous;
    for (int round = 1; round <= 6; ++round) {
        auto resp = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30,
                                      t0 + seconds(45 * round));
        for (uint64_t id : previous) coord.OnBatchDone(a, id);  // late
        previous.clear();
        for (const auto& b : resp.batches) {
            previous.push_back(b.batch_id);
            for (const auto& task : b.tasks) delivered.insert(task.key);
        }
    }
    EXPECT_EQ(delivered.size(), 13u);
    const auto st = coord.GetStats();
    EXPECT_EQ(st.objects_unplaced, 0u);
    EXPECT_GT(st.objects_unconfirmed, 0u);
    EXPECT_EQ(st.objects_unconfirmed, st.batches_timed_out);
}

// R1-F07: a timed-out reservation is released before aged batches are
// flushed in the same heartbeat, so the freed capacity is used.
TEST(SsdBackupCoordinatorTest, ExpiredReservationFreedBeforeAgedFlush) {
    auto cfg = TestConfig();
    cfg.batch_keys = 100;
    cfg.batch_bytes = 1000;
    cfg.max_inflight_bytes_per_client = 1000;
    cfg.task_timeout = std::chrono::milliseconds(30);
    cfg.batch_max_age = std::chrono::milliseconds(10);
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.max_consecutive_timeouts = 100;
    SsdBackupCoordinator coord(cfg);
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    const auto t0 = Clock::now();
    const UUID src{1, 1}, holder{2, 2};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep_h", 0, 1 << 30, t0);
    // 10 x 100 bytes reach batch_bytes: one 1000-byte batch fills the limit.
    for (int i = 0; i < 10; ++i) {
        coord.OnPut(src, "", Item("old" + std::to_string(i)), t0);
    }
    ASSERT_EQ(
        coord.OnHeartbeat(holder, "h2", "ep_h", 0, 1 << 30, t0).batches.size(),
        1u);  // never acknowledged
    // A 500-byte partial batch that is due by age at the same heartbeat in
    // which the old reservation times out.
    coord.OnPut(src, "", Item("new", 500), t0 + milliseconds(20));
    const auto unplaced = coord.GetStats().batches_unplaced;
    coord.Maintain(t0 + milliseconds(31));
    auto resp = coord.OnHeartbeat(holder, "h2", "ep_h", 0, 1 << 30,
                                  t0 + milliseconds(31));
    EXPECT_EQ(coord.GetStats().batches_timed_out, 1u);
    EXPECT_EQ(coord.GetStats().batches_unplaced, unplaced);
    ASSERT_EQ(resp.batches.size(), 1u);
    ASSERT_EQ(resp.batches[0].tasks.size(), 1u);
    EXPECT_EQ(resp.batches[0].tasks[0].key, "new");
}

// CFG-07 (master side): signs, garbage, overflow and over-long durations
// fall back to the defaults instead of wrapping into huge or negative values.
TEST(SsdBackupConfigTest, CoordinatorNumericBoundaries) {
    const char* vars[] = {
        "MC_SSD_BACKUP_BATCH_BYTES", "MC_SSD_BACKUP_BATCH_KEYS",
        "MC_SSD_BACKUP_BATCH_MAX_AGE_MS", "MC_SSD_BACKUP_TASK_TIMEOUT_MS",
        "MC_SSD_BACKUP_MAX_INFLIGHT_BYTES"};
    const SsdBackupCoordinator::Config d;
    for (const char* bad : {"-1", "abc", "1x", "+5", "18446744073709551616"}) {
        SCOPED_TRACE(bad);
        for (const char* v : vars) setenv(v, bad, 1);
        const auto c = SsdBackupCoordinator::Config::FromEnvironment();
        EXPECT_EQ(c.batch_bytes, d.batch_bytes);
        EXPECT_EQ(c.batch_keys, d.batch_keys);
        EXPECT_EQ(c.batch_max_age, d.batch_max_age);
        EXPECT_EQ(c.task_timeout, d.task_timeout);
        EXPECT_EQ(c.max_inflight_bytes_per_client,
                  d.max_inflight_bytes_per_client);
    }
    for (const char* v : vars) unsetenv(v);
    setenv("MC_SSD_BACKUP_BATCH_KEYS", "4294967296", 1);  // > uint32
    EXPECT_EQ(SsdBackupCoordinator::Config::FromEnvironment().batch_keys,
              d.batch_keys);
    setenv("MC_SSD_BACKUP_BATCH_KEYS", "0", 1);
    EXPECT_EQ(SsdBackupCoordinator::Config::FromEnvironment().batch_keys, 1u);
    unsetenv("MC_SSD_BACKUP_BATCH_KEYS");
    setenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS", "86400001", 1);  // > 24 h
    EXPECT_EQ(SsdBackupCoordinator::Config::FromEnvironment().task_timeout,
              d.task_timeout);
    setenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS", "45000", 1);
    EXPECT_EQ(SsdBackupCoordinator::Config::FromEnvironment().task_timeout,
              std::chrono::milliseconds(45000));
    unsetenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS");
}

// MST-05: a batch is cut exactly at batch_keys / batch_bytes, and a single
// object larger than batch_bytes is sent alone.
TEST(SsdBackupCoordinatorTest, BatchThresholdBoundaries) {
    auto cfg = TestConfig();
    cfg.batch_keys = 3;
    cfg.batch_bytes = 1000;
    cfg.max_batches_per_heartbeat = 100;
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30);
    auto drain = [&] {
        return coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30).batches;
    };
    // Keys: N-1 = 2 items stay pending, the Nth cuts a batch of 3.
    coord.OnPut(src, "", Item("k0", 10));
    coord.OnPut(src, "", Item("k1", 10));
    EXPECT_TRUE(drain().empty());
    coord.OnPut(src, "", Item("k2", 10));
    auto b = drain();
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks.size(), 3u);
    coord.OnBatchDone(holder, b[0].batch_id);
    // Bytes: 999 pending, +1 reaches 1000 exactly.
    coord.OnPut(src, "", Item("b0", 999));
    EXPECT_TRUE(drain().empty());
    coord.OnPut(src, "", Item("b1", 1));
    b = drain();
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks.size(), 2u);
    coord.OnBatchDone(holder, b[0].batch_id);
    // One object above batch_bytes goes out on its own.
    coord.OnPut(src, "", Item("big", 1500));
    b = drain();
    ASSERT_EQ(b.size(), 1u);
    ASSERT_EQ(b[0].tasks.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "big");
}

// MST-09: duplicate, unknown and late ACKs change nothing twice; the
// reservation never goes negative and the client stays usable.
TEST(SsdBackupCoordinatorTest, DuplicateUnknownAndLateAcks) {
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 150;
    cfg.task_timeout = std::chrono::milliseconds(30);
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.max_consecutive_timeouts = 100;
    SsdBackupCoordinator coord(cfg);
    using Clock = SsdBackupCoordinator::Clock;
    const auto t0 = Clock::now();
    const UUID src{1, 1}, holder{2, 2};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("a", 100), t0);
    auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    coord.OnBatchDone(holder, b[0].batch_id);
    coord.OnBatchDone(holder, b[0].batch_id);       // duplicate
    coord.OnBatchDone(holder, b[0].batch_id + 99);  // unknown batch
    coord.OnBatchDone(UUID{9, 9}, b[0].batch_id);   // unknown client
    EXPECT_EQ(coord.GetStats().batches_completed, 1u);
    // Full 100 bytes of 150 were released: another 100-byte batch fits.
    coord.OnPut(src, "", Item("b", 100), t0);
    b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    // It times out; the late ACK afterwards is ignored.
    const auto later = t0 + std::chrono::milliseconds(50);
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, later);
    EXPECT_EQ(coord.GetStats().batches_timed_out, 1u);
    coord.OnBatchDone(holder, b[0].batch_id);
    EXPECT_EQ(coord.GetStats().batches_completed, 1u);
    // Nothing is left reserved: a new 100-byte batch is still placed.
    coord.OnPut(src, "", Item("c", 100), later);
    EXPECT_EQ(
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, later).batches.size(),
        1u);
}

// MST-05: bytes crossing the threshold (999 + 2 >= 1000) cut one batch with
// both tasks, in order, nothing lost or duplicated; a single object above
// the per-client inflight limit (batch_keys = 1) is counted +1 batch / +1
// object and a later small object is placed normally.
TEST(SsdBackupCoordinatorTest, ByteCrossingAndOversizedSingleton) {
    using Clock = SsdBackupCoordinator::Clock;
    const auto t0 = Clock::now();
    const UUID src{1, 1}, holder{2, 2};
    {
        auto cfg = TestConfig();
        cfg.batch_keys = 100;
        cfg.batch_bytes = 1000;
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("c0", 999), t0);
        EXPECT_TRUE(coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0)
                        .batches.empty());
        coord.OnPut(src, "", Item("c1", 2), t0);
        auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
        ASSERT_EQ(b.size(), 1u);
        ASSERT_EQ(b[0].tasks.size(), 2u);
        EXPECT_EQ(b[0].tasks[0].key, "c0");
        EXPECT_EQ(b[0].tasks[0].size, 999);
        EXPECT_EQ(b[0].tasks[1].key, "c1");
        EXPECT_EQ(b[0].tasks[1].size, 2);
        EXPECT_TRUE(coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0)
                        .batches.empty());
    }
    {
        auto cfg = TestConfig();
        cfg.batch_keys = 1;
        cfg.max_inflight_bytes_per_client = 10000;
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("big", 10001), t0);
        EXPECT_EQ(coord.GetStats().batches_dispatched, 0u);
        EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
        EXPECT_TRUE(coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0)
                        .batches.empty());
        coord.OnPut(src, "", Item("small", 100), t0);
        auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
        ASSERT_EQ(b.size(), 1u);
        ASSERT_EQ(b[0].tasks.size(), 1u);
        EXPECT_EQ(b[0].tasks[0].key, "small");
    }
}

// MST-05: N+1 keys give one full batch plus a pending one; each batch keeps
// its tasks' identity (key, size, version) and put order. Then a three-key
// batch whose total exceeds the inflight limit (one 20000-byte object plus
// two padding objects) is rejected as a whole: +1 batch, +3 objects.
TEST(SsdBackupCoordinatorTest, BatchIdentityOrderAndOversizedBatchCount) {
    auto cfg = TestConfig();
    cfg.batch_keys = 3;
    cfg.batch_bytes = 1ULL << 40;
    cfg.max_inflight_bytes_per_client = 10000;
    cfg.max_batches_per_heartbeat = 100;
    cfg.batch_max_age = std::chrono::milliseconds(100);
    SsdBackupCoordinator coord(cfg);
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    const auto t0 = Clock::now();
    const UUID src{1, 1}, holder{2, 2};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
    for (int i = 0; i < 4; ++i) {  // N + 1 = 4
        BackupTaskItem it = Item("k" + std::to_string(i), 10 + i);
        it.version = 100 + i;
        coord.OnPut(src, "", it, t0);
    }
    auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    ASSERT_EQ(b[0].tasks.size(), 3u);
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(b[0].tasks[i].key, "k" + std::to_string(i));
        EXPECT_EQ(b[0].tasks[i].size, 10 + i);
        EXPECT_EQ(b[0].tasks[i].version, 100 + i);
    }
    EXPECT_EQ(b[0].source_client_id, src);
    // The (N+1)th waits for its age, then goes out alone, unchanged.
    coord.Maintain(t0 + milliseconds(100));
    b = coord
            .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0 + milliseconds(100))
            .batches;
    ASSERT_EQ(b.size(), 1u);
    ASSERT_EQ(b[0].tasks.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "k3");
    EXPECT_EQ(b[0].tasks[0].version, 103);
    // Oversized singleton: no client can take it.
    const auto before = coord.GetStats();
    auto huge = Item("huge", 20000);
    coord.OnPut(src, "", huge, t0);
    coord.OnPut(src, "", Item("pad1"), t0);
    coord.OnPut(src, "", Item("pad2"), t0);
    EXPECT_EQ(coord.GetStats().batches_unplaced, before.batches_unplaced + 1);
    EXPECT_EQ(coord.GetStats().objects_unplaced, before.objects_unplaced + 3);
}

// MST-06: a partial batch is dispatched when its oldest item reaches
// batch_max_age (not before), and items added meanwhile join it.
TEST(SsdBackupCoordinatorTest, AgedPartialBatchBoundary) {
    auto cfg = TestConfig();
    cfg.batch_keys = 100;
    cfg.batch_max_age = std::chrono::milliseconds(100);
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    const auto t0 = Clock::now();
    const UUID src{1, 1}, holder{2, 2};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("a"), t0);
    coord.OnPut(src, "", Item("b"), t0 + milliseconds(50));
    coord.Maintain(t0 + milliseconds(99));
    EXPECT_TRUE(
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0 + milliseconds(99))
            .batches.empty());
    coord.Maintain(t0 + milliseconds(100));
    auto b =
        coord
            .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0 + milliseconds(100))
            .batches;
    ASSERT_EQ(b.size(), 1u);
    ASSERT_EQ(b[0].tasks.size(), 2u);
    EXPECT_EQ(b[0].tasks[0].key, "a");
    EXPECT_EQ(b[0].tasks[1].key, "b");
    // Later than the age: still exactly one batch, nothing left behind.
    coord.Maintain(t0 + milliseconds(500));
    EXPECT_TRUE(
        coord
            .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0 + milliseconds(500))
            .batches.empty());
}

// TB9: next_flush_time_ tracks the earliest forming-batch deadline across
// multiple sources, handles early full-batch flushes without missing later
// sources, and honors earlier oldest_put values preserved on task migration.
TEST(SsdBackupCoordinatorTest, NextFlushTimeTracksMultipleSourcesAndMigration) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 2;
    cfg.batch_max_age = milliseconds(100);
    cfg.defer_max_age = std::chrono::seconds(60);
    cfg.candidate_stale_after = std::chrono::hours(1);
    const UUID src_a{1, 1}, src_b{2, 2}, holder{3, 3};
    const auto t0 = Clock::now();

    // Scenario 1: two sources with staggered deadlines (100 ms and 150 ms).
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src_a, "h1");
        coord.SetClientHost(src_b, "h2");
        coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30, t0);
        coord.OnPut(src_a, "", Item("a0"), t0);
        coord.OnPut(src_b, "", Item("b0"), t0 + milliseconds(50));

        coord.Maintain(t0 + milliseconds(99));
        EXPECT_EQ(coord.GetStats().batches_dispatched, 0u);

        coord.Maintain(t0 + milliseconds(100));
        EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);
        auto got = coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30,
                                     t0 + milliseconds(100));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"a0"}));

        coord.Maintain(t0 + milliseconds(149));
        EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);

        coord.Maintain(t0 + milliseconds(150));
        EXPECT_EQ(coord.GetStats().batches_dispatched, 2u);
        got = coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30,
                                t0 + milliseconds(150));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"b0"}));
    }

    // Scenario 2: earlier source A flushes early by reaching batch_keys; later
    // source B still flushes right on its own deadline.
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src_a, "h1");
        coord.SetClientHost(src_b, "h2");
        coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30, t0);
        coord.OnPut(src_a, "", Item("a0"), t0);
        coord.OnPut(src_b, "", Item("b0"), t0 + milliseconds(50));
        coord.OnPut(src_a, "", Item("a1"), t0 + milliseconds(60));  // full
        EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);

        coord.Maintain(t0 + milliseconds(100));  // A's original deadline
        EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);

        coord.Maintain(t0 + milliseconds(150));  // B's deadline
        EXPECT_EQ(coord.GetStats().batches_dispatched, 2u);
        auto got = coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30,
                                     t0 + milliseconds(150));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"a0", "a1", "b0"}));
    }

    // Scenario 3: task migrates from src_a (put at t0) into src_b (which
    // already has a later item from t0 + 80 ms); next_flush_time_ must pull
    // forward to t0 + 100 ms.
    {
        auto c = cfg;
        c.batch_keys = 3;
        SsdBackupCoordinator coord(c);
        coord.SetClientHost(src_a, "h1");
        coord.SetClientHost(src_b, "h2");
        coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30, t0);
        auto mig = Item("mig");
        mig.version = 7;
        coord.OnPut(src_a, "", mig, t0);
        coord.OnPut(src_b, "", Item("b_late"), t0 + milliseconds(80));
        // Migrate "mig" (oldest_put = t0) to src_b at t0 + 90 ms.
        coord.OnPut(src_b, "", mig, t0 + milliseconds(90));
        coord.Maintain(t0 + milliseconds(99));
        EXPECT_EQ(coord.GetStats().batches_dispatched, 0u);
        coord.Maintain(t0 + milliseconds(100));
        EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);
        auto got = coord.OnHeartbeat(holder, "h3", "ep", 0, 1 << 30,
                                     t0 + milliseconds(100));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"b_late", "mig"}));
    }
}

// MST-07: stale candidates, a full queue and a full inflight budget each
// refuse work, counted as unplaced; memory stays bounded by the queue limit.
TEST(SsdBackupCoordinatorTest, CandidateLimitsCountUnplaced) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    {  // stale: last heartbeat older than candidate_stale_after
        auto cfg = TestConfig();
        cfg.batch_keys = 1;
        cfg.candidate_stale_after = milliseconds(1000);
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("s"), t0 + milliseconds(1001));
        EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
    }
    {  // queue full: holder never heartbeats again to take its batches
        auto cfg = TestConfig();
        cfg.batch_keys = 1;
        cfg.max_pending_batches_per_client = 2;
        cfg.candidate_stale_after = std::chrono::hours(1);
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        for (int i = 0; i < 5; ++i) {
            coord.OnPut(src, "", Item("q" + std::to_string(i)), t0);
        }
        EXPECT_EQ(coord.GetStats().batches_dispatched, 2u);
        EXPECT_EQ(coord.GetStats().batches_unplaced, 3u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 3u);
    }
    {  // inflight budget: 2 x 100 bytes fill 200
        auto cfg = TestConfig();
        cfg.batch_keys = 1;
        cfg.max_inflight_bytes_per_client = 200;
        cfg.candidate_stale_after = std::chrono::hours(1);
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        for (int i = 0; i < 3; ++i) {
            coord.OnPut(src, "", Item("f" + std::to_string(i), 100), t0);
        }
        EXPECT_EQ(coord.GetStats().batches_dispatched, 2u);
        EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
        // Completing one frees room again.
        auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
        ASSERT_EQ(b.size(), 2u);
        coord.OnBatchDone(holder, b[0].batch_id);
        coord.OnPut(src, "", Item("f3", 100), t0);
        EXPECT_EQ(coord.GetStats().batches_dispatched, 3u);
    }
}

// A batch whose only eligible client is busy (inflight budget full) waits
// on the master and goes out once a completion frees room, instead of being
// dropped; later batches of the source wait behind it, in put order.
TEST(SsdBackupCoordinatorTest, BusyBatchWaitsAndIsPlacedInOrder) {
    using Clock = SsdBackupCoordinator::Clock;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 200;
    cfg.max_batches_per_heartbeat = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::milliseconds(60000);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
    for (int i = 0; i < 4; ++i) {
        coord.OnPut(src, "", Item("w" + std::to_string(i), 100), t0);
    }
    EXPECT_EQ(coord.GetStats().batches_dispatched, 2u);
    EXPECT_EQ(coord.GetStats().batches_deferred, 2u);
    EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
    auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 2u);
    EXPECT_EQ(b[0].tasks[0].key, "w0");
    EXPECT_EQ(b[1].tasks[0].key, "w1");
    // One completion frees room for exactly one waiting batch: the oldest.
    coord.OnBatchDone(holder, b[0].batch_id);
    b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "w2");
    // A new put waits behind the still-waiting w3 even once room frees.
    coord.OnPut(src, "", Item("w4", 100), t0);
    EXPECT_EQ(coord.GetStats().batches_deferred, 3u);
    coord.OnBatchDone(holder, b[0].batch_id);
    b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "w3");
    EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
}

// TB1: Popping a batch from a full client queue signals newly available queue
// capacity and triggers deferred retry on the next heartbeat without needing
// an ACK.
TEST(SsdBackupCoordinatorTest, FullQueuePopTriggersDeferredRetry) {
    using Clock = SsdBackupCoordinator::Clock;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.defer_max_age = std::chrono::seconds(60);
    cfg.max_batches_per_heartbeat = 1;
    cfg.max_pending_batches_per_client = 1;
    cfg.max_inflight_bytes_per_client = 1 << 20;
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto now = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    // First put fills holder's queue (size == max_pending_batches_per_client);
    // second put enters deferred while inflight byte budget still has room.
    coord.OnPut(src, "", Item("queued", 100), now);
    coord.OnPut(src, "", Item("waiting", 100), now);
    ASSERT_EQ(coord.GetStats().waiting_batches, 1u);

    // First heartbeat pops "queued" from the full queue, which sets
    // deferred_room_changed_ for the next heartbeat.
    auto first = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    ASSERT_EQ(first.batches.size(), 1u);
    ASSERT_EQ(first.batches[0].tasks.size(), 1u);
    EXPECT_EQ(first.batches[0].tasks[0].key, "queued");
    ASSERT_EQ(coord.GetStats().waiting_batches, 1u);
    const auto passes_after_pop = coord.GetStats().deferred_retry_passes;

    // Second heartbeat (with no ACK in between): retry runs once and places
    // "waiting" into the freed queue slot.
    auto second = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    ASSERT_EQ(second.batches.size(), 1u);
    ASSERT_EQ(second.batches[0].tasks.size(), 1u);
    EXPECT_EQ(second.batches[0].tasks[0].key, "waiting");
    EXPECT_EQ(coord.GetStats().deferred_retry_passes, passes_after_pop + 1);
    EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
}

// TB2: Popping from a non-full queue keeps the inflight byte reservation and
// must NOT trigger wasted deferred retry passes; once ACK releases inflight
// bytes, the next heartbeat retries and delivers the waiting batch.
TEST(SsdBackupCoordinatorTest, NonFullQueuePopDoesNotTriggerDeferredRetry) {
    using Clock = SsdBackupCoordinator::Clock;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.defer_max_age = std::chrono::seconds(60);
    cfg.max_batches_per_heartbeat = 1;
    cfg.max_pending_batches_per_client = 2;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto now = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    // First put occupies the full inflight budget (100 B) while leaving the
    // queue non-full (1 < 2); second put waits because of inflight bytes.
    coord.OnPut(src, "", Item("queued", 100), now);
    coord.OnPut(src, "", Item("waiting", 100), now);
    ASSERT_EQ(coord.GetStats().waiting_batches, 1u);

    // First heartbeat pops "queued" from a non-full queue (1 < 2).
    auto first = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    ASSERT_EQ(first.batches.size(), 1u);
    ASSERT_EQ(first.batches[0].tasks.size(), 1u);
    EXPECT_EQ(first.batches[0].tasks[0].key, "queued");
    const uint64_t batch_id = first.batches[0].batch_id;
    const auto passes_after_pop = coord.GetStats().deferred_retry_passes;

    // Second and third heartbeats before ACK: no room freed -> no retry pass.
    auto second = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    EXPECT_TRUE(second.batches.empty());
    EXPECT_EQ(coord.GetStats().deferred_retry_passes, passes_after_pop);
    EXPECT_EQ(coord.GetStats().waiting_batches, 1u);

    auto third = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    EXPECT_TRUE(third.batches.empty());
    EXPECT_EQ(coord.GetStats().deferred_retry_passes, passes_after_pop);
    EXPECT_EQ(coord.GetStats().waiting_batches, 1u);

    // ACK releases the 100 B inflight reservation (sets deferred_room_changed_
    // without running RetryAllDeferred inline); next heartbeat retries once
    // and delivers "waiting".
    ASSERT_TRUE(coord.OnBatchDone(holder, batch_id));
    EXPECT_EQ(coord.GetStats().deferred_retry_passes, passes_after_pop);

    auto recovered = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, now);
    ASSERT_EQ(recovered.batches.size(), 1u);
    ASSERT_EQ(recovered.batches[0].tasks.size(), 1u);
    EXPECT_EQ(recovered.batches[0].tasks[0].key, "waiting");
    EXPECT_EQ(coord.GetStats().deferred_retry_passes, passes_after_pop + 1);
    EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
}

// TB3: An empty PendingSource that is still referenced by an undelivered
// queued batch must survive PruneEmptySourcesLocked() so RequeueBatch can
// migrate it if its holder stalls, and is pruned once delivered.
TEST(SsdBackupCoordinatorTest, QueuedSourceSurvivesPruneUntilDelivery) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    using std::chrono::seconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.defer_max_age = seconds(60);
    cfg.candidate_stale_after = seconds(2);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);

    coord.OnPut(src, "", Item("queued", 100), t0);
    // Source's items & deferred are both empty, but a's queued batch still
    // references src: Maintain must keep the source entry alive.
    coord.Maintain(t0 + milliseconds(100));
    EXPECT_EQ(coord.PendingSourceCountForTest(), 1u);

    // b becomes free and stays alive; a goes stale (> 2 s).
    EXPECT_TRUE(coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(3))
                    .batches.empty());
    coord.Maintain(t0 + seconds(3));
    EXPECT_EQ(coord.GetStats().batches_requeued, 1u);
    EXPECT_EQ(coord.GetStats().deferred_removed, 0u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);

    auto response =
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(3));
    EXPECT_EQ(Keys(response.batches), (std::set<std::string>{"queued"}));

    // Once delivered, no queued batch references src; Maintain prunes it.
    coord.Maintain(t0 + seconds(3));
    EXPECT_EQ(coord.PendingSourceCountForTest(), 0u);
}

// TB5: When an aged partial batch flushes with no eligible backup candidate,
// it is dropped cleanly (not deferred, not counted as unknown_host), the empty
// source is pruned, and active-task dedup entries are released so a later Put
// of the same key/version can be scheduled once a holder joins.
TEST(SsdBackupCoordinatorTest, AgedPartialBatchWithoutCandidateIsDropped) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 10;
    cfg.batch_max_age = milliseconds(100);
    cfg.defer_max_age = std::chrono::seconds(60);
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");

    coord.OnPut(src, "", Item("orphan", 100), t0);
    coord.Maintain(t0 + milliseconds(99));
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
    EXPECT_EQ(coord.PendingSourceCountForTest(), 1u);

    coord.Maintain(t0 + milliseconds(100));
    EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
    EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
    EXPECT_EQ(coord.GetStats().batches_unknown_host, 0u);
    EXPECT_EQ(coord.PendingSourceCountForTest(), 0u);

    // Joining holder must not receive the already-dropped batch.
    auto joined = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                                    t0 + milliseconds(110));
    EXPECT_TRUE(joined.batches.empty());

    // Re-putting the same key/version must NOT be deduplicated as still active.
    const auto dedup_before = coord.GetStats().dedup_skipped;
    coord.OnPut(src, "", Item("orphan", 100), t0 + milliseconds(110));
    EXPECT_EQ(coord.GetStats().dedup_skipped, dedup_before);
    coord.Maintain(t0 + milliseconds(210));
    auto delivered = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                                       t0 + milliseconds(210));
    EXPECT_EQ(Keys(delivered.batches), (std::set<std::string>{"orphan"}));
}

// TB6: Counterpart to TB4 with default deferred waiting enabled: when Maintain
// requeues a stale holder's batch before another holder recovers capacity, the
// batch waits in deferred and is delivered directly on the recovering holder's
// heartbeat (without requiring a subsequent Maintain call).
TEST(SsdBackupCoordinatorTest,
     StaleBatchWaitsInDeferredAndRecoversOnHolderHeartbeat) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    using std::chrono::seconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.defer_max_age = seconds(60);
    cfg.candidate_stale_after = seconds(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
    coord.OnPut(src, "", Item("recover_me", 100), t0);

    // b heartbeats while still full (stays alive).
    EXPECT_TRUE(
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0 + milliseconds(900))
            .batches.empty());
    // Maintain runs after a goes stale (> 1 s): batch moves into deferred.
    coord.Maintain(t0 + milliseconds(1500));
    EXPECT_EQ(coord.GetStats().waiting_batches, 1u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
    EXPECT_EQ(coord.GetStats().batches_requeued, 1u);

    // b reports freed capacity on its next heartbeat: conditional retry inside
    // OnHeartbeat places and delivers the waiting batch immediately.
    auto got =
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + milliseconds(1600));
    EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"recover_me"}));
    EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
}

// A client at the usage limit is busy, not ineligible: the batch waits and
// goes to it once it reports less use (it demotes pinned backups from a
// lower watermark), instead of being dropped while the client frees room.
TEST(SsdBackupCoordinatorTest, BatchWaitsWhileClientAtUsageLimit) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = milliseconds(60000);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 99, 100, t0);  // 99% >= 98%
    coord.OnPut(src, "", Item("u0", 1), t0);
    EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
    EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
    // Still full: nothing goes out.
    EXPECT_TRUE(
        coord.OnHeartbeat(holder, "h2", "ep", 99, 100, t0 + milliseconds(10))
            .batches.empty());
    // It demoted down to 93%: the waiting batch is handed out.
    auto b =
        coord.OnHeartbeat(holder, "h2", "ep", 93, 100, t0 + milliseconds(20))
            .batches;
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "u0");
    EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
}

// A known client back from a stale heartbeat (or with more capacity) counts
// as freed room: a batch waiting while it was stale and the other client
// was full goes to it on that heartbeat, not after the wait limit.
TEST(SsdBackupCoordinatorTest, RecoveredClientTakesWaitingBatch) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.candidate_stale_after = milliseconds(1000);
    cfg.defer_max_age = milliseconds(600000);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = Clock::now();
    {  // a stale, then back
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0 + milliseconds(1500));
        coord.OnPut(src, "", Item("r0", 1), t0 + milliseconds(1500));
        EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
        // b is still full: its heartbeat after a >1 s gap counts as a recovery
        // and retries, but cannot place.
        EXPECT_TRUE(
            coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0 + milliseconds(2600))
                .batches.empty());
        auto got = coord
                       .OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30,
                                    t0 + milliseconds(2610))
                       .batches;
        ASSERT_EQ(got.size(), 1u) << "recovered client not given the batch";
        EXPECT_EQ(got[0].tasks[0].key, "r0");
        EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
    }
    {  // more capacity at the same use
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);
        coord.OnPut(src, "", Item("c0", 1), t0);
        EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
        auto got =
            coord.OnHeartbeat(b, "h3", "ep_b", 99, 200, t0 + milliseconds(10))
                .batches;
        ASSERT_EQ(got.size(), 1u);
        EXPECT_EQ(got[0].tasks[0].key, "c0");
    }
}

// Two sources waiting on one client that frees one slot at a time: the
// oldest waiting batch goes first across sources, so the source that just
// got a slot does not take the next one too (no starvation).
TEST(SsdBackupCoordinatorTest, WaitingSourcesShareFreedSlots) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.max_batches_per_heartbeat = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID s1{1, 1}, s2{4, 4}, holder{2, 2};
    auto t = Clock::now();
    coord.SetClientHost(s1, "h1");
    coord.SetClientHost(s2, "h4");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t);
    int n1 = 0, n2 = 0;
    coord.OnPut(s1, "", Item("a0", 100), t);  // dispatched at once
    coord.OnPut(s2, "", Item("b0", 100), t);  // waits
    for (int round = 0; round < 40; ++round) {
        t += milliseconds(1);
        // Each source keeps one more batch waiting.
        coord.OnPut(s1, "", Item("a" + std::to_string(round + 1), 100), t);
        coord.OnPut(s2, "", Item("b" + std::to_string(round + 1), 100), t);
        auto got = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t).batches;
        ASSERT_EQ(got.size(), 1u) << round;
        (got[0].source_client_id == s1 ? n1 : n2) += 1;
        coord.OnBatchDone(holder, got[0].batch_id);
    }
    EXPECT_GE(n1, 15);
    EXPECT_GE(n2, 15);
    EXPECT_EQ(coord.GetStats().batches_unplaced, 0u);
}

// A new batch does not take room freed for a waiting one: after a
// completion, a new put of the source that just finished (no batch of its
// own waiting) and an aged partial batch both come after the oldest waiting
// batch of another source.
TEST(SsdBackupCoordinatorTest, NewBatchDoesNotOvertakeWaitingOnes) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.max_batches_per_heartbeat = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::hours(1);
    const UUID a{1, 1}, b{4, 4}, holder{2, 2};
    auto t = Clock::now();
    {  // completion -> new put of A -> heartbeat
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(a, "h1");
        coord.SetClientHost(b, "h4");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t);
        coord.OnPut(a, "", Item("a0", 100), t);  // takes the only slot
        coord.OnPut(b, "", Item("b0", 100), t);  // waits
        int a_got = 0;
        bool b0_got = false;
        for (int round = 0; round < 10 && !b0_got; ++round) {
            t += milliseconds(1);
            auto got =
                coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t).batches;
            for (const auto& batch : got) {
                if (batch.tasks[0].key == "b0") b0_got = true;
                if (batch.source_client_id == a) ++a_got;
                coord.OnBatchDone(holder, batch.batch_id);
            }
            coord.OnPut(a, "", Item("a" + std::to_string(round + 1), 100), t);
        }
        EXPECT_TRUE(b0_got) << "A's new batches took every freed slot";
        EXPECT_LE(a_got, 1);
    }
    {  // aged partial batch of A vs waiting batch of B
        auto c = cfg;
        c.batch_keys = 100;
        c.batch_bytes = 100;
        c.batch_max_age = milliseconds(100);
        SsdBackupCoordinator coord(c);
        const auto t0 = Clock::now();
        coord.SetClientHost(a, "h1");
        coord.SetClientHost(b, "h4");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(b, "", Item("b0", 100), t0);  // full batch: placed
        coord.OnPut(b, "", Item("b1", 100), t0);  // waits
        coord.OnPut(a, "", Item("a0", 50), t0);   // partial, not yet due
        auto got = coord
                       .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                                    t0 + milliseconds(50))
                       .batches;
        ASSERT_EQ(got.size(), 1u);
        EXPECT_EQ(got[0].tasks[0].key, "b0");
        coord.OnBatchDone(holder, got[0].batch_id);
        // Both b1 (waiting) and a0 (now aged) could take the freed slot.
        coord.Maintain(t0 + milliseconds(200));
        got = coord
                  .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                               t0 + milliseconds(200))
                  .batches;
        ASSERT_EQ(got.size(), 1u);
        EXPECT_EQ(got[0].tasks[0].key, "b1");
    }
}

// Put-to-backup latency: from the first put of a batch to the holder's ACK
// that registered it, kept across a wait; an empty ACK is not counted.
TEST(SsdBackupCoordinatorTest, PutToBackupLatencyIsMeasured) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.max_batches_per_heartbeat = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::hours(1);
    cfg.task_timeout = std::chrono::milliseconds(30000);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("l0", 100), t0);                      // placed
    coord.OnPut(src, "", Item("l1", 100), t0 + milliseconds(500));  // waits
    auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    const uint64_t first = b[0].batch_id;
    coord.OnBatchDone(holder, first);
    // Completion alone is not a backup.
    EXPECT_EQ(coord.GetStats().backed_up_batches, 0u);
    // Two ACKs of one batch: whichever registered claims the timing once.
    auto s = coord.RecordBackedUp(first, t0 + milliseconds(2000));
    ASSERT_TRUE(s.has_value());
    EXPECT_NEAR(*s, 2.0, 1e-6);
    EXPECT_FALSE(coord.RecordBackedUp(first, t0 + milliseconds(2100)));
    auto st = coord.GetStats();
    EXPECT_EQ(st.backed_up_batches, 2u);
    EXPECT_EQ(st.backed_up_untimed, 1u);
    // The mean is over timed registrations only (one 2 s sample), not over
    // every registration call.
    EXPECT_EQ(st.put_to_backup_timed, 1u);
    EXPECT_NEAR(st.put_to_backup_seconds_sum, 2.0, 1e-6);
    // l1: first put at 0.5 s, kept across its wait; its reservation times
    // out, yet the late successful ACK still finds the timing.
    b = coord
            .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                         t0 + milliseconds(2000))
            .batches;
    ASSERT_EQ(b.size(), 1u);
    const uint64_t second = b[0].batch_id;
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                      t0 + milliseconds(40000));  // > task_timeout
    ASSERT_TRUE(coord.SnapshotForTest(holder)->inflight_batches.empty());
    s = coord.RecordBackedUp(second, t0 + milliseconds(40500));
    ASSERT_TRUE(s.has_value());
    EXPECT_NEAR(*s, 40.0, 1e-6);
    EXPECT_NEAR(coord.GetStats().put_to_backup_seconds_max, 40.0, 1e-6);
    // Timing never claimed (no registration) is dropped after 30 minutes.
    coord.OnPut(src, "", Item("l2", 100), t0 + milliseconds(40500));
    b = coord
            .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                         t0 + milliseconds(40500))
            .batches;
    ASSERT_EQ(b.size(), 1u);
    coord.OnBatchDone(holder, b[0].batch_id);  // empty ACK: no registration
    coord.Maintain(t0 + std::chrono::minutes(31) + milliseconds(40500));
    EXPECT_EQ(coord.GetStats().batch_timing_dropped, 1u);
    EXPECT_FALSE(coord.RecordBackedUp(b[0].batch_id));
}

// The waiting limits are per source client, over all its batches whatever
// other client they must avoid, and count tasks as well as bytes; a batch
// over a limit is dropped and counted as overflow.
TEST(SsdBackupCoordinatorTest, WaitingLimitsArePerSource) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::hours(1);
    const UUID src{1, 1}, holder{2, 2}, avoid1{7, 7}, avoid2{8, 8};
    const auto t0 = Clock::now();
    {  // bytes: 200 per source, across two avoid groups
        auto c = cfg;
        c.max_deferred_bytes_per_source = 200;
        SsdBackupCoordinator coord(c);
        coord.SetClientHost(src, "h1");
        coord.SetClientHost(avoid1, "h7");
        coord.SetClientHost(avoid2, "h8");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("x", 100), t0);  // fills the budget
        coord.OnPut(src, "", Item("g1a", 100), t0, avoid1);
        coord.OnPut(src, "", Item("g2a", 100), t0, avoid2);
        coord.OnPut(src, "", Item("g1b", 100), t0, avoid1);  // over 200
        const auto st = coord.GetStats();
        EXPECT_EQ(st.batches_deferred, 2u);
        EXPECT_EQ(st.deferred_overflow, 1u);
        EXPECT_EQ(st.objects_unplaced, 1u);
        EXPECT_EQ(st.waiting_batches, 2u);
        EXPECT_EQ(st.waiting_bytes, 200u);
        EXPECT_EQ(st.waiting_tasks, 2u);
    }
    {  // tasks: 2 per source
        auto c = cfg;
        c.max_deferred_tasks_per_source = 2;
        SsdBackupCoordinator coord(c);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        for (int i = 0; i < 4; ++i) {
            coord.OnPut(src, "", Item("t" + std::to_string(i), 100), t0);
        }
        EXPECT_EQ(coord.GetStats().batches_deferred, 2u);
        EXPECT_EQ(coord.GetStats().deferred_overflow, 1u);
    }
    {  // tasks in total, over sources
        auto c = cfg;
        c.max_deferred_tasks_total = 1;
        SsdBackupCoordinator coord(c);
        const UUID src2{5, 5};
        coord.SetClientHost(src, "h1");
        coord.SetClientHost(src2, "h5");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("p0", 100), t0);
        coord.OnPut(src, "", Item("p1", 100), t0);   // waits
        coord.OnPut(src2, "", Item("q0", 100), t0);  // over the total
        EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
        EXPECT_EQ(coord.GetStats().deferred_overflow, 1u);
    }
}

// Removing a source drops its waiting batches, counted (removed, unplaced),
// and the waiting gauges go back to zero.
TEST(SsdBackupCoordinatorTest, RemovedSourceWaitingBatchesAreCounted) {
    using Clock = SsdBackupCoordinator::Clock;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("m0", 100), t0);
    coord.OnPut(src, "", Item("m1", 100), t0);
    coord.OnPut(src, "", Item("m2", 100), t0);
    ASSERT_EQ(coord.GetStats().waiting_batches, 2u);
    EXPECT_GT(coord.GetStats().waiting_oldest_age_seconds, -1.0);
    coord.RemoveClient(src);
    const auto st = coord.GetStats();
    EXPECT_EQ(st.deferred_removed, 2u);
    EXPECT_EQ(st.objects_unplaced, 2u);
    EXPECT_EQ(st.waiting_batches, 0u);
    EXPECT_EQ(st.waiting_bytes, 0u);
    EXPECT_EQ(st.waiting_tasks, 0u);
    EXPECT_EQ(st.waiting_oldest_age_seconds, 0.0);
}

// A waiting batch goes to a client that joins later (a new candidate counts
// as freed room); one waiting only on a client that is then removed is not
// lost while another client can take it.
TEST(SsdBackupCoordinatorTest, WaitingBatchGoesToNewClient) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = milliseconds(60000);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, busy{2, 2}, fresh{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(busy, "h2", "ep2", 0, 1 << 30, t0);
    coord.OnPut(src, "", Item("n0", 100), t0);
    coord.OnPut(src, "", Item("n1", 100), t0);
    EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
    auto b = coord.OnHeartbeat(busy, "h2", "ep2", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "n0");
    // Nothing completes; a later heartbeat changes nothing.
    EXPECT_TRUE(
        coord.OnHeartbeat(busy, "h2", "ep2", 0, 1 << 30, t0 + milliseconds(10))
            .batches.empty());
    coord.RemoveClient(busy);
    b = coord.OnHeartbeat(fresh, "h3", "ep3", 0, 1 << 30, t0 + milliseconds(20))
            .batches;
    ASSERT_EQ(b.size(), 1u);
    EXPECT_EQ(b[0].tasks[0].key, "n1");
    // n0 was delivered to the removed client: its ACK can no longer
    // register, so it is counted as lost instead of vanishing silently.
    const auto st = coord.GetStats();
    EXPECT_EQ(st.inflight_removed, 1u);
    EXPECT_EQ(st.batches_unplaced, 1u);
    EXPECT_EQ(st.objects_unplaced, 1u);
}

// A waiting batch older than defer_max_age is dropped (counted unplaced);
// at most max_deferred_bytes_per_source wait; a batch with no eligible
// client at all, or larger than the whole inflight budget, is not kept.
TEST(SsdBackupCoordinatorTest, WaitingBatchesAreBounded) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = milliseconds(1000);
    cfg.max_deferred_bytes_per_source = 250;
    {  // age and per-source bytes
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        for (int i = 0; i < 4; ++i) {  // 1 dispatched, 2 wait, 1 over 250
            coord.OnPut(src, "", Item("a" + std::to_string(i), 100), t0);
        }
        EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);
        EXPECT_EQ(coord.GetStats().batches_deferred, 2u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
        auto b = coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0).batches;
        ASSERT_EQ(b.size(), 1u);
        // Never acknowledged: the waiting ones age out on Maintain.
        coord.Maintain(t0 + milliseconds(999));
        EXPECT_EQ(coord.GetStats().deferred_expired, 0u);
        coord.Maintain(t0 + milliseconds(1000));
        EXPECT_EQ(coord.GetStats().deferred_expired, 2u);
        EXPECT_EQ(coord.GetStats().objects_unplaced, 3u);
        // Room again after the completion: nothing old is resurrected.
        coord.OnBatchDone(holder, b[0].batch_id);
        EXPECT_TRUE(coord
                        .OnHeartbeat(holder, "h2", "ep", 0, 1 << 30,
                                     t0 + milliseconds(1001))
                        .batches.empty());
    }
    {  // no eligible client (only the source's own host): dropped at once
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h1", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("same-host", 10), t0);
        EXPECT_EQ(coord.GetStats().batches_deferred, 0u);
        EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
    }
    {  // larger than the inflight budget: never fits, dropped at once
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("huge", 101), t0);
        EXPECT_EQ(coord.GetStats().batches_deferred, 0u);
        EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
    }
}

// MST-15: during the cooldown after repeated timeouts a late ACK of a
// timed-out batch changes nothing; after the cooldown the client is chosen
// again, and a completed batch resets the consecutive-timeout count.
TEST(SsdBackupCoordinatorTest, CooldownLateAckAndReset) {
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.task_timeout = std::chrono::milliseconds(100);
    cfg.max_consecutive_timeouts = 2;
    cfg.failure_cooldown = std::chrono::milliseconds(1000);
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    const auto t0 = Clock::now();
    const UUID src{1, 1}, holder{2, 2};
    coord.SetClientHost(src, "h1");
    auto hb = [&](Clock::time_point t) {
        return coord.OnHeartbeat(holder, "h2", "ep", 0, 1 << 30, t).batches;
    };
    hb(t0);
    coord.OnPut(src, "", Item("t0"), t0);
    coord.OnPut(src, "", Item("t1"), t0);
    auto timed_out = hb(t0);
    ASSERT_EQ(timed_out.size(), 2u);
    hb(t0 + milliseconds(100));  // both time out: cooldown starts
    EXPECT_EQ(coord.GetStats().batches_timed_out, 2u);
    EXPECT_EQ(coord.GetStats().candidates_cooling_down, 1u);
    coord.OnBatchDone(holder, timed_out[0].batch_id);  // late ACK: ignored
    EXPECT_EQ(coord.GetStats().batches_completed, 0u);
    coord.OnPut(src, "", Item("during"), t0 + milliseconds(500));
    EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);  // still cooling down
    const auto after = t0 + milliseconds(1200);
    hb(after);
    coord.OnPut(src, "", Item("after1"), after);
    auto b = hb(after);
    ASSERT_EQ(b.size(), 1u);
    hb(after + milliseconds(100));  // one timeout
    coord.OnPut(src, "", Item("after2"), after + milliseconds(100));
    b = hb(after + milliseconds(100));
    ASSERT_EQ(b.size(), 1u);
    coord.OnBatchDone(holder, b[0].batch_id);  // success resets the count
    coord.OnPut(src, "", Item("after3"), after + milliseconds(100));
    b = hb(after + milliseconds(100));
    ASSERT_EQ(b.size(), 1u);
    hb(after + milliseconds(200));  // one timeout again: no new cooldown
    EXPECT_EQ(coord.GetStats().candidates_cooling_down, 1u);
    coord.OnPut(src, "", Item("after4"), after + milliseconds(200));
    EXPECT_EQ(hb(after + milliseconds(200)).size(), 1u);
}

TEST(SsdBackupCoordinatorTest,
     LateConfirmedBatchesCountedOncePerTimedOutBatch) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.task_timeout = milliseconds(50);
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.max_consecutive_timeouts = 2;
    cfg.failure_cooldown = milliseconds(500);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2}, other{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0);

    // On-time batch does not increment late_confirmed_batches.
    coord.OnPut(src, "", Item("ontime"), t0);
    auto b0 = coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b0.size(), 1u);
    EXPECT_TRUE(coord.OnBatchDone(holder, b0[0].batch_id));
    EXPECT_TRUE(
        coord.RecordBackedUp(b0[0].batch_id, t0 + milliseconds(10), holder)
            .has_value());
    EXPECT_EQ(coord.GetStats().late_confirmed_batches, 0u);

    // Timed-out batch: wrong holder, duplicate OnBatchDone, and repeated
    // RecordBackedUp must not misattribute or double-count.
    coord.OnPut(src, "", Item("late"), t0 + milliseconds(10));
    auto b1 =
        coord
            .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0 + milliseconds(10))
            .batches;
    ASSERT_EQ(b1.size(), 1u);
    coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0 + milliseconds(100));
    EXPECT_EQ(coord.GetStats().batches_timed_out, 1u);
    EXPECT_FALSE(coord.OnBatchDone(holder, b1[0].batch_id));
    // Wrong holder cannot claim the timing or late confirmation.
    EXPECT_FALSE(
        coord.RecordBackedUp(b1[0].batch_id, t0 + milliseconds(110), other)
            .has_value());
    EXPECT_EQ(coord.GetStats().late_confirmed_batches, 0u);
    // Real holder confirms late -> counted once, and does not reset
    // consecutive_timeouts (next timeout still triggers cooldown).
    EXPECT_TRUE(
        coord.RecordBackedUp(b1[0].batch_id, t0 + milliseconds(120), holder)
            .has_value());
    EXPECT_FALSE(
        coord.RecordBackedUp(b1[0].batch_id, t0 + milliseconds(130), holder)
            .has_value());
    EXPECT_EQ(coord.GetStats().late_confirmed_batches, 1u);

    // Verify consecutive_timeouts was not reset by late confirmation.
    coord.OnPut(src, "", Item("second_to"), t0 + milliseconds(130));
    auto b2 = coord
                  .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                               t0 + milliseconds(130))
                  .batches;
    ASSERT_EQ(b2.size(), 1u);
    coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0 + milliseconds(200));
    EXPECT_EQ(coord.GetStats().candidates_cooling_down, 1u);
}

// A trailing partial batch whose avoided holder lost its host before flush
// fails closed without clobbering the historical host kept in pending.resolved
// for earlier deferred batches in the same avoidance group.
TEST(SsdBackupCoordinatorTest,
     FailedTrailingFlushPreservesDeferredHistoricalHost) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::seconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 2;
    cfg.batch_max_age = seconds(10);
    cfg.candidate_stale_after = std::chrono::hours(1);
    cfg.defer_max_age = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID a{1, 1}, b{2, 2}, b2{22, 22}, c{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(a, "h1");
    coord.SetClientHost(b, "h2");
    // c is the only off-h1/off-h2 target and starts busy; b2 shares b's host.
    coord.OnHeartbeat(c, "h3", "ep_c", 1 << 30, 1 << 30, t0);
    coord.OnHeartbeat(b2, "h2", "ep_b2", 0, 1 << 30, t0);

    PlacementConstraint avoid_b;
    avoid_b.Add({b, {}});
    // Batch 1 (2 keys) flushes at t0, resolves b -> h2, and enters deferred.
    coord.OnPut(a, "h1", Item("k0", 1024), t0, avoid_b);
    coord.OnPut(a, "h1", Item("k1", 1024), t0, avoid_b);
    EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
    EXPECT_EQ(coord.GetStats().waiting_batches, 1u);

    // Trailing 1-key batch stays forming while b loses its host.
    coord.OnPut(a, "h1", Item("k2", 1024), t0 + seconds(1), avoid_b);
    coord.RemoveClient(b, t0 + seconds(2));

    // At t0 + 12s, the trailing 1-key batch ages out and fails closed because
    // b's host is now unknown. It must not erase h2 from pending.resolved.
    coord.Maintain(t0 + seconds(12));
    EXPECT_EQ(coord.GetStats().batches_unknown_host, 1u);
    EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
    EXPECT_EQ(coord.GetStats().waiting_batches, 1u);

    // Retry while C is still busy. The sibling on B's host stays ineligible.
    coord.Maintain(t0 + seconds(14));
    EXPECT_TRUE(
        coord.OnHeartbeat(b2, "h2", "ep_b2", 0, 1 << 30, t0 + seconds(14))
            .batches.empty());
    EXPECT_EQ(coord.GetStats().waiting_batches, 1u);
    auto resp =
        coord.OnHeartbeat(c, "h3", "ep_c", 0, 1 << 30, t0 + seconds(15));
    ASSERT_EQ(resp.batches.size(), 1u);
    std::set<std::string> got;
    for (const auto& t : resp.batches[0].tasks) got.insert(t.key);
    EXPECT_EQ(got, (std::set<std::string>{"k0", "k1"}));
    EXPECT_EQ(coord.GetStats().objects_unplaced, 1u);
    EXPECT_EQ(coord.GetStats().waiting_batches, 0u);
}

// Drain: a blocked client takes no new batch, its batches not yet handed out
// move to another client, and it is a candidate again once unblocked.
TEST(SsdBackupCoordinatorTest, BlockedClientTakesNoNewBatches) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, a{2, 2}, b{3, 3}, job1{10, 1};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100);  // full: a is picked
    coord.OnPut(src, "", Item("q0"));
    coord.OnPut(src, "", Item("q1"));
    ASSERT_EQ(coord.SnapshotForTest(a)->queued_batches, 1u);
    coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30);  // b has room again

    coord.BlockClients(job1, {a});
    auto snap_a = coord.SnapshotForTest(a);
    ASSERT_TRUE(snap_a.has_value());
    EXPECT_EQ(snap_a->queued_batches, 0u);
    EXPECT_EQ(snap_a->inflight_bytes, 0u);
    EXPECT_EQ(coord.GetStats().batches_requeued, 1u);
    EXPECT_EQ(Keys(coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30).batches),
              (std::set<std::string>{"q0", "q1"}));

    // New batches skip a while it is blocked.
    coord.OnPut(src, "", Item("n0"));
    coord.OnPut(src, "", Item("n1"));
    EXPECT_TRUE(coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30).batches.empty());
    EXPECT_EQ(Keys(coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30).batches),
              (std::set<std::string>{"n0", "n1"}));

    coord.UnblockClients(job1, {a});
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100);  // full: only a is left
    coord.OnPut(src, "", Item("u0"));
    coord.OnPut(src, "", Item("u1"));
    EXPECT_EQ(Keys(coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30).batches),
              (std::set<std::string>{"u0", "u1"}));
}

// Drain: a block covers every client on the blocked client's host, is tracked
// per job_id so removing and remounting under a new job is not undone by the
// old job, and ends when the client is removed.
TEST(SsdBackupCoordinatorTest, BlockCountsCallsAndCoversTheHost) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, a{2, 2}, same_host{4, 4}, b{3, 3};
    const UUID job1{10, 1}, job2{10, 2}, job3{10, 3};
    coord.SetClientHost(src, "h1");
    coord.SetClientHost(a, "h2");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30);
    coord.OnHeartbeat(same_host, "h2", "ep_s", 0, 1 << 30);
    coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30);
    const auto put_batch = [&](const std::string& p) {
        coord.OnPut(src, "", Item(p + "0"));
        coord.OnPut(src, "", Item(p + "1"));
    };
    const auto batches = [&](const UUID& c, const std::string& host) {
        return coord.OnHeartbeat(c, host, "ep", 0, 1 << 30).batches.size();
    };

    coord.BlockClients(job1, {a, a});  // duplicates in one job count once
    coord.BlockClients(job2, {a});     // a second drain job
    put_batch("x");
    EXPECT_EQ(batches(a, "h2"), 0u);
    EXPECT_EQ(batches(same_host, "h2"), 0u);
    EXPECT_EQ(batches(b, "h3"), 1u);

    coord.UnblockClients(job1, {a});              // job2 still blocks a
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100);  // full: no candidate left
    put_batch("y");
    EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);
    EXPECT_EQ(batches(a, "h2"), 0u);
    EXPECT_EQ(batches(same_host, "h2"), 0u);

    coord.UnblockClients(job2, {a});
    put_batch("z");
    EXPECT_EQ(batches(a, "h2") + batches(same_host, "h2"), 1u);
    EXPECT_EQ(coord.GetStats().batches_unplaced, 1u);

    // P1: a removed client no longer blocks its host; if it reconnects with
    // the same UUID and a new job blocks it, canceling the old job must not
    // unblock the new job.
    coord.BlockClients(job1, {a});
    coord.RemoveClient(a);
    put_batch("w");
    EXPECT_EQ(batches(same_host, "h2"), 1u);

    coord.SetClientHost(a, "h2");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30);
    coord.BlockClients(job3, {a});
    coord.UnblockClients(job1, {a});  // stale job1 must not undo job3
    put_batch("stale_cancel");
    EXPECT_EQ(batches(a, "h2"), 0u);
    EXPECT_EQ(batches(same_host, "h2"), 0u);

    coord.UnblockClients(job3, {a});
    put_batch("v");
    EXPECT_EQ(batches(a, "h2") + batches(same_host, "h2"), 1u);
}

// Drain: a batch already handed out before the block is still acknowledged
// and its reservation released.
TEST(SsdBackupCoordinatorTest, BlockedClientCompletesDeliveredBatch) {
    SsdBackupCoordinator coord(TestConfig());
    const UUID src{1, 1}, a{2, 2}, job1{10, 1};
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30);
    coord.OnPut(src, "", Item("d0"));
    coord.OnPut(src, "", Item("d1"));
    const auto got = coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30).batches;
    ASSERT_EQ(got.size(), 1u);

    coord.BlockClients(job1, {a});
    auto snap = coord.SnapshotForTest(a);
    ASSERT_TRUE(snap.has_value());
    EXPECT_EQ(snap->inflight_batches,
              std::vector<uint64_t>{got[0].batch_id});  // not taken back
    EXPECT_EQ(coord.GetStats().batches_requeued, 0u);
    EXPECT_TRUE(coord.OnBatchDone(a, got[0].batch_id));
    EXPECT_EQ(coord.GetStats().batches_completed, 1u);
    EXPECT_EQ(coord.SnapshotForTest(a)->inflight_bytes, 0u);
}

// P2: BlockClients expires aged deferred batches and timed-out inflight
// reservations before requeueing undelivered batches off blocked clients.
TEST(SsdBackupCoordinatorTest, BlockClientsExpiresBeforeRequeue) {
    // Case 1: expired deferred batch fills the only waiting slot.
    {
        auto cfg = LivenessConfig();
        cfg.defer_max_age = seconds(10);
        cfg.candidate_stale_after = seconds(60);
        cfg.max_inflight_bytes_per_client = 100;
        cfg.max_deferred_tasks_total = 1;
        SsdBackupCoordinator coord(cfg);
        const UUID src1{1, 1}, src2{2, 2}, a{3, 3}, b{4, 4}, job{20, 1};
        const auto t0 = CoordClock::now();
        coord.SetClientHost(src1, "h1");
        coord.SetClientHost(src2, "h2");
        coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0);
        coord.OnPut(src1, "", Item("in_a", 100), t0);
        auto a_deliv = coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0);
        ASSERT_EQ(Keys(a_deliv.batches), (std::set<std::string>{"in_a"}));
        coord.OnPut(src1, "", Item("old_wait", 100), t0);
        ASSERT_EQ(coord.GetStats().waiting_batches, 1u);
        coord.OnHeartbeat(b, "h1", "ep_b", 0, 1 << 30, t0 + seconds(2));
        coord.OnPut(src2, "", Item("live_on_b", 100), t0 + seconds(2));
        coord.BlockClients(job, {b}, t0 + seconds(11));
        const auto st = coord.GetStats();
        EXPECT_EQ(st.deferred_expired, 1u);
        EXPECT_EQ(st.deferred_overflow, 0u);
        EXPECT_EQ(st.waiting_batches, 1u);
        coord.OnBatchDone(a, a_deliv.batches[0].batch_id);
        auto got =
            coord.OnHeartbeat(a, "h3", "ep_a", 0, 1 << 30, t0 + seconds(11));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"live_on_b"}));
    }
    // Case 2: defer_max_age == 0 and another holder's delivered batch timed
    // out; expiring it first lets the requeued batch land on that holder.
    {
        auto cfg = LivenessConfig();
        cfg.defer_max_age = milliseconds(0);
        cfg.candidate_stale_after = seconds(60);
        cfg.task_timeout = seconds(2);
        cfg.max_inflight_bytes_per_client = 100;
        cfg.max_consecutive_timeouts = 10;
        SsdBackupCoordinator coord(cfg);
        const UUID src{1, 1}, a{2, 2}, b{3, 3}, job{20, 2};
        const auto t0 = CoordClock::now();
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("on_b", 100), t0);
        auto b_deliv = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0);
        ASSERT_EQ(Keys(b_deliv.batches), (std::set<std::string>{"on_b"}));
        coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
        coord.OnPut(src, "", Item("on_a", 100), t0);
        coord.BlockClients(job, {a}, t0 + seconds(2));
        EXPECT_EQ(coord.GetStats().objects_unplaced, 0u);
        auto got =
            coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(2));
        EXPECT_EQ(Keys(got.batches), (std::set<std::string>{"on_a"}));
    }
}

// P3: late host updates on a blocked client or on a peer joining a blocked
// host keep host-level blocking accurate and move queued batches off it.
TEST(SsdBackupCoordinatorTest, BlockHostUpdatesRequeuePeerBatches) {
    // Case 1: blocked client learns its host later via SetClientHost.
    {
        SsdBackupCoordinator coord(TestConfig());
        const UUID src{1, 1}, a{2, 2}, peer{4, 4}, b{3, 3}, job{30, 1};
        coord.SetClientHost(src, "h1");
        coord.OnHeartbeat(peer, "h2", "ep_p", 0, 1 << 30);
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100);  // full: peer gets batch
        coord.BlockClients(job, {a});                 // a's host not known yet
        coord.OnPut(src, "", Item("p0"));
        coord.OnPut(src, "", Item("p1"));
        ASSERT_EQ(coord.SnapshotForTest(peer)->queued_batches, 1u);
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30);  // b has room

        coord.SetClientHost(a, "h2");
        EXPECT_EQ(coord.SnapshotForTest(peer)->queued_batches, 0u);
        EXPECT_TRUE(
            coord.OnHeartbeat(peer, "h2", "ep_p", 0, 1 << 30).batches.empty());
        EXPECT_EQ(Keys(coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30).batches),
                  (std::set<std::string>{"p0", "p1"}));
    }
    // Case 2: peer already has a queued batch, then its heartbeat reports the
    // blocked host; OnHeartbeat must requeue instead of delivering it.
    {
        SsdBackupCoordinator coord(TestConfig());
        const UUID src{1, 1}, a{2, 2}, peer{4, 4}, b{3, 3}, job{30, 2};
        coord.SetClientHost(src, "h1");
        coord.SetClientHost(a, "h2");
        coord.BlockClients(job, {a});
        coord.OnHeartbeat(peer, "h4", "ep_p", 0, 1 << 30);
        coord.OnHeartbeat(b, "h3", "ep_b", 99, 100);
        coord.OnPut(src, "", Item("q0"));
        coord.OnPut(src, "", Item("q1"));
        ASSERT_EQ(coord.SnapshotForTest(peer)->queued_batches, 1u);
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30);

        EXPECT_TRUE(
            coord.OnHeartbeat(peer, "h2", "ep_p", 0, 1 << 30).batches.empty());
        EXPECT_EQ(Keys(coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30).batches),
                  (std::set<std::string>{"q0", "q1"}));
    }
}

// R1-F08: master and worker parse MC_SSD_BACKUP_ENABLE the same way.
TEST(SsdBackupConfigTest, EnableParsedLikeWorker) {
    for (const char* v : {"1", "true", "TRUE", "True", "on", "ON", "yes"}) {
        setenv("MC_SSD_BACKUP_ENABLE", v, 1);
        EXPECT_TRUE(SsdBackupCoordinator::Config::FromEnvironment().enabled)
            << v;
    }
    for (const char* v : {"0", "false", "off", "", "bogus"}) {
        setenv("MC_SSD_BACKUP_ENABLE", v, 1);
        EXPECT_FALSE(SsdBackupCoordinator::Config::FromEnvironment().enabled)
            << v;
    }
    unsetenv("MC_SSD_BACKUP_ENABLE");
}

// R1-F10: the backup holder's restore pool was full (BUFFER_OVERFLOW, reported
// before any transfer to the reader): fall back to a fresh primary query.
TEST(SsdBackupReadFallbackPolicy, BackupBufferOverflowFallsBackToPrimary) {
    using E = ErrorCode;
    std::vector<std::optional<E>> err{E::BUFFER_OVERFLOW, E::BUFFER_OVERFLOW};
    std::vector<bool> via{true, true};
    std::vector<bool> prim{true, false};
    auto p = PlanReadFallback(err, via, prim, /*may_be_in_flight=*/false);
    EXPECT_EQ(p.requery, (std::vector<size_t>{0}));  // 1 has no primary
    EXPECT_TRUE(p.to_backup.empty());
    EXPECT_TRUE(p.mark_suspect.empty());
}

// ---- Reader suspect TTL (R1-M1, CFG-07) ----

// The TTL is read once per process (function-static), so each environment
// value runs in its own child process. Exit code 0: the endpoint is still
// suspect right after being marked; 1: it is not.
static int SuspectRightAfterMark(const char* ttl_env) {
    if (ttl_env) {
        setenv("MC_SSD_BACKUP_SUSPECT_TTL_MS", ttl_env, 1);
    } else {
        unsetenv("MC_SSD_BACKUP_SUSPECT_TTL_MS");
    }
    RealClient client;
    client.MarkSuspectEndpoint("ep");
    const bool suspect = client.IsSuspectEndpoint("ep");
    std::_Exit(suspect ? 0 : 1);
}

TEST(SsdBackupSuspectTtlDeathTest, HugeOrOverflowingTtlStillBypasses) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    // Before the fix, now + ms(INT64_MAX) wrapped into the past, so a failed
    // endpoint was never bypassed.
    EXPECT_EXIT(SuspectRightAfterMark("9223372036854775807"),
                ::testing::ExitedWithCode(0), "");
    EXPECT_EXIT(SuspectRightAfterMark("99999999999999999999"),
                ::testing::ExitedWithCode(0), "");
    EXPECT_EXIT(SuspectRightAfterMark("86400001"),  // > 24 h: default
                ::testing::ExitedWithCode(0), "");
}

TEST(SsdBackupSuspectTtlDeathTest, DefaultZeroAndInvalid) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(SuspectRightAfterMark(nullptr), ::testing::ExitedWithCode(0),
                "");
    EXPECT_EXIT(SuspectRightAfterMark(""), ::testing::ExitedWithCode(0), "");
    EXPECT_EXIT(SuspectRightAfterMark("5000"), ::testing::ExitedWithCode(0),
                "");
    EXPECT_EXIT(SuspectRightAfterMark("-1"), ::testing::ExitedWithCode(0), "");
    EXPECT_EXIT(SuspectRightAfterMark("abc"), ::testing::ExitedWithCode(0), "");
    // 0 disables the bypass: not suspect even right after a failure.
    EXPECT_EXIT(SuspectRightAfterMark("0"), ::testing::ExitedWithCode(1), "");
}

// R2-PARSER-BEGIN (uses helpers added in round 2; stripped from red trees)
TEST(SsdBackupSuspectTtl, ParserBoundaries) {
    using std::chrono::milliseconds;
    bool bad = true;
    EXPECT_EQ(ParseSuspectTtlMs(nullptr, &bad), kDefaultSuspectTtl);
    EXPECT_FALSE(bad);
    EXPECT_EQ(ParseSuspectTtlMs("", &bad), kDefaultSuspectTtl);
    EXPECT_FALSE(bad);
    EXPECT_EQ(ParseSuspectTtlMs("0", &bad), milliseconds(0));
    EXPECT_FALSE(bad);
    EXPECT_EQ(ParseSuspectTtlMs("1500", &bad), milliseconds(1500));
    EXPECT_FALSE(bad);
    EXPECT_EQ(ParseSuspectTtlMs("86400000", &bad), kMaxSuspectTtl);
    EXPECT_FALSE(bad);
    for (const char* v : {"-1", "+5", "abc", "12x", " 7", "86400001",
                          "9223372036854775807", "99999999999999999999"}) {
        SCOPED_TRACE(v);
        EXPECT_EQ(ParseSuspectTtlMs(v, &bad), kDefaultSuspectTtl);
        EXPECT_TRUE(bad);
    }
}

TEST(SsdBackupSuspectTtl, DeadlineCreationAndExpiry) {
    using std::chrono::milliseconds;
    const auto t0 = std::chrono::steady_clock::now();
    const auto d = SuspectDeadline(t0, milliseconds(30000));
    EXPECT_EQ(d - t0, milliseconds(30000));
    EXPECT_LT(t0 + milliseconds(29999), d);  // still suspect
    EXPECT_GE(t0 + milliseconds(30000), d);  // expired
    // A fresh failure later moves the deadline forward from that time.
    const auto t1 = t0 + milliseconds(10000);
    EXPECT_EQ(SuspectDeadline(t1, milliseconds(30000)) - t1,
              milliseconds(30000));
    // Zero: expired at once; out-of-range inputs are bounded, never wrap.
    EXPECT_EQ(SuspectDeadline(t0, milliseconds(0)), t0);
    EXPECT_EQ(SuspectDeadline(t0, milliseconds(-5)), t0);
    EXPECT_EQ(SuspectDeadline(t0, milliseconds::max()) - t0, kMaxSuspectTtl);
}
// R2-PARSER-END

// R3-NEW-BEGIN (uses the explicit-time suspect overloads added in round 3)
// CFG-07: the real suspect map with a controlled clock (default 15 s TTL,
// PR #6 review: was 30 s): suspect at 14,999 ms, gone at 15,000 ms (entry
// removed), and a later failure renews the same endpoint from that time.
TEST(SsdBackupSuspectTtl, SuspectMapExpiryAndRenewal) {
    using std::chrono::milliseconds;
    RealClient client;
    const auto t0 = std::chrono::steady_clock::now();
    client.MarkSuspectEndpoint("ep", t0);
    EXPECT_EQ(client.SuspectEndpointCountForTest(), 1u);
    EXPECT_TRUE(client.IsSuspectEndpoint("ep", t0 + milliseconds(14999)));
    EXPECT_FALSE(client.IsSuspectEndpoint("ep", t0 + milliseconds(15000)));
    EXPECT_EQ(client.SuspectEndpointCountForTest(), 0u);  // removed
    EXPECT_FALSE(client.IsSuspectEndpoint("ep", t0 + milliseconds(14999)));
    // Renewal: marked again at 10 s, still suspect at 24.999 s.
    client.MarkSuspectEndpoint("ep", t0);
    client.MarkSuspectEndpoint("ep", t0 + milliseconds(10000));
    EXPECT_EQ(client.SuspectEndpointCountForTest(), 1u);
    EXPECT_TRUE(client.IsSuspectEndpoint("ep", t0 + milliseconds(24999)));
    EXPECT_FALSE(client.IsSuspectEndpoint("ep", t0 + milliseconds(25000)));
    // Endpoints are independent.
    client.MarkSuspectEndpoint("a", t0);
    EXPECT_FALSE(client.IsSuspectEndpoint("b", t0));
    EXPECT_TRUE(client.IsSuspectEndpoint("a", t0));
}
// R3-NEW-END

// CFG-07: with MC_SSD_BACKUP_READ_FALLBACK unset (this process) the real
// wrapper reads once, as before: no suspect check, no backup query, no
// retry, and a failed key stays failed.
TEST(SsdBackupReadFallback, DisabledWrapperReadsOnce) {
    ASSERT_EQ(std::getenv("MC_SSD_BACKUP_READ_FALLBACK"), nullptr);
    RealClient client;  // no client_: any backup query would crash
    std::vector<tl::expected<QueryResult, ErrorCode>> queries;
    queries.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    queries.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    int reads = 0;
    auto results = client.ReadWithBackupFallback(
        {"k0", "k1"}, std::move(queries),
        [&](const std::vector<size_t>& idx, const auto&) {
            ++reads;
            std::vector<tl::expected<int64_t, ErrorCode>> out;
            for (size_t i : idx) {
                if (i == 0) {
                    out.emplace_back(int64_t{7});
                } else {
                    out.emplace_back(
                        tl::make_unexpected(ErrorCode::TRANSFER_FAIL));
                }
            }
            return out;
        });
    EXPECT_EQ(reads, 1);
    ASSERT_EQ(results.size(), 2u);
    ASSERT_TRUE(results[0].has_value());
    EXPECT_EQ(results[0].value(), 7);
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(client.IsSuspectEndpoint("anything"), false);
}

TEST(SsdBackupReadFallback, DisabledWrapperPreservesPrimaryDiskRestoreErrors) {
    ASSERT_EQ(std::getenv("MC_SSD_BACKUP_READ_FALLBACK"), nullptr);
    for (ErrorCode error : kPrimaryDiskRestoreErrors) {
        SCOPED_TRACE(static_cast<int>(error));
        RealClient
            client;  // No underlying client: any fallback query is invalid.
        LocalDiskDescriptor disk;
        disk.client_id = UUID{7, 8};
        disk.object_size = 16;
        disk.transport_endpoint = "holder";
        Replica::Descriptor replica;
        replica.descriptor_variant = disk;
        replica.status = ReplicaStatus::COMPLETE;
        std::vector<tl::expected<QueryResult, ErrorCode>> queries;
        queries.emplace_back(
            tl::in_place, std::vector<Replica::Descriptor>{replica},
            std::chrono::steady_clock::now() + std::chrono::seconds(10));
        int reads = 0;
        auto results = client.ReadWithBackupFallback(
            {"k"}, std::move(queries),
            [&](const std::vector<size_t>& idx, const auto&) {
                ++reads;
                EXPECT_EQ(idx, (std::vector<size_t>{0}));
                return std::vector<tl::expected<int64_t, ErrorCode>>{
                    Fail(error)};
            });
        EXPECT_EQ(reads, 1);
        ASSERT_EQ(results.size(), 1u);
        ASSERT_FALSE(results[0]);
        EXPECT_EQ(results[0].error(), error);
        EXPECT_FALSE(client.IsSuspectEndpoint("holder"));
    }
}

// ---- MasterService ----

class SsdBackupMasterTest : public ::testing::Test {
   protected:
    void SetUp() override { StartMaster(); }

    void StartMaster(const char* batch_keys = "1",
                     bool offload_on_evict = false) {
        service_.reset();
        setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
        setenv("MC_SSD_BACKUP_BATCH_KEYS", batch_keys, 1);
        MasterServiceConfig config;
        config.enable_offload = true;
        config.offload_on_evict = offload_on_evict;
        config.default_kv_lease_ttl = lease_ttl_ms_;
        config.promotion_on_hit = promotion_on_hit_;
        config.promotion_admission_threshold = 1;
        service_ = std::make_unique<MasterService>(config);
        Mount(a_, "seg_a", 0x100000000);
        Mount(b_, "seg_b", 0x200000000);
        Heartbeat(a_);
        Heartbeat(b_);
    }
    void TearDown() override {
        service_.reset();
        unsetenv("MC_SSD_BACKUP_ENABLE");
        unsetenv("MC_SSD_BACKUP_BATCH_KEYS");
    }

    void Mount(const UUID& client, const std::string& name, size_t base,
               const std::string& host = "") {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = 64 * 1024 * 1024;
        segment.te_endpoint = name;
        segment.host_id = host.empty() ? "host_" + name : host;
        if (client == a_ || client == b_ || client == c_) {
            segments_[client == a_ ? 0 : (client == b_ ? 1 : 2)] = segment.id;
        }
        ASSERT_TRUE(service_->MountSegment(segment, client).has_value());
        ASSERT_TRUE(service_->MountLocalDiskSegment(client, true).has_value());
        ASSERT_TRUE(service_->ReportSsdCapacity(client, 1 << 30).has_value());
    }

    // Deliver and acknowledge the one pending backup batch, wherever the
    // coordinator placed it; returns the holder.
    UUID BackupDoneAnyHolder(const UUID& src) {
        for (const UUID& c : {a_, b_, c_}) {
            if (c == src) continue;
            auto r = service_->BackupObjectHeartbeat(
                c, c == a_ ? "seg_a" : (c == b_ ? "seg_b" : "seg_c"), 0,
                1 << 30);
            if (!r.has_value() || r->batches.empty()) continue;
            std::vector<StorageObjectMetadata> metas(
                r->batches[0].tasks.size());
            for (auto& m : metas) {
                m.data_size = 1024;
                m.transport_endpoint = "x";
            }
            EXPECT_TRUE(service_
                            ->NotifyBackupDone(c, r->batches[0].batch_id,
                                               r->batches[0].tasks, metas)
                            .has_value());
            holder_for_residency_ = c;
            return c;
        }
        ADD_FAILURE() << "no backup batch was dispatched";
        return UUID{};
    }

    UUID SegOf(const UUID& client) const {
        return segments_[client == a_ ? 0 : (client == b_ ? 1 : 2)];
    }

    BackupHeartbeatResponse Heartbeat(const UUID& client) {
        auto r = service_->BackupObjectHeartbeat(
            client, client == a_ ? "seg_a" : (client == b_ ? "seg_b" : "seg_c"),
            0, 1 << 30);
        EXPECT_TRUE(r.has_value());
        return r ? std::move(*r) : BackupHeartbeatResponse{};
    }

    static std::string SegName(const UUID& c, const UUID& a, const UUID& b) {
        return c == a ? "seg_a" : (c == b ? "seg_b" : "seg_c");
    }
    void PutOn(const UUID& owner, const std::string& key,
               const std::string& seg = {}, uint64_t size = 1024) {
        ReplicateConfig rc;
        rc.replica_num = 1;
        rc.preferred_segments = {seg.empty() ? SegName(owner, a_, b_) : seg};
        ASSERT_TRUE(
            service_->PutStart(owner, key, TenantId::Default(), size, rc)
                .has_value());
        ASSERT_TRUE(
            service_
                ->PutEnd(owner, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
    }

    void AckBackup(const UUID& holder, const std::string& endpoint,
                   const BackupBatch& batch) {
        std::vector<StorageObjectMetadata> metas(batch.tasks.size());
        for (size_t i = 0; i < batch.tasks.size(); ++i) {
            metas[i].data_size =
                batch.tasks[i].size > 0 ? batch.tasks[i].size : 1024;
            metas[i].transport_endpoint = endpoint;
        }
        auto done = service_->NotifyBackupDone(holder, batch.batch_id,
                                               batch.tasks, metas);
        ASSERT_TRUE(done.has_value());
        EXPECT_TRUE(done->empty());
    }

    // Put `key`; return the DRAM owner (the backup source).
    UUID Put(const std::string& key, int64_t size = 1024) {
        ReplicateConfig config;
        config.replica_num = 1;
        EXPECT_TRUE(
            service_->PutStart(a_, key, TenantId::Default(), size, config)
                .has_value());
        EXPECT_TRUE(
            service_->PutEnd(a_, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
        auto list = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(list.has_value());
        const auto& mem = list->replicas.at(0).get_memory_descriptor();
        const auto& ep = mem.buffer_descriptor.transport_endpoint_;
        return ep == "seg_a" ? a_ : (ep == "seg_b" ? b_ : c_);
    }

    void PrimaryOffload(const UUID& owner, const std::string& key,
                        int64_t size = 1024) {
        StorageObjectMetadata meta{};
        meta.data_size = size;
        meta.transport_endpoint = SegName(owner, a_, b_);
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = size};
        ASSERT_TRUE(
            service_->NotifyOffloadSuccess(owner, {task}, {meta}).has_value());
    }

    // Deliver the backup batch for `key` and acknowledge it as written.
    void BackupDone(const UUID& target, const std::string& key,
                    int64_t size = 1024) {
        holder_for_residency_ = target;
        auto resp = Heartbeat(target);
        ASSERT_EQ(resp.batches.size(), 1u);
        const auto& batch = resp.batches[0];
        ASSERT_EQ(batch.tasks.size(), 1u);
        EXPECT_EQ(batch.tasks[0].key, key);
        StorageObjectMetadata meta{};
        meta.data_size = size;
        meta.transport_endpoint = SegName(target, a_, b_);
        ASSERT_TRUE(
            service_
                ->NotifyBackupDone(target, batch.batch_id, batch.tasks, {meta})
                .has_value());
    }

    BackupResidency Residency(const std::string& key) {
        return ResidencyFor(holder_for_residency_, key);
    }
    BackupResidency ResidencyFor(const UUID& holder, const std::string& key) {
        auto r = service_->QueryBackupResidency(
            holder, {BackupRefreshItem{TenantId::Default().value(), key}});
        EXPECT_TRUE(r.has_value());
        return static_cast<BackupResidency>(r->at(0));
    }

    static size_t CountBackups(const GetReplicaListResponse& list) {
        size_t n = 0;
        for (const auto& d : list.replicas) {
            if (d.is_local_disk_replica() &&
                d.get_local_disk_descriptor().backup.has_value() &&
                d.get_local_disk_descriptor().backup.value()) {
                ++n;
            }
        }
        return n;
    }

    int64_t EvictionRepairCount() const {
        const auto metrics =
            MasterMetricManager::instance().serialize_metrics();
        const std::string prefix = "\nmaster_ssd_backup_evict_requeued_total ";
        const auto pos = metrics.find(prefix);
        if (pos == std::string::npos) {
            ADD_FAILURE() << "missing eviction repair counter";
            return -1;
        }
        return std::stoll(metrics.substr(pos + prefix.size()));
    }

    void PutWithBackup(const std::string& key) {
        ASSERT_NO_FATAL_FAILURE(PutOn(a_, key));
        PrimaryOffload(a_, key);
        BackupDone(b_, key);
        ASSERT_EQ(ResidencyFor(b_, key), BackupResidency::kInDram);
    }

    void AddRepairTarget() {
        Mount(c_, "seg_c", 0x300000000);
        EXPECT_TRUE(Heartbeat(c_).batches.empty());
    }

    void EvictLocal(const UUID& owner, const std::string& key) {
        ASSERT_TRUE(service_
                        ->EvictDiskReplica(owner, key, TenantId::Default(),
                                           ReplicaType::LOCAL_DISK)
                        .has_value());
    }

    void EvictWithoutRepair(const UUID& owner, const std::string& key) {
        const auto before = service_->GetSsdBackupStatsForTest();
        const auto count = EvictionRepairCount();
        ASSERT_NO_FATAL_FAILURE(EvictLocal(owner, key));
        EXPECT_EQ(EvictionRepairCount(), count);
        const auto after = service_->GetSsdBackupStatsForTest();
        EXPECT_EQ(after.objects_unplaced, before.objects_unplaced);
        EXPECT_EQ(after.batches_dispatched, before.batches_dispatched);
        EXPECT_EQ(after.waiting_tasks, before.waiting_tasks);
    }

    // Simulate a completion while the ordinary Put is still forming a batch
    // or offload-on-evict has suppressed the initial backup.
    void RegisterBackupOnB(const std::string& key, uint64_t batch_id) {
        const auto records =
            service_->DescribeSsdRecordsForTest({key}, TenantId::Default());
        ASSERT_EQ(records.size(), 1u);
        ASSERT_EQ(records[0].rfind("v=", 0), 0u);
        BackupBatch batch{};
        batch.batch_id = batch_id;
        batch.tasks.push_back({TenantId::Default().value(), key, 1024,
                               std::stoll(records[0].substr(2))});
        ASSERT_NO_FATAL_FAILURE(AckBackup(b_, "seg_b", batch));
        ASSERT_EQ(ResidencyFor(b_, key), BackupResidency::kInDram);
    }

    void CheckReputDuringRepair(const std::string& key, int64_t new_size);

    bool promotion_on_hit_ = false;
    uint64_t lease_ttl_ms_ = 0;
    UUID holder_for_residency_{};
    UUID c_{0xc, 0xc};
    UUID a_{0xa, 0xa};
    UUID b_{0xb, 0xb};
    UUID segments_[3];
    std::unique_ptr<MasterService> service_;
};

TEST_F(SsdBackupMasterTest, BackupHiddenWhilePrimaryReadable) {
    const UUID src = Put("k1");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "k1");
    BackupDone(dst, "k1");
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_completed, 1u);

    auto list = service_->GetReplicaList("k1", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 0u);
    EXPECT_EQ(Residency("k1"), BackupResidency::kInDram);
    EXPECT_EQ(Residency("missing"), BackupResidency::kMissing);
}

TEST_F(SsdBackupMasterTest, ReadablePrimaryOrderIgnoresBackupPosition) {
    const std::string key = "primary-order";
    const UUID src = Put(key);
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, key);
    auto primary = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(primary.has_value());
    ASSERT_EQ(primary->replicas.size(), 2u);
    const auto expected =
        struct_pack::serialize<std::string>(primary->replicas);
    BackupDone(dst, key);

    // Exercise backup after, before and between the readable DRAM/SSD
    // primaries. All primary descriptors, including their order, must survive.
    for (int position : {2, 0, 1}) {
        SCOPED_TRACE(position);
        if (position != 2) {
            std::shared_lock lock(
                MasterServiceTestPeer::MasterStateMutex(*service_));
            auto object = MasterServiceTestPeer::WriteObject(
                *service_, {TenantId::Default(), key});
            ASSERT_TRUE(object.has_value());
            auto replicas = object->metadata().MutablePart(0).replicas();
            ASSERT_EQ(replicas.size(), 3u);
            if (position == 0) {
                ASSERT_TRUE(replicas.back().is_local_disk_backup_replica());
                std::rotate(replicas.begin(), replicas.end() - 1,
                            replicas.end());
            } else {
                ASSERT_TRUE(replicas.front().is_local_disk_backup_replica());
                std::rotate(replicas.begin(), replicas.begin() + 1,
                            replicas.begin() + 2);
            }
        }
        auto actual = service_->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(actual.has_value());
        EXPECT_EQ(struct_pack::serialize<std::string>(actual->replicas),
                  expected);
    }
}

TEST_F(SsdBackupMasterTest, BackupServesReadAfterOwnerUnmount) {
    const UUID src = Put("k2");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "k2");
    BackupDone(dst, "k2");

    // Owner loses its DRAM segment and its SSD.
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());

    auto list = service_->GetReplicaList("k2", TenantId::Default());
    ASSERT_TRUE(list.has_value()) << list.error();
    ASSERT_EQ(list->replicas.size(), 1u);
    EXPECT_EQ(CountBackups(*list), 1u);
    EXPECT_EQ(list->replicas[0].get_local_disk_descriptor().client_id, dst);
    // Not stored on the replica; filled from the holder's backup heartbeat.
    EXPECT_EQ(list->replicas[0].get_local_disk_descriptor().transport_endpoint,
              dst == a_ ? "seg_a" : "seg_b");
    EXPECT_EQ(Residency("k2"), BackupResidency::kOwnerGone);
}

TEST_F(SsdBackupMasterTest, PrimarySsdReadRefreshesBackup) {
    const UUID src = Put("k3");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "k3");
    BackupDone(dst, "k3");
    // Drop DRAM only: primary SSD serves the read.
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    EXPECT_EQ(Residency("k3"), BackupResidency::kNoDram);

    auto list = service_->GetReplicaList("k3", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 0u);
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.refreshes.size(), 1u);
    EXPECT_EQ(resp.refreshes[0].key, "k3");
}

// Review F2: a same-size Upsert of an object held only by its SSD backup
// must reallocate, not "update in place" by dropping the only copy.
TEST_F(SsdBackupMasterTest, UpsertOfBackupOnlyObjectReallocates) {
    const UUID src = Put("ku");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "ku");
    BackupDone(dst, "ku");
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    auto started =
        service_->UpsertStart(dst, "ku", TenantId::Default(), 1024, config);
    ASSERT_TRUE(started.has_value()) << started.error();
    ASSERT_EQ(started->size(), 1u);
    EXPECT_TRUE((*started)[0].is_memory_replica());
    ASSERT_TRUE(
        service_->UpsertEnd(dst, "ku", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    auto list = service_->GetReplicaList("ku", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 0u);  // the old value's backup is gone
}

// ... and when no new buffer can be allocated, the old value stays readable.
TEST_F(SsdBackupMasterTest, FailedUpsertOfBackupOnlyObjectKeepsBackup) {
    const UUID src = Put("kv");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "kv");
    BackupDone(dst, "kv");
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    ASSERT_TRUE(service_->UnmountSegment(SegOf(dst), dst).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    EXPECT_FALSE(
        service_->UpsertStart(dst, "kv", TenantId::Default(), 1024, config)
            .has_value());
    auto list = service_->GetReplicaList("kv", TenantId::Default());
    ASSERT_TRUE(list.has_value()) << list.error();
    EXPECT_EQ(CountBackups(*list), 1u);
}

TEST_F(SsdBackupMasterTest, BackupHolderUnmountDropsBackup) {
    const UUID src = Put("k4");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "k4");
    BackupDone(dst, "k4");
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(dst).has_value());
    // Owner then goes away too: no backup left to serve.
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    auto list = service_->GetReplicaList("k4", TenantId::Default());
    EXPECT_FALSE(list.has_value());
}

TEST_F(SsdBackupMasterTest, StaleVersionRejected) {
    const UUID src = Put("k5");
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    auto stale = resp.batches[0].tasks;
    stale[0].version += 1;  // as if the key was re-put after batching
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "x";
    PrimaryOffload(src, "k5");
    const auto before = service_->GetSsdBackupStatsForTest();
    auto done = service_->NotifyBackupDone(dst, resp.batches[0].batch_id, stale,
                                           {meta});
    ASSERT_TRUE(done.has_value());
    // The refused entry is reported back so the holder drops its copy.
    EXPECT_EQ(done.value(), std::vector<uint32_t>{0});
    // A non-empty ACK that registered nothing is not a backup for the
    // put-to-backup latency.
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().backed_up_batches,
              before.backed_up_batches);
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    EXPECT_FALSE(
        service_->GetReplicaList("k5", TenantId::Default()).has_value());
}

TEST_F(SsdBackupMasterTest, DuplicateAckAddsOneBackup) {
    const UUID src = Put("k6");
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    const auto tasks = resp.batches[0].tasks;
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "x";
    PrimaryOffload(src, "k6");
    const auto before = service_->GetSsdBackupStatsForTest();
    auto first = service_->NotifyBackupDone(dst, 1, tasks, {meta});
    ASSERT_TRUE(first.has_value());
    EXPECT_TRUE(first->empty());
    // A resent ACK of a registered backup is not refused: the holder keeps
    // its mapping.
    auto again = service_->NotifyBackupDone(dst, 1, tasks, {meta});
    ASSERT_TRUE(again.has_value());
    EXPECT_TRUE(again->empty());
    // Registered once: one latency sample (the repeated ACK finds the batch
    // no longer in flight).
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().backed_up_batches,
              before.backed_up_batches + 1);
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    auto list = service_->GetReplicaList("k6", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(list->replicas.size(), 1u);
    EXPECT_EQ(CountBackups(*list), 1u);
}

// MST-09: an empty ACK (nothing written) releases the batch but is not
// protection: no backup replica, and the object is lost with its owner.
TEST_F(SsdBackupMasterTest, EmptyAckIsNotProtection) {
    const UUID src = Put("ke");
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    const auto before = service_->GetSsdBackupStatsForTest();
    auto done =
        service_->NotifyBackupDone(dst, resp.batches[0].batch_id, {}, {});
    ASSERT_TRUE(done.has_value());
    EXPECT_TRUE(done->empty());
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_completed,
              before.batches_completed + 1);
    auto backups =
        service_->BatchGetBackupReplicaList({"ke"}, TenantId::Default());
    ASSERT_EQ(backups.size(), 1u);
    EXPECT_FALSE(backups[0].has_value());
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    EXPECT_FALSE(
        service_->GetReplicaList("ke", TenantId::Default()).has_value());
}

TEST_F(SsdBackupMasterTest, LateAckAfterTimeoutRegistersAndCountsOnce) {
    const UUID src = Put("klate");
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    const auto batch_id = resp.batches[0].batch_id;
    const auto tasks = resp.batches[0].tasks;

    const auto before = service_->GetSsdBackupStatsForTest();
    auto empty_ack = service_->NotifyBackupDone(dst, batch_id, {}, {});
    ASSERT_TRUE(empty_ack.has_value());
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().late_confirmed_batches,
              before.late_confirmed_batches);

    // A stale-version ACK on a fresh batch also does not count, and returns
    // stale index 0.
    const UUID src2 = Put("klate2");
    const UUID dst2 = src2 == a_ ? b_ : a_;
    auto resp2 = Heartbeat(dst2);
    ASSERT_EQ(resp2.batches.size(), 1u);
    auto stale_tasks = resp2.batches[0].tasks;
    stale_tasks[0].version += 1;
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "x";
    auto stale_ack = service_->NotifyBackupDone(dst2, resp2.batches[0].batch_id,
                                                stale_tasks, {meta});
    ASSERT_TRUE(stale_ack.has_value());
    EXPECT_EQ(*stale_ack, std::vector<uint32_t>{0});
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().late_confirmed_batches,
              before.late_confirmed_batches);
}

TEST_F(SsdBackupMasterTest, RealTimedOutBatchLateAckRegistersAndCountsOnce) {
    // Reconfigure with a short task timeout (30 ms) so MasterService hits a
    // real coordinator timeout on BackupObjectHeartbeat, then accepts the late
    // NotifyBackupDone and increments late_confirmed_batches once.
    service_.reset();
    setenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS", "30", 1);
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = lease_ttl_ms_;
    service_ = std::make_unique<MasterService>(config);
    Mount(a_, "seg_a", 0x100000000);
    Mount(b_, "seg_b", 0x200000000);
    Heartbeat(a_);
    Heartbeat(b_);

    const UUID src = Put("klate_real");
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    const auto batch_id = resp.batches[0].batch_id;
    const auto tasks = resp.batches[0].tasks;

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    Heartbeat(dst);  // triggers ExpireInflight on master
    const auto after_to = service_->GetSsdBackupStatsForTest();
    ASSERT_EQ(after_to.batches_timed_out, 1u);
    EXPECT_EQ(after_to.late_confirmed_batches, 0u);

    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = dst == a_ ? "seg_a" : "seg_b";
    auto done = service_->NotifyBackupDone(dst, batch_id, tasks, {meta});
    ASSERT_TRUE(done.has_value());
    EXPECT_TRUE(done->empty());
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().late_confirmed_batches, 1u);

    // Duplicate late ACK does not double-count.
    auto dup = service_->NotifyBackupDone(dst, batch_id, tasks, {meta});
    ASSERT_TRUE(dup.has_value());
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().late_confirmed_batches, 1u);
    unsetenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS");
}

TEST(SsdBackupCoordinatorTest, ActiveTaskDedupAndLifecycleCleanup) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.defer_max_age = milliseconds(200);
    cfg.task_timeout = milliseconds(50);
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, holder{2, 2};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0);

    auto item_v1 = Item("kdup", 100);
    item_v1.version = 1;
    coord.OnPut(src, "", item_v1, t0);
    EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);
    coord.OnPut(src, "", item_v1, t0 + milliseconds(5));
    EXPECT_EQ(coord.GetStats().dedup_skipped, 1u);
    EXPECT_EQ(coord.GetStats().batches_dispatched, 1u);

    auto b1 = coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0).batches;
    ASSERT_EQ(b1.size(), 1u);
    coord.OnPut(src, "", item_v1, t0 + milliseconds(10));
    EXPECT_EQ(coord.GetStats().dedup_skipped, 2u);

    coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0 + milliseconds(100));
    EXPECT_EQ(coord.GetStats().batches_timed_out, 1u);
    coord.OnPut(src, "", item_v1, t0 + milliseconds(100));
    EXPECT_EQ(coord.GetStats().batches_dispatched, 2u);

    auto b2 = coord
                  .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                               t0 + milliseconds(100))
                  .batches;
    ASSERT_EQ(b2.size(), 1u);
    coord.ReleaseBatchActiveTasks(holder, b1[0].batch_id);
    coord.OnPut(src, "", item_v1, t0 + milliseconds(105));
    EXPECT_EQ(coord.GetStats().dedup_skipped, 3u);

    EXPECT_TRUE(coord.OnBatchDone(holder, b2[0].batch_id));
    EXPECT_FALSE(coord.OnBatchDone(holder, b2[0].batch_id));
    coord.CompleteActiveTask("", "kdup", 1, b2[0].batch_id, holder);
    coord.ReleaseBatchActiveTasks(holder, b2[0].batch_id);

    coord.OnPut(src, "", item_v1, t0 + milliseconds(110));
    EXPECT_EQ(coord.GetStats().batches_dispatched, 3u);

    auto item_v2 = Item("kdup", 100);
    item_v2.version = 2;
    coord.OnPut(src, "", item_v2, t0 + milliseconds(115));
    EXPECT_EQ(coord.GetStats().dedup_skipped, 3u);

    auto item_exp = Item("kexp", 100);
    item_exp.version = 9;
    coord.OnPut(src, "", item_exp, t0 + milliseconds(120));
    coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0 + milliseconds(400));
    coord.OnPut(src, "", item_exp, t0 + milliseconds(400));
    EXPECT_EQ(coord.GetStats().dedup_skipped, 3u);
}

TEST(SsdBackupCoordinatorTest,
     MigratedWaitingAndQueuedTasksPreserveAgeAndOrder) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.defer_max_age = milliseconds(200);
    cfg.task_timeout = milliseconds(50);
    cfg.candidate_stale_after = std::chrono::hours(1);
    const UUID src_a{10, 10}, src_b{11, 11}, holder{2, 2};
    const auto t0 = Clock::now();

    // Deferred task on A migrated to B preserves oldest_put across A removal.
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src_a, "ha");
        coord.SetClientHost(src_b, "hb");
        coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0);
        coord.OnPut(src_a, "ha", Item("filler", 100), t0);
        auto bf =
            coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0).batches;
        ASSERT_EQ(bf.size(), 1u);

        auto item = Item("kmig", 100);
        item.version = 77;
        coord.OnPut(src_a, "ha", item, t0 + milliseconds(5));
        coord.OnPut(src_b, "hb", item, t0 + milliseconds(10), src_a);
        coord.RemoveClient(src_a, t0 + milliseconds(15));
        EXPECT_TRUE(coord.OnBatchDone(holder, bf[0].batch_id));
        auto bm = coord
                      .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                                   t0 + milliseconds(20))
                      .batches;
        ASSERT_EQ(bm.size(), 1u);
        EXPECT_EQ(bm[0].source_client_id, src_b);
        EXPECT_EQ(bm[0].tasks[0].key, "kmig");
        EXPECT_TRUE(coord.OnBatchDone(holder, bm[0].batch_id));
        coord.CompleteActiveTask("", "kmig", 77, bm[0].batch_id, holder);
        coord.ReleaseBatchActiveTasks(holder, bm[0].batch_id);
        auto lat = coord.RecordBackedUp(bm[0].batch_id, t0 + milliseconds(104),
                                        holder);
        ASSERT_TRUE(lat.has_value());
        EXPECT_NEAR(*lat, 0.099, 1e-6);
    }

    // Queued (undelivered) task on holder migrates to B before A goes away.
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src_a, "ha");
        coord.SetClientHost(src_b, "hb");
        coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0);
        auto item = Item("kqueued", 100);
        item.version = 88;
        coord.OnPut(src_a, "ha", item, t0);
        coord.OnPut(src_b, "hb", item, t0 + milliseconds(5), src_a);
        coord.RemoveClient(src_a, t0 + milliseconds(10));
        auto bq = coord
                      .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                                   t0 + milliseconds(15))
                      .batches;
        ASSERT_EQ(bq.size(), 1u);
        EXPECT_EQ(bq[0].source_client_id, src_b);
        EXPECT_EQ(bq[0].tasks[0].key, "kqueued");
    }

    // Migrated waiting task keeps original `since` and orders ahead of newer
    // deferred tasks on the destination source (within the same deferred
    // queue).
    {
        SsdBackupCoordinator coord(cfg);
        coord.SetClientHost(src_a, "ha");
        coord.SetClientHost(src_b, "hb");
        coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0);
        coord.OnPut(src_b, "hb", Item("fill", 100), t0);
        auto bfill =
            coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0).batches;
        ASSERT_EQ(bfill.size(), 1u);

        auto item_old = Item("kold", 100);
        item_old.version = 55;
        coord.OnPut(src_a, "ha", item_old, t0);  // since = t0
        auto item_new = Item("knew", 100);
        item_new.version = 56;
        // Same (src_b, also_avoid=src_a) queue as migrated kold.
        coord.OnPut(src_b, "hb", item_new, t0 + milliseconds(20),
                    src_a);  // since = +20
        // Migrate kold onto (src_b, also_avoid=src_a) at +40ms; must sort ahead
        // of knew inside pending.deferred.
        coord.OnPut(src_b, "hb", item_old, t0 + milliseconds(40), src_a);
        EXPECT_TRUE(coord.OnBatchDone(holder, bfill[0].batch_id));
        auto b1 = coord
                      .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                                   t0 + milliseconds(45))
                      .batches;
        ASSERT_EQ(b1.size(), 1u);
        EXPECT_EQ(b1[0].tasks[0].key, "kold");
        EXPECT_TRUE(coord.OnBatchDone(holder, b1[0].batch_id));
        auto b2 = coord
                      .OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                                   t0 + milliseconds(45))
                      .batches;
        ASSERT_EQ(b2.size(), 1u);
        EXPECT_EQ(b2[0].tasks[0].key, "knew");
    }

    // Migrated waiting task expires on original `since`, while normal forming
    // batch keeps defer_max_age measured from FlushSource (`now`).
    {
        auto cfg_form = cfg;
        cfg_form.batch_keys = 2;
        cfg_form.batch_max_age = milliseconds(150);
        cfg_form.task_timeout = std::chrono::hours(1);
        SsdBackupCoordinator coord(cfg_form);
        coord.SetClientHost(src_a, "ha");
        coord.SetClientHost(src_b, "hb");
        coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0);
        coord.OnPut(src_b, "hb", Item("fill", 50), t0);
        coord.OnPut(src_b, "hb", Item("fill2", 50), t0);
        auto bf =
            coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30, t0).batches;
        ASSERT_EQ(bf.size(), 1u);

        // First item at t0, flushed at +150ms (while fill is still inflight) ->
        // deferred at +150ms with since=+150ms, not t0.
        // At +210ms (60ms after flush < 200ms), norm1+norm2 must NOT expire.
        coord.OnPut(src_b, "hb", Item("norm1", 50), t0);
        coord.OnPut(src_b, "hb", Item("norm2", 50), t0 + milliseconds(150));
        EXPECT_EQ(coord.GetStats().batches_deferred, 1u);
        coord.OnHeartbeat(holder, "h2", "ep2", 0, 1 << 30,
                          t0 + milliseconds(210));
        EXPECT_EQ(coord.GetStats().deferred_expired, 0u);
    }
}

TEST(SsdBackupCoordinatorTest,
     OldBatchRequeueDoesNotClobberSameVersionMigration) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 1;
    cfg.max_inflight_bytes_per_client = 100;
    cfg.defer_max_age = std::chrono::hours(1);
    cfg.candidate_stale_after = std::chrono::hours(1);
    SsdBackupCoordinator coord(cfg);
    const UUID src_a{10, 10}, src_b{11, 11}, holder1{2, 2}, holder2{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(src_a, "ha");
    coord.SetClientHost(src_b, "hb");
    coord.OnHeartbeat(holder1, "h2", "ep2", 0, 1 << 30, t0);

    // Same-version replacement from src_b after v1 was already queued on
    // holder1: removing holder1 must requeue nothing stale and must not clobber
    // src_b's active task on holder2.
    auto item = Item("ksame", 100);
    item.version = 42;
    coord.OnPut(src_a, "ha", item, t0);
    coord.OnHeartbeat(holder2, "h3", "ep3", 0, 1 << 30, t0 + milliseconds(5));
    coord.OnPut(src_b, "hb", item, t0 + milliseconds(5), src_a);
    // Remove holder1 (old holder if any remained) and check holder2/dedup.
    coord.RemoveClient(holder1, t0 + milliseconds(10));
    coord.OnPut(src_b, "hb", item, t0 + milliseconds(15), src_a);
    EXPECT_EQ(coord.GetStats().dedup_skipped, 1u);
}

TEST_F(SsdBackupMasterTest, PromotionAfterPutDoesNotDuplicateActiveTask) {
    // Enable promotion on hit on a fresh 3-client master so PromoteFromPrimary
    // really runs RearmBackupAfterPrimaryPromotion while initial backup batch
    // is still in flight.
    service_.reset();
    promotion_on_hit_ = true;
    SsdBackupMasterTest::SetUp();
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);

    const UUID src = Put("kprom");
    PrimaryOffload(src, "kprom");
    // Drain put-time backup batch onto holder (delivered, not yet ACKed).
    UUID holder{};
    BackupBatch inflight_batch;
    for (const UUID& cand : {a_, b_, c_}) {
        if (cand == src) continue;
        auto r = Heartbeat(cand);
        if (!r.batches.empty()) {
            holder = cand;
            inflight_batch = r.batches[0];
            break;
        }
    }
    ASSERT_NE(holder, UUID{});
    const auto before = service_->GetSsdBackupStatsForTest();

    // Unmount src's DRAM and promote from src's primary SSD to the third
    // client: the in-flight backup on `holder` stays off the new DRAM host.
    // (A DRAM copy landing on `holder` itself makes a successor take over:
    // SsdBackupAckPlacementTest.)
    UUID third{};
    for (const UUID& cand : {a_, b_, c_}) {
        if (cand != src && cand != holder) third = cand;
    }
    const std::string third_seg =
        third == a_ ? "seg_a" : (third == b_ ? "seg_b" : "seg_c");
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(
        service_->GetReplicaList("kprom", TenantId::Default()).has_value());
    auto ptasks = service_->PromotionObjectHeartbeat(src);
    ASSERT_TRUE(ptasks.has_value() && ptasks->size() == 1);
    ASSERT_TRUE(service_
                    ->PromotionAllocStart(src, "kprom", TenantId::Default(),
                                          ptasks->at(0).size, {third_seg})
                    .has_value());
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(src, "kprom", TenantId::Default())
            .has_value());

    // While inflight_batch is active on holder, Rearm must not enqueue a
    // second batch (or if migrated, must not duplicate).
    size_t extra_batches = 0;
    for (const UUID& cand : {a_, b_, c_}) {
        auto r = Heartbeat(cand);
        extra_batches += r.batches.size();
    }
    // holder != new DRAM owner: inflight_batch is still valid and Rearm
    // deduplicates it -> 0 extra batches.
    EXPECT_EQ(extra_batches, 0u);
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_dispatched,
              before.batches_dispatched);
}

// MST-09: ACKs arriving out of order across generations. v2's backup is
// registered first; the late ACK of v1's batch is refused as stale and does
// not replace or remove v2's backup.
TEST_F(SsdBackupMasterTest, ReorderedGenerationAcks) {
    const UUID src1 = Put("kr");
    const UUID dst1 = src1 == a_ ? b_ : a_;
    auto r1 = Heartbeat(dst1);
    ASSERT_EQ(r1.batches.size(), 1u);
    const BackupBatch v1 = r1.batches[0];
    ASSERT_TRUE(service_->Remove("kr", TenantId::Default(), true).has_value());
    const UUID src2 = Put("kr");
    const UUID dst2 = src2 == a_ ? b_ : a_;
    auto r2 = Heartbeat(dst2);
    ASSERT_EQ(r2.batches.size(), 1u);
    const BackupBatch v2 = r2.batches[0];
    ASSERT_NE(v1.tasks[0].version, v2.tasks[0].version);
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "x";
    auto ack2 = service_->NotifyBackupDone(dst2, v2.batch_id, v2.tasks, {meta});
    ASSERT_TRUE(ack2.has_value());
    EXPECT_TRUE(ack2->empty());
    auto ack1 = service_->NotifyBackupDone(dst1, v1.batch_id, v1.tasks, {meta});
    ASSERT_TRUE(ack1.has_value());
    EXPECT_EQ(ack1.value(), std::vector<uint32_t>{0});  // stale
    auto backups =
        service_->BatchGetBackupReplicaList({"kr"}, TenantId::Default());
    ASSERT_EQ(backups.size(), 1u);
    ASSERT_TRUE(backups[0].has_value());
    ASSERT_EQ(backups[0]->replicas.size(), 1u);
    EXPECT_EQ(backups[0]->replicas[0].get_local_disk_descriptor().client_id,
              dst2);
}

// The backup read fallback follows a failed user read, so it marks the
// object as read since its put (refresh_disk_on_evict). Writing and backing
// it up does not.
TEST_F(SsdBackupMasterTest, BackupReadFallbackMarksUserRead) {
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(service_->PutStart(a_, "kf", TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(
        service_->PutEnd(a_, "kf", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    BackupDoneAnyHolder(UUID{});
    MasterServiceTestPeer peer(*service_);
    EXPECT_EQ(peer.UserReadSincePutForTesting("kf"),
              std::optional<bool>(false));

    auto backups =
        service_->BatchGetBackupReplicaList({"kf"}, TenantId::Default());
    ASSERT_EQ(backups.size(), 1u);
    ASSERT_TRUE(backups[0].has_value());
    EXPECT_EQ(peer.UserReadSincePutForTesting("kf"), std::optional<bool>(true));
}

// RPC-03: malformed or out-of-place backup requests and their defined
// results (BackupObjectHeartbeat, NotifyBackupDone, QueryBackupResidency,
// BatchGetBackupReplicaList).
TEST_F(SsdBackupMasterTest, MalformedBackupRequests) {
    const UUID unknown{0x99, 0x99};
    // Heartbeat: negative usage or capacity; unknown client.
    auto hb = service_->BackupObjectHeartbeat(a_, "seg_a", -1, 1 << 30);
    ASSERT_FALSE(hb.has_value());
    EXPECT_EQ(hb.error(), ErrorCode::INVALID_PARAMS);
    hb = service_->BackupObjectHeartbeat(a_, "seg_a", 0, -1);
    ASSERT_FALSE(hb.has_value());
    EXPECT_EQ(hb.error(), ErrorCode::INVALID_PARAMS);
    hb = service_->BackupObjectHeartbeat(unknown, "x", 0, 1 << 30);
    ASSERT_FALSE(hb.has_value());
    EXPECT_EQ(hb.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    const UUID src = Put("km");
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    const auto batch = resp.batches[0];
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "x";
    // Tasks and metadatas of different length.
    auto done =
        service_->NotifyBackupDone(dst, batch.batch_id, batch.tasks, {});
    ASSERT_FALSE(done.has_value());
    EXPECT_EQ(done.error(), ErrorCode::INVALID_PARAMS);
    // Zero and negative sizes: skipped, not stale, no backup added.
    for (int64_t size : {int64_t{0}, int64_t{-1}}) {
        StorageObjectMetadata bad = meta;
        bad.data_size = size;
        done =
            service_->NotifyBackupDone(dst, batch.batch_id, batch.tasks, {bad});
        ASSERT_TRUE(done.has_value());
        EXPECT_TRUE(done->empty());
    }
    // Unknown holder.
    done = service_->NotifyBackupDone(unknown, batch.batch_id, batch.tasks,
                                      {meta});
    ASSERT_FALSE(done.has_value());
    EXPECT_EQ(done.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // Unknown key in the task: reported stale.
    BackupTaskItem ghost = batch.tasks[0];
    ghost.key = "no-such-key";
    done = service_->NotifyBackupDone(dst, batch.batch_id, {ghost}, {meta});
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done.value(), std::vector<uint32_t>{0});
    // Nothing above registered a backup for "km".
    auto none =
        service_->BatchGetBackupReplicaList({"km"}, TenantId::Default());
    ASSERT_EQ(none.size(), 1u);
    EXPECT_FALSE(none[0].has_value());
    // Residency: more than 1000 keys is refused; an empty query is fine;
    // an unknown key answers kMissing.
    std::vector<BackupRefreshItem> too_many(
        1001, BackupRefreshItem{TenantId::Default().value(), "km"});
    auto res = service_->QueryBackupResidency(dst, too_many);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
    res = service_->QueryBackupResidency(dst, {});
    ASSERT_TRUE(res.has_value());
    EXPECT_TRUE(res->empty());
    EXPECT_EQ(ResidencyFor(dst, "no-such-key"), BackupResidency::kMissing);
}

// RPC-03: a backup registered by a holder that never sent a backup heartbeat
// has no endpoint, so it is not handed to readers (REPLICA_IS_NOT_READY).
TEST_F(SsdBackupMasterTest, BackupWithoutHolderEndpointIsNotServed) {
    // c_ never sends a backup heartbeat. It mounts only after the put (so
    // the object's DRAM copy is not on it); its DRAM segment makes its host
    // known, which a backup registration needs.
    const UUID src = Put("kn");
    Mount(c_, "seg_c", 0x300000000);
    const UUID dst = src == a_ ? b_ : a_;
    auto resp = Heartbeat(dst);  // the batch went to dst; c_ reports it
    ASSERT_EQ(resp.batches.size(), 1u);
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    ASSERT_TRUE(service_
                    ->NotifyBackupDone(c_, resp.batches[0].batch_id,
                                       resp.batches[0].tasks, {meta})
                    .has_value());
    auto list =
        service_->BatchGetBackupReplicaList({"kn"}, TenantId::Default());
    ASSERT_EQ(list.size(), 1u);
    ASSERT_FALSE(list[0].has_value());
    EXPECT_EQ(list[0].error(), ErrorCode::REPLICA_IS_NOT_READY);

    // The normal read path must also reject the backup when it is the only
    // remaining copy, until the holder publishes its endpoint.
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    auto only_backup = service_->GetReplicaList("kn", TenantId::Default());
    ASSERT_FALSE(only_backup.has_value());
    EXPECT_EQ(only_backup.error(), ErrorCode::REPLICA_IS_NOT_READY);

    Heartbeat(c_);
    only_backup = service_->GetReplicaList("kn", TenantId::Default());
    ASSERT_TRUE(only_backup.has_value());
    ASSERT_EQ(only_backup->replicas.size(), 1u);
    EXPECT_EQ(CountBackups(*only_backup), 1u);
    const auto& descriptor =
        only_backup->replicas[0].get_local_disk_descriptor();
    EXPECT_EQ(descriptor.client_id, c_);
    EXPECT_EQ(descriptor.transport_endpoint, "seg_c");
}

// A registered backup whose holder has not published its endpoint yet is
// still the object's off-host protection (its SSD is mounted, its placement
// checks out), so another holder's late ACK does not replace it; it is only
// not readable until the endpoint arrives.
TEST_F(SsdBackupMasterTest, BackupWithoutEndpointStillProtects) {
    const UUID src = Put("ke");
    const UUID with_endpoint = src == a_ ? b_ : a_;
    // c_ mounts after the put (the DRAM copy is not on it) and never sends a
    // backup heartbeat, so it has no endpoint.
    Mount(c_, "seg_c", 0x300000000);
    auto resp = Heartbeat(with_endpoint);
    ASSERT_EQ(resp.batches.size(), 1u);
    const BackupBatch batch = resp.batches[0];
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "x";
    // c_ writes the object first (e.g. an older placement of the same
    // version): registered.
    auto first = service_->NotifyBackupDone(c_, 0, batch.tasks, {meta});
    ASSERT_TRUE(first.has_value());
    EXPECT_TRUE(first->empty());
    // The holder with an endpoint answers late: refused, c_'s copy kept.
    auto late = service_->NotifyBackupDone(with_endpoint, batch.batch_id,
                                           batch.tasks, {meta});
    ASSERT_TRUE(late.has_value());
    EXPECT_EQ(*late, std::vector<uint32_t>{0});
    auto d = service_->DescribeSsdBackupsForAdmin({"ke"}, TenantId::Default());
    EXPECT_NE(d[0].find("backup=" + UuidToString(c_)), std::string::npos)
        << d[0];
    // Not readable as a fallback until c_ publishes its endpoint.
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    auto only_backup = service_->GetReplicaList("ke", TenantId::Default());
    ASSERT_FALSE(only_backup.has_value());
    EXPECT_EQ(only_backup.error(), ErrorCode::REPLICA_IS_NOT_READY);
    Heartbeat(c_);
    only_backup = service_->GetReplicaList("ke", TenantId::Default());
    ASSERT_TRUE(only_backup.has_value()) << only_backup.error();
    ASSERT_EQ(only_backup->replicas.size(), 1u);
    const auto& descriptor =
        only_backup->replicas[0].get_local_disk_descriptor();
    EXPECT_EQ(descriptor.client_id, c_);
    EXPECT_EQ(descriptor.transport_endpoint, "seg_c");
}

// MST-12: with a non-zero lease, a primary read and a backup read each hold
// a read lease: Remove is refused (OBJECT_HAS_LEASE) until it expires, and
// works after. The backup stays intact while the lease is held.
class SsdBackupLeaseTest : public SsdBackupMasterTest {
   protected:
    void SetUp() override {
        lease_ttl_ms_ = 300;
        SsdBackupMasterTest::SetUp();
    }
};

TEST_F(SsdBackupLeaseTest, ReadLeasesBlockRemoveUntilExpiry) {
    using std::chrono::milliseconds;
    // Primary lease.
    Put("kl1");
    ASSERT_TRUE(
        service_->GetReplicaList("kl1", TenantId::Default()).has_value());
    auto removed = service_->Remove("kl1", TenantId::Default());
    ASSERT_FALSE(removed.has_value());
    EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
    std::this_thread::sleep_for(milliseconds(400));
    EXPECT_TRUE(service_->Remove("kl1", TenantId::Default()).has_value());
    // Release kl1's dispatched backup batch (empty ACK), so the next
    // heartbeat carries only kl2's.
    for (const UUID& c : {a_, b_}) {
        for (const auto& b : Heartbeat(c).batches) {
            (void)service_->NotifyBackupDone(c, b.batch_id, {}, {});
        }
    }

    // Backup lease: only the backup is left after the owner goes away.
    const UUID src = Put("kl2");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "kl2");
    BackupDone(dst, "kl2");
    std::this_thread::sleep_for(milliseconds(400));  // Put's own lease
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    auto backups =
        service_->BatchGetBackupReplicaList({"kl2"}, TenantId::Default());
    ASSERT_EQ(backups.size(), 1u);
    ASSERT_TRUE(backups[0].has_value());
    EXPECT_EQ(backups[0]->lease_ttl_ms, 300u);
    removed = service_->Remove("kl2", TenantId::Default());
    ASSERT_FALSE(removed.has_value());
    EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
    auto still = service_->GetReplicaList("kl2", TenantId::Default());
    ASSERT_TRUE(still.has_value());
    EXPECT_EQ(CountBackups(*still), 1u);
    std::this_thread::sleep_for(milliseconds(400));
    EXPECT_TRUE(service_->Remove("kl2", TenantId::Default()).has_value());
    EXPECT_FALSE(
        service_->GetReplicaList("kl2", TenantId::Default()).has_value());
}

// MST-12 (mutations): while a read lease is held, eviction keeps the leased
// DRAM copy and Upsert (same or different size) of an object with an SSD
// primary and a backup is refused with OBJECT_HAS_LEASE, keeping both. After
// the lease expires, eviction drops the DRAM copy and Upsert goes through.
TEST_F(SsdBackupLeaseTest, LeasesHoldEvictionAndUpsertUntilExpiry) {
    using std::chrono::milliseconds;
    const auto memory_replicas = [](const GetReplicaListResponse& l) {
        size_t n = 0;
        for (const auto& d : l.replicas) {
            if (d.is_memory_replica() && d.status == ReplicaStatus::COMPLETE)
                ++n;
        }
        return n;
    };
    const auto backups_of = [&](const std::string& key) {
        auto r =
            service_->BatchGetBackupReplicaList({key}, TenantId::Default());
        return r.size() == 1 && r[0].has_value() ? CountBackups(*r[0]) : 0u;
    };
    // Eviction against a held lease. The object's SSD primary and backup
    // have landed, so nothing but the lease keeps eviction from freeing the
    // DRAM copy (a memory-only object would be queued for offload instead).
    const UUID esrc = Put("ke");
    PrimaryOffload(esrc, "ke");
    BackupDone(esrc == a_ ? b_ : a_, "ke");
    std::this_thread::sleep_for(milliseconds(400));  // earlier leases
    ASSERT_TRUE(
        service_->GetReplicaList("ke", TenantId::Default()).has_value());
    MasterServiceTestPeer(*service_).RunBatchEvictForTesting(1.0, 1.0);
    auto kept = service_->GetReplicaList("ke", TenantId::Default());
    ASSERT_TRUE(kept.has_value()) << "leased object evicted";
    EXPECT_EQ(memory_replicas(*kept), 1u) << "leased DRAM copy evicted";
    std::this_thread::sleep_for(milliseconds(400));  // that read's lease too
    MasterServiceTestPeer(*service_).RunBatchEvictForTesting(1.0, 1.0);
    auto gone = service_->GetReplicaList("ke", TenantId::Default());
    ASSERT_TRUE(gone.has_value()) << "SSD primary must stay";
    EXPECT_EQ(memory_replicas(*gone), 0u)
        << "expired lease still protected the DRAM copy";
    EXPECT_EQ(backups_of("ke"), 1u);

    // Upsert against a held lease (SSD primary + backup).
    const UUID src = Put("ku");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "ku");
    BackupDone(dst, "ku");
    std::this_thread::sleep_for(milliseconds(400));
    ASSERT_TRUE(
        service_->GetReplicaList("ku", TenantId::Default()).has_value());
    ReplicateConfig config;
    config.replica_num = 1;
    for (int64_t size : {1024, 2048}) {
        SCOPED_TRACE(size);
        auto up =
            service_->UpsertStart(src, "ku", TenantId::Default(), size, config);
        ASSERT_FALSE(up.has_value());
        EXPECT_EQ(up.error(), ErrorCode::OBJECT_HAS_LEASE);
    }
    auto still = service_->GetReplicaList("ku", TenantId::Default());
    ASSERT_TRUE(still.has_value());
    EXPECT_EQ(memory_replicas(*still), 1u);
    EXPECT_EQ(backups_of("ku"), 1u);  // the backup query shows it
    std::this_thread::sleep_for(milliseconds(400));
    auto up =
        service_->UpsertStart(src, "ku", TenantId::Default(), 2048, config);
    ASSERT_TRUE(up.has_value()) << toString(up.error());
    ASSERT_TRUE(
        service_->UpsertEnd(src, "ku", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    auto after = service_->GetReplicaList("ku", TenantId::Default());
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(memory_replicas(*after), 1u);
    for (const auto& d : after->replicas) {
        if (d.is_memory_replica()) {
            EXPECT_EQ(d.get_memory_descriptor().buffer_descriptor.size_, 2048u);
        }
    }
}

// MST-04: placement by host, not by client or segment. Host H1 runs client
// a (two DRAM segments) and client d (another process); H2 runs b, H3 runs
// c. A backup never lands on the source's host, also when the source is the
// second segment of a, the co-located client d, or a segment that was
// unmounted and mounted again; when a holder goes away the requeued backup
// again avoids the source's host.
class SsdBackupHostTest : public SsdBackupMasterTest {
   protected:
    void SetUp() override {
        SsdBackupMasterTest::SetUp();
        a2_.id = generate_uuid();
        a2_.name = "seg_a2";
        a2_.base = 0x500000000;
        a2_.size = 64 * 1024 * 1024;
        a2_.te_endpoint = "seg_a2";
        a2_.host_id = "host_seg_a";
        ASSERT_TRUE(service_->MountSegment(a2_, a_).has_value());
        Mount(c_, "seg_c", 0x300000000);
        Mount(d_, "seg_d", 0x600000000, "host_seg_a");
        for (const auto& [c, ep] : Clients()) {
            ASSERT_TRUE(service_->BackupObjectHeartbeat(c, ep, 0, 1 << 30));
        }
    }
    std::vector<std::pair<UUID, std::string>> Clients() const {
        return {{a_, "seg_a"}, {b_, "seg_b"}, {c_, "seg_c"}, {d_, "seg_d"}};
    }
    std::string HostOf(const UUID& c) const {
        return (c == a_ || c == d_) ? "H1" : (c == b_ ? "H2" : "H3");
    }
    UUID OwnerOfEndpoint(const std::string& ep) const {
        if (ep == "seg_a" || ep == "seg_a2") return a_;
        if (ep == "seg_b") return b_;
        if (ep == "seg_c") return c_;
        return d_;
    }
    // Put `key` with its DRAM copy on `segment`; returns the owner.
    UUID PutOn(const std::string& key, const std::string& segment) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segment = segment;
        EXPECT_TRUE(
            service_->PutStart(a_, key, TenantId::Default(), 1024, config)
                .has_value());
        EXPECT_TRUE(
            service_->PutEnd(a_, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
        auto list = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(list.has_value());
        return OwnerOfEndpoint(list->replicas.at(0)
                                   .get_memory_descriptor()
                                   .buffer_descriptor.transport_endpoint_);
    }
    // Delivers and acknowledges every pending batch; key -> holder.
    std::map<std::string, UUID> DeliverAll(const std::set<UUID>& skip = {}) {
        std::map<std::string, UUID> placed;
        for (int round = 0; round < 10; ++round) {
            bool any = false;
            for (const auto& [c, ep] : Clients()) {
                if (skip.count(c)) continue;
                auto r = service_->BackupObjectHeartbeat(c, ep, 0, 1 << 30);
                if (!r) continue;
                for (const auto& b : r->batches) {
                    any = true;
                    std::vector<StorageObjectMetadata> metas(b.tasks.size());
                    for (auto& m : metas) {
                        m.data_size = 1024;
                        m.transport_endpoint = ep;
                    }
                    EXPECT_TRUE(
                        service_
                            ->NotifyBackupDone(c, b.batch_id, b.tasks, metas)
                            .has_value());
                    for (const auto& t : b.tasks) placed[t.key] = c;
                }
            }
            if (!any) break;
        }
        return placed;
    }
    Segment a2_;
    UUID d_{0xd, 0xd};
};

TEST_F(SsdBackupHostTest, PlacementAndReprotectionAvoidSourceHost) {
    // a's second segment is unmounted and mounted again (new segment id)
    // before any key is placed on it; unmounting later would drop the DRAM
    // copies placed there.
    ASSERT_TRUE(service_->UnmountSegment(a2_.id, a_).has_value());
    a2_.id = generate_uuid();
    ASSERT_TRUE(service_->MountSegment(a2_, a_).has_value());
    std::map<std::string, UUID> src;
    for (int i = 0; i < 4; ++i) {
        const auto n = std::to_string(i);
        src["ha" + n] = PutOn("ha" + n, "seg_a2");
        src["hd" + n] = PutOn("hd" + n, "seg_d");
        src["hc" + n] = PutOn("hc" + n, "seg_c");
        ASSERT_EQ(src["ha" + n], a_);
        ASSERT_EQ(src["hd" + n], d_);
        ASSERT_EQ(src["hc" + n], c_);
    }

    auto placed = DeliverAll();
    std::set<UUID> holders;
    for (const auto& [key, s] : src) {
        SCOPED_TRACE(key);
        ASSERT_TRUE(placed.count(key)) << "no backup placed";
        EXPECT_NE(HostOf(placed[key]), HostOf(s));
        holders.insert(placed[key]);
    }
    // Re-protection: the holder of ha0 loses its disk; its backups are
    // requeued and must again avoid each key's source host.
    const UUID gone = placed["ha0"];
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(gone).has_value());
    auto again = DeliverAll({gone});
    size_t requeued = 0;
    for (const auto& [key, holder] : placed) {
        if (holder != gone) continue;
        SCOPED_TRACE(key);
        ASSERT_TRUE(again.count(key)) << "backup not re-placed";
        EXPECT_NE(again[key], gone);
        EXPECT_NE(HostOf(again[key]), HostOf(src[key]));
        ++requeued;
    }
    EXPECT_GT(requeued, 0u);
}

class SsdBackupPromotionTest : public SsdBackupMasterTest {
   protected:
    void SetUp() override {
        promotion_on_hit_ = true;
        SsdBackupMasterTest::SetUp();
    }
};

// Backup registration checks the placement against the DRAM copy present at
// ACK time (one DRAM copy per object), not at dispatch.
// Allocation strategy for the promotion tries: fails the first `fail_first`
// calls with NO_AVAILABLE_HANDLE, then defers to the real strategy. Records the
// excluded segments of every call.
class ScriptedPromotionStrategy : public AllocationStrategy {
   public:
    ScriptedPromotionStrategy(std::shared_ptr<AllocationStrategy> real,
                              int fail_first)
        : real_(std::move(real)), fail_first_(fail_first) {}
    using AllocationStrategy::Allocate;
    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& manager, const size_t slice_length,
        const size_t replica_num,
        const std::vector<std::string>& preferred_segments,
        const std::set<std::string>& excluded_segments,
        const ReplicaType replica_type) override {
        excluded.push_back(excluded_segments);
        if (static_cast<int>(excluded.size()) <= fail_first_) {
            succeeded.push_back(false);
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        auto result = real_->Allocate(manager, slice_length, replica_num,
                                      preferred_segments, excluded_segments,
                                      replica_type);
        succeeded.push_back(result.has_value());
        return result;
    }
    tl::expected<Replica, ErrorCode> AllocateFrom(
        const AllocatorManager& manager, const size_t slice_length,
        const std::string& segment_name) override {
        return real_->AllocateFrom(manager, slice_length, segment_name);
    }
    std::vector<std::set<std::string>> excluded;
    std::vector<bool> succeeded;

   private:
    std::shared_ptr<AllocationStrategy> real_;
    int fail_first_;
};

// Installs a ScriptedPromotionStrategy on `service` for its lifetime.
class ScopedScriptedStrategy {
   public:
    ScopedScriptedStrategy(MasterService& service, int fail_first)
        : slot_(MasterServiceTestPeer::AllocationStrategy(service)),
          saved_(slot_),
          scripted_(
              std::make_shared<ScriptedPromotionStrategy>(saved_, fail_first)) {
        slot_ = scripted_;
    }
    ~ScopedScriptedStrategy() { slot_ = saved_; }
    ScriptedPromotionStrategy& operator*() { return *scripted_; }
    ScriptedPromotionStrategy* operator->() { return scripted_.get(); }

   private:
    std::shared_ptr<AllocationStrategy>& slot_;
    std::shared_ptr<AllocationStrategy> saved_;
    std::shared_ptr<ScriptedPromotionStrategy> scripted_;
};

class SsdBackupAckPlacementTest : public SsdBackupPromotionTest {
   protected:
    void SetUp() override {
        // Short task timeout for the late-ACK cases.
        setenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS", "200", 1);
        SsdBackupPromotionTest::SetUp();
        unsetenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS");
    }
    std::string SegName(const UUID& c) const {
        return c == a_ ? "seg_a" : (c == b_ ? "seg_b" : "seg_c");
    }
    void PutOn(const UUID& owner, const std::string& key) {
        ReplicateConfig rc;
        rc.replica_num = 1;
        rc.preferred_segments = {SegName(owner)};
        ASSERT_TRUE(
            service_->PutStart(owner, key, TenantId::Default(), 1024, rc)
                .has_value());
        ASSERT_TRUE(
            service_
                ->PutEnd(owner, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
    }
    // The one backup batch `holder` receives now.
    BackupBatch TakeBatch(const UUID& holder) {
        auto r = service_->BackupObjectHeartbeat(holder, SegName(holder), 0,
                                                 1 << 30);
        EXPECT_TRUE(r.has_value() && r->batches.size() == 1);
        return r.has_value() && r->batches.size() == 1 ? r->batches[0]
                                                       : BackupBatch{};
    }
    tl::expected<std::vector<uint32_t>, ErrorCode> Ack(
        const UUID& holder, const BackupBatch& batch) {
        std::vector<StorageObjectMetadata> metas(batch.tasks.size());
        for (auto& m : metas) {
            m.data_size = 1024;
            m.transport_endpoint = SegName(holder);
        }
        return service_->NotifyBackupDone(holder, batch.batch_id, batch.tasks,
                                          metas);
    }
    // Drop `owner`'s DRAM copy of `key` and start its promotion from the
    // primary SSD copy on `owner`, preferring `onto`'s DRAM.
    tl::expected<PromotionAllocStartResponse, ErrorCode> StartPromotion(
        const UUID& owner, const std::string& key, const UUID& onto) {
        EXPECT_TRUE(service_->UnmountSegment(SegOf(owner), owner).has_value());
        EXPECT_TRUE(
            service_->GetReplicaList(key, TenantId::Default()).has_value());
        auto tasks = service_->PromotionObjectHeartbeat(owner);
        EXPECT_TRUE(tasks.has_value() && tasks->size() == 1);
        return service_->PromotionAllocStart(owner, key, TenantId::Default(),
                                             1024, {SegName(onto)});
    }
    static std::string EndpointOf(const PromotionAllocStartResponse& alloc) {
        return alloc.memory_descriptor.get_memory_descriptor()
            .buffer_descriptor.transport_endpoint_;
    }
    void FinishPromotion(const UUID& owner, const std::string& key) {
        ASSERT_TRUE(
            service_->NotifyPromotionSuccess(owner, key, TenantId::Default())
                .has_value());
    }
    // Promote `key` from its primary SSD copy on `owner` onto `onto`'s DRAM.
    void PromoteOnto(const UUID& owner, const std::string& key,
                     const UUID& onto) {
        auto alloc = StartPromotion(owner, key, onto);
        ASSERT_TRUE(alloc.has_value()) << alloc.error();
        ASSERT_EQ(EndpointOf(*alloc), SegName(onto));
        FinishPromotion(owner, key);
    }
    std::string Describe(const std::string& key) {
        return service_->DescribeSsdBackupsForAdmin({key}, TenantId::Default())
            .at(0);
    }
    // d: another host whose SSD takes backups but whose DRAM takes no new
    // allocation (draining).
    UUID MountSsdOnlyD() {
        const UUID d = generate_uuid();
        Mount(d, "seg_d", 0x400000000, "host_d");
        EXPECT_TRUE(service_->SetSegmentStatus("seg_d", SegmentStatus::DRAINING)
                        .has_value());
        EXPECT_TRUE(service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30)
                        .has_value());
        return d;
    }
    // d takes the one backup batch for `key` now and ACKs it as written; it
    // must register.
    void AckOnD(const UUID& d, const std::string& key) {
        auto r = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
        ASSERT_TRUE(r.has_value());
        ASSERT_EQ(r->batches.size(), 1u) << Describe(key);
        ASSERT_EQ(r->batches[0].tasks.size(), 1u);
        EXPECT_EQ(r->batches[0].tasks[0].key, key);
        std::vector<StorageObjectMetadata> metas(1);
        metas[0].data_size = 1024;
        metas[0].transport_endpoint = "seg_d";
        auto done = service_->NotifyBackupDone(d, r->batches[0].batch_id,
                                               r->batches[0].tasks, metas);
        ASSERT_TRUE(done.has_value());
        EXPECT_TRUE(done->empty()) << Describe(key);
    }

    enum class OldTask { kNoAck, kEmptyAck, kLateAck, kTimeout };
    // The put-time backup task is delivered to b; the DRAM copy then moves
    // onto b. The successor from the new DRAM copy takes over at once
    // (whatever b does with its old task) and goes to c; b's old result is
    // never registered.
    void RunTakeover(OldTask old_task) {
        PutOn(a_, "kt");
        PrimaryOffload(a_, "kt");
        const BackupBatch old_batch = TakeBatch(b_);
        ASSERT_EQ(old_batch.tasks.size(), 1u);
        Mount(c_, "seg_c", 0x300000000);
        Heartbeat(c_);
        PromoteOnto(a_, "kt", b_);  // Rearm: queue a backup from b's DRAM
        const BackupBatch successor = TakeBatch(c_);
        ASSERT_EQ(successor.tasks.size(), 1u)
            << "successor waits on the old task held by the DRAM host";
        EXPECT_EQ(successor.source_client_id, b_);
        switch (old_task) {
            case OldTask::kNoAck:
                break;
            case OldTask::kEmptyAck:
                ASSERT_TRUE(
                    service_->NotifyBackupDone(b_, old_batch.batch_id, {}, {})
                        .has_value());
                break;
            case OldTask::kLateAck: {
                auto late = Ack(b_, old_batch);
                ASSERT_TRUE(late.has_value());
                EXPECT_EQ(*late, std::vector<uint32_t>{0});  // refused
                break;
            }
            case OldTask::kTimeout:
                std::this_thread::sleep_for(std::chrono::milliseconds(300));
                Heartbeat(a_);  // expires b's delivered batch
                break;
        }
        EXPECT_EQ(Describe("kt").find("backup=" + UuidToString(b_)),
                  std::string::npos)
            << Describe("kt");
        // The successor registers normally: the old task did not clear it.
        auto done = Ack(c_, successor);
        ASSERT_TRUE(done.has_value());
        EXPECT_TRUE(done->empty());
        EXPECT_NE(Describe("kt").find("backup=" + UuidToString(c_)),
                  std::string::npos)
            << Describe("kt");
    }
};

TEST_F(SsdBackupAckPlacementTest, SuccessorTakesOverWithoutOldAck) {
    RunTakeover(OldTask::kNoAck);
}
TEST_F(SsdBackupAckPlacementTest, SuccessorTakesOverAfterEmptyOldAck) {
    RunTakeover(OldTask::kEmptyAck);
}
TEST_F(SsdBackupAckPlacementTest, SuccessorTakesOverAndLateOldAckRefused) {
    RunTakeover(OldTask::kLateAck);
}
TEST_F(SsdBackupAckPlacementTest, SuccessorTakesOverAfterOldTaskTimeout) {
    RunTakeover(OldTask::kTimeout);
}

// A late ACK on the DRAM copy's host with no backup off it: refused, and a
// successor is queued from the DRAM copy by the refusal itself.
TEST_F(SsdBackupAckPlacementTest, SameHostAckRefusedAndSuccessorQueued) {
    PutOn(a_, "ks");
    PrimaryOffload(a_, "ks");
    const BackupBatch old_batch = TakeBatch(b_);
    ASSERT_EQ(old_batch.tasks.size(), 1u);
    // No other target yet: the Rearm successor is dropped, unplaced.
    PromoteOnto(a_, "ks", b_);
    Mount(c_, "seg_c", 0x300000000);
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
    auto late = Ack(b_, old_batch);
    ASSERT_TRUE(late.has_value());
    EXPECT_EQ(*late, std::vector<uint32_t>{0});
    EXPECT_NE(Describe("ks").find("backup=-"), std::string::npos)
        << Describe("ks");
    const BackupBatch successor = TakeBatch(c_);
    ASSERT_EQ(successor.tasks.size(), 1u);
    EXPECT_EQ(successor.source_client_id, b_);
    ASSERT_TRUE(Ack(c_, successor).has_value());
    EXPECT_NE(Describe("ks").find("backup=" + UuidToString(c_)),
              std::string::npos)
        << Describe("ks");
}

// Registration follows the dispatch rule: off the DRAM copy's host and off
// the primary SSD copy's host. DRAM on a (H1), primary SSD on b (H2), d is
// another client on H2, c is on H3: d's backup is refused, c's accepted.
TEST_F(SsdBackupAckPlacementTest, BackupOnPrimarySsdHostRefused) {
    PutOn(b_, "kp2");
    PrimaryOffload(b_, "kp2");
    (void)TakeBatch(a_);  // put-time task, never acknowledged
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const UUID d{0xd, 0xd};
    Mount(d, "seg_d", 0x400000000, "host_seg_b");  // same host as b
    PromoteOnto(b_, "kp2", a_);  // DRAM -> a; primary SSD stays on b
    const BackupBatch successor = TakeBatch(c_);
    ASSERT_EQ(successor.tasks.size(), 1u);
    EXPECT_EQ(successor.source_client_id, a_);
    // A same-version result from d (H2), as if an older placement had put
    // a task there.
    BackupBatch on_primary_host = successor;
    on_primary_host.batch_id = 0;
    auto refused = Ack(d, on_primary_host);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(*refused, std::vector<uint32_t>{0});
    EXPECT_NE(Describe("kp2").find("backup=-"), std::string::npos)
        << Describe("kp2");
    // c (H3) is a proper target and is not blocked by d's copy.
    auto accepted = Ack(c_, successor);
    ASSERT_TRUE(accepted.has_value());
    EXPECT_TRUE(accepted->empty());
    EXPECT_NE(Describe("kp2").find("backup=" + UuidToString(c_)),
              std::string::npos)
        << Describe("kp2");
}

// A promotion from the primary SSD copy keeps the DRAM copy off the host of
// the registered backup, which then still protects it: nothing to repair.
TEST_F(SsdBackupAckPlacementTest, PromotionFromPrimaryAvoidsBackupHost) {
    PutOn(a_, "kv");
    PrimaryOffload(a_, "kv");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    Mount(c_, "seg_c", 0x300000000);
    ASSERT_TRUE(Heartbeat(c_).batches.empty());
    auto alloc = StartPromotion(a_, "kv", b_);  // b preferred, but excluded
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(EndpointOf(*alloc), "seg_c");
    FinishPromotion(a_, "kv");
    for (const UUID& c : {a_, b_, c_}) {
        EXPECT_TRUE(Heartbeat(c).batches.empty()) << "a backup was repaired";
    }
    EXPECT_NE(Describe("kv").find("backup=" + UuidToString(b_)),
              std::string::npos)
        << Describe("kv");
}

// No DRAM room off the backup's host: promotion falls back to unconstrained
// allocation so it succeeds whenever DRAM is free (avoiding false cluster-wide
// DRAM pressure in PrefetchKeys), and ReconcileBackup repairs protection once
// another host exists.
TEST_F(SsdBackupAckPlacementTest,
       PromotionFromPrimaryFallsBackWhenOnlyBackupHostHasDram) {
    PutOn(a_, "kx2");
    PrimaryOffload(a_, "kx2");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    auto alloc = StartPromotion(a_, "kx2", b_);  // a's DRAM is gone, b only
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(EndpointOf(*alloc), "seg_b");
    FinishPromotion(a_, "kx2");
    const std::string d = Describe("kx2");
    EXPECT_NE(d.find("mem=seg_b"), std::string::npos) << d;
    EXPECT_NE(d.find("primary=" + UuidToString(a_)), std::string::npos) << d;
    EXPECT_NE(d.find("backup=" + UuidToString(b_)), std::string::npos) << d;
}

// The registered backup's host is unknown: promotion still avoids the backup's
// client_id best-effort and succeeds onto another segment instead of returning
// NO_AVAILABLE_HANDLE.
TEST_F(SsdBackupAckPlacementTest,
       PromotionFromPrimaryWithUnknownBackupHostAvoidsClientAndSucceeds) {
    PutOn(a_, "kh2");
    PrimaryOffload(a_, "kh2");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    Mount(c_, "seg_c", 0x300000000);  // room off b's host exists
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, b_);
    auto alloc = StartPromotion(a_, "kh2", b_);  // b preferred, excluded by id
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(EndpointOf(*alloc), "seg_c");
    FinishPromotion(a_, "kh2");
    const std::string d = Describe("kh2");
    EXPECT_NE(d.find("mem=seg_c"), std::string::npos) << d;
    EXPECT_NE(d.find("primary=" + UuidToString(a_)), std::string::npos) << d;
    EXPECT_NE(d.find("backup=" + UuidToString(b_)), std::string::npos) << d;
}

// From the primary SSD copy, no DRAM off the backup's host, but another client
// on that host has room: the DRAM copy goes there (try 2), never onto the
// backup holder. The backup, now on the DRAM copy's host, is kept until an
// off-host successor on d registers and replaces it.
TEST_F(SsdBackupAckPlacementTest,
       PromotionFromPrimarySameHostClientThenOffHostSuccessor) {
    PutOn(a_, "kp2");
    PrimaryOffload(a_, "kp2");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    Mount(c_, "seg_c", 0x300000000, "host_seg_b");
    Heartbeat(c_);
    const UUID d = MountSsdOnlyD();
    auto alloc = StartPromotion(a_, "kp2", b_);  // b preferred, but avoided
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(EndpointOf(*alloc), "seg_c");
    FinishPromotion(a_, "kp2");
    EXPECT_NE(Describe("kp2").find("backup=" + UuidToString(b_)),
              std::string::npos)
        << "old backup kept until the successor registers";
    AckOnD(d, "kp2");
    const std::string desc = Describe("kp2");
    EXPECT_NE(desc.find("backup=" + UuidToString(d)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

// From the primary SSD copy, room only on the backup holder itself: the
// unconstrained try (3) puts the DRAM copy there. That is temporary: the
// backup shares the DRAM copy's machine until the off-host successor on d is
// written and ACKed, which then replaces it.
TEST_F(SsdBackupAckPlacementTest,
       PromotionFromPrimaryOnHolderThenOffHostSuccessor) {
    PutOn(a_, "kp3");
    PrimaryOffload(a_, "kp3");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    const UUID d = MountSsdOnlyD();
    auto alloc = StartPromotion(a_, "kp3", b_);
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(EndpointOf(*alloc), "seg_b");
    FinishPromotion(a_, "kp3");
    std::string desc = Describe("kp3");
    EXPECT_NE(desc.find("mem=seg_b"), std::string::npos) << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
    AckOnD(d, "kp3");
    desc = Describe("kp3");
    EXPECT_NE(desc.find("backup=" + UuidToString(d)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
}

// Offboarding window: primary SSD owner `a_` is already terminally OFFLINE and
// its coordinator host was erased by RemoveClient, while ClearStaleHandles has
// not swept its replica yet. BackupConstraintFor skips the OFFLINE primary so
// a healthy in-flight ACK is accepted and new backups are not dropped.
// A SUSPECTED primary with an unknown host still fails closed (R5).
TEST_F(SsdBackupAckPlacementTest,
       OfflinePrimarySkippedInConstraintWhileSuspectedStillConstrained) {
    // Put and offload on a_; the backup task goes to b_, the only other
    // holder (c_ is mounted after, so the pick is not random).
    PutOn(a_, "koff");
    PrimaryOffload(a_, "koff");
    const BackupBatch batch = TakeBatch(b_);
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    // Promote onto c_ (DRAM on c_, primary SSD still on a_).
    auto alloc = StartPromotion(a_, "koff", c_);
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    ASSERT_EQ(EndpointOf(*alloc), "seg_c");
    FinishPromotion(a_, "koff");
    // Drain any backup queued during promotion.
    (void)Heartbeat(b_);
    (void)Heartbeat(c_);

    // Case 1: a_ is only SUSPECTED and its host is unknown -> fail closed (R5).
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::SUSPECTED);
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, a_);
    BackupBatch while_suspected = batch;
    while_suspected.batch_id = 0;
    auto res_suspected = Ack(b_, while_suspected);
    ASSERT_TRUE(res_suspected.has_value());
    EXPECT_EQ(*res_suspected, std::vector<uint32_t>{0});

    // Case 2: a_ becomes terminally OFFLINE (still unswept) -> skipped in
    // BackupConstraintFor, so b_'s off-host backup ACK is accepted.
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::OFFLINE);
    // The window as offboarding leaves it: the coordinator forgot a_ (done
    // above, as RemoveClient does), and a_'s unswept primary SSD copy still
    // carries a_'s own liveness record, now OFFLINE.
    const auto a_record = MasterServiceTestPeer(*service_).FindClientRecord(a_);
    ASSERT_NE(a_record, nullptr);
    {
        const auto carried =
            MasterServiceTestPeer::PrimarySsdLivenessForTesting(*service_,
                                                                "koff", a_);
        ASSERT_TRUE(carried.has_value());
        ASSERT_EQ(*carried, a_record);
        EXPECT_EQ((*carried)->state(), ClientLivenessState::OFFLINE);
    }
    BackupBatch while_offline = batch;
    while_offline.batch_id = 0;
    auto res_offline = Ack(b_, while_offline);
    ASSERT_TRUE(res_offline.has_value());
    EXPECT_TRUE(res_offline->empty()) << Describe("koff");
    EXPECT_NE(Describe("koff").find("backup=" + UuidToString(b_)),
              std::string::npos)
        << Describe("koff");

    // Still in the window: b_'s SSD goes away, so the backup is re-queued from
    // the DRAM copy on c_. The OFFLINE primary does not make it unknown: it is
    // dispatched to the healthy holder d instead of being dropped.
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_d");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    const auto unknown_before =
        service_->GetSsdBackupStatsForTest().batches_unknown_host;
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(b_).has_value());
    auto r = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(r->batches.size(), 1u);
    ASSERT_EQ(r->batches[0].tasks.size(), 1u);
    EXPECT_EQ(r->batches[0].tasks[0].key, "koff");
    EXPECT_EQ(r->batches[0].source_client_id, c_);
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_unknown_host,
              unknown_before);
    // d writes it and ACKs: the new backup registers on d.
    std::vector<StorageObjectMetadata> metas(r->batches[0].tasks.size());
    for (auto& m : metas) {
        m.data_size = 1024;
        m.transport_endpoint = "seg_d";
    }
    auto done = service_->NotifyBackupDone(d, r->batches[0].batch_id,
                                           r->batches[0].tasks, metas);
    ASSERT_TRUE(done.has_value());
    EXPECT_TRUE(done->empty()) << Describe("koff");
    EXPECT_NE(Describe("koff").find("backup=" + UuidToString(d)),
              std::string::npos)
        << Describe("koff");

    // a_'s offboarding then runs to the end (RemoveClient,
    // RequeueBackupsHeldBy, ClearStaleHandles): its copy is swept and the
    // object is left with DRAM on c_ and the off-host backup on d.
    ClientOffboardingJob job;
    job.client_id = a_;
    job.liveness = a_record;
    ASSERT_TRUE(
        MasterServiceTestPeer(*service_).ProcessClientOffboardingJob(job));
    EXPECT_FALSE(MasterServiceTestPeer::PrimarySsdLivenessForTesting(*service_,
                                                                     "koff", a_)
                     .has_value());
    const std::string desc = Describe("koff");
    EXPECT_NE(desc.find("mem=seg_c\t"), std::string::npos) << desc;
    EXPECT_NE(desc.find("primary=-"), std::string::npos) << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(d) + "\t"), std::string::npos)
        << desc;
}

// Promotion source selection skips a primary SSD copy whose client is
// terminally OFFLINE (awaiting offboarding) and promotes from the readable
// backup instead, on the read-hit path and on the prefetch path.
TEST_F(SsdBackupAckPlacementTest, PromotionSkipsOfflinePrimaryForBackup) {
    // Backed up on b_ while it is the only other host.
    for (const std::string key : {"kso_hit", "kso_pf"}) {
        PutOn(a_, key);
        PrimaryOffload(a_, key);
        ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    }
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    ASSERT_TRUE(service_->UnmountSegment(SegOf(a_), a_).has_value());
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::OFFLINE);

    // Read hit: queued on the backup holder b_, from its backup.
    ASSERT_TRUE(
        service_->GetReplicaList("kso_hit", TenantId::Default()).has_value());
    auto tasks = service_->PromotionObjectHeartbeat(b_);
    ASSERT_TRUE(tasks.has_value());
    ASSERT_EQ(tasks->size(), 1u) << Describe("kso_hit");
    EXPECT_EQ(tasks->at(0).key, "kso_hit");
    auto alloc = service_->PromotionAllocStart(
        b_, "kso_hit", TenantId::Default(), tasks->at(0).size, {});
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(EndpointOf(*alloc), "seg_c");  // off the holder's host

    // Prefetch: the backup holder may register it; a_ may not.
    EXPECT_TRUE(
        service_->RegisterPrefetchTask(b_, "kso_pf", TenantId::Default())
            .has_value());
}

// From the primary SSD copy, no room in any try: NO_AVAILABLE_HANDLE, after
// the three tries (off the holder's host, off the holder, unconstrained).
TEST_F(SsdBackupAckPlacementTest,
       PromotionFromPrimaryNoRoomAnywhereIsPressure) {
    PutOn(a_, "kpn");
    PrimaryOffload(a_, "kpn");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    Mount(c_, "seg_c", 0x300000000, "host_seg_b");
    Heartbeat(c_);
    ScopedScriptedStrategy scripted(*service_, /*fail_first=*/100);
    auto alloc = StartPromotion(a_, "kpn", b_);
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_EQ(scripted->excluded.size(), 3u);
    EXPECT_EQ(scripted->excluded[0], (std::set<std::string>{"seg_b", "seg_c"}));
    EXPECT_EQ(scripted->excluded[1], (std::set<std::string>{"seg_b"}));
    EXPECT_TRUE(scripted->excluded[2].empty());
}

// Only NO_AVAILABLE_HANDLE moves on to the next try: any other allocator
// error is returned as is, after one call.
TEST_F(SsdBackupAckPlacementTest, PromotionPassesThroughOtherAllocErrors) {
    class FailingStrategy : public AllocationStrategy {
       public:
        using AllocationStrategy::Allocate;
        tl::expected<std::vector<Replica>, ErrorCode> Allocate(
            const AllocatorManager&, const size_t, const size_t,
            const std::vector<std::string>&, const std::set<std::string>&,
            const ReplicaType) override {
            ++calls;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        tl::expected<Replica, ErrorCode> AllocateFrom(
            const AllocatorManager&, const size_t,
            const std::string&) override {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        int calls = 0;
    };
    PutOn(a_, "kpe");
    PrimaryOffload(a_, "kpe");
    ASSERT_TRUE(Ack(b_, TakeBatch(b_)).has_value());
    auto failing = std::make_shared<FailingStrategy>();
    auto& strategy = MasterServiceTestPeer::AllocationStrategy(*service_);
    const auto saved = strategy;
    strategy = failing;
    auto alloc = StartPromotion(a_, "kpe", b_);
    strategy = saved;
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(failing->calls, 1);
}

// Fallback after the promotion: the backup moved onto the new DRAM copy's
// host while the promotion ran (registered while no DRAM copy was
// readable), so it no longer protects it and a successor is queued from the
// DRAM copy; the old backup stays until the successor registers.
TEST_F(SsdBackupAckPlacementTest, BackupOnDramHostAfterPromotionGetsSuccessor) {
    PutOn(a_, "kr");
    PrimaryOffload(a_, "kr");
    const BackupBatch put_time = TakeBatch(b_);
    Mount(c_, "seg_c", 0x300000000);
    ASSERT_TRUE(Heartbeat(c_).batches.empty());
    auto alloc = StartPromotion(a_, "kr", b_);  // no backup yet: b allowed
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    ASSERT_EQ(EndpointOf(*alloc), "seg_b");
    ASSERT_TRUE(Ack(b_, put_time).has_value());  // registers on b meanwhile
    ASSERT_NE(Describe("kr").find("backup=" + UuidToString(b_)),
              std::string::npos);
    FinishPromotion(a_, "kr");
    const BackupBatch successor = TakeBatch(c_);
    ASSERT_EQ(successor.tasks.size(), 1u) << Describe("kr");
    EXPECT_EQ(successor.source_client_id, b_);
    EXPECT_NE(Describe("kr").find("backup=" + UuidToString(b_)),
              std::string::npos)
        << "old backup dropped before its successor registered";
    ASSERT_TRUE(Ack(c_, successor).has_value());
    EXPECT_NE(Describe("kr").find("backup=" + UuidToString(c_)),
              std::string::npos)
        << Describe("kr");
}

// Only the holder's SSD goes while its DRAM copy of the object stays
// readable: a new backup is queued from that DRAM copy. (The successor at
// promotion found no target here, so this is the unmount's own requeue.)
TEST_F(SsdBackupAckPlacementTest, DiskOnlyUnmountRequeuesFromHolderDram) {
    PutOn(a_, "kd2");
    PrimaryOffload(a_, "kd2");
    const BackupBatch put_time = TakeBatch(b_);
    auto alloc = StartPromotion(a_, "kd2", b_);
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    ASSERT_EQ(EndpointOf(*alloc), "seg_b");
    ASSERT_TRUE(Ack(b_, put_time).has_value());
    FinishPromotion(a_, "kd2");  // no other target yet: successor dropped
    Mount(c_, "seg_c", 0x300000000);
    ASSERT_TRUE(Heartbeat(c_).batches.empty());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(b_).has_value());
    auto list = service_->GetReplicaList("kd2", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    ASSERT_TRUE(std::any_of(
        list->replicas.begin(), list->replicas.end(), [](const auto& d) {
            return d.is_memory_replica() &&
                   d.get_memory_descriptor()
                           .buffer_descriptor.transport_endpoint_ == "seg_b";
        }));
    const BackupBatch successor = TakeBatch(c_);
    ASSERT_EQ(successor.tasks.size(), 1u) << Describe("kd2");
    EXPECT_EQ(successor.source_client_id, b_);
    EXPECT_EQ(successor.tasks[0].key, "kd2");
}

// A readable DRAM copy whose owner cannot be located: a late ACK cannot be
// checked against it, so it is refused and the existing backup kept.
TEST_F(SsdBackupAckPlacementTest, UnlocatedDramOwnerKeepsExistingBackup) {
    PutOn(a_, "ku");
    PrimaryOffload(a_, "ku");
    const BackupBatch first = TakeBatch(b_);
    ASSERT_TRUE(Ack(b_, first).has_value());
    ASSERT_NE(Describe("ku").find("backup=" + UuidToString(b_)),
              std::string::npos);
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    MasterServiceTestPeer::ForgetSegmentOwnerForTesting(*service_, a_);
    auto list = service_->GetReplicaList("ku", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    ASSERT_TRUE(
        std::any_of(list->replicas.begin(), list->replicas.end(),
                    [](const auto& d) { return d.is_memory_replica(); }))
        << "the DRAM copy must stay readable for this case";
    BackupBatch late = first;  // same version, another holder
    late.batch_id = 0;
    auto res = Ack(c_, late);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, std::vector<uint32_t>{0});
    EXPECT_NE(Describe("ku").find("backup=" + UuidToString(b_)),
              std::string::npos)
        << Describe("ku");
}

TEST_F(SsdBackupAckPlacementTest,
       LateAckWithoutDramCannotReplaceOffHostBackupWithPrimaryHostCopy) {
    Mount(c_, "seg_c", 0x300000000, "host_seg_a");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(c_, "seg_c", 0, 1 << 30).has_value());
    PutOn(a_, "knodram");
    PrimaryOffload(a_, "knodram");
    const BackupBatch original = TakeBatch(b_);
    ASSERT_TRUE(Ack(b_, original).has_value());
    ASSERT_NE(Describe("knodram").find("backup=" + UuidToString(b_)),
              std::string::npos);

    ASSERT_TRUE(service_->UnmountSegment(SegOf(a_), a_).has_value());
    auto readable = service_->GetReplicaList("knodram", TenantId::Default());
    ASSERT_TRUE(readable.has_value());
    ASSERT_FALSE(std::any_of(
        readable->replicas.begin(), readable->replicas.end(),
        [](const auto& replica) { return replica.is_memory_replica(); }));

    BackupBatch delayed = original;
    delayed.batch_id = 0;
    const auto refused = Ack(c_, delayed);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(*refused, std::vector<uint32_t>{0});
    EXPECT_NE(Describe("knodram").find("backup=" + UuidToString(b_)),
              std::string::npos)
        << Describe("knodram");
}

// One batch with an accepted, a refused and an already registered entry:
// only the refused one is reported.
TEST_F(SsdBackupAckPlacementTest, MixedBatchReportsOnlyRefusedEntries) {
    PutOn(a_, "m1");  // DRAM on a: a backup on b is fine
    const BackupBatch m1 = TakeBatch(b_);
    PutOn(b_, "m2");  // DRAM on b: a backup on b is not
    const BackupBatch m2 = TakeBatch(a_);
    PutOn(a_, "m3");
    const BackupBatch m3 = TakeBatch(b_);
    ASSERT_TRUE(Ack(b_, m3).has_value());  // m3 registered on b already
    BackupBatch mixed;
    mixed.batch_id = 0;
    mixed.tasks = {m1.tasks.at(0), m2.tasks.at(0), m3.tasks.at(0)};
    auto res = Ack(b_, mixed);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, std::vector<uint32_t>{1});
    EXPECT_NE(Describe("m1").find("backup=" + UuidToString(b_)),
              std::string::npos);
    EXPECT_NE(Describe("m2").find("backup=-"), std::string::npos)
        << Describe("m2");
    EXPECT_NE(Describe("m3").find("backup=" + UuidToString(b_)),
              std::string::npos);
}

// Combined PR6 late ACK + PR10 promotion reuse (all-PR review, P2-2): an ACK
// that was valid at dispatch must not remove the off-host protection after
// DRAM moved onto its holder.
TEST_F(SsdBackupPromotionTest,
       LateSameVersionAckAfterBackupPromotionPreservesOffHostCopy) {
    service_.reset();
    setenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS", "10", 1);
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    config.promotion_on_hit = true;
    config.promotion_admission_threshold = 1;
    service_ = std::make_unique<MasterService>(config);
    unsetenv("MC_SSD_BACKUP_TASK_TIMEOUT_MS");
    Mount(a_, "seg_a", 0x100000000);
    Mount(b_, "seg_b", 0x200000000);
    Heartbeat(a_);
    Heartbeat(b_);
    const std::string key = "late-ack-after-reuse";
    ReplicateConfig replicate;
    replicate.replica_num = 1;
    replicate.preferred_segments = {"seg_a"};
    ASSERT_TRUE(
        service_->PutStart(a_, key, TenantId::Default(), 1024, replicate)
            .has_value());
    ASSERT_TRUE(
        service_->PutEnd(a_, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    PrimaryOffload(a_, key);
    // b has received the original task, but its write/ACK is delayed long
    // enough to time out.
    const auto first = Heartbeat(b_);
    ASSERT_EQ(first.batches.size(), 1u);
    const BackupBatch delayed = first.batches[0];
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    // Trigger the timeout and keep b unavailable for new placement, without
    // unmounting its SSD or cancelling the already delivered work.
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(b_, "seg_b", 99, 100).has_value());
    ASSERT_EQ(service_->GetSsdBackupStatsForTest().batches_timed_out, 1u);

    // A first promotion from primary a onto c runs the real Rearm path. d is
    // the only eligible backup target (a and c are avoided; b is full).
    const UUID d{0xd, 0xd};
    Mount(c_, "seg_c", 0x300000000);
    Mount(d, "seg_d", 0x400000000, "host_d");
    Heartbeat(c_);
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    ASSERT_TRUE(service_->UnmountSegment(SegOf(a_), a_).has_value());
    ASSERT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());
    auto first_promotion = service_->PromotionObjectHeartbeat(a_);
    ASSERT_TRUE(first_promotion.has_value());
    ASSERT_EQ(first_promotion->size(), 1u);
    auto c_alloc = service_->PromotionAllocStart(a_, key, TenantId::Default(),
                                                 1024, {"seg_c"});
    ASSERT_TRUE(c_alloc.has_value());
    EXPECT_EQ(c_alloc->memory_descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "seg_c");
    ASSERT_TRUE(service_->NotifyPromotionSuccess(a_, key, TenantId::Default())
                    .has_value());
    auto d_work = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(d_work.has_value());
    ASSERT_EQ(d_work->batches.size(), 1u);
    const BackupBatch repair = d_work->batches[0];
    ASSERT_EQ(repair.source_client_id, c_);
    ASSERT_EQ(repair.tasks[0].version, delayed.tasks[0].version);
    StorageObjectMetadata disk;
    disk.data_size = 1024;
    disk.transport_endpoint = "seg_d";
    auto d_ack =
        service_->NotifyBackupDone(d, repair.batch_id, repair.tasks, {disk});
    ASSERT_TRUE(d_ack.has_value());
    ASSERT_TRUE(d_ack->empty());

    // Only d's backup remains. Recover it onto b, a valid off-d-host DRAM
    // target. Both promotions keep the same version.
    ASSERT_TRUE(service_->UnmountSegment(SegOf(c_), c_).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(a_).has_value());
    ASSERT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());
    auto second_promotion = service_->PromotionObjectHeartbeat(d);
    ASSERT_TRUE(second_promotion.has_value());
    ASSERT_EQ(second_promotion->size(), 1u);
    auto b_alloc = service_->PromotionAllocStart(d, key, TenantId::Default(),
                                                 1024, {"seg_b"});
    ASSERT_TRUE(b_alloc.has_value());
    EXPECT_EQ(b_alloc->memory_descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "seg_b");
    ASSERT_TRUE(service_->NotifyPromotionSuccess(d, key, TenantId::Default())
                    .has_value());
    ASSERT_EQ(service_->ScanSsdBackupCoverageForAdmin().single_domain, 0u);

    // The originally dispatched batch, after a real timeout, same version,
    // arriving before b's primary offload finishes: refused, d's backup kept.
    disk.transport_endpoint = "seg_b";
    auto late =
        service_->NotifyBackupDone(b_, delayed.batch_id, delayed.tasks, {disk});
    ASSERT_TRUE(late.has_value());
    EXPECT_EQ(*late, std::vector<uint32_t>{0});
    const auto after =
        service_->DescribeSsdBackupsForAdmin({key}, TenantId::Default());
    EXPECT_NE(after.at(0).find("backup=" + UuidToString(d)), std::string::npos)
        << after.at(0);
    EXPECT_EQ(service_->ScanSsdBackupCoverageForAdmin().single_domain, 0u)
        << "late backup ACK removed off-host protection: " << after.at(0);
    // The primary registered at the same owner afterwards keeps it so.
    PrimaryOffload(b_, key);
    const auto after_primary =
        service_->DescribeSsdBackupsForAdmin({key}, TenantId::Default());
    EXPECT_EQ(service_->ScanSsdBackupCoverageForAdmin().single_domain, 0u)
        << "only one host after primary offload: " << after_primary.at(0);
}

// Owner gone: a read served by the backup queues promotion on the backup's
// holder, which is then allowed to allocate the DRAM copy.
TEST_F(SsdBackupPromotionTest, PromotesFromBackupHolder) {
    const UUID src = Put("kp");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "kp");
    BackupDone(dst, "kp");
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    // A third host for the DRAM copy: never the backup holder's own.
    Mount(c_, "seg_c", 0x300000000);

    auto list = service_->GetReplicaList("kp", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 1u);

    auto none = service_->PromotionObjectHeartbeat(src);
    EXPECT_TRUE(!none.has_value() || none->empty());
    auto tasks = service_->PromotionObjectHeartbeat(dst);
    ASSERT_TRUE(tasks.has_value()) << tasks.error();
    ASSERT_EQ(tasks->size(), 1u);
    EXPECT_EQ(tasks->at(0).key, "kp");
    auto alloc = service_->PromotionAllocStart(dst, "kp", TenantId::Default(),
                                               tasks->at(0).size, {});
    EXPECT_TRUE(alloc.has_value()) << alloc.error();
}

TEST_F(SsdBackupMasterTest, PrefetchFallsBackToBackupHolder) {
    const UUID src = Put("kf");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "kf");
    BackupDone(dst, "kf");
    ASSERT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    // Only the backup's holder may prefetch it.
    EXPECT_FALSE(service_->RegisterPrefetchTask(src, "kf", TenantId::Default())
                     .has_value());
    auto r = service_->RegisterPrefetchTask(dst, "kf", TenantId::Default());
    EXPECT_TRUE(r.has_value()) << r.error();
}

// Promotion from a backup: the DRAM copy goes to another host, the backup is
// kept as the object's off-host copy (refreshed, no new one queued), and the
// new DRAM owner's SSD gets the primary copy.
class SsdBackupPromotionReuseTest : public SsdBackupPromotionTest {
   protected:
    std::string SegName(const UUID& c) const {
        return c == a_ ? "seg_a" : (c == b_ ? "seg_b" : "seg_c");
    }
    UUID OwnerOf(const std::string& endpoint) const {
        return endpoint == "seg_a" ? a_ : (endpoint == "seg_b" ? b_ : c_);
    }
    // Backup heartbeats from every client: the backup batches dispatched and
    // the refreshes for `key`, per client.
    std::pair<size_t, std::vector<UUID>> DrainBackupWork(
        const std::string& key) {
        size_t batches = 0;
        std::vector<UUID> refreshed;
        last_batches_.clear();
        for (const UUID& c : {a_, b_, c_}) {
            auto r = service_->BackupObjectHeartbeat(c, SegName(c), 0, 1 << 30);
            if (!r.has_value()) continue;
            batches += r->batches.size();
            for (const auto& b : r->batches) last_batches_.emplace_back(c, b);
            for (const auto& item : r->refreshes) {
                if (item.key == key) refreshed.push_back(c);
            }
        }
        return {batches, refreshed};
    }
    std::vector<std::pair<UUID, BackupBatch>> last_batches_;
    // Put `key` on some client, back it up, then drop the source's DRAM and
    // SSD so only the backup is left; returns {source, holder}.
    std::pair<UUID, UUID> BackupOnly(const std::string& key) {
        const UUID src = Put(key);
        PrimaryOffload(src, key);
        UUID holder{};
        for (const UUID& c : {a_, b_, c_}) {
            if (c == src || holder != UUID{}) continue;
            auto r = service_->BackupObjectHeartbeat(c, SegName(c), 0, 1 << 30);
            if (!r.has_value() || r->batches.empty()) continue;
            backup_tasks_ = r->batches[0].tasks;
            EXPECT_TRUE(Register(c, r->batches[0].batch_id));
            holder = c;
        }
        EXPECT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
        EXPECT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
        return {src, holder};
    }
    // Run the promotion the read of `key` queues on `holder` up to
    // AllocStart.
    tl::expected<PromotionAllocStartResponse, ErrorCode> StartPromotion(
        const UUID& holder, const std::string& key) {
        EXPECT_TRUE(
            service_->GetReplicaList(key, TenantId::Default()).has_value());
        auto tasks = service_->PromotionObjectHeartbeat(holder);
        EXPECT_TRUE(tasks.has_value() && tasks->size() == 1);
        if (!tasks.has_value() || tasks->size() != 1) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return service_->PromotionAllocStart(holder, key, TenantId::Default(),
                                             tasks->at(0).size, {});
    }
    // Register `backup_tasks_` (the put-time backup task) as written by
    // `holder`, replacing any backup the object has.
    bool Register(const UUID& holder, uint64_t batch_id) {
        std::vector<StorageObjectMetadata> metas(backup_tasks_.size());
        for (auto& m : metas) {
            m.data_size = 1024;
            m.transport_endpoint = "x";
        }
        auto done =
            service_->NotifyBackupDone(holder, batch_id, backup_tasks_, metas);
        return done.has_value() && done->empty();
    }
    std::vector<BackupTaskItem> backup_tasks_;
    size_t BackupsOf(const std::string& key) {
        auto bq =
            service_->BatchGetBackupReplicaList({key}, TenantId::Default());
        return bq.size() == 1 && bq[0].has_value() ? bq[0]->replicas.size() : 0;
    }
};

TEST_F(SsdBackupPromotionReuseTest, KeepsBackupAndOffloadsToNewOwner) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const auto [src, holder] = BackupOnly("kr");
    ASSERT_NE(holder, UUID{});
    UUID other{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c != src && c != holder) other = c;
    }
    auto alloc = StartPromotion(holder, "kr");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    // Never on the holder, even though its DRAM segment has room.
    EXPECT_EQ(OwnerOf(alloc->memory_descriptor.get_memory_descriptor()
                          .buffer_descriptor.transport_endpoint_),
              other);
    DrainBackupWork("kr");  // whatever the read itself queued
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "kr", TenantId::Default())
            .has_value());
    auto off = service_->OffloadObjectHeartbeat(other, true);
    ASSERT_TRUE(off.has_value());
    ASSERT_EQ(off->size(), 1u);  // primary SSD copy on the new DRAM owner
    EXPECT_EQ(off->at(0).key, "kr");
    const auto [batches, refreshed] = DrainBackupWork("kr");
    EXPECT_EQ(batches, 0u) << "a second backup was queued";
    EXPECT_EQ(refreshed, std::vector<UUID>{holder});
    EXPECT_EQ(BackupsOf("kr"), 1u);
    // The primary copy registers next to the kept backup.
    StorageObjectMetadata pm;
    pm.data_size = 1024;
    pm.transport_endpoint = SegName(other);
    ASSERT_TRUE(service_->NotifyOffloadSuccess(other, *off, {pm}).has_value());
    auto d = service_->DescribeSsdBackupsForAdmin({"kr"}, TenantId::Default());
    EXPECT_NE(d[0].find("primary=" + UuidToString(other)), std::string::npos)
        << d[0];
    EXPECT_NE(d[0].find("backup=" + UuidToString(holder)), std::string::npos)
        << d[0];
}

// A new DRAM owner without an SSD: the promotion still succeeds, with the
// kept backup refreshed, no offload task and nothing left pinned.
TEST_F(SsdBackupPromotionReuseTest, MemoryOnlyOwnerKeepsBackup) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const auto [src, holder] = BackupOnly("km");
    ASSERT_NE(holder, UUID{});
    UUID other{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c != src && c != holder) other = c;
    }
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(other).has_value());
    auto alloc = StartPromotion(holder, "km");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(OwnerOf(alloc->memory_descriptor.get_memory_descriptor()
                          .buffer_descriptor.transport_endpoint_),
              other);
    DrainBackupWork("km");
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "km", TenantId::Default())
            .has_value());
    auto off = service_->OffloadObjectHeartbeat(other, true);
    EXPECT_TRUE(!off.has_value() || off->empty());
    const auto [batches, refreshed] = DrainBackupWork("km");
    EXPECT_EQ(batches, 0u);
    EXPECT_EQ(refreshed, std::vector<UUID>{holder});
    EXPECT_EQ(BackupsOf("km"), 1u);
    // No offload task or pin left behind: the object can be removed.
    EXPECT_TRUE(service_->Remove("km", TenantId::Default()).has_value());
}

// The backup is replaced during the promotion: completion follows the
// backup present then, not the one the promotion read.
TEST_F(SsdBackupPromotionReuseTest, ReplacedBackupOffHostIsRefreshed) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const auto [src, holder] = BackupOnly("kx");
    ASSERT_NE(holder, UUID{});
    UUID other{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c != src && c != holder) other = c;
    }
    auto alloc = StartPromotion(holder, "kx");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    // src's SSD is back and now holds the object's backup. A valid backup is
    // never replaced, so the read one first stops qualifying (its holder's
    // host is no longer known; unmounting it would cancel the promotion).
    ASSERT_TRUE(service_->MountLocalDiskSegment(src, true).has_value());
    ASSERT_TRUE(service_->ReportSsdCapacity(src, 1 << 30).has_value());
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, holder);
    ASSERT_TRUE(Register(src, /*batch_id=*/0));
    DrainBackupWork("kx");
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "kx", TenantId::Default())
            .has_value());
    const auto [batches, refreshed] = DrainBackupWork("kx");
    EXPECT_EQ(batches, 0u);
    EXPECT_EQ(refreshed, std::vector<UUID>{src});  // not the replaced holder
    auto off = service_->OffloadObjectHeartbeat(other, true);
    ASSERT_TRUE(off.has_value());
    EXPECT_EQ(off->size(), 1u);
}

TEST_F(SsdBackupPromotionReuseTest, ReplacedBackupOnDramHostGetsSuccessor) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const auto [src, holder] = BackupOnly("ky");
    ASSERT_NE(holder, UUID{});
    UUID other{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c != src && c != holder) other = c;
    }
    auto alloc = StartPromotion(holder, "ky");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    // The backup now sits on the new DRAM owner: no off-host copy. (The read
    // backup first stops qualifying, as above.)
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, holder);
    ASSERT_TRUE(Register(other, /*batch_id=*/0));
    DrainBackupWork("ky");
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "ky", TenantId::Default())
            .has_value());
    const auto [batches, refreshed] = DrainBackupWork("ky");
    EXPECT_TRUE(refreshed.empty());
    ASSERT_EQ(batches, 1u) << "no off-host successor queued";
    const auto& [to, batch] = last_batches_.at(0);
    EXPECT_NE(to, other);
    EXPECT_EQ(batch.source_client_id, other);
    ASSERT_EQ(batch.tasks.size(), 1u);
    EXPECT_EQ(batch.tasks[0].key, "ky");
}

// Segment names are not unique: the DRAM copy's owner comes from the
// registration that holds it, not from the last client that registered the
// name. Here `other` and a client on a fourth host share a segment name, the
// DRAM copy lands on `other`'s registration, and the backup moves to `other`
// meanwhile: no off-host copy is left, so a successor must be queued.
TEST_F(SsdBackupPromotionReuseTest, DramOwnerFromRegistrationNotName) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const auto [src, holder] = BackupOnly("kd");
    ASSERT_NE(holder, UUID{});
    UUID other{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c != src && c != holder) other = c;
    }
    const UUID d{0xd, 0xd};
    constexpr uintptr_t kDBase = 0x400000000;
    Mount(d, SegName(other), kDBase, "host_d");  // registered last
    // New allocations of the name only on `other`'s registration.
    ASSERT_TRUE(
        service_->SetSegmentStatus(SegName(other), SegmentStatus::DRAINING)
            .has_value());
    auto alloc = StartPromotion(holder, "kd");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    const auto& buf =
        alloc->memory_descriptor.get_memory_descriptor().buffer_descriptor;
    ASSERT_EQ(buf.transport_endpoint_, SegName(other));
    ASSERT_LT(buf.buffer_address_, kDBase) << "allocated on d's registration";
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, holder);
    ASSERT_TRUE(Register(other, /*batch_id=*/0));
    DrainBackupWork("kd");
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "kd", TenantId::Default())
            .has_value());
    const auto [batches, refreshed] = DrainBackupWork("kd");
    EXPECT_TRUE(refreshed.empty());
    ASSERT_EQ(batches, 1u) << "no off-host successor queued";
    const auto [to, batch] = last_batches_.at(0);
    EXPECT_NE(to, other);
    EXPECT_EQ(batch.source_client_id, other);
    // The primary SSD copy is queued on `other` too, not on d.
    auto d_off = service_->OffloadObjectHeartbeat(d, true);
    EXPECT_TRUE(!d_off.has_value() || d_off->empty());
    auto off = service_->OffloadObjectHeartbeat(other, true);
    ASSERT_TRUE(off.has_value());
    ASSERT_EQ(off->size(), 1u);
    EXPECT_EQ(off->at(0).key, "kd");
    // Re-protection after the new backup's holder leaves reads from the same
    // DRAM owner.
    std::vector<StorageObjectMetadata> metas(batch.tasks.size());
    for (auto& m : metas) {
        m.data_size = 1024;
        m.transport_endpoint = "x";
    }
    ASSERT_TRUE(
        service_->NotifyBackupDone(to, batch.batch_id, batch.tasks, metas)
            .has_value());
    // src's SSD (unmounted by BackupOnly) comes back to take the re-queued
    // backup: `to` was the only other off-host target.
    ASSERT_TRUE(service_->MountLocalDiskSegment(src, true).has_value());
    ASSERT_TRUE(service_->ReportSsdCapacity(src, 1 << 30).has_value());
    Heartbeat(src);
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(to).has_value());
    DrainBackupWork("kd");
    ASSERT_EQ(last_batches_.size(), 1u) << "backup not re-queued";
    EXPECT_EQ(last_batches_[0].second.source_client_id, other);
}

// Room only on the holder itself: a promotion from the backup does not take
// it (its DRAM copy would be offloaded next to its own backup of the key). It
// fails with UNAVAILABLE_IN_CURRENT_STATUS, not NO_AVAILABLE_HANDLE, so
// PrefetchKeys does not stop the batch for DRAM pressure; the backup stays.
TEST_F(SsdBackupPromotionReuseTest,
       NoOtherClientFailsWithNonPressureAndKeepsBackup) {
    const auto [src, holder] = BackupOnly("kn");
    ASSERT_NE(holder, UUID{});
    auto alloc = StartPromotion(holder, "kn");
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_TRUE(
        service_->NotifyPromotionFailure(holder, "kn", TenantId::Default())
            .has_value());
    EXPECT_EQ(BackupsOf("kn"), 1u);
    auto list = service_->GetReplicaList("kn", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 1u);
}

// From a backup, no serving DRAM anywhere (the holder's is draining, the
// source's is gone): real pressure, reported as NO_AVAILABLE_HANDLE although
// the holder was excluded.
TEST_F(SsdBackupPromotionReuseTest, NoRoomEvenUnconstrainedIsPressure) {
    const auto [src, holder] = BackupOnly("kq");
    ASSERT_NE(holder, UUID{});
    ASSERT_TRUE(
        service_->SetSegmentStatus(SegName(holder), SegmentStatus::DRAINING)
            .has_value());
    auto alloc = StartPromotion(holder, "kq");
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(
        service_->NotifyPromotionFailure(holder, "kq", TenantId::Default())
            .has_value());
    EXPECT_EQ(BackupsOf("kq"), 1u);
}

// From a backup, every try fails (the scripted allocator): NO_AVAILABLE_HANDLE
// after the three tries, even though the constraint excluded the holder.
TEST_F(SsdBackupPromotionReuseTest, EveryTryFailingIsPressure) {
    const auto [src, holder] = BackupOnly("kf");
    ASSERT_NE(holder, UUID{});
    Mount(c_, "seg_c", 0x300000000, "host_" + SegName(holder));
    Heartbeat(c_);
    ScopedScriptedStrategy scripted(*service_, /*fail_first=*/100);
    auto alloc = StartPromotion(holder, "kf");
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_EQ(scripted->excluded.size(), 3u);
    EXPECT_EQ(scripted->excluded[0],
              (std::set<std::string>{SegName(holder), "seg_c"}));
    EXPECT_EQ(scripted->excluded[1], (std::set<std::string>{SegName(holder)}));
    EXPECT_TRUE(scripted->excluded[2].empty());
}

// From a backup, try 2 (off the holder) fails as well, and the unconstrained
// try finds room only on the holder: a placement refusal, not pressure.
TEST_F(SsdBackupPromotionReuseTest, RoomOnlyOnHolderAfterTry2IsRefusal) {
    const auto [src, holder] = BackupOnly("kh");
    ASSERT_NE(holder, UUID{});
    Mount(c_, "seg_c", 0x300000000, "host_" + SegName(holder));
    Heartbeat(c_);
    // c_ stays in the allocator's view (so try 2 runs, without the holder)
    // but cannot allocate: its client is not serving.
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, c_, ClientLivenessState::SUSPECTED);
    const auto before = service_->QuerySegments(SegName(holder));
    ASSERT_TRUE(before.has_value());
    ScopedScriptedStrategy scripted(*service_, /*fail_first=*/0);
    auto alloc = StartPromotion(holder, "kh");
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // Tries 1 and 2 found no room; the probe allocated on the holder and was
    // freed: the holder's segment is back to its usage before the call.
    EXPECT_EQ(scripted->succeeded, (std::vector<bool>{false, false, true}));
    ASSERT_EQ(scripted->excluded.size(), 3u);
    EXPECT_EQ(scripted->excluded[1], (std::set<std::string>{SegName(holder)}));
    const auto after = service_->QuerySegments(SegName(holder));
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(*after, *before);
    ASSERT_TRUE(
        service_->NotifyPromotionFailure(holder, "kh", TenantId::Default())
            .has_value());
    EXPECT_EQ(BackupsOf("kh"), 1u);
}

// From a backup, the constrained try gave up although there was room off the
// holder (allocator retry limit): the unconstrained try lands there and is
// kept, not reported as a refusal.
TEST_F(SsdBackupPromotionReuseTest, UnconstrainedCopyOffHolderIsKept) {
    const auto [src, holder] = BackupOnly("kg");
    ASSERT_NE(holder, UUID{});
    Mount(c_, "seg_c", 0x300000000);  // its own host
    Heartbeat(c_);
    ASSERT_TRUE(
        service_->SetSegmentStatus(SegName(holder), SegmentStatus::DRAINING)
            .has_value());
    ScopedScriptedStrategy scripted(*service_, /*fail_first=*/1);
    auto alloc = StartPromotion(holder, "kg");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(alloc->memory_descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "seg_c");
    ASSERT_EQ(scripted->excluded.size(), 2u);  // try 2 equals try 1: skipped
    EXPECT_TRUE(scripted->excluded[1].empty());
}

// The holder shares its segment name with another client c_, which the name
// index now points to, so the name-based exclusions do not cover the
// holder's registration. c_ is not serving: the only room under that name is
// the holder's. The buffer's owner, not the name, decides: refused, freed.
TEST_F(SsdBackupPromotionReuseTest, SharedSegmentNameResolvedByBufferOwner) {
    const auto [src, holder] = BackupOnly("kn2");
    ASSERT_NE(holder, UUID{});
    Mount(c_, SegName(holder), 0x300000000, "host_other");
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, c_, ClientLivenessState::SUSPECTED);
    const auto& segments = MasterServiceTestPeer::SegmentManager(*service_);
    const size_t used_before = segments.GetMemoryUsage().used_bytes;
    ScopedScriptedStrategy scripted(*service_, /*fail_first=*/0);
    auto alloc = StartPromotion(holder, "kn2");
    // Try 1 excluded the shared name (on the holder's host) and found no
    // room. Try 2 excluded what the name index says the holder owns: nothing,
    // so it allocated, and only the holder's registration could serve it.
    ASSERT_EQ(scripted->succeeded, (std::vector<bool>{false, true}));
    EXPECT_EQ(scripted->excluded[0], (std::set<std::string>{SegName(holder)}));
    EXPECT_TRUE(scripted->excluded[1].empty());
    // The owner check refused that copy and freed it.
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(segments.GetMemoryUsage().used_bytes, used_before);
    ASSERT_TRUE(
        service_->NotifyPromotionFailure(holder, "kn2", TenantId::Default())
            .has_value());
    EXPECT_EQ(BackupsOf("kn2"), 1u);
    auto list = service_->GetReplicaList("kn2", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 1u);
    EXPECT_FALSE(
        std::any_of(list->replicas.begin(), list->replicas.end(),
                    [](const auto& r) { return r.is_memory_replica(); }));
}

// No DRAM on another host, but another client on the holder's host has room:
// the promotion takes it (not the holder), and the backup, now on the DRAM
// copy's host, gets an off-host successor that replaces it once registered.
TEST_F(SsdBackupPromotionReuseTest,
       SameHostOtherClientThenSuccessorRestoresOffHostBackup) {
    const auto [src, holder] = BackupOnly("kt");
    ASSERT_NE(holder, UUID{});
    Mount(c_, "seg_c", 0x300000000, "host_" + SegName(holder));
    Heartbeat(c_);
    // d: another host with an SSD for backups but no DRAM to allocate from.
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_d");
    ASSERT_TRUE(service_->SetSegmentStatus("seg_d", SegmentStatus::DRAINING)
                    .has_value());
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    auto alloc = StartPromotion(holder, "kt");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(alloc->memory_descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "seg_c");
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "kt", TenantId::Default())
            .has_value());
    EXPECT_EQ(BackupsOf("kt"), 1u);  // the old one stays meanwhile
    auto r = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(r->batches.size(), 1u);
    const auto& batch = r->batches[0];
    ASSERT_EQ(batch.tasks.size(), 1u);
    EXPECT_EQ(batch.tasks[0].key, "kt");
    EXPECT_EQ(batch.source_client_id, c_);
    std::vector<StorageObjectMetadata> metas(batch.tasks.size());
    for (auto& m : metas) {
        m.data_size = 1024;
        m.transport_endpoint = "x";
    }
    auto done =
        service_->NotifyBackupDone(d, batch.batch_id, batch.tasks, metas);
    ASSERT_TRUE(done.has_value());
    EXPECT_TRUE(done->empty());
    auto bq = service_->BatchGetBackupReplicaList({"kt"}, TenantId::Default());
    ASSERT_EQ(bq.size(), 1u);
    ASSERT_TRUE(bq[0].has_value());
    ASSERT_EQ(bq[0]->replicas.size(), 1u);
    EXPECT_EQ(bq[0]->replicas[0].get_local_disk_descriptor().client_id, d);
}

// Every client on the holder's host is avoided when another host has DRAM.
TEST_F(SsdBackupPromotionReuseTest, ExcludesEveryClientOnHolderHost) {
    const auto [src, holder] = BackupOnly("ks");
    ASSERT_NE(holder, UUID{});
    Mount(c_, "seg_c", 0x300000000, "host_" + SegName(holder));
    Heartbeat(c_);
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_d");
    Heartbeat(d);
    auto alloc = StartPromotion(holder, "ks");
    ASSERT_TRUE(alloc.has_value()) << alloc.error();
    EXPECT_EQ(alloc->memory_descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "seg_d");
    ASSERT_TRUE(
        service_->NotifyPromotionSuccess(holder, "ks", TenantId::Default())
            .has_value());
    const auto [batches, refreshed] = DrainBackupWork("ks");
    EXPECT_EQ(batches, 0u);
    EXPECT_EQ(refreshed, std::vector<UUID>{holder});
}

// PR #6 review: an object promoted from its primary SSD copy while it has no
// backup (never placed, or evicted on the holder) gets a backup queued from
// the new DRAM copy, on a host other than the DRAM owner and the primary SSD.
// An object that still has its backup gets no second one.
class SsdBackupRearmTest : public SsdBackupPromotionTest {
   protected:
    std::string SegName(const UUID& c) const {
        return c == a_ ? "seg_a" : (c == b_ ? "seg_b" : "seg_c");
    }
    // Every backup batch the clients other than `except` receive now.
    std::vector<std::pair<UUID, BackupBatch>> Drain(const UUID& except) {
        std::vector<std::pair<UUID, BackupBatch>> out;
        for (const UUID& c : {a_, b_, c_}) {
            if (c == except) continue;
            auto r = service_->BackupObjectHeartbeat(c, SegName(c), 0, 1 << 30);
            if (!r.has_value()) continue;
            for (auto& b : r->batches) out.emplace_back(c, std::move(b));
        }
        return out;
    }
    // Drop the DRAM copy of `key` on `src`, then promote it back from the
    // primary SSD copy on `src`; returns the new DRAM owner.
    UUID PromoteFromPrimary(const UUID& src, const std::string& key,
                            const std::vector<std::string>& onto = {}) {
        EXPECT_TRUE(service_->UnmountSegment(SegOf(src), src).has_value());
        EXPECT_TRUE(
            service_->GetReplicaList(key, TenantId::Default()).has_value());
        auto tasks = service_->PromotionObjectHeartbeat(src);
        EXPECT_TRUE(tasks.has_value() && tasks->size() == 1);
        if (!tasks.has_value() || tasks->size() != 1) return UUID{};
        EXPECT_TRUE(service_
                        ->PromotionAllocStart(src, key, TenantId::Default(),
                                              tasks->at(0).size, onto)
                        .has_value());
        EXPECT_TRUE(
            service_->NotifyPromotionSuccess(src, key, TenantId::Default())
                .has_value());
        auto list = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(list.has_value());
        for (const auto& d : list->replicas) {
            if (!d.is_memory_replica()) continue;
            const auto& ep =
                d.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
            return ep == "seg_a" ? a_ : (ep == "seg_b" ? b_ : c_);
        }
        ADD_FAILURE() << "no DRAM copy after promotion";
        return UUID{};
    }
};

TEST_F(SsdBackupRearmTest, PromotionFromPrimaryWithoutBackupQueuesOne) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const UUID src = Put("kb");
    PrimaryOffload(src, "kb");
    // The put-time backup is never placed: acknowledge it empty.
    auto first = Drain(src);
    ASSERT_EQ(first.size(), 1u);
    ASSERT_TRUE(
        service_
            ->NotifyBackupDone(first[0].first, first[0].second.batch_id, {}, {})
            .has_value());
    auto list = service_->GetReplicaList("kb", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    ASSERT_EQ(CountBackups(*list), 0u);

    const UUID dram = PromoteFromPrimary(src, "kb");
    ASSERT_NE(dram, UUID{});
    ASSERT_NE(dram, src);
    auto again = Drain(UUID{});
    ASSERT_EQ(again.size(), 1u) << "no backup queued after the promotion";
    const auto& [holder, batch] = again[0];
    EXPECT_NE(holder, src);   // not the primary SSD's host
    EXPECT_NE(holder, dram);  // not the DRAM source's host
    EXPECT_EQ(batch.source_client_id, dram);
    ASSERT_EQ(batch.tasks.size(), 1u);
    EXPECT_EQ(batch.tasks[0].key, "kb");
}

TEST_F(SsdBackupRearmTest, PromotionFromPrimaryWithBackupQueuesNothing) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const UUID src = Put("kk");
    PrimaryOffload(src, "kk");
    const UUID holder = BackupDoneAnyHolder(src);
    ASSERT_NE(holder, UUID{});
    // Onto the third client: the backup stays off the new DRAM host.
    UUID third{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c != src && c != holder) third = c;
    }
    const UUID dram = PromoteFromPrimary(src, "kk", {SegName(third)});
    ASSERT_EQ(dram, third);
    EXPECT_TRUE(Drain(UUID{}).empty()) << "a second backup was queued";
    auto list = service_->GetReplicaList("kk", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    EXPECT_EQ(CountBackups(*list), 0u);  // DRAM is readable: backup unlisted
}

// A leaving backup holder: objects whose primary is still in DRAM get a new
// backup queued elsewhere.
TEST_F(SsdBackupMasterTest, HolderUnmountRequeuesBackups) {
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(c_);
    const UUID src = Put("kq");
    UUID holder{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c == src) continue;
        auto resp = Heartbeat(c);
        if (!resp.batches.empty()) {
            holder = c;
            StorageObjectMetadata meta;
            meta.data_size = 1024;
            meta.transport_endpoint = "x";
            ASSERT_TRUE(service_
                            ->NotifyBackupDone(c, resp.batches[0].batch_id,
                                               resp.batches[0].tasks, {meta})
                            .has_value());
        }
    }
    ASSERT_NE(holder, UUID{});
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(holder).has_value());
    const UUID third = [&] {
        for (const UUID& c : {a_, b_, c_}) {
            if (c != src && c != holder) return c;
        }
        return UUID{};
    }();
    auto resp = Heartbeat(third);
    ASSERT_EQ(resp.batches.size(), 1u);
    EXPECT_EQ(resp.batches[0].tasks.at(0).key, "kq");
}

// Unmounting only a hybrid client's SSD stops it holding backups, but its
// DRAM still serves: the backups it is the source of keep waiting, and its
// host stays known for re-protecting them later (PR #6 review r4797796170).
TEST_F(SsdBackupMasterTest, SsdUnmountKeepsDramSourceBackups) {
    Mount(c_, "seg_c", 0x300000000);
    const auto endpoint = [&](const UUID& c) {
        return c == a_ ? "seg_a" : (c == b_ ? "seg_b" : "seg_c");
    };
    // Every holder is full, so the new backup waits instead of being placed.
    for (const UUID& c : {a_, b_, c_}) {
        ASSERT_TRUE(service_->BackupObjectHeartbeat(c, endpoint(c), 99, 100)
                        .has_value());
    }
    const UUID src = Put("kw");
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(src).has_value());
    const auto before = service_->GetSsdBackupStatsForTest();

    // src sends no more backup heartbeats (a drain stops them); the other
    // holders get room again and one of them takes the waiting backup.
    UUID holder{};
    for (const UUID& c : {a_, b_, c_}) {
        if (c == src) continue;
        auto resp = Heartbeat(c);
        if (resp.batches.empty()) continue;
        ASSERT_EQ(resp.batches.size(), 1u);
        ASSERT_EQ(resp.batches[0].tasks.size(), 1u);
        EXPECT_EQ(resp.batches[0].tasks[0].key, "kw");
        StorageObjectMetadata meta;
        meta.data_size = 1024;
        meta.transport_endpoint = "x";
        ASSERT_TRUE(service_
                        ->NotifyBackupDone(c, resp.batches[0].batch_id,
                                           resp.batches[0].tasks, {meta})
                        .has_value());
        holder = c;
    }
    ASSERT_NE(holder, UUID{}) << "the waiting backup of src's DRAM was dropped";

    // Re-protection: the holder's SSD goes too, so kw is queued again with
    // src as the source. That needs src's host, which no heartbeat restored.
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(holder).has_value());
    const UUID third = [&] {
        for (const UUID& c : {a_, b_, c_}) {
            if (c != src && c != holder) return c;
        }
        return UUID{};
    }();
    auto resp = Heartbeat(third);
    ASSERT_EQ(resp.batches.size(), 1u);
    EXPECT_EQ(resp.batches[0].tasks.at(0).key, "kw");
    const auto after = service_->GetSsdBackupStatsForTest();
    EXPECT_EQ(after.batches_unknown_host, before.batches_unknown_host);
    EXPECT_EQ(after.deferred_removed, before.deferred_removed);
}

// Read fallback query: the backup descriptor is returned even while the
// primary still looks readable, with the holder's endpoint filled in.
TEST_F(SsdBackupMasterTest, BackupQueryReturnsBackupWhilePrimaryListed) {
    const UUID src = Put("kb");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "kb");
    BackupDone(dst, "kb");
    auto r = service_->BatchGetBackupReplicaList({"kb", "nope"},
                                                 TenantId::Default());
    ASSERT_EQ(r.size(), 2u);
    ASSERT_TRUE(r[0].has_value());
    ASSERT_EQ(r[0]->replicas.size(), 1u);
    const auto& d = r[0]->replicas[0].get_local_disk_descriptor();
    EXPECT_EQ(d.client_id, dst);
    EXPECT_EQ(d.transport_endpoint, dst == a_ ? "seg_a" : "seg_b");
    EXPECT_FALSE(r[1].has_value());
}

TEST_F(SsdBackupMasterTest, BatchEvictionReprotectsHotBackupOnce) {
    const std::string key = "hot-backup";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));

    AddRepairTarget();

    // A repeated notification for the same eviction must not duplicate work.
    const auto before = service_->GetSsdBackupStatsForTest();
    const auto metric_before = EvictionRepairCount();
    auto results = service_->BatchEvictDiskReplica(
        b_, {key, key}, TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_EQ(results.size(), 2u);
    ASSERT_TRUE(results[0].has_value());
    ASSERT_TRUE(results[1].has_value());
    EXPECT_EQ(ResidencyFor(b_, key), BackupResidency::kMissing);
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().dedup_skipped,
              before.dedup_skipped);
    EXPECT_EQ(EvictionRepairCount(), metric_before + 1);
    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    ASSERT_NO_FATAL_FAILURE(BackupDone(c_, key));
    EXPECT_EQ(ResidencyFor(c_, key), BackupResidency::kInDram);
    EXPECT_EQ(ResidencyFor(b_, key), BackupResidency::kMissing);
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
    auto listed =
        service_->BatchGetBackupReplicaList({key}, TenantId::Default());
    ASSERT_EQ(listed.size(), 1u);
    ASSERT_TRUE(listed[0].has_value());
    ASSERT_EQ(listed[0]->replicas.size(), 1u);
    const auto& desc = listed[0]->replicas[0].get_local_disk_descriptor();
    EXPECT_EQ(desc.client_id, c_);
    EXPECT_EQ(desc.transport_endpoint, "seg_c");
}

TEST_F(SsdBackupMasterTest, ConditionalEvictionPreservesReplacementBackup) {
    const std::string key = "conditional-backup";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    AddRepairTarget();
    auto old = service_->BatchGetBackupReplicaList({key}, TenantId::Default());
    ASSERT_EQ(old.size(), 1u);
    ASSERT_TRUE(old[0].has_value());
    ASSERT_EQ(old[0]->replicas.size(), 1u);
    const ReplicaID old_id = old[0]->replicas[0].id;
    // Losing the primary first must not prevent repair from DRAM alone.
    ASSERT_NO_FATAL_FAILURE(EvictLocal(a_, key));
    ASSERT_TRUE(Heartbeat(b_).batches.empty());
    ASSERT_TRUE(Heartbeat(c_).batches.empty());

    const auto metric_before = EvictionRepairCount();
    auto removed = service_->EvictDiskReplicaIfCurrent(
        b_, key, TenantId::Default(), ReplicaType::LOCAL_DISK, old_id);
    ASSERT_TRUE(removed.has_value());
    ASSERT_TRUE(*removed);
    EXPECT_EQ(EvictionRepairCount(), metric_before + 1);
    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    ASSERT_NO_FATAL_FAILURE(BackupDone(c_, key));

    // Check the stale ID against both holders to isolate the ID check.
    auto stale_old_holder = service_->EvictDiskReplicaIfCurrent(
        b_, key, TenantId::Default(), ReplicaType::LOCAL_DISK, old_id);
    ASSERT_TRUE(stale_old_holder.has_value());
    EXPECT_FALSE(*stale_old_holder);
    auto stale_new_holder = service_->EvictDiskReplicaIfCurrent(
        c_, key, TenantId::Default(), ReplicaType::LOCAL_DISK, old_id);
    ASSERT_TRUE(stale_new_holder.has_value());
    EXPECT_FALSE(*stale_new_holder);
    EXPECT_EQ(EvictionRepairCount(), metric_before + 1);
    EXPECT_EQ(ResidencyFor(c_, key), BackupResidency::kInDram);
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
}

TEST_F(SsdBackupMasterTest, BackupEvictionDropsWhenNoOtherHostExists) {
    const std::string key = "two-host-drop";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));

    // Another client on b_'s host must also be excluded from this repair.
    const UUID b2{0xb2, 0xb2};
    Mount(b2, "seg_b2", 0x400000000, "host_seg_b");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(b2, "seg_b2", 0, 1 << 30).has_value());

    const auto before = service_->GetSsdBackupStatsForTest();
    const auto metric_before = EvictionRepairCount();
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    const auto after = service_->GetSsdBackupStatsForTest();
    EXPECT_EQ(EvictionRepairCount(), metric_before + 1);
    EXPECT_EQ(after.objects_unplaced, before.objects_unplaced + 1);
    EXPECT_EQ(after.waiting_batches, before.waiting_batches);
    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    auto b2_hb = service_->BackupObjectHeartbeat(b2, "seg_b2", 0, 1 << 30);
    ASSERT_TRUE(b2_hb.has_value());
    EXPECT_TRUE(b2_hb->batches.empty());
    // DRAM stays readable (with no backup), and adding a new host later does
    // not resurrect the dropped repair attempt.
    auto list = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(list.has_value());
    ASSERT_FALSE(list->replicas.empty());
    EXPECT_TRUE(list->replicas[0].is_memory_replica());
    EXPECT_EQ(CountBackups(*list), 0u);
    EXPECT_EQ(ResidencyFor(b_, key), BackupResidency::kMissing);
    Mount(c_, "seg_c", 0x300000000);
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
}

TEST_F(SsdBackupMasterTest, BackupEvictionUnknownEvictedHolderHostFailsClosed) {
    const std::string key = "unknown-evicted-host";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    AddRepairTarget();

    // No historical host is available before this group's first flush.
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, b_);
    const auto before = service_->GetSsdBackupStatsForTest();
    const auto metric_before = EvictionRepairCount();
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    const auto after = service_->GetSsdBackupStatsForTest();
    EXPECT_EQ(EvictionRepairCount(), metric_before + 1);
    EXPECT_EQ(after.batches_unknown_host, before.batches_unknown_host + 1);
    EXPECT_EQ(after.objects_unplaced, before.objects_unplaced + 1);
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
}

TEST_F(SsdBackupMasterTest,
       BackupEvictionExcludesSameHostSiblingAndPicksOther) {
    const std::string key = "exclude-same-host-sibling";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));

    const UUID sibling{0xb3, 0xb3};
    Mount(sibling, "seg_b3", 0x400000000, "host_seg_b");
    ASSERT_TRUE(service_->BackupObjectHeartbeat(sibling, "seg_b3", 0, 1 << 30)
                    .has_value());
    AddRepairTarget();

    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    auto sib_hb =
        service_->BackupObjectHeartbeat(sibling, "seg_b3", 0, 1 << 30);
    ASSERT_TRUE(sib_hb.has_value());
    EXPECT_TRUE(sib_hb->batches.empty());
    ASSERT_NO_FATAL_FAILURE(BackupDone(c_, key));
    EXPECT_EQ(ResidencyFor(c_, key), BackupResidency::kInDram);
}

TEST_F(SsdBackupMasterTest, BackupEvictionAvoidsPrimarySsdAndEvictedHolder) {
    const std::string key = "primary-on-c-evict-b";
    ASSERT_NO_FATAL_FAILURE(PutOn(a_, key));
    BackupDone(b_, key);
    AddRepairTarget();
    PrimaryOffload(c_, key);
    const UUID d{0xd, 0xd};
    Mount(d, "seg_d", 0x400000000);
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());

    // A owns DRAM, B evicted the backup and C owns the primary SSD.
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    for (const auto& owner : {a_, b_, c_})
        EXPECT_TRUE(Heartbeat(owner).batches.empty());
    auto hb = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(hb.has_value());
    ASSERT_EQ(hb->batches.size(), 1u);
    ASSERT_EQ(hb->batches[0].tasks.size(), 1u);
    EXPECT_EQ(hb->batches[0].tasks[0].key, key);
    AckBackup(d, "seg_d", hb->batches[0]);
}

TEST_F(SsdBackupMasterTest, BackupEvictionDeferredWaitsAndKeepsHostAvoidance) {
    const std::string key = "deferred-evict-repair";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));

    // c_ is the only eligible target, initially busy (usage at 100%).
    Mount(c_, "seg_c", 0x300000000);
    ASSERT_TRUE(service_->BackupObjectHeartbeat(c_, "seg_c", 1 << 30, 1 << 30)
                    .has_value());

    const auto before = service_->GetSsdBackupStatsForTest();
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    const auto waiting = service_->GetSsdBackupStatsForTest();
    EXPECT_EQ(waiting.batches_deferred, before.batches_deferred + 1);
    EXPECT_EQ(waiting.waiting_batches, before.waiting_batches + 1);
    // While waiting, neither a_ nor b_ may pick up the repair.
    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());

    // The deferred batch can still use B's last known host.
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, b_);
    ASSERT_NO_FATAL_FAILURE(BackupDone(c_, key));
    EXPECT_EQ(ResidencyFor(c_, key), BackupResidency::kInDram);
}

TEST_F(SsdBackupMasterTest, PrimaryEvictionDoesNotRequeueMissingBackup) {
    const std::string key = "primary-only";
    ASSERT_NO_FATAL_FAILURE(PutOn(a_, key));
    PrimaryOffload(a_, key);
    AddRepairTarget();
    auto resp = Heartbeat(b_);
    ASSERT_EQ(resp.batches.size(), 1u);
    ASSERT_TRUE(service_->NotifyBackupDone(b_, resp.batches[0].batch_id, {}, {})
                    .has_value());
    EvictWithoutRepair(a_, key);
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
}

TEST_F(SsdBackupMasterTest, BackupEvictionSkipsSuspectedDramSource) {
    const std::string key = "suspected-source";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    AddRepairTarget();
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::SUSPECTED);
    EvictWithoutRepair(b_, key);
    EXPECT_EQ(ResidencyFor(b_, key), BackupResidency::kMissing);
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
}

TEST_F(SsdBackupMasterTest, BackupEvictionWithoutDramDoesNotRequeue) {
    const std::string key = "cold-backup";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    AddRepairTarget();
    ASSERT_TRUE(service_->UnmountSegment(SegOf(a_), a_).has_value());
    ASSERT_EQ(Residency(key), BackupResidency::kNoDram);
    EvictWithoutRepair(b_, key);
    EXPECT_EQ(ResidencyFor(b_, key), BackupResidency::kMissing);
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
    EXPECT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());
}

TEST_F(SsdBackupMasterTest, BackupEvictionDisabledWhenOffloadOnEvict) {
    StartMaster("1", /*offload_on_evict=*/true);
    AddRepairTarget();
    const std::string key = "offload-on-evict-disabled";
    ASSERT_NO_FATAL_FAILURE(PutOn(a_, key));
    ASSERT_NO_FATAL_FAILURE(RegisterBackupOnB(key, 999));
    EvictWithoutRepair(b_, key);
    EXPECT_EQ(ResidencyFor(b_, key), BackupResidency::kMissing);
    for (const auto& holder : {a_, b_, c_})
        EXPECT_TRUE(Heartbeat(holder).batches.empty());
}

void SsdBackupMasterTest::CheckReputDuringRepair(const std::string& key,
                                                 int64_t new_size) {
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    AddRepairTarget();
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    auto repair = Heartbeat(c_);
    ASSERT_EQ(repair.batches.size(), 1u);
    const auto& old = repair.batches.front();
    ASSERT_EQ(old.tasks.size(), 1u);
    ASSERT_EQ(old.tasks.front().key, key);

    // Clear the original Put's mailbox. Keep the new DRAM copy off C so
    // placement alone cannot reject the stale completion.
    ASSERT_TRUE(service_->OffloadObjectHeartbeat(a_, true).has_value());
    ASSERT_TRUE(service_->Remove(key, TenantId::Default(), true).has_value());
    ASSERT_NO_FATAL_FAILURE(PutOn(a_, key, "seg_a", new_size));
    const auto records =
        service_->DescribeSsdRecordsForTest({key}, TenantId::Default());
    ASSERT_EQ(records.size(), 1u);
    ASSERT_EQ(records[0].rfind("v=", 0), 0u);
    const auto new_version = std::stoll(records[0].substr(2));
    ASSERT_NE(new_version, old.tasks[0].version);

    StorageObjectMetadata meta{};
    meta.data_size = old.tasks[0].size;
    meta.transport_endpoint = "seg_c";
    auto refused =
        service_->NotifyBackupDone(c_, old.batch_id, old.tasks, {meta});
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(*refused, std::vector<uint32_t>{0});
    EXPECT_EQ(ResidencyFor(c_, key), BackupResidency::kMissing);

    // The new version may legitimately use either B or C.
    size_t delivered = 0;
    for (const auto& holder : {b_, c_}) {
        const auto hb = Heartbeat(holder);
        if (hb.batches.empty()) continue;
        ASSERT_EQ(hb.batches.size(), 1u);
        const auto& batch = hb.batches.front();
        ASSERT_EQ(batch.tasks.size(), 1u);
        EXPECT_EQ(batch.tasks[0].key, key);
        EXPECT_EQ(batch.tasks[0].version, new_version);
        EXPECT_EQ(batch.tasks[0].size, new_size);
        ASSERT_NO_FATAL_FAILURE(
            AckBackup(holder, SegName(holder, a_, b_), batch));
        auto listed =
            service_->BatchGetBackupReplicaList({key}, TenantId::Default());
        ASSERT_EQ(listed.size(), 1u);
        ASSERT_TRUE(listed[0].has_value());
        ASSERT_EQ(listed[0]->replicas.size(), 1u);
        const auto& desc = listed[0]->replicas[0].get_local_disk_descriptor();
        EXPECT_EQ(desc.client_id, holder);
        EXPECT_EQ(desc.object_size, static_cast<uint64_t>(new_size));
        ++delivered;
    }
    EXPECT_EQ(delivered, 1u);
}

TEST_F(SsdBackupMasterTest, BackupEvictionReputRejectsStaleRepairAndKeepsNew) {
    CheckReputDuringRepair("reput-during-evict-repair", 2048);
}

TEST_F(SsdBackupMasterTest,
       BackupEvictionSameSizeReputRejectsStaleRepairByVersion) {
    CheckReputDuringRepair("reput-same-size-version", 1024);
}

TEST_F(SsdBackupMasterTest, BackupEvictionDuplicateAndEmptyAckBehavior) {
    const std::string key_dup = "evict-dup-ack";
    const std::string key_empty = "evict-empty-ack";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key_dup));
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key_empty));
    AddRepairTarget();
    const auto count = EvictionRepairCount();

    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key_dup));
    auto first = Heartbeat(c_);
    ASSERT_EQ(first.batches.size(), 1u);
    const auto& batch = first.batches.front();
    ASSERT_EQ(batch.tasks.size(), 1u);
    ASSERT_EQ(batch.tasks[0].key, key_dup);
    ASSERT_NO_FATAL_FAILURE(AckBackup(c_, "seg_c", batch));
    const auto registered =
        service_->GetSsdBackupStatsForTest().backed_up_batches;
    ASSERT_NO_FATAL_FAILURE(AckBackup(c_, "seg_c", batch));
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().backed_up_batches,
              registered);
    const auto records =
        service_->DescribeSsdRecordsForTest({key_dup}, TenantId::Default());
    ASSERT_EQ(records.size(), 1u);
    const auto pos = records[0].find(";B:");
    ASSERT_NE(pos, std::string::npos);
    EXPECT_EQ(pos, records[0].find(";B:" + UuidToString(c_) + ":1024:"));
    EXPECT_EQ(records[0].find(";B:", pos + 3), std::string::npos);

    // An empty ACK must release the reservation without publishing a copy.
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key_empty));
    auto second = Heartbeat(c_);
    ASSERT_EQ(second.batches.size(), 1u);
    ASSERT_EQ(second.batches[0].tasks.size(), 1u);
    ASSERT_EQ(second.batches[0].tasks[0].key, key_empty);
    ASSERT_TRUE(
        service_->NotifyBackupDone(c_, second.batches[0].batch_id, {}, {})
            .has_value());
    auto snapshot = service_->GetSsdBackupClientSnapshotForTest(c_);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_TRUE(snapshot->inflight_batches.empty());
    EXPECT_EQ(snapshot->inflight_bytes, 0u);
    EXPECT_EQ(ResidencyFor(c_, key_empty), BackupResidency::kMissing);
    EXPECT_EQ(EvictionRepairCount(), count + 2);
}

TEST_F(SsdBackupMasterTest, BackupEvictionBatchingSeparatesEvictedHolder) {
    StartMaster("2");
    for (const auto& key : {"mix-evict-1", "mix-evict-2"}) {
        ASSERT_NO_FATAL_FAILURE(PutOn(a_, key));
        PrimaryOffload(a_, key);
    }
    auto initial = Heartbeat(b_);
    ASSERT_EQ(initial.batches.size(), 1u);
    ASSERT_EQ(initial.batches[0].tasks.size(), 2u);
    ASSERT_NO_FATAL_FAILURE(AckBackup(b_, "seg_b", initial.batches[0]));
    AddRepairTarget();

    // One eviction repair ("A|B") + one normal Put ("A") must not merge into a
    // single 2-key batch.
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, "mix-evict-1"));
    PutOn(a_, "mix-fresh-1");
    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    EXPECT_TRUE(Heartbeat(c_).batches.empty());

    // A second eviction from b_ completes the 2-key "A|B" batch and dispatches
    // it exclusively to c_, never back to b_.
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, "mix-evict-2"));
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    auto repair_hb = Heartbeat(c_);
    ASSERT_EQ(repair_hb.batches.size(), 1u);
    std::set<std::string> repaired_keys;
    for (const auto& t : repair_hb.batches[0].tasks) {
        repaired_keys.insert(t.key);
    }
    EXPECT_EQ(repaired_keys,
              (std::set<std::string>{"mix-evict-1", "mix-evict-2"}));

    // A second fresh Put completes the 2-key "A" batch independently.
    PutOn(a_, "mix-fresh-2");
    std::set<std::string> fresh_keys;
    for (const UUID& cand : {b_, c_}) {
        for (const auto& batch : Heartbeat(cand).batches) {
            for (const auto& t : batch.tasks) fresh_keys.insert(t.key);
        }
    }
    EXPECT_EQ(fresh_keys,
              (std::set<std::string>{"mix-fresh-1", "mix-fresh-2"}));
}

TEST_F(SsdBackupMasterTest, BackupEvictionRemoveRejectsLateRepairAck) {
    const std::string key = "remove-during-evict-repair";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    AddRepairTarget();

    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    auto hb = Heartbeat(c_);
    ASSERT_EQ(hb.batches.size(), 1u);
    const BackupBatch repair_batch = hb.batches[0];

    ASSERT_TRUE(
        service_->Remove(key, TenantId::Default(), /*force=*/true).has_value());
    StorageObjectMetadata meta{};
    meta.data_size = 1024;
    meta.transport_endpoint = "seg_c";
    auto refused = service_->NotifyBackupDone(c_, repair_batch.batch_id,
                                              repair_batch.tasks, {meta});
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(*refused, std::vector<uint32_t>{0});
    EXPECT_FALSE(
        service_->GetReplicaList(key, TenantId::Default()).has_value());
}

TEST_F(SsdBackupMasterTest, BackupEvictionUndeliveredRequeueStillAvoidsHolder) {
    const std::string key = "requeue-undelivered-evict";
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));

    AddRepairTarget();
    // Repair queues onto c_ (undelivered).
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    // Removing C before delivery must move the repair to D, never back to B.
    const UUID d{0xd, 0xd};
    Mount(d, "seg_d", 0x400000000, "host_seg_d");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(c_).has_value());

    EXPECT_TRUE(Heartbeat(a_).batches.empty());
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    auto d_hb = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(d_hb.has_value());
    ASSERT_EQ(d_hb->batches.size(), 1u);
    ASSERT_EQ(d_hb->batches[0].tasks.size(), 1u);
    EXPECT_EQ(d_hb->batches[0].tasks[0].key, key);
}

TEST_F(SsdBackupMasterTest, BackupEvictionSameVersionMigratesFormingTask) {
    StartMaster("2");
    AddRepairTarget();
    const std::set<std::string> keys{"migrate-same-ver", "migrate-flush-2"};
    uint64_t batch_id = 777;
    for (const auto& key : keys) {
        ASSERT_NO_FATAL_FAILURE(PutOn(a_, key));
        ASSERT_NO_FATAL_FAILURE(RegisterBackupOnB(key, batch_id++));
        ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    }

    // Both tasks must migrate from A to A|B, leaving no originals behind.
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    auto hb = Heartbeat(c_);
    ASSERT_EQ(hb.batches.size(), 1u);
    ASSERT_EQ(hb.batches[0].tasks.size(), keys.size());
    std::set<std::string> got;
    for (const auto& task : hb.batches[0].tasks) got.insert(task.key);
    EXPECT_EQ(got, keys);
    AckBackup(c_, "seg_c", hb.batches[0]);
    const auto before = service_->GetSsdBackupStatsForTest();
    MasterServiceTestPeer::RunBackupMaintenanceForTesting(
        *service_,
        SsdBackupCoordinator::Clock::now() + std::chrono::seconds(11));
    const auto after = service_->GetSsdBackupStatsForTest();
    EXPECT_EQ(after.batches_dispatched, before.batches_dispatched);
    EXPECT_EQ(after.waiting_tasks, 0u);
    EXPECT_EQ(after.objects_unplaced, before.objects_unplaced);
    EXPECT_TRUE(Heartbeat(b_).batches.empty());
    EXPECT_TRUE(Heartbeat(c_).batches.empty());
}

// T2 control: when the expected replica is already gone, a conditional
// eviction is a precondition miss and leaves the current copy alone.
TEST_F(SsdBackupMasterTest, ConditionalEvictionMissLeavesPrimary) {
    const UUID src = Put("ke");
    PrimaryOffload(src, "ke");
    auto ev = service_->EvictDiskReplicaIfCurrent(
        src, "ke", TenantId::Default(), ReplicaType::LOCAL_DISK,
        /*expected_replica_id=*/987654321);
    ASSERT_TRUE(ev.has_value());
    EXPECT_FALSE(ev.value());
    auto d = service_->DescribeSsdBackupsForAdmin({"ke"}, TenantId::Default());
    EXPECT_NE(d[0].find("primary=" + UuidToString(src)), std::string::npos)
        << d[0];
}

// T6 (R5): primary SSD on A (host H1) whose owner is SUSPECTED but still
// holds its resources; DRAM on X (H2); backup on B (H3) leaves. The
// re-queued backups must avoid H1 too, so C (also on H1) never gets them.
TEST_F(SsdBackupMasterTest, RequeueAvoidsSuspectedPrimaryHost) {
    const UUID c{0xc, 0xc}, x{0x11, 0x11}, d{0xd, 0xd};
    // Re-mount a and b with explicit hosts is not possible (already
    // mounted); use the fixture's a (host_seg_a) as A and b as B.
    Mount(c, "seg_c1", 0x300000000, "host_seg_a");  // same host as A
    Mount(x, "seg_x", 0x400000000, "host_x");
    Mount(d, "seg_d", 0x500000000, "host_d");
    for (const auto& [cl, ep] :
         std::vector<std::pair<UUID, std::string>>{{a_, "seg_a"},
                                                   {b_, "seg_b"},
                                                   {c, "seg_c1"},
                                                   {x, "seg_x"},
                                                   {d, "seg_d"}}) {
        ASSERT_TRUE(
            service_->BackupObjectHeartbeat(cl, ep, 0, 1 << 30).has_value());
    }
    constexpr int kKeys = 20;
    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "ks" + std::to_string(i);
        ReplicateConfig rc;
        rc.replica_num = 1;
        rc.preferred_segment = "seg_x";
        ASSERT_TRUE(service_->PutStart(a_, key, TenantId::Default(), 1024, rc)
                        .has_value());
        ASSERT_TRUE(
            service_->PutEnd(a_, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
        PrimaryOffload(a_, key);  // primary SSD on A
    }
    // All backup batches (source X) are delivered to B only.
    for (int round = 0; round < 10; ++round) {
        for (const UUID& cl : {a_, c, d}) {
            auto r = service_->BackupObjectHeartbeat(
                cl, "e", 0, 1 << 30);  // drain others' queues: refuse them
            ASSERT_TRUE(r.has_value());
            for (const auto& batch : r->batches) {
                (void)service_->NotifyBackupDone(cl, batch.batch_id, {}, {});
            }
        }
        auto r = service_->BackupObjectHeartbeat(b_, "seg_b", 0, 1 << 30);
        ASSERT_TRUE(r.has_value());
        for (const auto& batch : r->batches) {
            std::vector<StorageObjectMetadata> metas(batch.tasks.size());
            for (auto& m : metas) {
                m.data_size = 1024;
                m.transport_endpoint = "seg_b";
            }
            ASSERT_TRUE(
                service_
                    ->NotifyBackupDone(b_, batch.batch_id, batch.tasks, metas)
                    .has_value());
        }
    }
    std::vector<std::string> keys;
    for (int i = 0; i < kKeys; ++i) keys.push_back("ks" + std::to_string(i));
    size_t backed_on_b = 0;
    for (const auto& line :
         service_->DescribeSsdBackupsForAdmin(keys, TenantId::Default())) {
        if (line.find("backup=" + UuidToString(b_)) != std::string::npos)
            ++backed_on_b;
    }
    ASSERT_GT(backed_on_b, 0u);
    // A becomes SUSPECTED (resources kept); B's SSD leaves.
    auto record = MasterServiceTestPeer(*service_).FindClientRecord(a_);
    ASSERT_NE(record, nullptr);
    (void)record->Evaluate(
        ClientLivenessRecord::Clock::now() + std::chrono::hours(1),
        std::chrono::seconds(0), std::chrono::hours(24));
    ASSERT_EQ(record->state(), ClientLivenessState::SUSPECTED);
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(b_).has_value());
    size_t to_c = 0, to_d = 0;
    for (int round = 0; round < 10; ++round) {
        auto rc_ = service_->BackupObjectHeartbeat(c, "seg_c1", 0, 1 << 30);
        auto rd = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
        ASSERT_TRUE(rc_.has_value() && rd.has_value());
        for (const auto& b : rc_->batches) to_c += b.tasks.size();
        for (const auto& b : rd->batches) to_d += b.tasks.size();
    }
    EXPECT_EQ(to_c, 0u);  // never on the SUSPECTED primary's host
    EXPECT_EQ(to_d, backed_on_b);
}

// Best effort, made visible: the only other host's holder leaves, the repair
// backup has nowhere to go, the object is left on one domain and counted.
TEST_F(SsdBackupMasterTest, DegradedCoverageIsReported) {
    const UUID src = Put("kc");
    const UUID dst = src == a_ ? b_ : a_;
    PrimaryOffload(src, "kc");
    BackupDone(dst, "kc");
    auto c0 = service_->ScanSsdBackupCoverageForAdmin();
    EXPECT_EQ(c0.objects, 1u);
    EXPECT_EQ(c0.with_backup, 1u);
    EXPECT_EQ(c0.single_domain, 0u);
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(dst).has_value());
    auto c1 = service_->ScanSsdBackupCoverageForAdmin();
    EXPECT_EQ(c1.with_backup, 0u);
    EXPECT_EQ(c1.single_domain, 1u);
    EXPECT_EQ(c1.unplaced_objects_total, 1u);
}

// Review P1: the coverage scan must not take client_mutex_ under the state
// lock (ReMountSegment takes client_mutex_, then the state lock). Force the
// interleaving: while the scan holds the state lock, start a remount and let
// it take client_mutex_ and block on the state lock, then let the scan go on.
// The old scan then waits for client_mutex_ and never finishes.
TEST_F(SsdBackupMasterTest, CoverageScanDoesNotDeadlockWithRemount) {
    for (int i = 0; i < 50; ++i) Put("kd" + std::to_string(i));
    Segment seg;
    seg.id = SegOf(a_);
    seg.name = "seg_a";
    seg.base = 0x100000000;
    seg.size = 64 * 1024 * 1024;
    seg.te_endpoint = "seg_a";
    seg.host_id = "host_seg_a";
    std::future<tl::expected<void, ErrorCode>> remount;
    service_->SetCoverageScanHookForTest([&] {
        remount = std::async(std::launch::async, [&] {
            return service_->ReMountSegment({seg}, a_);
        });
        // Give the remount time to take client_mutex_ and block on the
        // state lock this scan holds.
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    });
    auto scan = std::async(std::launch::async, [&] {
        return service_->ScanSsdBackupCoverageForAdmin();
    });
    if (scan.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
        // Deadlocked: fail loudly instead of hanging the whole suite.
        ADD_FAILURE() << "coverage scan and ReMountSegment deadlocked";
        std::_Exit(1);
    }
    service_->SetCoverageScanHookForTest(nullptr);
    EXPECT_EQ(scan.get().objects, 50u);
    ASSERT_TRUE(remount.valid());
    ASSERT_EQ(remount.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    EXPECT_TRUE(remount.get().has_value());
}

// Review F7: backup registrations are not in the HA OpLog, so SSD backup is
// forced off when the OpLog is enabled.
TEST(SsdBackupConfigTest, DisabledWithHaOpLog) {
    setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
    EXPECT_TRUE(MasterService::SsdBackupConfigFor(false).enabled);
    EXPECT_FALSE(MasterService::SsdBackupConfigFor(true).enabled);
    unsetenv("MC_SSD_BACKUP_ENABLE");
}

// CFG-06: backup enabled on a master with enable_offload=false: ordinary
// writes work and no backup task is ever queued or dispatched.
TEST(SsdBackupConfigTest, NoBackupTasksWithOffloadDisabled) {
    setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
    setenv("MC_SSD_BACKUP_BATCH_KEYS", "1", 1);
    MasterServiceConfig config;
    config.enable_offload = false;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    const UUID a{0xa, 0xa}, b{0xb, 0xb};
    for (const auto& [client, name, base] :
         std::vector<std::tuple<UUID, std::string, size_t>>{
             {a, "seg_a", 0x100000000}, {b, "seg_b", 0x200000000}}) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = 64 * 1024 * 1024;
        segment.te_endpoint = name;
        segment.host_id = "host_" + name;
        ASSERT_TRUE(service.MountSegment(segment, client).has_value());
    }
    (void)service.BackupObjectHeartbeat(b, "seg_b", 0, 1 << 30);
    ReplicateConfig rc;
    rc.replica_num = 1;
    for (int i = 0; i < 4; ++i) {
        const std::string key = "off" + std::to_string(i);
        ASSERT_TRUE(service.PutStart(a, key, TenantId::Default(), 1024, rc)
                        .has_value());
        ASSERT_TRUE(
            service.PutEnd(a, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
        ASSERT_TRUE(
            service.GetReplicaList(key, TenantId::Default()).has_value());
    }
    for (const UUID& c : {a, b}) {
        auto r = service.BackupObjectHeartbeat(c, c == a ? "seg_a" : "seg_b", 0,
                                               1 << 30);
        if (r.has_value()) EXPECT_TRUE(r->batches.empty());
    }
    const auto stats = service.GetSsdBackupStatsForTest();
    EXPECT_EQ(stats.batches_dispatched, 0u);
    EXPECT_EQ(stats.objects_unplaced, 0u);
    unsetenv("MC_SSD_BACKUP_ENABLE");
    unsetenv("MC_SSD_BACKUP_BATCH_KEYS");
}

// R3-B1 (round-3 review, P1): a backup heartbeat of client a that holds a's
// liveness guard must not take client_mutex_ (the host lookup did), because
// MountSegment / MountLocalDiskSegment of the same client hold client_mutex_
// exclusively while they wait for a's liveness transition lock. The real
// MasterService is driven with two gates: the heartbeat stops right after it
// got its guard until the mount holds client_mutex_; the mount goes on into
// its liveness step. Previously the two waited for each other forever (the
// watchdog ends the child with 9 after dumping all thread stacks); now the
// heartbeat finishes first, then the mount. Child body: 0 on success.
class SsdBackupLockOrderTest : public SsdBackupMasterTest {
   protected:
    static void DumpStacksAndExit(const char* what) {
        std::fprintf(stderr, "watchdog: %s\n", what);
        const char* dir = std::getenv("MC_TEST_TRACE_DIR");
        const std::string out = std::string(dir ? dir : "/tmp") +
                                "/lock-order-" + std::to_string(::getpid()) +
                                ".stacks";
        const std::string cmd =
            "timeout 30 gdb -p " + std::to_string(::getpid()) +
            " -batch -ex 'thread apply all bt' > " + out + " 2>&1";
        const int rc = std::system(cmd.c_str());
        std::fprintf(stderr, "thread stacks (gdb rc=%d): %s\n", rc,
                     out.c_str());
        std::_Exit(9);
    }
    // The causal part of the trace is fixed by the two gates: the heartbeat
    // holds its guard, the mount then holds client_mutex_, the heartbeat
    // resumes. Its two completions are recorded by the callers after the
    // calls returned (the heartbeat has already released its guard), so
    // either may come first; each must appear exactly once.
    static bool CompletionOrderOk(const std::string& trace) {
        const std::string prefix = "hb_guard mount_client_locked hb_resume ";
        if (trace.rfind(prefix, 0) != 0) return false;
        const std::string rest = trace.substr(prefix.size());
        return rest == "hb_done mount_done " ||
               rest == "mount_done hb_done ";  // T19-ORACLE
    }
    // mount_first: after BackupObjectHeartbeat returned, the heartbeat
    // thread waits for the mount to finish before it records hb_done (a
    // legal schedule the oracle must accept).
    int HeartbeatAgainstMountChild(bool local_disk, bool mount_first = false) {
        std::thread([] {
            std::this_thread::sleep_for(std::chrono::seconds(10));
            DumpStacksAndExit("backup heartbeat / mount deadlock");
        }).detach();
        std::atomic<bool> hb_guarded{false}, mount_locked{false};
        std::atomic<bool> hb_seen{false}, mount_seen{false};
        std::atomic<bool> mount_finished{false};
        std::vector<std::string> events;
        std::mutex mu;
        const auto event = [&](const std::string& e) {
            std::lock_guard<std::mutex> l(mu);
            events.push_back(e);
        };
        service_->SetLockOrderHookForTest([&](const char* stage) {
            const std::string s(stage);
            if (s == "backup_heartbeat_guard" && !hb_seen.exchange(true)) {
                event("hb_guard");
                hb_guarded = true;
                const auto until =
                    std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!mount_locked &&
                       std::chrono::steady_clock::now() < until) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                event(mount_locked ? "hb_resume" : "hb_resume_no_mount");
            } else if ((s == "mount_client_locked" ||
                        s == "mount_local_disk_client_locked") &&
                       hb_guarded && !mount_seen.exchange(true)) {
                event("mount_client_locked");
                mount_locked = true;
            }
        });
        bool hb_ok = false, mount_ok = false;
        std::thread hb([&] {
            hb_ok = service_->BackupObjectHeartbeat(a_, "seg_a", 0, 1 << 30)
                        .has_value();
            if (mount_first) {
                const auto until =
                    std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!mount_finished &&
                       std::chrono::steady_clock::now() < until) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }
            event("hb_done");
        });
        const auto until =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!hb_guarded && std::chrono::steady_clock::now() < until) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (!hb_guarded) {
            hb.join();
            service_->SetLockOrderHookForTest(nullptr);
            std::fprintf(stderr,
                         "check 2 failed: heartbeat never got its guard\n");
            return 2;
        }
        std::thread mount([&] {
            if (local_disk) {
                auto r = service_->MountLocalDiskSegment(a_, true);
                mount_ok = r.has_value() ||
                           r.error() == ErrorCode::SEGMENT_ALREADY_EXISTS;
            } else {
                Segment segment;
                segment.id = generate_uuid();
                segment.name = "seg_a2";
                segment.base = 0x500000000;
                segment.size = 64 * 1024 * 1024;
                segment.te_endpoint = "seg_a2";
                segment.host_id = "host_seg_a";
                mount_ok = service_->MountSegment(segment, a_).has_value();
            }
            event("mount_done");
            mount_finished = true;
        });
        hb.join();
        mount.join();
        service_->SetLockOrderHookForTest(nullptr);
        std::string trace;
        for (const auto& e : events) trace += e + " ";
        std::fprintf(stderr, "event order: %s\n", trace.c_str());
        if (!hb_ok || !mount_ok) {
            std::fprintf(stderr,
                         "check 3 failed: heartbeat ok=%d mount ok=%d\n", hb_ok,
                         mount_ok);
            return 3;
        }
        if (!CompletionOrderOk(trace)) {
            std::fprintf(stderr, "check 4 failed: order %s\n", trace.c_str());
            return 4;
        }
        if (mount_first &&
            trace !=
                "hb_guard mount_client_locked hb_resume mount_done hb_done ") {
            std::fprintf(stderr,
                         "check 5 failed: control did not put the "
                         "mount first: %s\n",
                         trace.c_str());
            return 5;
        }
        if (const char* dir = std::getenv("MC_TEST_TRACE_DIR")) {
            const std::string name =
                mount_first  ? "HeartbeatRecordedAfterMountCompletes"
                : local_disk ? "HeartbeatDuringLocalDiskMount"
                             : "HeartbeatDuringSegmentMount";
            std::ofstream(
                std::string(dir) + "/SsdBackupLockOrderTest." + name + ".trace",
                std::ios::app)
                << ::getpid() << " event order: " << trace << "\n";
        }
        return 0;
    }
};

// T19 (R4-M1): the mount completes and is recorded before the heartbeat
// records its own completion. Both succeeded with the established lock
// order, so the oracle must accept the trace.
TEST_F(SsdBackupLockOrderTest, HeartbeatRecordedAfterMountCompletes) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(std::_Exit(HeartbeatAgainstMountChild(false, true)),
                ::testing::ExitedWithCode(0), "");
}

TEST_F(SsdBackupLockOrderTest, HeartbeatDuringSegmentMount) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(std::_Exit(HeartbeatAgainstMountChild(false)),
                ::testing::ExitedWithCode(0), "");
}

TEST_F(SsdBackupLockOrderTest, HeartbeatDuringLocalDiskMount) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(std::_Exit(HeartbeatAgainstMountChild(true)),
                ::testing::ExitedWithCode(0), "");
}

TEST_F(SsdBackupMasterTest, DisabledByDefault) {
    unsetenv("MC_SSD_BACKUP_ENABLE");
    MasterServiceConfig config;
    config.enable_offload = true;
    MasterService off(config);
    auto r = off.BackupObjectHeartbeat(a_, "seg_a", 0, 1 << 30);
    ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(r->batches.empty());
}

// Heap bytes in use (glibc). RSS is too coarse: freed buffers are reused.
static int64_t RssBytes() {
    struct mallinfo2 mi = mallinfo2();
    return static_cast<int64_t>(mi.uordblks + mi.hblkhd);
}

// Master memory per backup replica. Off by default:
// MC_SSD_BACKUP_MEM_BENCH=N (objects).
// MST-18 / RPC-04 / RPC-03 through the real RPC layer: a WrappedMasterService
// with multi-tenant quotas (tenants "default" and "tenant-a" registered),
// served by coro_rpc, and MasterClients on the other end. Same bare key in
// both tenants with different sizes; every backup RPC (heartbeat, ACK,
// residency, backup list) goes over the wire and through the wrapper's
// tenant resolution.
class SsdBackupTenantRpcTest : public ::testing::Test {
   protected:
    static constexpr char kTenant[] = "tenant-a";
    void SetUp() override {
        setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
        setenv("MC_SSD_BACKUP_BATCH_KEYS", "1", 1);
        if (max_inflight_) {
            setenv("MC_SSD_BACKUP_MAX_INFLIGHT_BYTES", max_inflight_, 1);
        }
        if (defer_max_age_ms_) {
            setenv("MC_SSD_BACKUP_DEFER_MAX_AGE_MS", defer_max_age_ms_, 1);
        }
        const UUID suffix = generate_uuid();
        policy_ =
            std::filesystem::temp_directory_path() /
            ("ssd_backup_tenants_" + std::to_string(suffix.first) + ".yaml");
        TenantQuotaPolicySnapshot policy;
        policy.tenant_quotas = {
            {std::string(TenantId::kDefaultValue), 64 * 1024 * 1024},
            {kTenant, 64 * 1024 * 1024},
        };
        {
            std::ofstream out(policy_);
            ASSERT_TRUE(out.is_open());
            out << FormatTenantQuotaPolicyYaml(policy);
        }
        WrappedMasterServiceConfig cfg;
        cfg.default_kv_lease_ttl = 0;
        cfg.enable_metric_reporting = false;
        cfg.enable_offload = true;
        cfg.enable_multi_tenants = true;
        cfg.tenant_quota_connector_type = "file";
        cfg.tenant_quota_connector_uri = policy_.string();
        service_ = std::make_shared<WrappedMasterService>(cfg);
        const auto ports = getFreeTcpPorts(1);
        ASSERT_EQ(ports.size(), 1u);
        addr_ = "127.0.0.1:" + std::to_string(ports.front());
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            2, ports.front(), "127.0.0.1", std::chrono::seconds(0), true);
        RegisterRpcService(*server_, *service_);
        ASSERT_FALSE(server_->async_start().hasResult());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        MountOn(src_, "seg_src", 0x100000000, "host_src");
        MountOn(holder_, "seg_h", 0x200000000, "host_h");
        holder_rpc_ = std::make_unique<MasterClient>(holder_);
        ASSERT_EQ(holder_rpc_->Connect(addr_), ErrorCode::OK);
        ASSERT_TRUE(
            holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, 1 << 30));
    }
    void TearDown() override {
        holder_rpc_.reset();
        server_.reset();
        service_.reset();
        std::error_code ignored;
        std::filesystem::remove(policy_, ignored);
        unsetenv("MC_SSD_BACKUP_ENABLE");
        unsetenv("MC_SSD_BACKUP_BATCH_KEYS");
        unsetenv("MC_SSD_BACKUP_MAX_INFLIGHT_BYTES");
        unsetenv("MC_SSD_BACKUP_DEFER_MAX_AGE_MS");
    }
    void MountOn(const UUID& client, const std::string& name, size_t base,
                 const std::string& host) {
        Segment s;
        s.id = generate_uuid();
        s.name = name;
        s.base = base;
        s.size = 64 * 1024 * 1024;
        s.te_endpoint = name;
        s.host_id = host;
        ASSERT_TRUE(service_->MountSegment(s, client).has_value());
        ASSERT_TRUE(service_->MountLocalDiskSegment(client, true).has_value());
        ASSERT_TRUE(service_->ReportSsdCapacity(client, 1 << 30).has_value());
    }
    void PutIn(const std::string& tenant, const std::string& key,
               uint64_t size) {
        ReplicateConfig rc;
        rc.replica_num = 1;
        rc.preferred_segment = "seg_src";
        auto started = service_->PutStart(src_, key, size, rc, tenant);
        ASSERT_TRUE(started.has_value()) << toString(started.error());
        ASSERT_TRUE(service_
                        ->PutEnd(src_, ObjectMeta{key, std::nullopt},
                                 ReplicaType::MEMORY, tenant)
                        .has_value());
    }
    // Heartbeats over RPC until `n` tasks were dispatched; ACKs each batch
    // over RPC as written. Returns tenant -> task.
    std::map<std::string, BackupTaskItem> DeliverOverRpc(size_t n) {
        std::map<std::string, BackupTaskItem> got;
        for (int i = 0; i < 20 && got.size() < n; ++i) {
            auto r = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0,
                                                        1 << 30);
            EXPECT_TRUE(r.has_value());
            if (!r) break;
            for (const auto& b : r->batches) {
                std::vector<StorageObjectMetadata> metas(b.tasks.size());
                for (size_t j = 0; j < b.tasks.size(); ++j) {
                    metas[j].data_size = b.tasks[j].size;
                    metas[j].transport_endpoint = "seg_h";
                    got[b.tasks[j].tenant_id] = b.tasks[j];
                }
                auto ack = holder_rpc_->NotifyBackupDone(holder_, b.batch_id,
                                                         b.tasks, metas);
                EXPECT_TRUE(ack.has_value()) << toString(ack.error());
                if (ack) EXPECT_TRUE(ack->empty());  // nothing stale
            }
        }
        return got;
    }
    // Backup descriptor size for `key` in `tenant`, read over RPC by a
    // separate reader; -1 if none; also checks the resolved tenant.
    int64_t BackupSize(const std::string& key, const std::string& tenant,
                       ErrorCode* error = nullptr) {
        MasterClient reader(reader_, nullptr, tenant);
        EXPECT_EQ(reader.Connect(addr_), ErrorCode::OK);
        auto r = reader.BatchGetBackupReplicaList({key}, tenant);
        EXPECT_EQ(r.size(), 1u);
        if (r.empty()) return -1;
        if (!r[0]) {
            if (error) *error = r[0].error();
            return -1;
        }
        EXPECT_TRUE(r[0]->resolved_tenant_id.has_value());
        if (r[0]->resolved_tenant_id.has_value()) {
            EXPECT_EQ(r[0]->resolved_tenant_id.value(), tenant);
        }
        for (const auto& d : r[0]->replicas) {
            if (d.is_local_disk_replica()) {
                const auto& l = d.get_local_disk_descriptor();
                EXPECT_TRUE(l.backup.has_value() && l.backup.value());
                EXPECT_EQ(l.client_id, holder_);
                return static_cast<int64_t>(l.object_size);
            }
        }
        return -1;
    }

    std::optional<SsdBackupCoordinator::ClientSnapshot> Reservation() {
        return service_->GetMasterServiceForTest()
            .GetSsdBackupClientSnapshotForTest(holder_);
    }

    const char* max_inflight_ = nullptr;
    const char* defer_max_age_ms_ = nullptr;
    std::filesystem::path policy_;
    std::string addr_;
    std::shared_ptr<WrappedMasterService> service_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::unique_ptr<MasterClient> holder_rpc_;
    UUID src_{0x51, 0x51};
    UUID holder_{0x52, 0x52};
    UUID reader_{0x53, 0x53};
};

TEST_F(SsdBackupTenantRpcTest, EqualKeysStayInTheirTenants) {
    PutIn(kTenant, "shared", 1024);
    PutIn(std::string(TenantId::kDefaultValue), "shared", 2048);
    auto tasks = DeliverOverRpc(2);
    ASSERT_EQ(tasks.size(), 2u);
    ASSERT_TRUE(tasks.count(kTenant));
    ASSERT_TRUE(tasks.count("default"));
    EXPECT_EQ(tasks[kTenant].key, "shared");
    EXPECT_EQ(tasks[kTenant].size, 1024);
    EXPECT_EQ(tasks["default"].size, 2048);

    // Each tenant reads its own backup (size and resolved tenant).
    EXPECT_EQ(BackupSize("shared", kTenant), 1024);
    EXPECT_EQ(BackupSize("shared", "default"), 2048);
    // A valid but unregistered tenant sees nothing of either.
    ErrorCode other = ErrorCode::OK;
    EXPECT_EQ(BackupSize("shared", "tenant-z", &other), -1);
    EXPECT_NE(other, ErrorCode::OK);
    // An invalid tenant name is refused by the wrapper.
    ErrorCode invalid = ErrorCode::OK;
    EXPECT_EQ(BackupSize("shared",
                         std::string("\x01"
                                     "bad"),
                         &invalid),
              -1);
    EXPECT_EQ(invalid, ErrorCode::INVALID_PARAMS);

    // Residency per tenant over RPC.
    auto res = holder_rpc_->QueryBackupResidency(
        holder_, {BackupRefreshItem{kTenant, "shared"},
                  BackupRefreshItem{"default", "shared"},
                  BackupRefreshItem{"tenant-z", "shared"}});
    ASSERT_TRUE(res.has_value()) << toString(res.error());
    ASSERT_EQ(res->size(), 3u);
    EXPECT_EQ(static_cast<BackupResidency>((*res)[0]),
              BackupResidency::kInDram);
    EXPECT_EQ(static_cast<BackupResidency>((*res)[1]),
              BackupResidency::kInDram);
    EXPECT_EQ(static_cast<BackupResidency>((*res)[2]),
              BackupResidency::kMissing);
    auto bad_res = holder_rpc_->QueryBackupResidency(
        holder_, {BackupRefreshItem{std::string("\x01"
                                                "bad"),
                                    "shared"}});
    ASSERT_FALSE(bad_res.has_value());
    EXPECT_EQ(bad_res.error(), ErrorCode::INVALID_PARAMS);

    // An ACK whose task carries an invalid tenant is refused as a whole.
    BackupTaskItem forged = tasks["default"];
    forged.tenant_id = std::string(
        "\x01"
        "bad");
    StorageObjectMetadata meta;
    meta.data_size = forged.size;
    meta.transport_endpoint = "seg_h";
    auto forged_ack =
        holder_rpc_->NotifyBackupDone(holder_, 1, {forged}, {meta});
    ASSERT_FALSE(forged_ack.has_value());
    EXPECT_EQ(forged_ack.error(), ErrorCode::INVALID_PARAMS);

    // Deleting the key in one tenant leaves the other tenant's object and
    // backup.
    ASSERT_TRUE(service_->Remove("shared", false, kTenant).has_value());
    ErrorCode removed = ErrorCode::OK;
    EXPECT_EQ(BackupSize("shared", kTenant, &removed), -1);
    EXPECT_NE(removed, ErrorCode::OK);
    EXPECT_EQ(BackupSize("shared", "default"), 2048);
    auto after = holder_rpc_->QueryBackupResidency(
        holder_, {BackupRefreshItem{kTenant, "shared"},
                  BackupRefreshItem{"default", "shared"}});
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(static_cast<BackupResidency>((*after)[0]),
              BackupResidency::kMissing);
    EXPECT_EQ(static_cast<BackupResidency>((*after)[1]),
              BackupResidency::kInDram);
}

// RPC-03 over the wire: malformed backup requests get defined errors and
// change nothing; the service keeps serving the real backups afterwards and
// a new backup is still dispatched and acknowledged.
TEST_F(SsdBackupTenantRpcTest, MalformedRequestsOverRpcChangeNothing) {
    PutIn("default", "real", 1024);
    ASSERT_EQ(DeliverOverRpc(1).size(), 1u);
    ASSERT_EQ(BackupSize("real", "default"), 1024);

    // Negative usage / capacity.
    auto hb = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", -1, 1 << 30);
    ASSERT_FALSE(hb.has_value());
    EXPECT_EQ(hb.error(), ErrorCode::INVALID_PARAMS);
    hb = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, -1);
    ASSERT_FALSE(hb.has_value());
    EXPECT_EQ(hb.error(), ErrorCode::INVALID_PARAMS);
    // Task / metadata count mismatch.
    BackupTaskItem t{"default", "real", 1024, 0};
    auto mismatch = holder_rpc_->NotifyBackupDone(holder_, 1, {t, t}, {{}});
    ASSERT_FALSE(mismatch.has_value());
    EXPECT_EQ(mismatch.error(), ErrorCode::INVALID_PARAMS);
    // Too many residency keys in one call.
    std::vector<BackupRefreshItem> many(1001,
                                        BackupRefreshItem{"default", "x"});
    auto too_many = holder_rpc_->QueryBackupResidency(holder_, many);
    ASSERT_FALSE(too_many.has_value());
    EXPECT_EQ(too_many.error(), ErrorCode::INVALID_PARAMS);
    // Over-long and unusual keys: not found, no crash, nothing created.
    const std::string long_key(64 * 1024, 'k');
    const std::string odd_key("a\0b/\n\xff", 6);
    ErrorCode e1 = ErrorCode::OK, e2 = ErrorCode::OK;
    EXPECT_EQ(BackupSize(long_key, "default", &e1), -1);
    EXPECT_EQ(BackupSize(odd_key, "default", &e2), -1);
    EXPECT_NE(e1, ErrorCode::OK);
    EXPECT_NE(e2, ErrorCode::OK);
    auto odd = holder_rpc_->QueryBackupResidency(
        holder_, {BackupRefreshItem{"default", long_key},
                  BackupRefreshItem{"default", odd_key}});
    ASSERT_TRUE(odd.has_value()) << toString(odd.error());
    EXPECT_EQ(static_cast<BackupResidency>((*odd)[0]),
              BackupResidency::kMissing);
    EXPECT_EQ(static_cast<BackupResidency>((*odd)[1]),
              BackupResidency::kMissing);
    // A real batch acknowledged with an unusual key that does not exist:
    // reported stale per key, registers nothing, and releases the batch.
    PutIn("default", "g1", 1024);
    auto hb_g =
        holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, 1 << 30);
    ASSERT_TRUE(hb_g.has_value());
    ASSERT_EQ(hb_g->batches.size(), 1u);
    BackupTaskItem ghost = hb_g->batches[0].tasks.at(0);
    ghost.key = odd_key;
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "seg_h";
    auto ghost_ack = holder_rpc_->NotifyBackupDone(
        holder_, hb_g->batches[0].batch_id, {ghost}, {meta});
    ASSERT_TRUE(ghost_ack.has_value()) << toString(ghost_ack.error());
    EXPECT_EQ(*ghost_ack, std::vector<uint32_t>{0});
    EXPECT_EQ(BackupSize(odd_key, "default"), -1);
    EXPECT_EQ(BackupSize("g1", "default"), -1);  // its own key not registered

    // The real backup is untouched and new work still flows.
    EXPECT_EQ(BackupSize("real", "default"), 1024);
    PutIn("default", "real2", 4096);
    auto again = DeliverOverRpc(1);
    ASSERT_EQ(again.size(), 1u);
    EXPECT_EQ(again["default"].key, "real2");
    EXPECT_EQ(BackupSize("real2", "default"), 4096);
}

// RPC-03 (live accounting): a dispatched batch is held while malformed
// requests arrive over RPC. The inflight limit (1500 bytes) holds one
// 1024-byte batch, so a second batch can only be admitted once the first is
// released. Every rejected request must leave the holder's reservation
// snapshot (inflight batch ids, inflight bytes, queued batches) unchanged;
// the valid ACK releases it exactly once (a duplicate releases nothing
// more), and the next batch is then admitted. A zero-size ACK (skipped by
// design) releases its batch and registers nothing.
class SsdBackupTenantRpcTightTest : public SsdBackupTenantRpcTest {
   protected:
    SsdBackupTenantRpcTightTest() { max_inflight_ = "1500"; }
};

TEST_F(SsdBackupTenantRpcTightTest,
       LiveBatchReservationSurvivesRejectedRequests) {
    PutIn("default", "live", 1024);
    auto hb = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, 1 << 30);
    ASSERT_TRUE(hb.has_value());
    ASSERT_EQ(hb->batches.size(), 1u);
    const BackupBatch batch = hb->batches[0];
    const auto snap0 = Reservation();
    ASSERT_TRUE(snap0.has_value());
    EXPECT_EQ(snap0->inflight_batches, std::vector<uint64_t>{batch.batch_id});
    EXPECT_EQ(snap0->inflight_bytes, 1024u);
    const auto unchanged = [&](const char* what) {
        EXPECT_TRUE(Reservation() == snap0)
            << what << " changed the reservation";
    };
    StorageObjectMetadata meta;
    meta.data_size = 1024;
    meta.transport_endpoint = "seg_h";
    const BackupTaskItem task = batch.tasks.at(0);

    auto mismatch = holder_rpc_->NotifyBackupDone(holder_, batch.batch_id,
                                                  {task, task}, {meta});
    ASSERT_FALSE(mismatch.has_value());
    EXPECT_EQ(mismatch.error(), ErrorCode::INVALID_PARAMS);
    unchanged("count mismatch");

    BackupTaskItem bad_tenant = task;
    bad_tenant.tenant_id = std::string(
        "\x01"
        "bad");
    auto bad = holder_rpc_->NotifyBackupDone(holder_, batch.batch_id,
                                             {bad_tenant}, {meta});
    ASSERT_FALSE(bad.has_value());
    EXPECT_EQ(bad.error(), ErrorCode::INVALID_PARAMS);
    unchanged("invalid tenant");

    for (auto [used, cap] : {std::pair<int64_t, int64_t>{-1, 1 << 30},
                             std::pair<int64_t, int64_t>{0, -1}}) {
        auto neg =
            holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", used, cap);
        ASSERT_FALSE(neg.has_value());
        EXPECT_EQ(neg.error(), ErrorCode::INVALID_PARAMS);
        unchanged("negative usage/capacity");
    }

    // The same batch id acknowledged by a client that is not its holder.
    const UUID stranger{0x99, 0x99};
    MasterClient stranger_rpc(stranger);
    ASSERT_EQ(stranger_rpc.Connect(addr_), ErrorCode::OK);
    auto foreign =
        stranger_rpc.NotifyBackupDone(stranger, batch.batch_id, {task}, {meta});
    EXPECT_FALSE(foreign.has_value());
    unchanged("ACK from an unknown client");
    EXPECT_EQ(BackupSize("live", "default"), -1);  // nothing registered

    // The valid ACK: released exactly once.
    auto ok =
        holder_rpc_->NotifyBackupDone(holder_, batch.batch_id, {task}, {meta});
    ASSERT_TRUE(ok.has_value()) << toString(ok.error());
    EXPECT_TRUE(ok->empty());
    auto after = Reservation();
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->inflight_batches.empty());
    EXPECT_EQ(after->inflight_bytes, 0u);
    EXPECT_EQ(BackupSize("live", "default"), 1024);
    auto dup =
        holder_rpc_->NotifyBackupDone(holder_, batch.batch_id, {task}, {meta});
    ASSERT_TRUE(dup.has_value());
    after = Reservation();
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->inflight_bytes, 0u) << "duplicate ACK released again";

    // The next batch is admitted at the tight limit; a zero-size ACK is a
    // skip: it releases the batch and registers nothing.
    PutIn("default", "next", 1024);
    auto hb2 = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, 1 << 30);
    ASSERT_TRUE(hb2.has_value());
    ASSERT_EQ(hb2->batches.size(), 1u);
    EXPECT_EQ(hb2->batches[0].tasks.at(0).key, "next");
    StorageObjectMetadata zero = meta;
    zero.data_size = 0;
    auto skipped = holder_rpc_->NotifyBackupDone(
        holder_, hb2->batches[0].batch_id, hb2->batches[0].tasks, {zero});
    ASSERT_TRUE(skipped.has_value()) << toString(skipped.error());
    after = Reservation();
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->inflight_batches.empty());
    EXPECT_EQ(BackupSize("next", "default"), -1);
}

// R12-GREEN-ONLY-BEGIN (uses the new lease-neutral master record accessor)
// R8-M3: accounting around live batches, observed after every request
// through read-only snapshots: the coordinator (holder reservation and
// dispatch/complete/unplaced counters) and the master's per-key SSD records
// (version and every SSD replica; there is no separate holder index). The
// record reads take no lease.
//  - Rejected requests change nothing; the unknown holder gets exactly
//    UNAVAILABLE_IN_CURRENT_STATUS.
//  - A competing batch while the quota is held is dropped as unplaced
//    (MST-07: dropped, not queued) and the live reservation stays.
//  - After the release a fresh batch is admitted; replaying the old ACK
//    while it is reserved leaves it and every record untouched.
//  - Zero size, negative size and a real delete/re-put stale generation
//    each release their own live batch and register nothing.
//  - A freshly mounted holder that never advertised an endpoint gets the
//    backup registered but not served (REPLICA_IS_NOT_READY) until it
//    advertises one, without a second registration.
struct AccountingSnapshot {
    std::optional<SsdBackupCoordinator::ClientSnapshot> holder;
    uint64_t dispatched = 0, completed = 0, unplaced = 0, objects_unplaced = 0;
    std::vector<std::string> records;
    bool operator==(const AccountingSnapshot&) const = default;
};

class SsdBackupTenantRpcAccountingTest : public SsdBackupTenantRpcTightTest {
   protected:
    // A batch refused for the held reservation is dropped at once here, so
    // each request's accounting is checked in isolation (waiting batches are
    // covered by the coordinator tests).
    SsdBackupTenantRpcAccountingTest() { defer_max_age_ms_ = "0"; }
    const std::vector<std::string> keys_{"live", "competitor", "fresh", "z0",
                                         "zn",   "st",         "ep"};
    AccountingSnapshot Snap() {
        AccountingSnapshot s;
        auto& ms = service_->GetMasterServiceForTest();
        s.holder = ms.GetSsdBackupClientSnapshotForTest(holder_);
        const auto st = ms.GetSsdBackupStatsForTest();
        s.dispatched = st.batches_dispatched;
        s.completed = st.batches_completed;
        s.unplaced = st.batches_unplaced;
        s.objects_unplaced = st.objects_unplaced;
        s.records = ms.DescribeSsdRecordsForTest(keys_, TenantId::Default());
        return s;
    }
    std::string Record(const std::string& key) {
        auto& ms = service_->GetMasterServiceForTest();
        return ms.DescribeSsdRecordsForTest({key}, TenantId::Default()).at(0);
    }
    BackupBatch DispatchOne(const std::string& key) {
        PutIn("default", key, 1024);
        auto hb =
            holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, 1 << 30);
        EXPECT_TRUE(hb.has_value());
        EXPECT_EQ(hb ? hb->batches.size() : 0u, 1u);
        return hb && !hb->batches.empty() ? hb->batches[0] : BackupBatch{};
    }
    static StorageObjectMetadata Meta(int64_t size) {
        StorageObjectMetadata m;
        m.data_size = size;
        m.transport_endpoint = "seg_h";
        return m;
    }
    std::string HolderTag(const UUID& id) {
        return std::to_string(id.first) + "-" + std::to_string(id.second);
    }
};

TEST_F(SsdBackupTenantRpcAccountingTest, LiveBatchAccountingAcrossRequests) {
    const BackupBatch live = DispatchOne("live");
    const BackupTaskItem task = live.tasks.at(0);
    const auto s0 = Snap();
    ASSERT_TRUE(s0.holder.has_value());
    EXPECT_EQ(s0.holder->inflight_batches,
              std::vector<uint64_t>{live.batch_id});
    EXPECT_EQ(s0.holder->inflight_bytes, 1024u);
    const auto same = [&](const char* what) {
        EXPECT_TRUE(Snap() == s0) << what << " changed the accounting";
    };

    // Rejected requests, one at a time.
    auto r1 = holder_rpc_->NotifyBackupDone(holder_, live.batch_id,
                                            {task, task}, {Meta(1024)});
    ASSERT_FALSE(r1.has_value());
    EXPECT_EQ(r1.error(), ErrorCode::INVALID_PARAMS);
    same("count mismatch");
    BackupTaskItem bad = task;
    bad.tenant_id = std::string(
        "\x01"
        "bad");
    auto r2 = holder_rpc_->NotifyBackupDone(holder_, live.batch_id, {bad},
                                            {Meta(1024)});
    ASSERT_FALSE(r2.has_value());
    EXPECT_EQ(r2.error(), ErrorCode::INVALID_PARAMS);
    same("invalid tenant");
    auto r3 = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", -1, 1 << 30);
    ASSERT_FALSE(r3.has_value());
    EXPECT_EQ(r3.error(), ErrorCode::INVALID_PARAMS);
    same("negative usage");
    auto r4 = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, -1);
    ASSERT_FALSE(r4.has_value());
    EXPECT_EQ(r4.error(), ErrorCode::INVALID_PARAMS);
    same("negative capacity");
    const UUID stranger{0x99, 0x99};
    MasterClient stranger_rpc(stranger);
    ASSERT_EQ(stranger_rpc.Connect(addr_), ErrorCode::OK);
    auto r5 = stranger_rpc.NotifyBackupDone(stranger, live.batch_id, {task},
                                            {Meta(1024)});
    ASSERT_FALSE(r5.has_value());
    EXPECT_EQ(r5.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    same("unknown-holder ACK");

    // A competing batch while the reservation is held: dropped (unplaced),
    // never dispatched, the live reservation intact.
    PutIn("default", "competitor", 1024);
    auto hb = holder_rpc_->BackupObjectHeartbeat(holder_, "seg_h", 0, 1 << 30);
    ASSERT_TRUE(hb.has_value());
    EXPECT_TRUE(hb->batches.empty());
    const auto s1 = Snap();
    EXPECT_TRUE(s1.holder == s0.holder);
    EXPECT_EQ(s1.dispatched, s0.dispatched);
    EXPECT_EQ(s1.unplaced, s0.unplaced + 1);
    EXPECT_EQ(s1.objects_unplaced, s0.objects_unplaced + 1);

    // Valid ACK: released once, registered on the holder.
    auto ok = holder_rpc_->NotifyBackupDone(holder_, live.batch_id, {task},
                                            {Meta(1024)});
    ASSERT_TRUE(ok.has_value()) << toString(ok.error());
    EXPECT_TRUE(ok->empty());
    const auto s2 = Snap();
    ASSERT_TRUE(s2.holder.has_value());
    EXPECT_TRUE(s2.holder->inflight_batches.empty());
    EXPECT_EQ(s2.holder->inflight_bytes, 0u);
    EXPECT_EQ(s2.completed, s1.completed + 1);
    const std::string live_backup = "B:" + HolderTag(holder_) + ":1024:";
    EXPECT_NE(Record("live").find(live_backup), std::string::npos)
        << Record("live");
    EXPECT_EQ(Record("competitor").find("B:"), std::string::npos);

    // A fresh batch is admitted; replaying the old ACK while it is
    // reserved leaves its reservation and every record untouched.
    const BackupBatch fresh = DispatchOne("fresh");
    const auto s3 = Snap();
    ASSERT_TRUE(s3.holder.has_value());
    EXPECT_EQ(s3.holder->inflight_batches,
              std::vector<uint64_t>{fresh.batch_id});
    EXPECT_EQ(s3.holder->inflight_bytes, 1024u);
    auto replay = holder_rpc_->NotifyBackupDone(holder_, live.batch_id, {task},
                                                {Meta(1024)});
    ASSERT_TRUE(replay.has_value());
    const auto s4 = Snap();
    EXPECT_TRUE(s4.holder == s3.holder) << "old ACK touched the fresh batch";
    EXPECT_EQ(s4.records, s3.records);
    EXPECT_EQ(s4.dispatched, s3.dispatched);
    auto fresh_ok = holder_rpc_->NotifyBackupDone(holder_, fresh.batch_id,
                                                  fresh.tasks, {Meta(1024)});
    ASSERT_TRUE(fresh_ok.has_value());
    const auto s5 = Snap();
    EXPECT_TRUE(s5.holder->inflight_batches.empty());
    EXPECT_EQ(s5.holder->inflight_bytes, 0u);
    EXPECT_NE(Record("fresh").find(live_backup), std::string::npos);

    // Zero size, negative size and a real stale generation, each on its own
    // live batch: released, nothing registered.
    struct Case {
        const char* key;
        int64_t size;
        bool stale;
    };
    for (const Case& c : {Case{"z0", 0, false}, Case{"zn", -1, false},
                          Case{"st", 1024, true}}) {
        SCOPED_TRACE(c.key);
        const BackupBatch b = DispatchOne(c.key);
        const auto before = Snap();
        ASSERT_TRUE(before.holder.has_value());
        EXPECT_EQ(before.holder->inflight_batches,
                  std::vector<uint64_t>{b.batch_id});
        if (c.stale) {
            // Delete and put again: a new generation (new version). Its own
            // batch cannot be placed while b holds the quota.
            ASSERT_TRUE(service_->Remove(c.key, false, "default").has_value());
            PutIn("default", c.key, 1024);
        }
        const std::string record_before = Record(c.key);
        auto r = holder_rpc_->NotifyBackupDone(holder_, b.batch_id, b.tasks,
                                               {Meta(c.size)});
        ASSERT_TRUE(r.has_value()) << toString(r.error());
        EXPECT_EQ(*r,
                  c.stale ? std::vector<uint32_t>{0} : std::vector<uint32_t>{});
        const auto after = Snap();
        EXPECT_TRUE(after.holder->inflight_batches.empty());
        EXPECT_EQ(after.holder->inflight_bytes, 0u);
        EXPECT_EQ(Record(c.key), record_before) << "registered";
        EXPECT_EQ(Record(c.key).find("B:"), std::string::npos);
    }

    // A second holder, freshly mounted, that never advertised an endpoint,
    // registers a backup of a task dispatched to holder_: recorded but not
    // served until it advertises one, then served without a second
    // registration.
    const UUID h2{0x54, 0x54};
    MountOn(h2, "seg_h2", 0x300000000, "host_h2");
    MasterClient h2_rpc(h2);
    ASSERT_EQ(h2_rpc.Connect(addr_), ErrorCode::OK);
    const BackupBatch e = DispatchOne("ep");
    auto reg = h2_rpc.NotifyBackupDone(h2, e.batch_id, e.tasks, {Meta(1024)});
    ASSERT_TRUE(reg.has_value()) << toString(reg.error());
    EXPECT_TRUE(reg->empty());
    // holder_ releases its own reservation for that batch with an empty ACK.
    ASSERT_TRUE(holder_rpc_->NotifyBackupDone(holder_, e.batch_id, {}, {}));
    EXPECT_TRUE(Snap().holder->inflight_batches.empty());
    const std::string h2_backup = "B:" + HolderTag(h2) + ":1024:";
    const std::string recorded = Record("ep");
    EXPECT_NE(recorded.find(h2_backup), std::string::npos) << recorded;
    auto& ms = service_->GetMasterServiceForTest();
    auto not_ready = ms.BatchGetBackupReplicaList({"ep"}, TenantId::Default());
    ASSERT_EQ(not_ready.size(), 1u);
    ASSERT_FALSE(not_ready[0].has_value());
    EXPECT_EQ(not_ready[0].error(), ErrorCode::REPLICA_IS_NOT_READY);
    ASSERT_TRUE(h2_rpc.BackupObjectHeartbeat(h2, "seg_h2", 0, 1 << 30));
    auto served = ms.BatchGetBackupReplicaList({"ep"}, TenantId::Default());
    ASSERT_EQ(served.size(), 1u);
    ASSERT_TRUE(served[0].has_value()) << toString(served[0].error());
    size_t h2_backups = 0;
    for (const auto& d : served[0]->replicas) {
        if (d.is_local_disk_replica() &&
            d.get_local_disk_descriptor().client_id == h2) {
            ++h2_backups;
            EXPECT_EQ(d.get_local_disk_descriptor().transport_endpoint,
                      "seg_h2");
        }
    }
    EXPECT_EQ(h2_backups, 1u);
    EXPECT_EQ(Record("ep"), recorded) << "registered a second time";
}

// PR #6 review inline 3: backup source queries go through
// BatchGetReplicaListForBackup, which returns readable replicas and grants a
// read lease without bumping user read metrics (total_get_nums_,
// valid_get_nums_, mem_cache_hit_*, master_batch_get_replica_list_*).
TEST_F(SsdBackupTenantRpcTest, BackupSourceQuerySkipsUserReadMetrics) {
    PutIn(std::string(TenantId::kDefaultValue), "bm1", 4096);
    auto& metrics = MasterMetricManager::instance();
    const auto parse_counter = [&](const std::string& name) -> int64_t {
        const std::string text = metrics.serialize_metrics();
        const std::string prefix = name + " ";
        size_t pos = 0;
        while ((pos = text.find(prefix, pos)) != std::string::npos) {
            if (pos == 0 || text[pos - 1] == '\n') {
                return std::stoll(text.substr(pos + prefix.size()));
            }
            pos += prefix.size();
        }
        return -1;
    };

    const int64_t reqs_before = metrics.get_batch_get_replica_list_requests();
    const int64_t items_before = metrics.get_batch_get_replica_list_items();
    const int64_t mem_bytes_before = metrics.get_mem_cache_hit_bytes();
    const int64_t total_get_before = parse_counter("total_get_nums_");
    const int64_t valid_get_before = parse_counter("valid_get_nums_");
    const int64_t mem_hit_before = parse_counter("mem_cache_hit_nums_");

    auto res = holder_rpc_->BatchGetReplicaListForBackup(
        {"bm1", "bm_missing"}, std::string(TenantId::kDefaultValue));
    ASSERT_EQ(res.size(), 2u);
    ASSERT_TRUE(res[0].has_value()) << toString(res[0].error());
    ASSERT_FALSE(res[0]->replicas.empty());
    EXPECT_TRUE(res[0]->replicas[0].is_memory_replica());
    EXPECT_TRUE(res[0]->resolved_tenant_id.has_value());
    EXPECT_EQ(*res[0]->resolved_tenant_id, TenantId::kDefaultValue);
    ASSERT_FALSE(res[1].has_value());
    EXPECT_EQ(res[1].error(), ErrorCode::OBJECT_NOT_FOUND);

    EXPECT_EQ(metrics.get_batch_get_replica_list_requests(), reqs_before);
    EXPECT_EQ(metrics.get_batch_get_replica_list_items(), items_before);
    EXPECT_EQ(metrics.get_mem_cache_hit_bytes(), mem_bytes_before);
    EXPECT_EQ(parse_counter("total_get_nums_"), total_get_before);
    EXPECT_EQ(parse_counter("valid_get_nums_"), valid_get_before);
    EXPECT_EQ(parse_counter("mem_cache_hit_nums_"), mem_hit_before);

    // Control: a regular BatchGetReplicaList still increments user read
    // metrics.
    auto user_res = holder_rpc_->BatchGetReplicaList(
        {"bm1"}, std::string(TenantId::kDefaultValue));
    ASSERT_EQ(user_res.size(), 1u);
    ASSERT_TRUE(user_res[0].has_value()) << toString(user_res[0].error());
    EXPECT_EQ(metrics.get_batch_get_replica_list_requests(), reqs_before + 1);
    EXPECT_EQ(metrics.get_batch_get_replica_list_items(), items_before + 1);
    EXPECT_EQ(metrics.get_mem_cache_hit_bytes(), mem_bytes_before + 4096);
    EXPECT_EQ(parse_counter("total_get_nums_"), total_get_before + 1);
    EXPECT_EQ(parse_counter("valid_get_nums_"), valid_get_before + 1);
    EXPECT_EQ(parse_counter("mem_cache_hit_nums_"), mem_hit_before + 1);
}
// R12-GREEN-ONLY-END

TEST(SsdBackupMemBench, MasterBytesPerBackup) {
    const char* n_env = std::getenv("MC_SSD_BACKUP_MEM_BENCH");
    if (n_env == nullptr) GTEST_SKIP() << "set MC_SSD_BACKUP_MEM_BENCH=N";
    const int n = std::atoi(n_env);
    setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
    setenv("MC_SSD_BACKUP_BATCH_KEYS", "500", 1);
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    const UUID a{0xa, 0xa}, b{0xb, 0xb};
    const std::string ep_a = "172.18.0.101:50052", ep_b = "172.18.0.102:50052";
    for (const auto& [c, name, base] :
         {std::tuple{a, ep_a, size_t{0x100000000}},
          std::tuple{b, ep_b, size_t{0x10000000000}}}) {
        Segment seg;
        seg.id = generate_uuid();
        seg.name = name;
        seg.base = base;
        seg.size = 64ULL << 30;
        seg.te_endpoint = name;
        seg.host_id = "host_" + name;
        ASSERT_TRUE(service.MountSegment(seg, c).has_value());
        ASSERT_TRUE(service.MountLocalDiskSegment(c, true).has_value());
        ASSERT_TRUE(service.ReportSsdCapacity(c, 1LL << 40).has_value());
        ASSERT_TRUE(
            service.BackupObjectHeartbeat(c, c == a ? ep_a : ep_b, 0, 1LL << 40)
                .has_value());
    }
    ReplicateConfig rc;
    rc.replica_num = 1;
    for (int i = 0; i < n; ++i) {
        const std::string key = "mem_bench_key_0123456789_" + std::to_string(i);
        ASSERT_TRUE(service.PutStart(a, key, TenantId::Default(), 4096, rc)
                        .has_value());
        ASSERT_TRUE(
            service.PutEnd(a, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
    }
    // Primary SSD copies, as the owner of each DRAM copy would register.
    // Batches of tasks are drained from the backup queues later.
    auto drain_offloads = [&](const UUID& c, const std::string& ep) {
        auto tasks = service.OffloadObjectHeartbeat(c, true);
        ASSERT_TRUE(tasks.has_value());
        std::vector<StorageObjectMetadata> metas(tasks->size());
        for (auto& m : metas) {
            m.data_size = 4096;
            m.transport_endpoint = ep;
        }
        if (!tasks->empty()) {
            ASSERT_TRUE(
                service.NotifyOffloadSuccess(c, *tasks, metas).has_value());
        }
    };
    drain_offloads(a, ep_a);
    drain_offloads(b, ep_b);
    // Drain every queued batch first, so only replica registration falls
    // between the two heap readings.
    std::vector<std::pair<UUID, BackupBatch>> batches;
    for (int round = 0; round < 100000; ++round) {
        bool any = false;
        for (const auto& [c, ep] : {std::pair{a, ep_a}, std::pair{b, ep_b}}) {
            auto resp = service.BackupObjectHeartbeat(c, ep, 0, 1LL << 40);
            ASSERT_TRUE(resp.has_value());
            for (auto& batch : resp->batches) {
                batches.emplace_back(c, std::move(batch));
                any = true;
            }
        }
        if (!any) break;
    }
    StorageObjectMetadata meta;
    meta.data_size = 4096;
    meta.transport_endpoint = ep_a;
    const int64_t rss0 = RssBytes();
    size_t added = 0;
    for (const auto& [c, batch] : batches) {
        std::vector<StorageObjectMetadata> metas(batch.tasks.size(), meta);
        ASSERT_TRUE(
            service.NotifyBackupDone(c, batch.batch_id, batch.tasks, metas)
                .has_value());
        added += batch.tasks.size();
    }
    const int64_t rss1 = RssBytes();
    printf(
        "MEMBENCH objects=%d backups=%zu heap_before_mb=%.1f "
        "heap_after_mb=%.1f bytes_per_backup=%.1f\n",
        n, added, rss0 / 1048576.0, rss1 / 1048576.0,
        added ? static_cast<double>(rss1 - rss0) / added : 0.0);
    unsetenv("MC_SSD_BACKUP_ENABLE");
    unsetenv("MC_SSD_BACKUP_BATCH_KEYS");
}

// PR B: OnHeartbeat only expires the calling client's own reservations and
// does not sweep other clients or sources; Maintain runs cluster-wide expiry
// (including active holders whose ACK was lost), stale requeueing, aged
// source flushing, and empty-source pruning.
TEST(SsdBackupCoordinatorTest, HeartbeatLocalOnlyAndMaintainSweepsCluster) {
    using Clock = SsdBackupCoordinator::Clock;
    using std::chrono::milliseconds;
    using std::chrono::seconds;
    auto cfg = TestConfig();
    cfg.batch_keys = 10;
    cfg.batch_max_age = milliseconds(100);
    cfg.task_timeout = milliseconds(500);
    cfg.candidate_stale_after = seconds(2);
    cfg.defer_max_age = seconds(60);
    SsdBackupCoordinator coord(cfg);
    const UUID src{1, 1}, a{2, 2}, b{3, 3};
    const auto t0 = Clock::now();
    coord.SetClientHost(src, "h1");
    coord.OnHeartbeat(a, "h2", "ep_a", 0, 1 << 30, t0);
    coord.OnHeartbeat(b, "h3", "ep_b", 99, 100, t0);

    // Partial batch on src (not yet flushed) + full batch queued on a.
    for (int i = 0; i < 10; ++i) {
        coord.OnPut(src, "", Item("full_" + std::to_string(i), 100), t0);
    }
    coord.OnPut(src, "", Item("partial_0", 100), t0);

    // At t0 + 3 s: a is stale (> 2 s) and partial_0 is aged (> 100 ms).
    // b's heartbeat alone must not sweep a or flush partial_0.
    auto resp_b =
        coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(3));
    EXPECT_TRUE(resp_b.batches.empty());
    EXPECT_EQ(coord.GetStats().batches_requeued, 0u);
    EXPECT_EQ(coord.PendingSourceCountForTest(), 1u);

    // Maintain sweeps both: requeues a's undelivered batch and flushes
    // partial_0; b's next heartbeat picks up both.
    coord.Maintain(t0 + seconds(3));
    EXPECT_EQ(coord.GetStats().batches_requeued, 1u);
    resp_b = coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30, t0 + seconds(3));
    ASSERT_EQ(resp_b.batches.size(), 2u);

    // After delivery, Maintain prunes the now-empty PendingSource entry.
    coord.Maintain(t0 + seconds(3));
    EXPECT_EQ(coord.PendingSourceCountForTest(), 0u);

    // Active holder whose ACK was lost keeps heartbeating every 200 ms: even
    // though last_heartbeat stays fresh, Maintain still expires its inflight
    // reservation once task_timeout (500 ms) passes since delivery (t0 + 3 s).
    const auto t_delivered = t0 + seconds(3);
    coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30,
                      t_delivered + milliseconds(200));
    coord.OnHeartbeat(b, "h3", "ep_b", 0, 1 << 30,
                      t_delivered + milliseconds(400));
    EXPECT_EQ(coord.GetStats().batches_timed_out, 0u);
    coord.Maintain(t_delivered + milliseconds(600));
    EXPECT_EQ(coord.GetStats().batches_timed_out, 2u);
    EXPECT_EQ(coord.SnapshotForTest(b)->inflight_bytes, 0u);
}

struct ScopedUnsetEnv {
    std::vector<const char*> vars;
    ~ScopedUnsetEnv() {
        for (const char* v : vars) unsetenv(v);
    }
};

// TB7: Verify RunBackupMaintenanceForTesting() publishes exact coordinator
// snapshot metric values (not just metric name presence) to Prometheus output.
TEST_F(SsdBackupMasterTest, MaintenancePublishesCoordinatorMetricValues) {
    ScopedUnsetEnv env_guard{
        {"MC_SSD_BACKUP_MAX_INFLIGHT_BYTES", "MC_SSD_BACKUP_DEFER_MAX_AGE_MS"}};

    // Reconfigure with small inflight cap (1024 B) so we can trigger real
    // deferred waiting, a deferred retry pass, and an unplaced object.
    service_.reset();
    setenv("MC_SSD_BACKUP_MAX_INFLIGHT_BYTES", "1024", 1);
    setenv("MC_SSD_BACKUP_DEFER_MAX_AGE_MS", "60000", 1);
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = lease_ttl_ms_;
    service_ = std::make_unique<MasterService>(config);
    Mount(a_, "seg_a", 0x100000000);
    Mount(b_, "seg_b", 0x200000000);
    Heartbeat(a_);
    Heartbeat(b_);

    auto parse_metric = [](const std::string& text,
                           const std::string& name) -> std::optional<int64_t> {
        std::istringstream iss(text);
        std::string line;
        const std::string prefix = name + " ";
        while (std::getline(iss, line)) {
            if (line.empty() || line[0] == '#') continue;
            if (line.rfind(prefix, 0) == 0) {
                return std::stoll(line.substr(prefix.size()));
            }
        }
        return std::nullopt;
    };

    // Put 2 objects on seg_a (1024 B each): first fills b_'s inflight cap,
    // second enters deferred waiting; heartbeat on b_ delivers first & runs a
    // retry pass while waiting_batches == 1.
    auto put_on = [&](const UUID& owner, const std::string& seg,
                      const std::string& key, size_t size) {
        ReplicateConfig rc;
        rc.replica_num = 1;
        rc.preferred_segment = seg;
        ASSERT_TRUE(
            service_->PutStart(owner, key, TenantId::Default(), size, rc)
                .has_value());
        ASSERT_TRUE(
            service_
                ->PutEnd(owner, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
    };
    put_on(a_, "seg_a", "m_fill", 1024);
    put_on(a_, "seg_a", "m_wait", 1024);
    auto resp = Heartbeat(b_);
    ASSERT_EQ(resp.batches.size(), 1u);
    // Also trigger an unplaced object (oversized > 1024 B inflight cap).
    put_on(a_, "seg_a", "m_oversized", 2048);

    const auto st_before = service_->GetSsdBackupStatsForTest();
    ASSERT_GT(st_before.objects_unplaced, 0u);
    ASSERT_GT(st_before.deferred_retry_passes, 0u);
    ASSERT_EQ(st_before.waiting_batches, 1u);

    // The background maintenance thread is live and may concurrently run a
    // fallback RetryAllDeferred() while waiting_batches == 1. Bracket the
    // serialized snapshot between st_before and st_after so
    // deferred_retry_passes is checked against the exact monotonic range while
    // unplaced/waiting stay invariant.
    MasterServiceTestPeer::RunBackupMaintenanceForTesting(*service_);
    const std::string metrics_text =
        MasterMetricManager::instance().serialize_metrics();
    const auto st_after = service_->GetSsdBackupStatsForTest();

    auto unplaced_val =
        parse_metric(metrics_text, "master_ssd_backup_unplaced_objects_total");
    auto retry_val = parse_metric(
        metrics_text, "master_ssd_backup_deferred_retry_passes_total");
    auto waiting_val =
        parse_metric(metrics_text, "master_ssd_backup_waiting_batches");
    ASSERT_TRUE(unplaced_val.has_value());
    ASSERT_TRUE(retry_val.has_value());
    ASSERT_TRUE(waiting_val.has_value());
    EXPECT_EQ(*unplaced_val, static_cast<int64_t>(st_after.objects_unplaced));
    EXPECT_GE(*retry_val,
              static_cast<int64_t>(st_before.deferred_retry_passes));
    EXPECT_LE(*retry_val, static_cast<int64_t>(st_after.deferred_retry_passes));
    EXPECT_EQ(*waiting_val, static_cast<int64_t>(st_after.waiting_batches));

    service_.reset();
}

// TB8-1: Real backup_maintenance_thread_ flushes an aged partial batch
// automatically without any manual Maintain() or extra heartbeat calls.
TEST_F(SsdBackupMasterTest, BackupMaintenanceThreadFlushesAgedPartialBatch) {
    ScopedUnsetEnv env_guard{{"MC_SSD_BACKUP_BATCH_MAX_AGE_MS"}};

    service_.reset();
    setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
    setenv("MC_SSD_BACKUP_BATCH_KEYS", "10", 1);
    setenv("MC_SSD_BACKUP_BATCH_MAX_AGE_MS", "100", 1);
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = lease_ttl_ms_;
    service_ = std::make_unique<MasterService>(config);
    Mount(a_, "seg_a", 0x100000000);
    Mount(b_, "seg_b", 0x200000000);
    Heartbeat(a_);
    Heartbeat(b_);

    const auto dispatched_before =
        service_->GetSsdBackupStatsForTest().batches_dispatched;
    const UUID src = Put("aged_auto_key");
    const UUID dst = src == a_ ? b_ : a_;
    // Under batch_keys = 10, a single Put stays forming until the background
    // maintenance thread flushes it past batch_max_age_ms = 100.
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_dispatched,
              dispatched_before);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(8);
    while (service_->GetSsdBackupStatsForTest().batches_dispatched ==
               dispatched_before &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_EQ(service_->GetSsdBackupStatsForTest().batches_dispatched,
              dispatched_before + 1);

    auto resp = Heartbeat(dst);
    ASSERT_EQ(resp.batches.size(), 1u);
    ASSERT_EQ(resp.batches[0].tasks.size(), 1u);
    EXPECT_EQ(resp.batches[0].tasks[0].key, "aged_auto_key");

    // Further background ticks must not re-dispatch the already-flushed key.
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_dispatched,
              dispatched_before + 1);

    service_.reset();
}

// TB8-2: MasterService constructs and destroys cleanly with
// backup_maintenance_thread_ disabled, destroyed while sleeping on its CV,
// and destroyed after completing at least one real maintenance cycle.
TEST(SsdBackupMaintenanceThreadTest,
     BackupMaintenanceThreadStopsOnDestruction) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(
        {
            std::thread([] {
                std::this_thread::sleep_for(std::chrono::seconds(15));
                std::_Exit(9);  // watchdog: destructor hung
            }).detach();

            MasterServiceConfig config;
            config.enable_offload = true;
            config.default_kv_lease_ttl = 0;

            // 1. Disabled: thread is not started; construction & destruction
            // succeed cleanly.
            unsetenv("MC_SSD_BACKUP_ENABLE");
            {
                MasterService disabled(config);
            }

            // 2. Enabled, destroyed immediately while waiting on CV.
            setenv("MC_SSD_BACKUP_ENABLE", "1", 1);
            {
                MasterService sleeping(config);
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }

            // 3. Enabled, destroyed after at least one maintenance tick runs.
            setenv("MC_SSD_BACKUP_BATCH_KEYS", "10", 1);
            setenv("MC_SSD_BACKUP_BATCH_MAX_AGE_MS", "50", 1);
            {
                MasterService active(config);
                std::this_thread::sleep_for(std::chrono::milliseconds(1200));
            }

            unsetenv("MC_SSD_BACKUP_ENABLE");
            unsetenv("MC_SSD_BACKUP_BATCH_KEYS");
            unsetenv("MC_SSD_BACKUP_BATCH_MAX_AGE_MS");
            std::_Exit(0);
        },
        ::testing::ExitedWithCode(0), "");
}

// Drain jobs and SSD backups: CreateDrainJob stops new backups to the owner
// of each source segment (and its host) until the job is canceled or fails;
// drain moves avoid backup/draining hosts and re-protect primary SSD + backup
// after each completed move.
class SsdBackupDrainTest : public SsdBackupMasterTest {
   protected:
    void SetUp() override {
        // A read lease keeps an object on its segment, so a drain job of
        // that segment stays running (and cancelable) during the test.
        lease_ttl_ms_ = 60000;
        SsdBackupMasterTest::SetUp();
        Mount(c_, "seg_c", 0x300000000);
        Heartbeat(c_);
    }
    tl::expected<UUID, ErrorCode> Drain(
        const std::vector<std::string>& segments,
        const std::vector<std::string>& targets = {},
        uint32_t max_concurrency = 4) {
        CreateDrainJobRequest request;
        request.segments = segments;
        request.target_segments = targets;
        request.max_concurrency = max_concurrency;
        return service_->CreateDrainJob(request);
    }
    tl::expected<UUID, ErrorCode> Drain(const std::string& segment) {
        return Drain(std::vector<std::string>{segment});
    }
    // c reports its backup space full: it takes no new batch.
    void FillC() {
        ASSERT_TRUE(
            service_->BackupObjectHeartbeat(c_, "seg_c", 1 << 30, 1 << 30)
                .has_value());
    }
    std::set<std::string> TakeKeys(const UUID& holder) {
        std::set<std::string> keys;
        for (const auto& batch : Heartbeat(holder).batches) {
            for (const auto& task : batch.tasks) keys.insert(task.key);
        }
        return keys;
    }
    bool WaitForStatus(const UUID& job, JobStatus status) {
        for (int i = 0; i < 120; ++i) {
            auto q = service_->QueryDrainJob(job);
            if (q.has_value() && q->status == status) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    }
    bool ExecutePendingMoveTasks(const UUID& client_id) {
        auto fetched = service_->FetchTasks(client_id, /*batch_size=*/16);
        EXPECT_TRUE(fetched.has_value());
        if (!fetched.has_value() || fetched->empty()) return false;
        bool processed = false;
        for (const auto& assignment : *fetched) {
            if (assignment.type != TaskType::REPLICA_MOVE) continue;
            ReplicaMovePayload payload;
            struct_json::from_json(payload, assignment.payload);
            const TenantId tenant_id(payload.tenant_id);
            auto start = service_->MoveStart(client_id, payload.key, tenant_id,
                                             payload.source, payload.target);
            EXPECT_TRUE(start.has_value()) << start.error();
            EXPECT_TRUE(service_->MoveEnd(client_id, payload.key, tenant_id)
                            .has_value());
            TaskCompleteRequest done;
            done.id = assignment.id;
            done.status = TaskStatus::SUCCESS;
            done.message = "move_done";
            EXPECT_TRUE(
                service_->MarkTaskToComplete(client_id, done).has_value());
            processed = true;
        }
        return processed;
    }
    bool FailPendingMoveTasks(const UUID& client_id,
                              const std::string& expected_target = {}) {
        auto fetched = service_->FetchTasks(client_id, /*batch_size=*/16);
        EXPECT_TRUE(fetched.has_value());
        if (!fetched.has_value() || fetched->empty()) return false;
        bool processed = false;
        for (const auto& assignment : *fetched) {
            if (assignment.type != TaskType::REPLICA_MOVE) continue;
            if (!expected_target.empty()) {
                ReplicaMovePayload payload;
                struct_json::from_json(payload, assignment.payload);
                EXPECT_EQ(payload.target, expected_target);
            }
            TaskCompleteRequest done;
            done.id = assignment.id;
            done.status = TaskStatus::FAILED;
            done.message = "move_failed";
            EXPECT_TRUE(
                service_->MarkTaskToComplete(client_id, done).has_value());
            processed = true;
        }
        return processed;
    }
    std::string Describe(const std::string& key) {
        return service_->DescribeSsdBackupsForAdmin({key}, TenantId::Default())
            .at(0);
    }
    std::vector<OffloadTaskItem> PollOffload(const UUID& client_id) {
        auto r = service_->OffloadObjectHeartbeat(client_id, true);
        EXPECT_TRUE(r.has_value());
        return r ? std::move(*r) : std::vector<OffloadTaskItem>{};
    }
    void CompleteOffload(const UUID& client_id, const std::string& endpoint,
                         const std::vector<OffloadTaskItem>& tasks) {
        std::vector<StorageObjectMetadata> metas(tasks.size());
        for (size_t i = 0; i < tasks.size(); ++i) {
            metas[i].data_size = tasks[i].size;
            metas[i].transport_endpoint = endpoint;
        }
        ASSERT_TRUE(service_->NotifyOffloadSuccess(client_id, tasks, metas)
                        .has_value());
    }
    void DrainOffloadMailbox(const UUID& client_id,
                             const std::string& endpoint) {
        auto tasks = PollOffload(client_id);
        if (!tasks.empty()) CompleteOffload(client_id, endpoint, tasks);
    }
};

TEST_F(SsdBackupDrainTest, DrainJobStopsNewBackupsToItsClient) {
    // Give b an extra segment with a leased object so b can still take a Put
    // as a backup source while seg_b is draining.
    Segment seg_b2;
    seg_b2.id = generate_uuid();
    seg_b2.name = "seg_b2";
    seg_b2.base = 0x500000000;
    seg_b2.size = 64 * 1024 * 1024;
    seg_b2.te_endpoint = "seg_b2";
    seg_b2.host_id = "host_seg_b";
    ASSERT_TRUE(service_->MountSegment(seg_b2, b_).has_value());

    auto job = Drain("seg_b");
    ASSERT_TRUE(job.has_value());
    std::set<std::string> want;
    for (int i = 0; i < 6; ++i) {
        PutOn(a_, "d" + std::to_string(i));
        want.insert("d" + std::to_string(i));
    }
    EXPECT_TRUE(TakeKeys(b_).empty());
    std::set<std::string> on_c = TakeKeys(c_);
    const auto more = TakeKeys(c_);
    on_c.insert(more.begin(), more.end());
    EXPECT_EQ(on_c, want);

    // The draining client's own DRAM is still backed up elsewhere (off b).
    PutOn(b_, "from_b", "seg_b2");
    EXPECT_TRUE(TakeKeys(b_).empty());
    auto backed = TakeKeys(a_);
    const auto backed_c = TakeKeys(c_);
    backed.insert(backed_c.begin(), backed_c.end());
    EXPECT_EQ(backed, (std::set<std::string>{"from_b"}));

    // Still stopped once the job has succeeded: fill c so b is the only
    // candidate with space, removing random-choice noise.
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::SUCCEEDED));
    FillC();
    PutOn(a_, "after");
    EXPECT_TRUE(TakeKeys(b_).empty());
    // c reports room again and picks up the waiting batch in the same
    // heartbeat.
    EXPECT_EQ(TakeKeys(c_), (std::set<std::string>{"after"}));
}

TEST_F(SsdBackupDrainTest, BackupEvictionAvoidsDrainingHolder) {
    const std::string key = "evicted-during-drain";
    FillC();
    PutOn(a_, key);
    PrimaryOffload(a_, key);
    BackupDone(b_, key);
    Heartbeat(c_);
    ASSERT_TRUE(Drain("seg_b").has_value());
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    EXPECT_TRUE(TakeKeys(a_).empty());
    EXPECT_TRUE(TakeKeys(b_).empty());
    EXPECT_EQ(TakeKeys(c_), (std::set<std::string>{key}));
}

TEST_F(SsdBackupDrainTest, BackupEvictionAvoidsDrainingThirdParty) {
    const std::string key = "evicted-while-c-draining";
    const UUID d = generate_uuid();
    FillC();
    ASSERT_NO_FATAL_FAILURE(PutWithBackup(key));
    Heartbeat(c_);
    Mount(d, "seg_d", 0x400000000);
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    ASSERT_TRUE(Drain("seg_c").has_value());
    ASSERT_NO_FATAL_FAILURE(EvictLocal(b_, key));
    EXPECT_TRUE(TakeKeys(a_).empty());
    EXPECT_TRUE(TakeKeys(b_).empty());
    EXPECT_TRUE(TakeKeys(c_).empty());
    auto d_hb = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(d_hb.has_value());
    ASSERT_EQ(d_hb->batches.size(), 1u);
    ASSERT_EQ(d_hb->batches[0].tasks.size(), 1u);
    EXPECT_EQ(d_hb->batches[0].tasks[0].key, key);
}

TEST_F(SsdBackupDrainTest, QueuedBatchMovesOffDrainingClient) {
    FillC();
    PutOn(a_, "q");  // queued on b, not handed out yet
    Heartbeat(c_);   // c has room again
    ASSERT_TRUE(Drain("seg_b").has_value());
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_requeued, 1u);
    EXPECT_TRUE(TakeKeys(b_).empty());
    EXPECT_EQ(TakeKeys(c_), (std::set<std::string>{"q"}));
}

TEST_F(SsdBackupDrainTest, DeliveredBatchRegistersAfterDrain) {
    FillC();
    PutOn(a_, "r");
    auto r = service_->BackupObjectHeartbeat(b_, "seg_b", 0, 1 << 30);
    ASSERT_TRUE(r.has_value());
    ASSERT_EQ(r->batches.size(), 1u);
    const BackupBatch batch = r->batches[0];
    ASSERT_TRUE(Drain("seg_b").has_value());
    AckBackup(b_, "seg_b", batch);
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_completed, 1u);
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_requeued, 0u);
}

TEST_F(SsdBackupDrainTest, SameHostClientAlsoStops) {
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_seg_b");  // b's host
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    ASSERT_TRUE(Drain("seg_b").has_value());
    for (int i = 0; i < 4; ++i) PutOn(a_, "h" + std::to_string(i));
    auto on_d = service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30);
    ASSERT_TRUE(on_d.has_value());
    EXPECT_TRUE(on_d->batches.empty());
    EXPECT_TRUE(TakeKeys(b_).empty());
    EXPECT_EQ(TakeKeys(c_), (std::set<std::string>{"h0", "h1", "h2", "h3"}));
}

TEST_F(SsdBackupDrainTest, CanceledDrainTakesBackupsAgain) {
    PutOn(b_, "held");
    ASSERT_TRUE(service_->GetReplicaList("held", TenantId::Default())
                    .has_value());  // leased: the job cannot move it
    auto job = Drain("seg_b");
    ASSERT_TRUE(job.has_value());
    FillC();
    PutOn(a_, "p");  // b blocked, c full: the batch waits
    EXPECT_TRUE(TakeKeys(b_).empty());

    ASSERT_TRUE(service_->CancelDrainJob(*job).has_value());
    EXPECT_EQ(service_->QuerySegmentStatus("seg_b").value(), SegmentStatus::OK);
    EXPECT_TRUE(TakeKeys(b_).contains("p"));
}

// Two real DrainJobs on two segments owned by the same client: canceling one
// keeps backups blocked until the second is also canceled.
TEST_F(SsdBackupDrainTest, TwoDrainJobsOnSameClientStayBlockedUntilBothEnd) {
    Segment seg_b2;
    seg_b2.id = generate_uuid();
    seg_b2.name = "seg_b2";
    seg_b2.base = 0x500000000;
    seg_b2.size = 64 * 1024 * 1024;
    seg_b2.te_endpoint = "seg_b2";
    seg_b2.host_id = "host_seg_b";
    ASSERT_TRUE(service_->MountSegment(seg_b2, b_).has_value());

    PutOn(b_, "held1", "seg_b");
    PutOn(b_, "held2", "seg_b2");
    ASSERT_TRUE(
        service_->GetReplicaList("held1", TenantId::Default()).has_value());
    ASSERT_TRUE(
        service_->GetReplicaList("held2", TenantId::Default()).has_value());

    auto job1 = Drain("seg_b");
    auto job2 = Drain("seg_b2");
    ASSERT_TRUE(job1.has_value());
    ASSERT_TRUE(job2.has_value());

    FillC();
    ASSERT_TRUE(service_->CancelDrainJob(*job1).has_value());
    PutOn(a_, "still_blocked");
    EXPECT_TRUE(TakeKeys(b_).empty());

    ASSERT_TRUE(service_->CancelDrainJob(*job2).has_value());
    EXPECT_TRUE(TakeKeys(b_).contains("still_blocked"));
}

// Drain move tests need lease_ttl_ms = 0 so drain can move objects right away.
class SsdBackupDrainMoveTest : public SsdBackupDrainTest {
   protected:
    struct StartedMove {
        UUID task_id;
        ReplicaMovePayload payload;
        TenantId tenant_id{TenantId::Default()};
    };

    void SetUp() override {
        lease_ttl_ms_ = 0;
        SsdBackupMasterTest::SetUp();
        Mount(c_, "seg_c", 0x300000000);
        Heartbeat(c_);
    }

    bool RunDrainToCompletion(const UUID& job_id, const UUID& source_client) {
        for (int i = 0; i < 120; ++i) {
            (void)ExecutePendingMoveTasks(source_client);
            auto q = service_->QueryDrainJob(job_id);
            if (q.has_value() && q->status == JobStatus::SUCCEEDED) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return WaitForStatus(job_id, JobStatus::SUCCEEDED);
    }

    void PreparePrimaryOnAAndBackupOnB(const std::string& key) {
        FillC();
        PutOn(a_, key);
        DrainOffloadMailbox(a_, "seg_a");
        auto b_resp = Heartbeat(b_);
        ASSERT_EQ(b_resp.batches.size(), 1u);
        AckBackup(b_, "seg_b", b_resp.batches[0]);
        Heartbeat(c_);
        const std::string desc = Describe(key);
        ASSERT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
            << desc;
        ASSERT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
            << desc;
    }

    void FetchAndStartOneMove(const UUID& client_id, StartedMove* out) {
        bool started = false;
        for (int i = 0; i < 120 && !started; ++i) {
            auto fetched = service_->FetchTasks(client_id, /*batch_size=*/1);
            ASSERT_TRUE(fetched.has_value());
            for (const auto& assignment : *fetched) {
                if (assignment.type != TaskType::REPLICA_MOVE) continue;
                ReplicaMovePayload payload;
                struct_json::from_json(payload, assignment.payload);
                const TenantId tenant_id(payload.tenant_id);
                ASSERT_TRUE(service_
                                ->MoveStart(client_id, payload.key, tenant_id,
                                            payload.source, payload.target)
                                .has_value());
                out->task_id = assignment.id;
                out->payload = std::move(payload);
                out->tenant_id = tenant_id;
                started = true;
                break;
            }
            if (!started) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
        ASSERT_TRUE(started);
    }

    void AssertReplacementTaskActive(const std::string& key,
                                     const UUID& expected_client) {
        auto obj = MasterServiceTestPeer::WriteObject(
            *service_, {TenantId::Default(), key});
        ASSERT_TRUE(obj.has_value());
        ASSERT_TRUE(obj->state().offloading_task.has_value());
        EXPECT_TRUE(obj->state().offloading_task->replace_primary);
        EXPECT_TRUE(
            obj->state().offloading_task->HasMirrorClient(expected_client));
        const auto* src = obj->metadata().GetReplicaByID(
            obj->state().offloading_task->source_id);
        ASSERT_NE(src, nullptr);
        EXPECT_GT(src->get_refcnt(), 0);
    }
};

// A DrainJob that exhausts its retry budget transitions to FAILED and
// restores backup eligibility for its source client.
TEST_F(SsdBackupDrainMoveTest, FailedDrainJobRestoresBackupEligibility) {
    PutOn(b_, "fail_k");
    auto job = Drain("seg_b");
    ASSERT_TRUE(job.has_value());

    for (int attempt = 0; attempt < 3; ++attempt) {
        bool failed_one = false;
        for (int i = 0; i < 100 && !failed_one; ++i) {
            failed_one = FailPendingMoveTasks(b_);
            if (!failed_one) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
        ASSERT_TRUE(failed_one) << "attempt=" << attempt;
    }
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::FAILED));
    EXPECT_EQ(service_->QuerySegmentStatus("seg_b").value(), SegmentStatus::OK);

    FillC();
    PutOn(a_, "after_fail");
    EXPECT_EQ(TakeKeys(b_), (std::set<std::string>{"after_fail"}));
}

// Target selection avoids the backup host when another healthy target exists;
// after the move, a primary SSD on the draining source is replaced by a fresh
// primary offload on the new DRAM owner, and the valid off-host backup is kept
// without queueing a duplicate backup.
TEST_F(SsdBackupDrainMoveTest,
       MoveAvoidsBackupHostAndReplacesDrainingPrimarySsd) {
    // a has the object's DRAM + primary SSD; b holds its backup; c is a clean
    // third host that also has slightly higher DRAM usage than b so naive
    // lowest-utilization selection would have picked b (the backup host).
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_move"));
    // Raise c's DRAM usage slightly above b's so only backup-avoidance picks c.
    PutOn(c_, "pad_c");
    DrainOffloadMailbox(c_, "seg_c");
    (void)TakeKeys(a_);
    (void)TakeKeys(b_);

    const uint64_t dispatched_before =
        service_->GetSsdBackupStatsForTest().batches_dispatched;

    auto job = Drain("seg_a");
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // DRAM landed on c (avoiding backup holder b).
    auto list = service_->GetReplicaList("k_move", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    bool mem_on_c = false;
    for (const auto& r : list->replicas) {
        if (r.is_memory_replica() &&
            r.get_memory_descriptor().buffer_descriptor.transport_endpoint_ ==
                "seg_c") {
            mem_on_c = true;
        }
    }
    EXPECT_TRUE(mem_on_c) << Describe("k_move");

    // ReprotectAfterDrainMove queued a replacement primary offload on c and
    // kept b's valid off-host backup without dispatching another backup.
    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_move");
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_move");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_dispatched,
              dispatched_before);
}

// When the only allowed target is the backup host, drain falls back to it and
// ReconcileBackup queues a new off-host backup onto another healthy host
// (avoiding both the new DRAM/primary host and the drained source host).
TEST_F(SsdBackupDrainMoveTest,
       MoveOntoBackupHostFallbackRequeuesOffHostBackup) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_fb"));

    // Restrict target_segments to seg_b (the backup host) to force fallback.
    auto job = Drain({"seg_a"}, {"seg_b"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // Replacement primary offload lands on b and clears b's stale backup copy.
    auto b_offloads = PollOffload(b_);
    ASSERT_EQ(b_offloads.size(), 1u);
    EXPECT_EQ(b_offloads[0].key, "k_fb");
    CompleteOffload(b_, "seg_b", b_offloads);

    const std::string after_primary = Describe("k_fb");
    EXPECT_NE(after_primary.find("primary=" + UuidToString(b_)),
              std::string::npos)
        << after_primary;
    EXPECT_NE(after_primary.find("backup=-\t"), std::string::npos)
        << after_primary;

    // A new backup was queued off b and off draining a -> lands on c.
    EXPECT_TRUE(TakeKeys(a_).empty());
    EXPECT_TRUE(TakeKeys(b_).empty());
    auto c_resp = Heartbeat(c_);
    ASSERT_EQ(c_resp.batches.size(), 1u);
    ASSERT_EQ(c_resp.batches[0].tasks.size(), 1u);
    EXPECT_EQ(c_resp.batches[0].tasks[0].key, "k_fb");
    AckBackup(c_, "seg_c", c_resp.batches[0]);

    const std::string desc = Describe("k_fb");
    EXPECT_NE(desc.find("primary=" + UuidToString(b_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// Reverse completion order of fallback onto backup host B: C registers the
// repaired off-host backup before B's replacement primary ACK arrives; B's
// primary replacement must keep C's new backup intact.
TEST_F(SsdBackupDrainMoveTest,
       ReplacementPrimaryKeepsNewOffHostBackupOnOtherClient) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_fb_rev"));

    auto job = Drain({"seg_a"}, {"seg_b"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // C completes the repaired off-host backup first.
    auto c_resp = Heartbeat(c_);
    ASSERT_EQ(c_resp.batches.size(), 1u);
    ASSERT_EQ(c_resp.batches[0].tasks.size(), 1u);
    EXPECT_EQ(c_resp.batches[0].tasks[0].key, "k_fb_rev");
    AckBackup(c_, "seg_c", c_resp.batches[0]);

    // B then completes its replacement primary offload: A's old primary is
    // replaced by B, while C's backup stays registered.
    auto b_offloads = PollOffload(b_);
    ASSERT_EQ(b_offloads.size(), 1u);
    EXPECT_EQ(b_offloads[0].key, "k_fb_rev");
    CompleteOffload(b_, "seg_b", b_offloads);

    const std::string desc = Describe("k_fb_rev");
    EXPECT_NE(desc.find("primary=" + UuidToString(b_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// When the non-backup candidate has insufficient free DRAM for the object (even
// with lower utilization ratio than the backup host), the first drain attempt
// falls back directly to the backup host that has room without wasting a failed
// allocation on the full candidate.
TEST_F(SsdBackupDrainMoveTest,
       MoveFallsBackToBackupHostWhenPreferredTargetIsFull) {
    constexpr uint64_t kMiB = 1024 * 1024;
    // Mount d with a 2 MiB segment and occupy 1 MiB (50% util, 1 MiB free).
    const UUID d = generate_uuid();
    Segment seg_d;
    seg_d.id = generate_uuid();
    seg_d.name = "seg_d";
    seg_d.base = 0x400000000;
    seg_d.size = 2 * kMiB;
    seg_d.te_endpoint = "seg_d";
    seg_d.host_id = "host_d";
    ASSERT_TRUE(service_->MountSegment(seg_d, d).has_value());

    // Put a 2 MiB object on A (primary on A, backup on B).
    FillC();
    PutOn(a_, "k_big", "seg_a", 2 * kMiB);
    DrainOffloadMailbox(a_, "seg_a");
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    // Give B higher utilization (75%: 48/64 MiB, 16 MiB free >= 2 MiB) than D
    // (50%: 1/2 MiB, 1 MiB free < 2 MiB) so only the room check prefers B.
    PutOn(b_, "pad_b1", "seg_b", 32 * kMiB);
    PutOn(b_, "pad_b2", "seg_b", 16 * kMiB);
    PutOn(d, "pad_d", "seg_d", 1 * kMiB);
    DrainOffloadMailbox(b_, "seg_b");
    (void)TakeKeys(a_);
    (void)TakeKeys(b_);
    (void)TakeKeys(c_);

    // Verify the actual allocator capacities/usages match the test premise.
    const auto b_stat = service_->QuerySegments("seg_b");
    const auto d_stat = service_->QuerySegments("seg_d");
    ASSERT_TRUE(b_stat.has_value());
    ASSERT_TRUE(d_stat.has_value());
    ASSERT_GT(b_stat->second, b_stat->first);
    ASSERT_GE(b_stat->second - b_stat->first, 2 * kMiB);
    ASSERT_GT(d_stat->second, d_stat->first);
    ASSERT_LT(d_stat->second - d_stat->first, 2 * kMiB);
    ASSERT_LT(static_cast<double>(d_stat->first) /
                  static_cast<double>(d_stat->second),
              static_cast<double>(b_stat->first) /
                  static_cast<double>(b_stat->second));

    auto job = Drain({"seg_a"}, {"seg_b", "seg_d"});
    ASSERT_TRUE(job.has_value());

    StartedMove move;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move));
    EXPECT_EQ(move.payload.key, "k_big");
    EXPECT_EQ(move.payload.target, "seg_b");
    ASSERT_TRUE(
        service_->MoveEnd(a_, move.payload.key, move.tenant_id).has_value());
    TaskCompleteRequest done;
    done.id = move.task_id;
    done.status = TaskStatus::SUCCESS;
    done.message = "move_done";
    ASSERT_TRUE(service_->MarkTaskToComplete(a_, done).has_value());
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::SUCCEEDED));

    auto q = service_->QueryDrainJob(*job);
    ASSERT_TRUE(q.has_value());
    EXPECT_EQ(q->failed_units, 0u);
    EXPECT_EQ(q->succeeded_units, 1u);

    auto b_offloads = PollOffload(b_);
    ASSERT_EQ(b_offloads.size(), 1u);
    EXPECT_EQ(b_offloads[0].key, "k_big");
    CompleteOffload(b_, "seg_b", b_offloads);
    EXPECT_NE(Describe("k_big").find("backup=-\t"), std::string::npos)
        << Describe("k_big");

    auto c_resp = Heartbeat(c_);
    ASSERT_EQ(c_resp.batches.size(), 1u);
    ASSERT_EQ(c_resp.batches[0].tasks.size(), 1u);
    EXPECT_EQ(c_resp.batches[0].tasks[0].key, "k_big");
    AckBackup(c_, "seg_c", c_resp.batches[0]);

    const std::string desc = Describe("k_big");
    EXPECT_NE(desc.find("primary=" + UuidToString(b_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// Once a scheduling round fills its concurrency slots, skipping backup
// avoidance for excess keys keeps blocked_units accurate (including targetless
// keys visited after plans.size() == slots) and preserves first-attempt backup
// avoidance when excess movable keys are scheduled in later rounds.
TEST_F(SsdBackupDrainMoveTest,
       DrainSlotLimitPreservesBlockedUnitsAndLaterBackupAvoidance) {
    FillC();
    PutOn(a_, "k_slot_1");
    PutOn(a_, "k_slot_2");
    DrainOffloadMailbox(a_, "seg_a");
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 2u);
    for (const auto& batch : b_resp.batches) {
        AckBackup(b_, "seg_b", batch);
    }
    Heartbeat(c_);
    // Raise C's DRAM usage slightly above B's so only backup avoidance picks C.
    PutOn(c_, "pad_c");
    DrainOffloadMailbox(c_, "seg_c");

    // Place a lease-free key whose DRAM replicas already occupy seg_a, seg_b,
    // and seg_c (leaving no valid drain target), and pick a key name that
    // ReadCursor visits after at least one movable key so it is
    // deterministically evaluated after plans.size() == slots in Round 1.
    std::string notarget_key;
    const auto* ns = MasterServiceTestPeer::Namespaces(*service_).Lookup(
        TenantId::Default());
    ASSERT_NE(ns, nullptr);
    for (int attempt = 0; attempt < 64 && notarget_key.empty(); ++attempt) {
        const std::string candidate =
            "k_slot_notarget_" + std::to_string(attempt);
        ReplicateConfig rc;
        rc.replica_num = 3;
        ASSERT_TRUE(
            service_->PutStart(a_, candidate, TenantId::Default(), 1024, rc)
                .has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(a_, candidate, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
        bool saw_movable = false;
        bool candidate_after_movable = false;
        for (auto obj : ns->objects.ReadCursor()) {
            const std::string& k = obj.key();
            if (k == "k_slot_1" || k == "k_slot_2") {
                saw_movable = true;
            } else if (k == candidate) {
                candidate_after_movable = saw_movable;
                break;
            }
        }
        if (candidate_after_movable) {
            notarget_key = candidate;
        } else {
            ASSERT_TRUE(
                service_->Remove(candidate, TenantId::Default(), /*force=*/true)
                    .has_value());
        }
    }
    ASSERT_FALSE(notarget_key.empty());
    DrainOffloadMailbox(a_, "seg_a");
    DrainOffloadMailbox(b_, "seg_b");
    DrainOffloadMailbox(c_, "seg_c");
    (void)TakeKeys(a_);
    (void)TakeKeys(b_);
    (void)TakeKeys(c_);
    {
        auto list = service_->GetReplicaList(notarget_key, TenantId::Default());
        ASSERT_TRUE(list.has_value());
        std::set<std::string> mem_segs;
        for (const auto& r : list->replicas) {
            if (r.is_memory_replica()) {
                mem_segs.insert(r.get_memory_descriptor()
                                    .buffer_descriptor.transport_endpoint_);
            }
        }
        ASSERT_EQ(mem_segs, (std::set<std::string>{"seg_a", "seg_b", "seg_c"}));
    }

    auto job = Drain({"seg_a"}, {"seg_b", "seg_c"}, /*max_concurrency=*/1);
    ASSERT_TRUE(job.has_value());

    // Round 1: exactly one movable key is dispatched to C (avoiding B), while
    // blocked_units counts only the targetless key visited after slots filled
    // (not the unscheduled movable key).
    StartedMove move1;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move1));
    EXPECT_EQ(move1.payload.target, "seg_c");
    auto extra = service_->FetchTasks(a_, /*batch_size=*/16);
    ASSERT_TRUE(extra.has_value());
    EXPECT_TRUE(extra->empty());
    auto q1 = service_->QueryDrainJob(*job);
    ASSERT_TRUE(q1.has_value());
    EXPECT_EQ(q1->active_units, 1u);
    EXPECT_EQ(q1->blocked_units, 1u);

    ASSERT_TRUE(
        service_->MoveEnd(a_, move1.payload.key, move1.tenant_id).has_value());
    TaskCompleteRequest done1;
    done1.id = move1.task_id;
    done1.status = TaskStatus::SUCCESS;
    done1.message = "move1_done";
    ASSERT_TRUE(service_->MarkTaskToComplete(a_, done1).has_value());

    // Round 2: the second movable key now gets its slot and still avoids B.
    StartedMove move2;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move2));
    EXPECT_NE(move2.payload.key, move1.payload.key);
    EXPECT_EQ(move2.payload.target, "seg_c");
    ASSERT_TRUE(
        service_->MoveEnd(a_, move2.payload.key, move2.tenant_id).has_value());
    TaskCompleteRequest done2;
    done2.id = move2.task_id;
    done2.status = TaskStatus::SUCCESS;
    done2.message = "move2_done";
    ASSERT_TRUE(service_->MarkTaskToComplete(a_, done2).has_value());

    bool both_done = false;
    for (int i = 0; i < 120; ++i) {
        auto q = service_->QueryDrainJob(*job);
        if (q.has_value() && q->succeeded_units == 2u &&
            q->active_units == 0u && q->blocked_units == 1u) {
            both_done = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(both_done);
    ASSERT_TRUE(service_->CancelDrainJob(*job).has_value());
}

// B and C have equal DRAM usage. Normal placement picks B first in the
// requested order, but the initial move should avoid B's backup.
TEST_F(SsdBackupDrainMoveTest, RetryDropsBackupPreferenceAndRepairsBackup) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("retry"));

    const auto job = Drain({"seg_a"}, {"seg_b", "seg_c"});
    ASSERT_TRUE(job.has_value());
    // Report a generic failure. Both retries must use normal placement.
    for (const auto* target : {"seg_c", "seg_b"}) {
        bool failed = false;
        for (int i = 0; i < 120 && !failed; ++i) {
            failed = FailPendingMoveTasks(a_, target);
            if (!failed)
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        ASSERT_TRUE(failed);
    }
    bool moved = false;
    for (int i = 0; i < 120 && !moved; ++i) {
        moved = ExecutePendingMoveTasks(a_);
        if (!moved) std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(moved);
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::SUCCEEDED));

    const auto offloads = PollOffload(b_);
    ASSERT_EQ(offloads.size(), 1u);
    EXPECT_EQ(offloads.front().key, "retry");
    CompleteOffload(b_, "seg_b", offloads);
    const auto repair = Heartbeat(c_);
    ASSERT_EQ(repair.batches.size(), 1u);
    ASSERT_EQ(repair.batches.front().tasks.size(), 1u);
    EXPECT_EQ(repair.batches.front().tasks.front().key, "retry");
    AckBackup(c_, "seg_c", repair.batches.front());
    EXPECT_NE(Describe("retry").find("backup=" + UuidToString(c_)),
              std::string::npos);
}

// When the existing primary SSD already lives on a healthy (non-draining)
// node, moving DRAM off a draining node keeps that healthy primary SSD and
// does not trigger a redundant primary offload on the new DRAM owner.
TEST_F(SsdBackupDrainMoveTest, MoveKeepsHealthyPrimarySsdWithoutOffload) {
    // Put directly on a, but register primary SSD on healthy client b
    // (simulating an object promoted from b's SSD onto a's DRAM), and backup on
    // c.
    PutOn(a_, "k_keep");
    // Cancel/drain a's queued offload without registering on a, then register
    // primary on b.
    (void)PollOffload(a_);
    StorageObjectMetadata nack_meta;
    nack_meta.data_size = -1;
    ASSERT_TRUE(
        service_
            ->NotifyOffloadSuccess(
                a_,
                {OffloadTaskItem{.tenant_id = TenantId::Default().value(),
                                 .key = "k_keep",
                                 .size = 1024}},
                {nack_meta})
            .has_value());
    PrimaryOffload(b_, "k_keep");
    // Drain whatever initial backup batch was dispatched for k_keep and ACK on
    // c.
    (void)TakeKeys(b_);
    auto c_resp = Heartbeat(c_);
    if (!c_resp.batches.empty()) {
        AckBackup(c_, "seg_c", c_resp.batches[0]);
    }
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_d");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());

    // Move DRAM from a to d; b holds the healthy primary SSD.
    auto job = Drain({"seg_a"}, {"seg_d"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // d must NOT be asked to write a redundant primary SSD; b remains primary.
    EXPECT_TRUE(PollOffload(d).empty());
    const std::string desc = Describe("k_keep");
    EXPECT_NE(desc.find("primary=" + UuidToString(b_)), std::string::npos)
        << desc;
}

// P1-2: when the departing source already polled its initial primary offload
// before the drain move completed, the master keeps that in-flight marker
// (preserving UpsertStart's OBJECT_HAS_REPLICATION_TASK guard and ignoring
// unrelated clients) and hands off a replacement primary offload to the new
// DRAM owner once the source settles with ACK.
TEST_F(SsdBackupDrainMoveTest,
       InFlightSourceOffloadRelaysOnAckAndRejectsUpsert) {
    FillC();
    PutOn(a_, "k_race");
    // Source a polls its offload before drain moves the DRAM copy, so the
    // initial offload is in flight and cannot be canceled from the mailbox.
    auto a_inflight_offload = PollOffload(a_);
    ASSERT_EQ(a_inflight_offload.size(), 1u);
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // While a's offload is still in flight, c is not queued yet and Upsert is
    // rejected so a late V1 ACK cannot pollute a V2 object.
    EXPECT_TRUE(PollOffload(c_).empty());
    ReplicateConfig upsert_cfg;
    upsert_cfg.replica_num = 1;
    auto upsert_res = service_->UpsertStart(c_, "k_race", TenantId::Default(),
                                            1024, upsert_cfg);
    ASSERT_FALSE(upsert_res.has_value());
    EXPECT_EQ(upsert_res.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);

    // An unrelated client's NACK must not settle a's task.
    StorageObjectMetadata nack_meta;
    nack_meta.data_size = -1;
    ASSERT_TRUE(
        service_->NotifyOffloadSuccess(b_, a_inflight_offload, {nack_meta})
            .has_value());
    EXPECT_TRUE(PollOffload(c_).empty());

    // A size-mismatched report from a must neither settle the in-flight task
    // nor register a wrong-sized primary SSD nor relay early to c.
    StorageObjectMetadata bad_meta;
    bad_meta.data_size = 512;
    bad_meta.transport_endpoint = "seg_a";
    ASSERT_TRUE(
        service_->NotifyOffloadSuccess(a_, a_inflight_offload, {bad_meta})
            .has_value());
    EXPECT_TRUE(PollOffload(c_).empty());
    EXPECT_NE(Describe("k_race").find("primary=-\t"), std::string::npos)
        << Describe("k_race");
    auto upsert_after_bad = service_->UpsertStart(
        c_, "k_race", TenantId::Default(), 1024, upsert_cfg);
    ASSERT_FALSE(upsert_after_bad.has_value());
    EXPECT_EQ(upsert_after_bad.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);

    // Once departing source a settles with ACK, replacement primary offload is
    // immediately queued on c; c's completion replaces a cleanly.
    CompleteOffload(a_, "seg_a", a_inflight_offload);
    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_race");
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_race");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

// P1-2: if the departing source's in-flight offload settles with NACK, the
// master still hands off a replacement primary offload to the new DRAM owner.
TEST_F(SsdBackupDrainMoveTest, InFlightSourceOffloadRelaysOnNack) {
    FillC();
    PutOn(a_, "k_nack_relay");
    auto a_inflight_offload = PollOffload(a_);
    ASSERT_EQ(a_inflight_offload.size(), 1u);
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));
    EXPECT_TRUE(PollOffload(c_).empty());

    StorageObjectMetadata nack_meta;
    nack_meta.data_size = -1;
    ASSERT_TRUE(
        service_->NotifyOffloadSuccess(a_, a_inflight_offload, {nack_meta})
            .has_value());

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_nack_relay");
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_nack_relay");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

// P1-2: if the departing source never sends ACK or NACK and its in-flight
// offload expires at TTL, expiry cleanup hands off the replacement primary
// offload to the new DRAM owner.
TEST_F(SsdBackupDrainMoveTest, InFlightSourceOffloadRelaysOnTtlExpiry) {
    FillC();
    PutOn(a_, "k_ttl_relay");
    auto a_inflight_offload = PollOffload(a_);
    ASSERT_EQ(a_inflight_offload.size(), 1u);
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));
    EXPECT_TRUE(PollOffload(c_).empty());

    MasterServiceTestPeer(*service_).DiscardExpiredProcessingReplicas(
        TenantId::Default(),
        std::chrono::system_clock::now() + std::chrono::seconds(700));

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_ttl_relay");
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_ttl_relay");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

// P1-2 negative guards on relay: do not enqueue onto a target that also
// entered drain, and do not resurrect an object removed before settle.
TEST_F(SsdBackupDrainMoveTest,
       InFlightSourceOffloadRelaySkipsBlockedTargetAndDeletedObject) {
    FillC();
    PutOn(a_, "k_blocked_tgt");
    PutOn(a_, "k_deleted_obj");
    auto a_inflight = PollOffload(a_);
    ASSERT_EQ(a_inflight.size(), 2u);
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 2u);
    for (const auto& batch : b_resp.batches) {
        AckBackup(b_, "seg_b", batch);
    }
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // Delete k_deleted_obj before a settles with NACK.
    ASSERT_TRUE(
        service_->Remove("k_deleted_obj", TenantId::Default(), /*force=*/true)
            .has_value());
    // Put c into drain before a settles k_blocked_tgt.
    ASSERT_TRUE(Drain({"seg_c"}, {"seg_b"}).has_value());

    for (const auto& task : a_inflight) {
        if (task.key == "k_deleted_obj") {
            StorageObjectMetadata nack_meta;
            nack_meta.data_size = -1;
            ASSERT_TRUE(service_->NotifyOffloadSuccess(a_, {task}, {nack_meta})
                            .has_value());
        } else {
            CompleteOffload(a_, "seg_a", {task});
        }
    }

    EXPECT_TRUE(PollOffload(c_).empty());
    auto deleted_list =
        service_->GetReplicaList("k_deleted_obj", TenantId::Default());
    ASSERT_FALSE(deleted_list.has_value());
    EXPECT_EQ(deleted_list.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// P1-3: MoveEnd committed DRAM onto the backup host, then MarkTaskToComplete
// reported FAILED (e.g. lost ACK / client error). Drain re-verifies the actual
// replica layout, keeps failed_units accounting, and still triggers primary SSD
// replacement and off-host backup repair.
TEST_F(SsdBackupDrainMoveTest,
       MoveCommittedButTaskFailedReprotectsPrimaryAndBackup) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_lost_ack"));

    auto job = Drain({"seg_a"}, {"seg_b"});
    ASSERT_TRUE(job.has_value());

    StartedMove move;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move));
    ASSERT_TRUE(
        service_->MoveEnd(a_, move.payload.key, move.tenant_id).has_value());
    TaskCompleteRequest failed;
    failed.id = move.task_id;
    failed.status = TaskStatus::FAILED;
    failed.message = "simulated_ack_failure";
    ASSERT_TRUE(service_->MarkTaskToComplete(a_, failed).has_value());
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::SUCCEEDED));

    auto query = service_->QueryDrainJob(*job);
    ASSERT_TRUE(query.has_value());
    EXPECT_GE(query->failed_units, 1u);
    EXPECT_EQ(query->succeeded_units, 0u);

    auto b_offloads = PollOffload(b_);
    ASSERT_EQ(b_offloads.size(), 1u);
    EXPECT_EQ(b_offloads[0].key, "k_lost_ack");
    CompleteOffload(b_, "seg_b", b_offloads);

    auto c_resp = Heartbeat(c_);
    ASSERT_EQ(c_resp.batches.size(), 1u);
    ASSERT_EQ(c_resp.batches[0].tasks.size(), 1u);
    EXPECT_EQ(c_resp.batches[0].tasks[0].key, "k_lost_ack");
    AckBackup(c_, "seg_c", c_resp.batches[0]);

    const std::string desc = Describe("k_lost_ack");
    EXPECT_NE(desc.find("primary=" + UuidToString(b_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// P1-3: MoveEnd committed, then the task record was pruned from task_manager_
// before RefreshDrainJobTasks inspected it. The missing-task branch must still
// re-verify the committed move and trigger SSD re-protection.
TEST_F(SsdBackupDrainMoveTest, MoveCommittedButTaskMissingReprotects) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    config.task_manager_config.max_total_finished_tasks = 0;
    service_.reset();
    service_ = std::make_unique<MasterService>(config);
    Mount(a_, "seg_a", 0x100000000);
    Mount(b_, "seg_b", 0x200000000);
    Mount(c_, "seg_c", 0x300000000);
    Heartbeat(a_);
    Heartbeat(b_);
    Heartbeat(c_);

    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_pruned"));

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());

    StartedMove move;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move));
    ASSERT_TRUE(
        service_->MoveEnd(a_, move.payload.key, move.tenant_id).has_value());
    // Complete and prune under one task_manager_ write lock so the drain
    // dispatch thread deterministically observes a missing task.
    {
        auto access =
            MasterServiceTestPeer::TaskManager(*service_).get_write_access();
        ASSERT_EQ(access.complete_task(a_, move.task_id, TaskStatus::SUCCESS,
                                       "done_then_pruned"),
                  ErrorCode::OK);
        access.prune_finished_tasks();
    }
    ASSERT_FALSE(MasterServiceTestPeer::TaskManager(*service_)
                     .get_read_access()
                     .find_task_by_id(move.task_id)
                     .has_value());
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::SUCCEEDED));

    auto query = service_->QueryDrainJob(*job);
    ASSERT_TRUE(query.has_value());
    EXPECT_GE(query->failed_units, 1u);
    EXPECT_EQ(query->succeeded_units, 0u);

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_pruned");
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_pruned");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

// P1-3 negative guards: a task that failed without MoveEnd (source still
// present, either with no target or with a PROCESSING target) must not trigger
// SSD re-protection.
TEST_F(SsdBackupDrainMoveTest, FailedOrProcessingMoveDoesNotReprotect) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_no_commit"));

    const uint64_t dispatched_before =
        service_->GetSsdBackupStatsForTest().batches_dispatched;

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());

    // Attempt 1: fail without starting the move (source still on a, no target).
    bool failed1 = false;
    for (int i = 0; i < 120 && !failed1; ++i) {
        failed1 = FailPendingMoveTasks(a_);
        if (!failed1)
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(failed1);

    // Attempt 2: call MoveStart so target on c is PROCESSING, then report
    // FAILED without MoveEnd.
    StartedMove move;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move));
    TaskCompleteRequest failed;
    failed.id = move.task_id;
    failed.status = TaskStatus::FAILED;
    failed.message = "failed_while_processing";
    ASSERT_TRUE(service_->MarkTaskToComplete(a_, failed).has_value());

    // Wait for RefreshDrainJobTasks to process the second failure.
    bool saw_two_failures = false;
    for (int i = 0; i < 120; ++i) {
        auto q = service_->QueryDrainJob(*job);
        if (q.has_value() && q->failed_units >= 2u && q->active_units == 0u) {
            saw_two_failures = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(saw_two_failures);

    EXPECT_TRUE(PollOffload(c_).empty());
    EXPECT_EQ(service_->GetSsdBackupStatsForTest().batches_dispatched,
              dispatched_before);

    // Clean up the in-flight MoveStart so the object returns to clean state.
    ASSERT_TRUE(service_->MoveRevoke(a_, "k_no_commit", TenantId::Default())
                    .has_value());
}

// P1-3 negative guard: if a key is removed and re-put with a new version
// before a failed drain task is refreshed, the stale task must not trigger
// re-protection for the replacement object.
TEST_F(SsdBackupDrainMoveTest, ReplacedObjectDoesNotReprotect) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_repl"));

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());

    StartedMove move;
    ASSERT_NO_FATAL_FAILURE(FetchAndStartOneMove(a_, &move));
    ASSERT_TRUE(
        service_->MoveEnd(a_, move.payload.key, move.tenant_id).has_value());

    // Replace the object with a brand-new version on c, and NACK its own
    // initial offload so c has no primary SSD and no offloading task; only the
    // version guard prevents the stale failed move from re-enqueueing an
    // offload on c.
    ASSERT_TRUE(
        service_->Remove("k_repl", move.tenant_id, /*force=*/true).has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    PutOn(c_, "k_repl");
    auto new_offload = PollOffload(c_);
    ASSERT_EQ(new_offload.size(), 1u);
    StorageObjectMetadata nack_meta;
    nack_meta.data_size = -1;
    ASSERT_TRUE(service_->NotifyOffloadSuccess(c_, new_offload, {nack_meta})
                    .has_value());
    (void)TakeKeys(b_);

    TaskCompleteRequest failed;
    failed.id = move.task_id;
    failed.status = TaskStatus::FAILED;
    failed.message = "stale_failed_after_replace";
    ASSERT_TRUE(service_->MarkTaskToComplete(a_, failed).has_value());
    ASSERT_TRUE(WaitForStatus(*job, JobStatus::SUCCEEDED));

    EXPECT_TRUE(PollOffload(c_).empty());
}

// Replacement primary SSD must not erase the readable primary SSD on A when
// the target client C has become SUSPECTED (retaining but not serving).
TEST_F(SsdBackupDrainMoveTest, ReplacementPrimaryRefusedWhenTargetSuspected) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_suspect"));

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_suspect");

    // C transitions to SUSPECTED before reporting offload completion.
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, c_, ClientLivenessState::SUSPECTED);
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_suspect");
    EXPECT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// Replacement primary SSD must not replace A's primary SSD if target C has
// also entered drain before C's completion arrives.
TEST_F(SsdBackupDrainMoveTest, ReplacementPrimaryRefusedWhenTargetDraining) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_tgt_drain"));

    auto job_a = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job_a.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job_a, a_));

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    ASSERT_TRUE(Drain({"seg_c"}, {"seg_b"}).has_value());
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_tgt_drain");
    EXPECT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// If A's drain job was canceled before C's replacement offload completes, A's
// primary SSD is healthy again and must not be replaced by C.
TEST_F(SsdBackupDrainMoveTest,
       ReplacementPrimaryRefusedWhenSourceDrainCanceled) {
    FillC();
    PutOn(a_, "k_cancel_src");
    PutOn(a_, "k_anchor");
    DrainOffloadMailbox(a_, "seg_a");
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 2u);
    for (const auto& batch : b_resp.batches) {
        AckBackup(b_, "seg_b", batch);
    }
    Heartbeat(c_);

    // Hold a long read lease on k_anchor so job_a stays RUNNING (cancelable
    // once k_cancel_src finishes moving).
    {
        auto obj = MasterServiceTestPeer::WriteObject(
            *service_, {TenantId::Default(), "k_anchor"});
        ASSERT_TRUE(obj.has_value());
        obj->metadata().GrantReadLease(std::chrono::milliseconds(60000));
    }

    auto job_a = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job_a.has_value());
    for (int i = 0; i < 120; ++i) {
        (void)ExecutePendingMoveTasks(a_);
        auto q = service_->QueryDrainJob(*job_a);
        if (q.has_value() && q->succeeded_units >= 1u && q->active_units == 0u)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_cancel_src");

    ASSERT_TRUE(service_->CancelDrainJob(*job_a).has_value());
    CompleteOffload(c_, "seg_c", c_offloads);

    const std::string desc = Describe("k_cancel_src");
    EXPECT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// A ScanMeta report from C while C's replacement offload is still pending in
// C's mailbox must not consume the replacement task or replace A's primary SSD;
// once C actually polls and completes the replacement task, C replaces A.
TEST_F(SsdBackupDrainMoveTest,
       PendingScanMetaDoesNotConsumeReplacementOffload) {
    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_scanmeta"));

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    // Do NOT poll C's offload mailbox yet: simulate a ScanMeta report from C.
    OffloadTaskItem scan_item{.tenant_id = TenantId::Default().value(),
                              .key = "k_scanmeta",
                              .size = 1024};
    CompleteOffload(c_, "seg_c", {scan_item});

    // A must remain primary, and C's real replacement offload must still be
    // pending in C's mailbox.
    std::string desc = Describe("k_scanmeta");
    EXPECT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_scanmeta");
    CompleteOffload(c_, "seg_c", c_offloads);

    desc = Describe("k_scanmeta");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
}

// A replacement offload completion whose data_size mismatches the object's
// TotalLength must be rejected without falling through to ordinary registration
// even when no primary SSD exists yet.
TEST_F(SsdBackupDrainMoveTest,
       ReplacementPrimarySizeMismatchDoesNotFallThroughToRegister) {
    FillC();
    PutOn(a_, "k_badsize");
    // Drop A's initial offload with NACK so the object has no primary SSD.
    auto a_offload = PollOffload(a_);
    ASSERT_EQ(a_offload.size(), 1u);
    StorageObjectMetadata nack_meta;
    nack_meta.data_size = -1;
    ASSERT_TRUE(
        service_->NotifyOffloadSuccess(a_, a_offload, {nack_meta}).has_value());
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    StorageObjectMetadata bad_meta;
    bad_meta.data_size = 512;  // object is 1024 bytes
    bad_meta.transport_endpoint = "seg_c";
    // Send the mismatched-size report twice: neither may consume the active
    // replacement task or fall through to ordinary registration.
    for (int attempt = 0; attempt < 2; ++attempt) {
        ASSERT_TRUE(service_->NotifyOffloadSuccess(c_, c_offloads, {bad_meta})
                        .has_value());
        const std::string desc = Describe("k_badsize");
        EXPECT_NE(desc.find("primary=-\t"), std::string::npos) << desc;
        ASSERT_NO_FATAL_FAILURE(AssertReplacementTaskActive("k_badsize", c_));
    }

    // Now the real 1024-byte completion arrives and registers C as primary.
    CompleteOffload(c_, "seg_c", c_offloads);
    const std::string desc = Describe("k_badsize");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// OffloadObjectHeartbeat(false) must (1) trigger relay when clearing a task
// marked reprotect_on_settle belonging to that client, and (2) not clear
// another client's active offloading_task.
TEST_F(SsdBackupDrainMoveTest,
       OffloadDisableRelaysReprotectAndIgnoresOtherClientTask) {
    FillC();
    PutOn(a_, "k_disable_relay");
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    // Simulate the race where A's task is still queued when A disables
    // offloading (or re-enqueued after reprotect_on_settle): set
    // reprotect_on_settle directly after moving DRAM to C while A still holds
    // a queued entry, and also verify B disabling offloading cannot clear C's
    // replacement task.
    auto a_inflight = PollOffload(a_);
    ASSERT_EQ(a_inflight.size(), 1u);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));
    EXPECT_TRUE(PollOffload(c_).empty());
    // Re-insert the pending entry on A to reproduce the race where
    // OffloadObjectHeartbeat(a, false) drains A's mailbox right as
    // reprotect_on_settle is set on A's task.
    ASSERT_EQ(MasterServiceTestPeer::LocalSsdManager(*service_).EnqueueOffload(
                  a_, a_inflight[0], 1000),
              ErrorCode::OK);
    auto disabled_a = service_->OffloadObjectHeartbeat(a_, false);
    ASSERT_TRUE(disabled_a.has_value());

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_disable_relay");

    // Re-insert a stale entry on B for the same key and have B disable
    // offloading: it must NOT clear C's active offloading_task or release its
    // source DRAM refcnt.
    ASSERT_EQ(MasterServiceTestPeer::LocalSsdManager(*service_).EnqueueOffload(
                  b_, c_offloads[0], 1000),
              ErrorCode::OK);
    auto disabled_b = service_->OffloadObjectHeartbeat(b_, false);
    ASSERT_TRUE(disabled_b.has_value());
    ASSERT_NO_FATAL_FAILURE(AssertReplacementTaskActive("k_disable_relay", c_));

    // C's replacement task must still complete and register C as primary.
    CompleteOffload(c_, "seg_c", c_offloads);
    const std::string desc = Describe("k_disable_relay");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
}

// Consecutive drains A -> C -> D while C's replacement primary offload is in
// flight: C's replacement ACK is refused because C is draining, and its
// reprotect_on_settle flag must relay a replacement offload to D.
TEST_F(SsdBackupDrainMoveTest,
       ConsecutiveDrainRelaysReplacementAckToNextTarget) {
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_d");
    ASSERT_TRUE(service_->BackupObjectHeartbeat(d, "seg_d", 1 << 30, 1 << 30)
                    .has_value());

    ASSERT_NO_FATAL_FAILURE(PreparePrimaryOnAAndBackupOnB("k_chain"));
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());

    // First drain: A -> C.
    auto job1 = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job1.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job1, a_));

    // C polls its replacement primary offload (in flight,
    // replace_primary=true).
    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_chain");

    // Second drain: C -> D while C's replacement offload is still in flight.
    auto job2 = Drain({"seg_c"}, {"seg_d"});
    ASSERT_TRUE(job2.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job2, c_));
    EXPECT_TRUE(PollOffload(d).empty());

    // C reports its replacement ACK: blocked so C does not replace A, and the
    // task settles and relays a fresh replacement offload to D.
    CompleteOffload(c_, "seg_c", c_offloads);
    std::string desc = Describe("k_chain");
    EXPECT_NE(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;

    auto d_offloads = PollOffload(d);
    ASSERT_EQ(d_offloads.size(), 1u);
    EXPECT_EQ(d_offloads[0].key, "k_chain");
    CompleteOffload(d, "seg_d", d_offloads);

    desc = Describe("k_chain");
    EXPECT_NE(desc.find("primary=" + UuidToString(d)), std::string::npos)
        << desc;
    EXPECT_EQ(desc.find("primary=" + UuidToString(a_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

class SsdBackupDrainSecondaryRefreshTest
    : public SsdBackupDrainMoveTest,
      public ::testing::WithParamInterface<size_t> {};

// Verifies same-round secondary refresh in ScheduleDrainJobTasks: with
// max_concurrency=4 and 8 movable objects, 1 task completes at round start
// (initial_slots=1, 3 active) while the scan is paused by a write lock on an
// independent gate object. Completing 0/1/2/3 more tasks during the scan must
// dispatch 1/2/3/4 new tasks in the same round without exceeding concurrency,
// and must trigger replacement primary SSD offloads for all secondary-refreshed
// tasks while keeping healthy off-host backups intact.
TEST_P(SsdBackupDrainSecondaryRefreshTest,
       DispatchesAndReprotectsTasksCompletedDuringScanInSameRound) {
    const size_t completed_during_scan = GetParam();
    ASSERT_LE(completed_during_scan, 3u);

    // Prepare 8 movable objects on A (primary on A, backup on B) plus an
    // independent gate object on C in the same namespace.
    FillC();
    std::set<std::string> all_movable_keys;
    for (int i = 0; i < 8; ++i) {
        const std::string key = "k_sec_refresh_" + std::to_string(i);
        all_movable_keys.insert(key);
        PutOn(a_, key);
    }
    DrainOffloadMailbox(a_, "seg_a");
    size_t acked_backups = 0;
    for (int round = 0; round < 8 && acked_backups < 8u; ++round) {
        auto b_resp = Heartbeat(b_);
        for (const auto& batch : b_resp.batches) {
            AckBackup(b_, "seg_b", batch);
            acked_backups += batch.tasks.size();
        }
    }
    ASSERT_EQ(acked_backups, 8u);
    Heartbeat(c_);

    // Independent gate object on C (not on draining seg_a).
    PutOn(c_, "k_refresh_gate", "seg_c");
    DrainOffloadMailbox(c_, "seg_c");
    (void)TakeKeys(a_);
    (void)TakeKeys(b_);

    auto job = Drain({"seg_a"}, {"seg_c"}, /*max_concurrency=*/4);
    ASSERT_TRUE(job.has_value());

    // Collect the initial batch of 4 move tasks and complete MoveStart+MoveEnd
    // for all 4 without marking them complete yet.
    std::vector<StartedMove> batch1;
    std::set<std::string> batch1_keys;
    for (int i = 0; i < 120 && batch1.size() < 4u; ++i) {
        auto fetched = service_->FetchTasks(a_, /*batch_size=*/16);
        ASSERT_TRUE(fetched.has_value());
        for (const auto& assignment : *fetched) {
            if (assignment.type != TaskType::REPLICA_MOVE) continue;
            ReplicaMovePayload payload;
            struct_json::from_json(payload, assignment.payload);
            const TenantId tenant_id(payload.tenant_id);
            ASSERT_TRUE(service_
                            ->MoveStart(a_, payload.key, tenant_id,
                                        payload.source, payload.target)
                            .has_value());
            ASSERT_TRUE(
                service_->MoveEnd(a_, payload.key, tenant_id).has_value());
            batch1_keys.insert(payload.key);
            batch1.push_back({assignment.id, std::move(payload), tenant_id});
        }
        if (batch1.size() < 4u) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_EQ(batch1.size(), 4u);
    EXPECT_TRUE(PollOffload(c_).empty());

    const auto orig_lifecycle =
        MasterServiceTestPeer::GetRestoreLifecycleState(*service_);
    struct LifecycleGuard {
        MasterService* svc;
        MasterService::RestoreLifecycleState state;
        ~LifecycleGuard() {
            MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(*svc,
                                                                      state);
        }
    } lifecycle_guard{service_.get(), orig_lifecycle};

    // 1. Lock the gate object BEFORE reporting the first task complete, so the
    //    next scheduling round blocks in ReadCursor() after computing
    //    initial_slots = 1.
    auto gate = MasterServiceTestPeer::WriteObject(
        *service_, {TenantId::Default(), "k_refresh_gate"});
    ASSERT_TRUE(gate.has_value());

    // 2. Report batch1[0] complete and wait for its replacement primary offload
    //    on C: this proves the round-start refresh + reprotect finished and
    //    ProcessDrainJobs() is now inside ScheduleDrainJobTasks() holding
    //    job->mutex and blocked on `gate`.
    {
        TaskCompleteRequest done0;
        done0.id = batch1[0].task_id;
        done0.status = TaskStatus::SUCCESS;
        done0.message = "round_start_done";
        ASSERT_TRUE(service_->MarkTaskToComplete(a_, done0).has_value());
    }
    bool saw_first_reprotect = false;
    for (int i = 0; i < 120 && !saw_first_reprotect; ++i) {
        auto offloads = PollOffload(c_);
        for (const auto& item : offloads) {
            EXPECT_EQ(item.key, batch1[0].payload.key);
            saw_first_reprotect = true;
        }
        if (!saw_first_reprotect) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(saw_first_reprotect);

    // 3. Pause subsequent dispatch rounds via kRecovering so only the current
    //    in-progress round finishes after we release `gate`.
    MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
        *service_, MasterService::RestoreLifecycleState::kRecovering);

    // 4. Complete `completed_during_scan` additional tasks while the scan is
    //    blocked on `gate`.
    std::set<std::string> scan_completed_keys;
    for (size_t i = 0; i < completed_during_scan; ++i) {
        TaskCompleteRequest done;
        done.id = batch1[1 + i].task_id;
        done.status = TaskStatus::SUCCESS;
        done.message = "during_scan_done";
        ASSERT_TRUE(service_->MarkTaskToComplete(a_, done).has_value());
        scan_completed_keys.insert(batch1[1 + i].payload.key);
    }

    // 5. Release `gate` FIRST, then use QueryDrainJob() (which acquires
    //    job->mutex) as a barrier waiting for the current round to finish.
    gate.reset();
    auto q = service_->QueryDrainJob(*job);
    ASSERT_TRUE(q.has_value());

    const size_t expected_dispatched = 1u + completed_during_scan;
    EXPECT_EQ(q->active_units, 4u);
    EXPECT_EQ(q->succeeded_units, expected_dispatched);
    EXPECT_EQ(q->failed_units, 0u);

    // 6. Verify the exact number of tasks dispatched in this same round and
    //    that none of them duplicate already-submitted units.
    auto round_tasks = service_->FetchTasks(a_, /*batch_size=*/16);
    ASSERT_TRUE(round_tasks.has_value());
    ASSERT_EQ(round_tasks->size(), expected_dispatched);
    std::set<std::string> newly_dispatched_keys;
    for (const auto& assignment : *round_tasks) {
        ASSERT_EQ(assignment.type, TaskType::REPLICA_MOVE);
        ReplicaMovePayload payload;
        struct_json::from_json(payload, assignment.payload);
        EXPECT_FALSE(batch1_keys.contains(payload.key)) << payload.key;
        EXPECT_TRUE(all_movable_keys.contains(payload.key)) << payload.key;
        EXPECT_TRUE(newly_dispatched_keys.insert(payload.key).second)
            << payload.key;
    }

    // 7. Verify secondary refresh triggered replacement primary SSD offloads
    //    for every task completed during the scan, with no duplicates, and
    //    kept healthy off-host backups on B intact.
    auto sec_offloads = PollOffload(c_);
    ASSERT_EQ(sec_offloads.size(), completed_during_scan);
    std::set<std::string> sec_offload_keys;
    for (const auto& item : sec_offloads) {
        EXPECT_TRUE(sec_offload_keys.insert(item.key).second) << item.key;
    }
    EXPECT_EQ(sec_offload_keys, scan_completed_keys);
    EXPECT_TRUE(PollOffload(c_).empty());

    for (const auto& key : scan_completed_keys) {
        const std::string desc = Describe(key);
        EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
            << desc;
    }
    EXPECT_NE(
        Describe(batch1[0].payload.key).find("backup=" + UuidToString(b_)),
        std::string::npos);
}

INSTANTIATE_TEST_SUITE_P(CompletedDuringScan,
                         SsdBackupDrainSecondaryRefreshTest,
                         ::testing::Values(0u, 1u, 2u, 3u));

class SsdBackupDrainOfflineRelayTest
    : public SsdBackupDrainMoveTest,
      public ::testing::WithParamInterface<bool> {};

// P1: When the sole mirror client of a reprotect_on_settle offload enters
// terminal OFFLINE and runs offboarding cleanup (either directly or after a
// prior UnmountLocalDiskSegment), the orphaned task settles and relays a
// replacement primary SSD offload to the new DRAM owner without waiting for
// TTL.
TEST_P(SsdBackupDrainOfflineRelayTest,
       OfflineOffboardingRelaysReprotectWithoutWaitingForTtl) {
    const bool unmount_ssd_first = GetParam();

    FillC();
    PutOn(a_, "k_off_relay");
    auto a_inflight = PollOffload(a_);
    ASSERT_EQ(a_inflight.size(), 1u);
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));
    EXPECT_TRUE(PollOffload(c_).empty());

    if (unmount_ssd_first) {
        // Unmounting A's local SSD alone while A is still online must NOT
        // settle or relay early.
        ASSERT_TRUE(service_->UnmountLocalDiskSegment(a_).has_value());
        EXPECT_TRUE(PollOffload(c_).empty());
    }

    // SUSPECTED must keep the old task and preserve Upsert protection.
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::SUSPECTED);
    EXPECT_TRUE(PollOffload(c_).empty());
    ReplicateConfig upsert_cfg;
    upsert_cfg.replica_num = 1;
    auto upsert_res = service_->UpsertStart(
        c_, "k_off_relay", TenantId::Default(), 1024, upsert_cfg);
    ASSERT_FALSE(upsert_res.has_value());
    EXPECT_EQ(upsert_res.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);

    // Once A transitions to terminal OFFLINE and runs offboarding, C receives
    // exactly one replacement primary offload immediately without TTL expiry.
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::OFFLINE);
    ClientOffboardingJob off_job;
    off_job.client_id = a_;
    off_job.liveness = MasterServiceTestPeer(*service_).FindClientRecord(a_);
    ASSERT_NE(off_job.liveness, nullptr);
    ASSERT_EQ(off_job.liveness->state(), ClientLivenessState::OFFLINE);
    ASSERT_TRUE(
        MasterServiceTestPeer(*service_).ProcessClientOffboardingJob(off_job));

    auto c_offloads = PollOffload(c_);
    ASSERT_EQ(c_offloads.size(), 1u);
    EXPECT_EQ(c_offloads[0].key, "k_off_relay");
    ASSERT_NO_FATAL_FAILURE(AssertReplacementTaskActive("k_off_relay", c_));

    // Late ACK/NACK from offline A are rejected and must not clear C's task or
    // its DRAM refcnt.
    StorageObjectMetadata late_meta;
    late_meta.data_size = 1024;
    late_meta.transport_endpoint = "seg_a";
    EXPECT_FALSE(service_->NotifyOffloadSuccess(a_, a_inflight, {late_meta})
                     .has_value());
    late_meta.data_size = -1;
    EXPECT_FALSE(service_->NotifyOffloadSuccess(a_, a_inflight, {late_meta})
                     .has_value());
    ASSERT_NO_FATAL_FAILURE(AssertReplacementTaskActive("k_off_relay", c_));

    CompleteOffload(c_, "seg_c", c_offloads);
    const std::string desc = Describe("k_off_relay");
    EXPECT_NE(desc.find("primary=" + UuidToString(c_)), std::string::npos)
        << desc;
    EXPECT_NE(desc.find("backup=" + UuidToString(b_)), std::string::npos)
        << desc;
}

INSTANTIATE_TEST_SUITE_P(UnmountSsdBeforeOffline,
                         SsdBackupDrainOfflineRelayTest, ::testing::Bool());

// P1 negative guard: when an in-flight reprotect_on_settle offload still lists
// another distinct mirror client besides the offline client, offboarding must
// leave the task intact so the other writer stays protected.
TEST_F(SsdBackupDrainMoveTest,
       OfflineOffboardingSkipsRelayWhenAnotherMirrorClientRemains) {
    FillC();
    PutOn(a_, "k_multi_mirror");
    auto a_inflight = PollOffload(a_);
    ASSERT_EQ(a_inflight.size(), 1u);
    auto b_resp = Heartbeat(b_);
    ASSERT_EQ(b_resp.batches.size(), 1u);
    AckBackup(b_, "seg_b", b_resp.batches[0]);
    Heartbeat(c_);

    auto job = Drain({"seg_a"}, {"seg_c"});
    ASSERT_TRUE(job.has_value());
    ASSERT_TRUE(RunDrainToCompletion(*job, a_));
    EXPECT_TRUE(PollOffload(c_).empty());

    // Simulate a multi-mirror offload task that includes healthy client b_.
    {
        auto obj = MasterServiceTestPeer::WriteObject(
            *service_, {TenantId::Default(), "k_multi_mirror"});
        ASSERT_TRUE(obj.has_value());
        ASSERT_TRUE(obj->state().offloading_task.has_value());
        EXPECT_TRUE(obj->state().offloading_task->reprotect_on_settle);
        obj->state().offloading_task->mirror_clients.push_back(b_);
    }

    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::OFFLINE);
    ClientOffboardingJob off_job;
    off_job.client_id = a_;
    off_job.liveness = MasterServiceTestPeer(*service_).FindClientRecord(a_);
    ASSERT_TRUE(
        MasterServiceTestPeer(*service_).ProcessClientOffboardingJob(off_job));

    EXPECT_TRUE(PollOffload(c_).empty());
    {
        auto obj = MasterServiceTestPeer::WriteObject(
            *service_, {TenantId::Default(), "k_multi_mirror"});
        ASSERT_TRUE(obj.has_value());
        ASSERT_TRUE(obj->state().offloading_task.has_value());
        EXPECT_TRUE(obj->state().offloading_task->reprotect_on_settle);
        EXPECT_TRUE(obj->state().offloading_task->HasMirrorClient(b_));
    }
}

// P2-1: CreateDrainJob post-check drops a stale block entry when the owner has
// already finished OFFLINE cleanup (coordinator forgot its host), while keeping
// blocks for SUSPECTED owners and OFFLINE owners whose host is still tracked.
TEST_F(SsdBackupDrainTest, CreateDrainJobReconcilesStaleOfflineBlocks) {
    // 1. Offline owner whose coordinator host was already cleared by
    //    RemoveClient: CreateDrainJob must not leave a stale block entry.
    const UUID d = generate_uuid();
    Mount(d, "seg_d", 0x400000000, "host_d");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(d, "seg_d", 0, 1 << 30).has_value());
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, d, ClientLivenessState::OFFLINE);
    MasterServiceTestPeer::ForgetBackupClientHostForTesting(*service_, d);

    auto job_stale = Drain("seg_d");
    ASSERT_TRUE(job_stale.has_value());
    const auto snap_after_stale =
        MasterServiceTestPeer::SnapshotBackupBlocksForTesting(*service_);
    EXPECT_FALSE(snap_after_stale.blocked_clients.contains(d));
    EXPECT_TRUE(snap_after_stale.blocked_clients.empty());

    // 2. SUSPECTED owner: block must remain active.
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, a_, ClientLivenessState::SUSPECTED);
    auto job_suspect = Drain("seg_a");
    ASSERT_TRUE(job_suspect.has_value());
    EXPECT_TRUE(MasterServiceTestPeer::SnapshotBackupBlocksForTesting(*service_)
                    .IsBlocked(a_));

    // 3. OFFLINE owner whose host is still present in coordinator (RemoveClient
    //    has not run yet): block must stay active so same-host clients stay
    //    blocked until normal RemoveClient cleanup.
    const UUID b_peer = generate_uuid();
    Mount(b_peer, "seg_b_peer", 0x500000000, "host_seg_b");
    ASSERT_TRUE(
        service_->BackupObjectHeartbeat(b_peer, "seg_b_peer", 0, 1 << 30)
            .has_value());
    MasterServiceTestPeer::SetClientLivenessForTesting(
        *service_, b_, ClientLivenessState::OFFLINE);
    auto job_offline_with_host = Drain("seg_b");
    ASSERT_TRUE(job_offline_with_host.has_value());
    const auto snap_with_host =
        MasterServiceTestPeer::SnapshotBackupBlocksForTesting(*service_);
    EXPECT_TRUE(snap_with_host.blocked_clients.contains(b_));
    EXPECT_TRUE(snap_with_host.IsBlocked(b_peer));
}

}  // namespace mooncake::test

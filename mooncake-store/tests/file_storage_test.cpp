#include <glog/logging.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <sys/ioctl.h>
#include <linux/fiemap.h>
#ifndef FS_IOC_FIEMAP
#define FS_IOC_FIEMAP _IOWR('f', 11, struct fiemap)
#endif

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <unordered_set>
#include <string>
#include <thread>

#include "allocator.h"
#include "client_metric.h"
#include "common/network.h"
#include "file_storage.h"
#include "master_service/master_service_test_peer.h"
#include "storage_backend.h"
#include "tenant_id.h"
#include "test_server_helpers.h"
#include "common/client_buffer_allocation.h"
#include "utils/common.h"

namespace mooncake {

void SetEnv(const std::string& key, const std::string& value) {
    setenv(key.c_str(), value.c_str(), 1);
}

void UnsetEnv(const std::string& key) { unsetenv(key.c_str()); }

// Commit another offload after grouping but before this batch reaches the
// backend. This deterministically exercises the duplicate race from #4097
// without relying on a second thread winning a filesystem/RPC race.
class ConcurrentOffloadBackend : public BucketStorageBackend {
   public:
    ConcurrentOffloadBackend(const FileStorageConfig& config,
                             const BucketBackendConfig& bucket_config,
                             std::unordered_set<std::string> duplicate_keys,
                             bool fail_write)
        : BucketStorageBackend(config, bucket_config),
          duplicate_keys_(std::move(duplicate_keys)),
          fail_write_(fail_write) {}

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete,
        EvictionHandler eviction = nullptr) override {
        std::unordered_map<std::string, std::vector<Slice>> duplicates;
        for (const auto& key : duplicate_keys_) {
            duplicates.emplace(key, batch.at(key));
        }
        if (!duplicates.empty()) {
            // The local commit survives even if its Master notification was
            // lost. The retry must release its own task without claiming a
            // new disk replica for the skipped write.
            auto result =
                BucketStorageBackend::BatchOffload(duplicates, nullptr);
            if (!result) return result;
        }
        if (fail_write_) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        return BucketStorageBackend::BatchOffload(batch, std::move(complete),
                                                  std::move(eviction));
    }

   private:
    std::unordered_set<std::string> duplicate_keys_;
    bool fail_write_;
};

// Records the keys of every primary bucket write.
class RecordingOffloadBackend : public BucketStorageBackend {
   public:
    using BucketStorageBackend::BucketStorageBackend;

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete,
        EvictionHandler eviction = nullptr) override {
        std::vector<std::string> keys;
        for (const auto& [key, _] : batch) keys.push_back(key);
        written.push_back(std::move(keys));
        return BucketStorageBackend::BatchOffload(batch, std::move(complete),
                                                  std::move(eviction));
    }

    std::vector<std::vector<std::string>> written;
};

// Fails every read the way BucketStorageBackend does when preadv fails:
// the errno goes to the disk-error observer, FILE_READ_FAIL to the caller.
class FailingReadBackend : public BucketStorageBackend {
   public:
    FailingReadBackend(const FileStorageConfig& config,
                       const BucketBackendConfig& bucket_config, int read_errno)
        : BucketStorageBackend(config, bucket_config),
          read_errno_(read_errno) {}

    void SetDiskErrorObserver(DiskErrorObserver observer) override {
        observer_ = std::move(observer);
    }

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>&) override {
        ++loads;
        observer_(read_errno_, "preadv");
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    tl::expected<void, ErrorCode> BatchLoadSpans(
        std::unordered_map<std::string, StorageValueSpan>&) override {
        ++span_loads;
        observer_(read_errno_, "preadv");
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete,
        EvictionHandler eviction = nullptr) override {
        ++offloads;
        return BucketStorageBackend::BatchOffload(batch, std::move(complete),
                                                  std::move(eviction));
    }

    int loads = 0;
    int span_loads = 0;
    int offloads = 0;

   private:
    int read_errno_;
    DiskErrorObserver observer_;
};

class FileStorageTest : public ::testing::Test {
   protected:
    std::string data_path;

    static uintmax_t StoredFileBytes(const std::string& path) {
        uintmax_t bytes = 0;
        for (const auto& entry : fs::recursive_directory_iterator(path)) {
            if (!entry.is_regular_file()) continue;
            struct stat info{};
            EXPECT_EQ(0, ::stat(entry.path().c_str(), &info));
            bytes += static_cast<uintmax_t>(info.st_blocks) * 512;
        }
        return bytes;
    }

    void RunOrdinaryRemoveAllReclaimScenario(StorageBackendType backend_type) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));
        auto* buffer = allocator.allocate(128);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'o', 128);
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        std::vector<Slice> slices{{buffer, 128}};
        ASSERT_TRUE(client->Put("ordinary-reclaim", slices, replicate));
        allocator.deallocate(buffer, 128);
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(1, tasks.size());

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/ordinary_reclaim";
        config.local_buffer_size = 1024 * 1024;
        config.storage_backend_type = backend_type;
        config.disk_eviction_high_watermark_ratio = 0.99;
        config.disk_eviction_low_watermark_ratio = 0.98;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        if (backend_type == StorageBackendType::kBucket) {
            BucketBackendConfig bucket_config;
            bucket_config.bucket_keys_limit = 1;
            bucket_config.max_total_size = 1024 * 1024;
            bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
            storage.storage_backend_ =
                std::make_shared<BucketStorageBackend>(config, bucket_config);
        }
        ASSERT_TRUE(storage.storage_backend_->Init());
        const auto baseline = StoredFileBytes(config.storage_filepath);
        ASSERT_TRUE(storage.OffloadObjects(tasks));
        const auto populated = StoredFileBytes(config.storage_filepath);
        ASSERT_GT(populated, baseline);
        auto removed = client->RemoveAll(true);
        ASSERT_TRUE(removed);
        ASSERT_EQ(1, *removed);
        EXPECT_FALSE(client->Query("ordinary-reclaim"));
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));

        // Physical reclamation follows configured pressure, even without
        // another write; metadata removal alone does not wipe the backend.
        storage.config_.disk_eviction_high_watermark_ratio = 1e-12;
        storage.config_.disk_eviction_low_watermark_ratio = 0.5e-12;
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunManagedRemoveAllScenario(bool file_per_key = false,
                                     bool protected_prefix = false) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        const WeightRevisionIdentity identity{.tenant_id = "default",
                                              .name_space = "production",
                                              .resource_id = "ssd-weight",
                                              .revision = "v1",
                                              .weight_generation = 1};
        auto begin = client->BeginWeightImport({.identity = identity,
                                                .payload_group_id = {},
                                                .expected_payload_count = 1,
                                                .expected_logical_bytes = 128});
        ASSERT_TRUE(begin && *begin);
        const auto manifest_key = MakeWeightManifestKey(identity);
        const std::vector<std::string> keys{"ordinary-ssd", "managed-payload",
                                            manifest_key};
        const std::vector<std::string> values{std::string(128, 'o'),
                                              std::string(128, 'w'),
                                              std::string(128, 'm')};
        for (size_t i = 0; i < keys.size(); ++i) {
            auto* buffer = allocator.allocate(values[i].size());
            ASSERT_NE(buffer, nullptr);
            std::memcpy(buffer, values[i].data(), values[i].size());
            ReplicateConfig config;
            config.replica_num = 1;
            if (i != 0) {
                config.group_ids = {(*begin)->manifest.payload_group_id};
                config.data_type =
                    i == 1 ? ObjectDataType::WEIGHT : ObjectDataType::METADATA;
            }
            std::vector<Slice> slices{{buffer, values[i].size()}};
            ASSERT_TRUE(client->Put(keys[i], slices, config));
            allocator.deallocate(buffer, values[i].size());
        }
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(keys.size(), tasks.size());
        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/managed_ssd";
        config.local_buffer_size = 1024 * 1024;
        config.storage_backend_type = file_per_key
                                          ? StorageBackendType::kFilePerKey
                                          : StorageBackendType::kBucket;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = keys.size();
        bucket_config.max_total_size = 1024 * 1024;
        bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
        if (!file_per_key) {
            storage.storage_backend_ =
                std::make_shared<BucketStorageBackend>(config, bucket_config);
        }
        ASSERT_TRUE(storage.storage_backend_->Init());
        const auto baseline = StoredFileBytes(config.storage_filepath);
        if (protected_prefix) {
            for (const auto index : {1, 2, 0}) {
                for (const auto& task : tasks) {
                    if (task.key != keys[index]) continue;
                    std::vector<OffloadTaskItem> single{task};
                    ASSERT_TRUE(storage.OffloadObjects(single));
                }
            }
        } else {
            ASSERT_TRUE(storage.OffloadObjects(tasks));
        }
        const auto populated = StoredFileBytes(config.storage_filepath);
        ASSERT_GT(populated, baseline);
        auto ready = client->CommitWeightImport(
            {.identity = identity,
             .expected_metadata_generation = (*begin)->metadata_generation,
             .manifest = {
                 .manifest_key = manifest_key,
                 .manifest_sha256 = std::string(64, 'a'),
                 .payload_group_id = (*begin)->manifest.payload_group_id,
                 .payload_keys_sha256 =
                     ComputeWeightPayloadKeysSha256({keys[1]}),
                 .payload_count = 1,
                 .logical_bytes = 128}});
        ASSERT_TRUE(ready && *ready);

        auto check_payload = [&] {
            std::string actual(values[1].size(), '\0');
            std::unordered_map<std::string, Slice> read{
                {TenantId::Default().MakeScopedKey(keys[1]),
                 {actual.data(), actual.size()}}};
            ASSERT_TRUE(storage.storage_backend_->BatchLoad(read));
            EXPECT_EQ(values[1], actual);
        };
        ASSERT_NO_FATAL_FAILURE(check_payload());
        auto removed = client->RemoveAll(true);
        ASSERT_TRUE(removed);
        EXPECT_EQ(1, *removed);
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_TRUE(client->Query(keys[1]));
        EXPECT_TRUE(client->Query(manifest_key));
        ASSERT_NO_FATAL_FAILURE(check_payload());
        storage.config_.disk_eviction_high_watermark_ratio = 1e-12;
        storage.config_.disk_eviction_low_watermark_ratio = 0.5e-12;
        if (protected_prefix) {
            uintmax_t logical_bytes = 0;
            for (const auto& entry :
                 fs::recursive_directory_iterator(config.storage_filepath)) {
                if (entry.is_regular_file()) logical_bytes += entry.file_size();
            }
            const auto capacity = static_cast<uint64_t>(
                fs::space(config.storage_filepath).capacity * 0.9);
            // One oldest protected file suffices for the projected target.
            // Repeated heartbeats must still reach the later ordinary orphan.
            storage.config_.disk_eviction_high_watermark_ratio =
                static_cast<double>(logical_bytes - 32) / capacity;
            storage.config_.disk_eviction_low_watermark_ratio =
                static_cast<double>(logical_bytes - 64) / capacity;
        }
        for (int tick = 0; tick < (protected_prefix ? 4 : 1); ++tick) {
            ASSERT_TRUE(storage.Heartbeat());
        }
        if (file_per_key) {
            EXPECT_LT(StoredFileBytes(config.storage_filepath), populated);
            auto ordinary_exists = storage.storage_backend_->IsExist(
                TenantId::Default().MakeScopedKey(keys[0]));
            ASSERT_TRUE(ordinary_exists);
            EXPECT_FALSE(*ordinary_exists);
        } else {
            EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));
        }
        ASSERT_NO_FATAL_FAILURE(check_payload());

        // A mixed bucket must remain intact while managed objects are live.
        // Once the revision is deleted, all its bytes become reclaimable.
        auto deleted = client->DeleteWeightRevision(
            {.identity = identity,
             .expected_metadata_generation = (*ready)->metadata_generation});
        ASSERT_TRUE(deleted && *deleted);
        EXPECT_FALSE(client->Query(keys[1]));
        EXPECT_FALSE(client->Query(manifest_key));
        storage.config_.disk_eviction_high_watermark_ratio = 1e-12;
        storage.config_.disk_eviction_low_watermark_ratio = 0.5e-12;
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunDeferredHeartbeatTailScenario() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = created.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));
        void* buffer = allocator.allocate(128);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 't', 128);
        std::vector<Slice> slices{{buffer, 128}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        ASSERT_TRUE(client->Put("heartbeat-tail", slices, replicate));

        auto config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/heartbeat_tail";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 10;
        bucket_config.flush_partial_buckets = false;
        auto backend =
            std::make_shared<BucketStorageBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(storage.RegisterLocalMemory());
        storage.enable_offloading_ = true;
        ASSERT_TRUE(storage.Heartbeat());
        ASSERT_EQ(1u, storage.deferred_task_by_storage_key_.size());
        EXPECT_EQ(1u, backend->UngroupedOffloadingObjectsSize());
        std::vector<OffloadTaskItem> fresh;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, fresh));
        ASSERT_TRUE(fresh.empty());

        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_TRUE(storage.deferred_task_by_storage_key_.empty());
        EXPECT_EQ(0u, backend->UngroupedOffloadingObjectsSize());
        auto query = client->Query("heartbeat-tail");
        ASSERT_TRUE(query);
        EXPECT_EQ(1u,
                  std::count_if(query->replicas.begin(), query->replicas.end(),
                                [](const auto& replica) {
                                    return replica.is_local_disk_replica();
                                }));
        std::vector<OffloadTaskItem> remaining;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, remaining));
        EXPECT_TRUE(remaining.empty());
        EXPECT_TRUE(client->Upsert("heartbeat-tail", slices, replicate));
    }

    // The primary SSD offload reads its source through FileStorage's own
    // query, which must not count as a foreground read on the master
    // (refresh_disk_on_evict); a later client query does.
    void RunPrimaryOffloadLeavesUserReadUnmarkedScenario() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        test::MasterServiceTestPeer peer(
            master.service()->GetMasterServiceForTest());
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = created.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));
        void* buffer = allocator.allocate(128);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'u', 128);
        std::vector<Slice> slices{{buffer, 128}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        const std::string key = "offload-not-user-read";
        ASSERT_TRUE(client->Put(key, slices, replicate));
        ASSERT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(false));

        auto config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/offload_not_user_read";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 10;
        bucket_config.flush_partial_buckets = false;
        auto backend =
            std::make_shared<BucketStorageBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(storage.RegisterLocalMemory());
        storage.enable_offloading_ = true;
        // The first tick defers the lone key; the second writes it.
        ASSERT_TRUE(storage.Heartbeat());
        ASSERT_TRUE(storage.Heartbeat());
        ASSERT_TRUE(storage.deferred_task_by_storage_key_.empty());

        EXPECT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(false))
            << "the primary offload's source query counted as a user read";

        // Control: a client read through the ordinary query marks it.
        auto query = client->Query(key);
        ASSERT_TRUE(query);
        EXPECT_EQ(1u,
                  std::count_if(query->replicas.begin(), query->replicas.end(),
                                [](const auto& replica) {
                                    return replica.is_local_disk_replica();
                                }))
            << "the offload did not land";
        EXPECT_EQ(peer.UserReadSincePutForTesting(key),
                  std::optional<bool>(true));
    }

    void RunDeferredOffloadFailureScenario(bool capacity_limit) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client_result =
            Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                           master.master_address());
        ASSERT_TRUE(client_result.has_value());
        auto client = client_result.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        ReplicateConfig replicate;
        replicate.replica_num = 1;
        constexpr size_t kValueSize = 128;
        void* buffer = allocator.allocate(kValueSize);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'a', kValueSize);
        std::vector<Slice> slices{{buffer, kValueSize}};
        for (size_t i = 0; i < 5; ++i) {
            ASSERT_TRUE(client->Put("deferred_" + std::to_string(i), slices,
                                    replicate));
        }
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(tasks.size(), 5u);

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/deferred_failure";
        config.local_buffer_size = 1024 * 1024;
        // Two-key buckets: the first fits, the second exceeds capacity, and
        // the final key is deferred before either write starts.
        config.total_keys_limit = 2;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 2;
        bucket_config.flush_partial_buckets = false;
        std::shared_ptr<BucketStorageBackend> backend;
        if (capacity_limit) {
            backend =
                std::make_shared<BucketStorageBackend>(config, bucket_config);
        } else {
            backend = std::make_shared<ConcurrentOffloadBackend>(
                config, bucket_config, std::unordered_set<std::string>{}, true);
        }
        file_storage.storage_backend_ = backend;
        file_storage.enable_offloading_ = true;
        ASSERT_TRUE(backend->Init());

        // Carry one real master task across a heartbeat boundary first.
        ASSERT_TRUE(file_storage.OffloadObjects({tasks.front()}));
        ASSERT_EQ(file_storage.deferred_task_by_storage_key_.size(), 1u);
        ASSERT_EQ(backend->UngroupedOffloadingObjectsSize(), 1u);
        auto blocked = client->Upsert(tasks.front().key, slices, replicate);
        ASSERT_FALSE(blocked.has_value());
        EXPECT_EQ(blocked.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);

        auto result = file_storage.OffloadObjects(
            std::vector<OffloadTaskItem>(tasks.begin() + 1, tasks.end()));
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), capacity_limit ? ErrorCode::KEYS_ULTRA_LIMIT
                                                 : ErrorCode::FILE_WRITE_FAIL);
        EXPECT_EQ(file_storage.enable_offloading_, !capacity_limit);
        EXPECT_EQ(file_storage.deferred_task_by_storage_key_.size(),
                  capacity_limit ? 0u : 1u);
        EXPECT_EQ(backend->UngroupedOffloadingObjectsSize(),
                  capacity_limit ? 0u : 1u);

        size_t persisted_count = 0;
        for (const auto& task : tasks) {
            const auto storage_key =
                TenantId(task.tenant_id).MakeScopedKey(task.key);
            auto exists = backend->IsExist(storage_key);
            ASSERT_TRUE(exists.has_value());
            persisted_count += exists.value();
            // A transient write error must keep the tail pinned for retry;
            // a capacity shutdown must release every task immediately.
            auto overwritten = client->Upsert(task.key, slices, replicate);
            if (file_storage.deferred_task_by_storage_key_.count(storage_key)) {
                ASSERT_FALSE(overwritten.has_value());
                EXPECT_EQ(overwritten.error(),
                          ErrorCode::OBJECT_HAS_REPLICATION_TASK);
            } else {
                EXPECT_TRUE(overwritten.has_value()) << task.key;
            }
        }
        EXPECT_EQ(persisted_count, capacity_limit ? 2u : 0u);
        allocator.deallocate(buffer, kValueSize);
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    // A primary offload of a key whose SSD backup on this store is still
    // being registered (the backup write keeps the key reserved meanwhile).
    // The primary task must be kept and retried, not NACKed: PR #6 review
    // r4797796180. Each mode drives real OffloadObjects calls against an
    // in-process master from inside the backup's registration.
    enum class BusyMode {
        kRetriedAfterRegistration,  // retry after the backup resolves
        kTailCarryKeepsBudget,      // retries interleave with tail carries
        kRetryLimit,                // still busy after the last retry
        kTimeBudget,                // budget runs out between calls
        kDrain,                     // a drain releases the held task
        // Times come from when a bucket is written, not from the start of
        // the call (another bucket of the same call can take long):
        kSlowCallRecordsBusyTime,  // first busy late in a long call
        kDeadlineWithinCall,       // budget runs out during a call
    };
    void RunBusyPrimaryScenario(BusyMode mode) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created.has_value());
        auto client = created.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        const std::string key = "busy-primary";
        constexpr size_t kValueSize = 128;
        void* buffer = allocator.allocate(kValueSize);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'p', kValueSize);
        std::vector<Slice> slices{{buffer, kValueSize}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        ASSERT_TRUE(client->Put(key, slices, replicate));
        // A second key, written in its own bucket, for the timing modes.
        const bool timing = mode == BusyMode::kSlowCallRecordsBusyTime ||
                            mode == BusyMode::kDeadlineWithinCall;
        if (timing) {
            ASSERT_TRUE(client->Put("busy-other", slices, replicate));
        }
        std::vector<OffloadTaskItem> drained;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, drained));
        ASSERT_EQ(drained.size(), timing ? 2u : 1u);
        std::vector<OffloadTaskItem> tasks, other_tasks;
        for (const auto& task : drained) {
            (task.key == key ? tasks : other_tasks).push_back(task);
        }
        ASSERT_EQ(tasks.size(), 1u);
        const auto storage_key =
            TenantId(tasks[0].tenant_id).MakeScopedKey(tasks[0].key);

        auto config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/busy_primary";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = timing ? 1 : 10;
        bucket_config.flush_partial_buckets =
            mode != BusyMode::kTailCarryKeepsBudget;
        auto backend =
            std::make_shared<RecordingOffloadBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        storage.enable_offloading_ = true;
        if (mode == BusyMode::kTimeBudget || timing) {
            storage.busy_offload_budget_ = std::chrono::milliseconds(50);
        }
        // Makes the first bucket written after it is set take 80 ms.
        auto slow_first_bucket = [&] {
            backend->SetBeforeCommitHookForTest([fired = false]() mutable {
                if (fired) return;
                fired = true;
                std::this_thread::sleep_for(std::chrono::milliseconds(80));
            });
        };

        // The master still holds the offload task (it was not NACKed) while
        // an overwrite of the key is refused.
        auto task_held = [&] {
            auto upsert = client->Upsert(key, slices, replicate);
            return !upsert.has_value() &&
                   upsert.error() == ErrorCode::OBJECT_HAS_REPLICATION_TASK;
        };
        auto disk_replicas = [&] {
            auto query = client->Query(key);
            EXPECT_TRUE(query.has_value());
            if (!query) return size_t{0};
            return static_cast<size_t>(std::count_if(
                query->replicas.begin(), query->replicas.end(),
                [](const auto& r) { return r.is_local_disk_replica(); }));
        };
        auto busy_retries = [&]() -> std::optional<uint32_t> {
            auto it = storage.busy_offloads_.find(storage_key);
            if (it == storage.busy_offloads_.end()) return std::nullopt;
            return it->second.retries;
        };

        // The backup of the key, registering while the primary runs.
        std::string backup_bytes(kValueSize, 'b');
        std::unordered_map<std::string, std::vector<Slice>> backup_batch{
            {storage_key, {Slice{backup_bytes.data(), backup_bytes.size()}}}};
        auto during_registration = [&] {
            switch (mode) {
                case BusyMode::kRetriedAfterRegistration:
                    ASSERT_TRUE(storage.OffloadObjects(tasks));
                    EXPECT_EQ(busy_retries(), std::optional<uint32_t>(0));
                    EXPECT_TRUE(task_held());
                    EXPECT_EQ(disk_replicas(), 0u);
                    break;
                case BusyMode::kTailCarryKeepsBudget:
                    // Call 1 pools the key as a tail; call 2 re-emits it and
                    // finds it busy. From then on each retry first pools it
                    // again (no attempt, no count) and then re-emits it.
                    ASSERT_TRUE(storage.OffloadObjects(tasks));
                    EXPECT_EQ(busy_retries(), std::nullopt);
                    EXPECT_EQ(storage.deferred_task_by_storage_key_.size(), 1u);
                    for (uint32_t retry = 0; retry < 3; ++retry) {
                        ASSERT_TRUE(storage.OffloadObjects({}));
                        EXPECT_EQ(busy_retries(),
                                  std::optional<uint32_t>(retry));
                        ASSERT_TRUE(storage.OffloadObjects({}));
                        EXPECT_EQ(busy_retries(),
                                  std::optional<uint32_t>(retry));
                        EXPECT_EQ(storage.deferred_task_by_storage_key_.size(),
                                  1u);
                        EXPECT_EQ(backend->UngroupedOffloadingObjectsSize(),
                                  1u);
                        EXPECT_TRUE(task_held());
                    }
                    // Busy at the third retry: given up, nothing kept.
                    ASSERT_TRUE(storage.OffloadObjects({}));
                    EXPECT_EQ(busy_retries(), std::nullopt);
                    EXPECT_TRUE(storage.deferred_task_by_storage_key_.empty());
                    EXPECT_EQ(backend->UngroupedOffloadingObjectsSize(), 0u);
                    break;
                case BusyMode::kRetryLimit:
                    ASSERT_TRUE(storage.OffloadObjects(tasks));
                    for (uint32_t retry = 1; retry < 3; ++retry) {
                        ASSERT_TRUE(storage.OffloadObjects({}));
                        EXPECT_EQ(busy_retries(),
                                  std::optional<uint32_t>(retry));
                        EXPECT_TRUE(task_held());
                    }
                    ASSERT_TRUE(storage.OffloadObjects({}));
                    EXPECT_EQ(busy_retries(), std::nullopt);
                    break;
                case BusyMode::kTimeBudget:
                    ASSERT_TRUE(storage.OffloadObjects(tasks));
                    EXPECT_EQ(busy_retries(), std::optional<uint32_t>(0));
                    std::this_thread::sleep_for(std::chrono::milliseconds(80));
                    // Given up at the start of the call, before any attempt.
                    ASSERT_TRUE(storage.OffloadObjects({}));
                    EXPECT_EQ(busy_retries(), std::nullopt);
                    break;
                case BusyMode::kDrain:
                    ASSERT_TRUE(storage.OffloadObjects(tasks));
                    EXPECT_EQ(busy_retries(), std::optional<uint32_t>(0));
                    storage.draining_.store(true);
                    ASSERT_TRUE(storage.Heartbeat());
                    EXPECT_TRUE(storage.busy_offloads_.empty());
                    // Drain remains latched; PR9 retries actual SSD unmount.
                    break;
                case BusyMode::kSlowCallRecordsBusyTime: {
                    // Whichever bucket goes first takes 80 ms, beyond the
                    // 50 ms budget, before the key is found busy: its budget
                    // starts then, and the retry right after this call runs.
                    slow_first_bucket();
                    auto both = tasks;
                    both.insert(both.end(), other_tasks.begin(),
                                other_tasks.end());
                    ASSERT_TRUE(storage.OffloadObjects(both));
                    backend->SetBeforeCommitHookForTest(nullptr);
                    EXPECT_EQ(busy_retries(), std::optional<uint32_t>(0));
                    break;
                }
                case BusyMode::kDeadlineWithinCall:
                    ASSERT_TRUE(storage.OffloadObjects(tasks));
                    EXPECT_EQ(busy_retries(), std::optional<uint32_t>(0));
                    // In budget when the next call starts, out of it when
                    // the key's bucket comes up (another bucket of the call
                    // took the time): given up before being written again.
                    backend->written.clear();
                    storage.offload_bucket_hook_for_test_ =
                        [&](const std::vector<std::string>& keys) {
                            if (std::find(keys.begin(), keys.end(),
                                          storage_key) != keys.end()) {
                                std::this_thread::sleep_for(
                                    std::chrono::milliseconds(80));
                            }
                        };
                    ASSERT_TRUE(storage.OffloadObjects(other_tasks));
                    storage.offload_bucket_hook_for_test_ = nullptr;
                    for (const auto& keys : backend->written) {
                        EXPECT_EQ(
                            std::find(keys.begin(), keys.end(), storage_key),
                            keys.end())
                            << "the expired retry reached the backend";
                    }
                    // Given up; the checks after the backup resolves see the
                    // task released.
                    EXPECT_EQ(busy_retries(), std::nullopt);
                    break;
            }
        };
        ASSERT_TRUE(
            backend
                ->BatchOffloadBackup(backup_batch,
                                     [&](const std::vector<std::string>&,
                                         std::vector<StorageObjectMetadata>&) {
                                         during_registration();
                                         return ErrorCode::OK;
                                     })
                .has_value());

        // The backup resolved and released the key. No new master task.
        std::vector<OffloadTaskItem> none;
        auto heartbeat = client->OffloadObjectHeartbeat(true, none);
        if (mode == BusyMode::kDrain) {
            ASSERT_FALSE(heartbeat);
            EXPECT_EQ(heartbeat.error(), ErrorCode::SEGMENT_NOT_FOUND);
        } else {
            ASSERT_TRUE(heartbeat);
        }
        EXPECT_TRUE(none.empty());
        ASSERT_TRUE(storage.OffloadObjects({}));
        EXPECT_TRUE(storage.busy_offloads_.empty());
        EXPECT_TRUE(storage.deferred_task_by_storage_key_.empty());
        std::string stored(kValueSize, '\0');
        std::unordered_map<std::string, Slice> read{
            {storage_key, {stored.data(), stored.size()}}};
        ASSERT_TRUE(backend->BatchLoad(read));
        if (mode == BusyMode::kRetriedAfterRegistration ||
            mode == BusyMode::kSlowCallRecordsBusyTime) {
            // The retry took the key over as this store's primary copy.
            EXPECT_EQ(stored, std::string(kValueSize, 'p'));
            EXPECT_EQ(disk_replicas(), 1u);
        } else {
            // Given up: the master released the task; the backup stays.
            EXPECT_EQ(stored, backup_bytes);
            EXPECT_EQ(disk_replicas(), 0u);
        }
        EXPECT_FALSE(task_held());
        allocator.deallocate(buffer, kValueSize);
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunSkippedOffloadScenario(
        size_t duplicate_count, bool fail_write,
        StorageBackendType backend_type = StorageBackendType::kBucket) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client_result =
            Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                           master.master_address());
        ASSERT_TRUE(client_result.has_value());
        auto client = client_result.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        const std::vector<std::string> keys = {"duplicate_key", "other_key"};
        std::vector<std::string> values = {std::string(128, 'a'),
                                           std::string(128, 'b')};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        for (size_t i = 0; i < keys.size(); ++i) {
            void* buffer = allocator.allocate(values[i].size());
            ASSERT_NE(buffer, nullptr);
            std::memcpy(buffer, values[i].data(), values[i].size());
            std::vector<Slice> slices{{buffer, values[i].size()}};
            ASSERT_TRUE(client->Put(keys[i], slices, replicate));
            allocator.deallocate(buffer, values[i].size());
        }
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(tasks.size(), keys.size());
        void* overwrite_buffer = allocator.allocate(values.front().size());
        ASSERT_NE(overwrite_buffer, nullptr);
        std::memset(overwrite_buffer, 'c', values.front().size());
        std::vector<Slice> overwrite{{overwrite_buffer, values.front().size()}};
        for (const auto& key : keys) {
            auto blocked = client->Upsert(key, overwrite, replicate);
            ASSERT_FALSE(blocked.has_value());
            ASSERT_EQ(blocked.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);
        }

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = backend_type;
        config.storage_filepath = data_path + "/skipped_ssd";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = keys.size();
        std::unordered_set<std::string> duplicates;
        for (size_t i = 0; i < duplicate_count; ++i) {
            duplicates.insert(TenantId::Default().MakeScopedKey(keys[i]));
        }
        if (backend_type == StorageBackendType::kBucket) {
            file_storage.storage_backend_ =
                std::make_shared<ConcurrentOffloadBackend>(
                    config, bucket_config, std::move(duplicates), fail_write);
        } else {
            // File-per-key also returns success for a partially written batch
            // and omits failed keys from its completion callback.
            file_storage.storage_backend_->SetTestFailurePredicate(
                [duplicates](const std::string& key) {
                    return duplicates.count(key) != 0;
                });
        }
        auto backend = file_storage.storage_backend_;
        ASSERT_TRUE(backend->Init());
        auto result = file_storage.OffloadObjects(tasks);
        if (fail_write) {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::FILE_WRITE_FAIL);
        } else {
            ASSERT_TRUE(result.has_value());
        }

        for (size_t i = 0; i < keys.size(); ++i) {
            const auto storage_key = TenantId::Default().MakeScopedKey(keys[i]);
            const bool persisted = backend_type == StorageBackendType::kBucket
                                       ? !fail_write || i < duplicate_count
                                       : i >= duplicate_count;
            auto exists = backend->IsExist(storage_key);
            ASSERT_TRUE(exists.has_value());
            EXPECT_EQ(exists.value(), persisted);
            if (persisted) {
                std::string actual(values[i].size(), '\0');
                std::unordered_map<std::string, Slice> read{
                    {storage_key, {actual.data(), actual.size()}}};
                ASSERT_TRUE(backend->BatchLoad(read));
                EXPECT_EQ(actual, values[i]);
            }
            auto query = client->Query(keys[i]);
            ASSERT_TRUE(query.has_value());
            size_t disk_replicas = 0;
            for (const auto& replica : query->replicas) {
                disk_replicas += replica.is_local_disk_replica();
            }
            // Only newly committed keys may register a disk replica. A skip
            // is a NACK, never a success with a fabricated bucket descriptor.
            EXPECT_EQ(disk_replicas,
                      (!fail_write && i >= duplicate_count) ? 1u : 0u);
            // Upsert is blocked both by an in-flight offload marker and by a
            // retained source reference. It must become available immediately,
            // without waiting for the offload task timeout.
            auto overwritten = client->Upsert(keys[i], overwrite, replicate);
            EXPECT_TRUE(overwritten.has_value())
                << keys[i] << ": " << toString(overwritten.error());
        }
        allocator.deallocate(overwrite_buffer, values.front().size());
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void SetUp() override {
        google::InitGoogleLogging("FileStorageTest");
        FLAGS_logtostderr = true;
        UnsetEnv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR");
        UnsetEnv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH");
        UnsetEnv("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES");
        UnsetEnv("MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_SCANMETA_ITERATOR_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS");
        UnsetEnv("MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS");
        UnsetEnv("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS");
        UnsetEnv("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS");
        UnsetEnv("MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION");
        UnsetEnv("MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_OFFLOAD_USE_URING");
        UnsetEnv("MOONCAKE_USE_URING");
        UnsetEnv("MOONCAKE_DISTRIBUTED_FS_TYPE");
        UnsetEnv("MOONCAKE_DFS_FS_ADAPTER");
        UnsetEnv("MOONCAKE_DISTRIBUTED_ROOT_DIR");
        UnsetEnv("MOONCAKE_DFS_ROOT_DIR");
        data_path = (std::filesystem::current_path() / "file_storage_test_data")
                        .string();
        fs::create_directories(data_path);
        for (const auto& entry : fs::directory_iterator(data_path)) {
            std::error_code ec;
            if (entry.is_regular_file()) {
                fs::remove(entry.path(), ec);
            } else if (entry.is_directory()) {
                fs::remove_all(entry.path(), ec);
            }
        }
    }

    tl::expected<void, ErrorCode> FileStorageBatchOffload(
        FileStorage& fileStorage, std::vector<std::string>& keys,
        std::vector<int64_t>& sizes,
        std::unordered_map<std::string, std::string>& batch_data) {
        std::vector<int64_t> buckets;
        return BatchOffloadUtil(*fileStorage.storage_backend_, keys, sizes,
                                batch_data, buckets);
    }

    tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
    FileStorageAllocateBatch(FileStorage& fileStorage,
                             const std::vector<std::string>& keys,
                             const std::vector<int64_t>& sizes) {
        return fileStorage.AllocateBatch(keys, sizes,
                                         *fileStorage.client_buffer_allocator_);
    }

    void RunOrdinaryRestoreCapacityRecovery(bool refresh) {
        constexpr size_t kValueSize = 16 * 1024;
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + (refresh ? "/refresh" : "/plain");
        config.storage_backend_type = StorageBackendType::kBucket;
        config.local_buffer_size = 4 * kValueSize;
        config.use_uring = false;
        config.client_buffer_gc_ttl_ms = 60000;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, nullptr, "localhost:9003");
        BucketBackendConfig bucket_config;
        bucket_config.eviction_policy = BucketEvictionPolicy::LRU;
        auto backend =
            std::make_shared<BucketStorageBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());  // No background workers or automatic GC.

        const std::vector<std::string> keys = {"a", "b", "c", "d"};
        std::vector<std::string> values(keys.size(),
                                        std::string(kValueSize, '\0'));
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (size_t i = 0; i < keys.size(); ++i) {
            for (size_t j = 0; j < kValueSize; ++j) {
                values[i][j] = static_cast<char>((i + j) % 251);
            }
            batch.emplace(keys[i],
                          std::vector<Slice>{{values[i].data(), kValueSize}});
        }
        ASSERT_TRUE(backend->BatchOffload(batch, nullptr));

        // A live restore retains three quarters of the ordinary arena.
        auto held = storage.BatchGet({"a", "b", "c"},
                                     {kValueSize, kValueSize, kValueSize});
        ASSERT_TRUE(held);
        ASSERT_EQ(held->pointers.size(), 3u);
        if (refresh) EXPECT_EQ(backend->RefreshKeys(keys), keys.size());

        // One allocation fits, the second does not. Failure must give back
        // that partial allocation without reclaiming the live restore.
        auto failed = storage.BatchGet({"a", "d"}, {kValueSize, kValueSize});
        ASSERT_FALSE(failed);
        EXPECT_EQ(failed.error(), ErrorCode::BUFFER_OVERFLOW);
        for (size_t i = 0; i < held->pointers.size(); ++i) {
            EXPECT_EQ(std::string(reinterpret_cast<char*>(held->pointers[i]),
                                  kValueSize),
                      values[i]);
        }
        EXPECT_TRUE(storage.ReleaseBuffer(held->batch_id));
        EXPECT_FALSE(storage.ReleaseBuffer(held->batch_id));
        if (refresh) EXPECT_EQ(backend->RefreshKeys(keys), keys.size());

        // Filling the whole arena proves both the failed partial allocation
        // and the released live batch were reclaimed, with or without refresh.
        auto recovered = storage.BatchGet(
            keys, std::vector<int64_t>(keys.size(), kValueSize));
        ASSERT_TRUE(recovered);
        ASSERT_EQ(recovered->pointers.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_EQ(
                std::string(reinterpret_cast<char*>(recovered->pointers[i]),
                            kValueSize),
                values[i]);
        }
        EXPECT_TRUE(storage.ReleaseBuffer(recovered->batch_id));
    }

    void SetPinnedRestoreArena(FileStorage& fileStorage, void* address,
                               size_t size) {
        fileStorage.pinned_restore_arena_allocator_ =
            ClientBufferAllocator::create(address, size);
    }

    tl::expected<void, ErrorCode> FileStorageBatchLoad(
        FileStorage& fileStorage,
        std::unordered_map<std::string, Slice>& batch_object) {
        return fileStorage.BatchLoad(batch_object);
    }

    tl::expected<bool, ErrorCode> FileStorageIsEnableOffloading(
        FileStorage& fileStorage) {
        return fileStorage.IsEnableOffloading();
    }

    bool FileStorageUsesDfsControlPlane(const FileStorage& file_storage) {
        return file_storage.config_.enable_dfs;
    }

    tl::expected<void, ErrorCode> FileStorageNotifyEvictedDiskReplicas(
        FileStorage& fileStorage,
        const std::vector<std::string>& evicted_keys) {
        return fileStorage.NotifyEvictedDiskReplicas(evicted_keys);
    }

    tl::expected<void, ErrorCode> FileStorageGroupOffloadingKeysByBucket(
        FileStorage& fileStorage,
        const std::unordered_map<std::string, int64_t>& offloading_objects,
        std::vector<std::vector<std::string>>& buckets_keys,
        std::vector<std::string>* deferred_keys = nullptr) {
        auto bucket_backend = std::dynamic_pointer_cast<BucketStorageBackend>(
            fileStorage.storage_backend_);
        if (!bucket_backend) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return bucket_backend->AllocateOffloadingBuckets(
            offloading_objects, buckets_keys, deferred_keys);
    }

    tl::expected<void, ErrorCode> FileStorageOffloadObjects(
        FileStorage& fileStorage,
        const std::vector<OffloadTaskItem>& offloading_objects) {
        return fileStorage.OffloadObjects(offloading_objects);
    }

    std::unordered_map<std::string, OffloadTaskItem>
    GetDeferredTaskByStorageKey(FileStorage& fileStorage) {
        return fileStorage.deferred_task_by_storage_key_;
    }

    static void FileStoragePartitionUnbucketedTasks(
        const std::unordered_map<std::string, OffloadTaskItem>&
            task_by_storage_key,
        const std::unordered_set<std::string>& all_bucket_keys,
        const std::vector<std::string>& deferred_keys,
        const std::unordered_map<std::string, OffloadTaskItem>&
            previously_carried,
        const std::unordered_set<std::string>& redrained_carried_keys,
        std::vector<OffloadTaskItem>& failed_tasks,
        std::unordered_map<std::string, OffloadTaskItem>& carried_tasks) {
        FileStorage::PartitionUnbucketedTasks(
            task_by_storage_key, all_bucket_keys, deferred_keys,
            previously_carried, redrained_carried_keys, failed_tasks,
            carried_tasks);
    }

    size_t GetUngroupedOffloadingObjectsSize(FileStorage& fileStorage) {
        auto bucket_backend = std::dynamic_pointer_cast<BucketStorageBackend>(
            fileStorage.storage_backend_);
        if (!bucket_backend) {
            return 0;
        }
        return bucket_backend->UngroupedOffloadingObjectsSize();
    }

    // Static funnel to the private FileStorage::IsPerBucketSoftOffloadError.
    // FileStorageTest is friended; TEST_F-generated subclasses are not.
    static bool CallIsPerBucketSoftOffloadError(ErrorCode error) {
        return FileStorage::IsPerBucketSoftOffloadError(error);
    }

    // Funnel to the private FileStorage::Heartbeat, for the drain tests.
    static tl::expected<void, ErrorCode> FileStorageHeartbeat(
        FileStorage& fileStorage) {
        return fileStorage.Heartbeat();
    }
    static void SetRescanDoneHook(FileStorage& fs, std::function<void()> hook) {
        fs.test_rescan_done_hook_ = std::move(hook);
    }
    static void SetRescanExitHook(FileStorage& fs, std::function<void()> hook) {
        fs.test_rescan_exit_hook_ = std::move(hook);
    }
    static void WaitRescan(FileStorage& fs) {
        if (fs.rescan_future_.valid()) fs.rescan_future_.wait();
    }
    static bool ResyncPending(FileStorage& fs) {
        return fs.MetadataResyncPending();
    }
    // Heartbeat-thread wait, and the state its predicate reads.
    static void WaitForNextHeartbeat(FileStorage& fs) {
        fs.WaitForNextHeartbeat();
    }
    static void WakeHeartbeat(FileStorage& fs) { fs.WakeHeartbeat(); }
    static void SetHeartbeatRunning(FileStorage& fs, bool v) {
        fs.heartbeat_running_.store(v);
    }
    static void SetFenceState(FileStorage& fs, bool fenced, bool draining) {
        fs.disk_fenced_.store(fenced);
        fs.draining_.store(draining);
    }
    static bool HeartbeatWakePending(FileStorage& fs) {
        std::lock_guard<std::mutex> lock(fs.heartbeat_wake_mutex_);
        return fs.heartbeat_wake_;
    }
    static std::shared_ptr<BucketStorageBackend> BucketBackend(
        FileStorage& fs) {
        return std::dynamic_pointer_cast<BucketStorageBackend>(
            fs.storage_backend_);
    }
    static void SetPinCapAfterListHook(FileStorage& fs,
                                       std::function<void()> hook) {
        fs.test_pin_cap_after_list_hook_ = std::move(hook);
    }
    static void SetAfterBeginReregEpochHook(FileStorage& fs,
                                            std::function<void()> hook) {
        fs.test_after_begin_rereg_epoch_hook_ = std::move(hook);
    }
    static void SetBeforeEnsureRescanHook(FileStorage& fs,
                                          std::function<void()> hook) {
        fs.test_before_ensure_rescan_hook_ = std::move(hook);
    }
    static void SetAfterReportBatchHook(FileStorage& fs,
                                        std::function<void(int)> hook) {
        fs.test_after_report_batch_hook_ = std::move(hook);
    }
    static void SetMountLocalDiskOverride(
        FileStorage& fs,
        std::function<tl::expected<void, ErrorCode>(bool)> fn) {
        fs.test_mount_local_disk_override_ = std::move(fn);
    }
    static void SetBeforeAsyncLaunchHook(FileStorage& fs,
                                         std::function<void()> hook) {
        fs.test_before_async_launch_hook_ = std::move(hook);
    }
    static void ConfigurePinCapForTest(FileStorage& fs, int64_t capacity_bytes,
                                       double high_ratio, double low_ratio) {
        fs.backup_config_.enabled = true;
        fs.backup_config_.capacity_bytes = capacity_bytes;
        fs.backup_config_.pin_high_ratio = high_ratio;
        fs.backup_config_.pin_low_ratio = low_ratio;
    }

    // Drives the drain-vs-heartbeat interleaving deterministically: a
    // heartbeat tick that has already passed its entry draining_ check parks
    // on offloading_mutex_, a drain runs, and the parked tick resumes only
    // around the drain's own critical section. The fixture holds the mutex
    // as the scheduler while both threads are launched, so the tick is
    // provably not inside its RPC section when the drain latches. After the
    // release the two race for the lock; the postcondition (segment
    // deregistered, never re-mounted) must hold in both wake orders, so the
    // assertions do not depend on the schedule. Without the drain taking
    // offloading_mutex_, the parked tick would resume after the drain
    // finished, get SEGMENT_NOT_FOUND, and re-mount the segment.
    tl::expected<void, ErrorCode> DrainWhileHeartbeatTickParked(
        FileStorage& fileStorage) {
        // The parked tick may win the lock and run a full pass, which is
        // only supported on an initialized backend (Init() is also what
        // starts the heartbeat thread in production).
        EXPECT_TRUE(fileStorage.storage_backend_->Init());
        tl::expected<void, ErrorCode> drain_result =
            tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        std::thread heartbeat_thread;
        std::thread drain_thread;
        {
            MutexLocker scheduler(&fileStorage.offloading_mutex_);
            heartbeat_thread =
                std::thread([&fileStorage] { fileStorage.Heartbeat(); });
            // Let the tick pass the entry check and park on the mutex we
            // hold. The assertions do not depend on it parking -- a tick
            // that has not reached the lock is caught by the entry check
            // instead -- the pause just pins the adversarial schedule.
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            drain_thread = std::thread([&fileStorage, &drain_result] {
                drain_result = fileStorage.DrainLocalDiskSegment(0);
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        heartbeat_thread.join();
        drain_thread.join();
        return drain_result;
    }

    static bool IsDraining(FileStorage& fileStorage) {
        return fileStorage.draining_.load();
    }

    static void InjectDiskError(FileStorage& fileStorage, int err,
                                const char* op) {
        fileStorage.OnDiskError(err, op);
    }

    static bool IsDiskFenced(FileStorage& fileStorage) {
        return fileStorage.disk_fenced_.load();
    }

    static int CheckFilesystemOf(FileStorage& fileStorage, bool sync_first) {
        return fileStorage.CheckFilesystem(sync_first);
    }

    static void SetDiskProbe(FileStorage& fileStorage,
                             std::function<int()> probe) {
        fileStorage.test_disk_probe_ = std::move(probe);
    }

    // One real probe of the storage's single root; with `keep_fd`, its
    // file is handed over open.
    static int ProbeDiskOnceOf(FileStorage& fileStorage,
                               int* keep_fd = nullptr) {
        return FileStorage::ProbeDiskOnce(fileStorage.disk_roots_.at(0),
                                          keep_fd);
    }

    // Physical byte offset of the first extent of `fd`, if FIEMAP knows it.
    static std::optional<uint64_t> FirstPhysicalOffset(int fd) {
        alignas(struct fiemap) char
            buf[sizeof(struct fiemap) + sizeof(struct fiemap_extent)] = {};
        auto* map = reinterpret_cast<struct fiemap*>(buf);
        map->fm_length = ~0ULL;
        map->fm_flags = FIEMAP_FLAG_SYNC;
        map->fm_extent_count = 1;
        if (::ioctl(fd, FS_IOC_FIEMAP, map) != 0 ||
            map->fm_mapped_extents == 0) {
            return std::nullopt;
        }
        return map->fm_extents[0].fe_physical;
    }

    // A storage on a live directory whose disk probe is `probe`, with the
    // probe calls counted in `calls`.
    std::unique_ptr<FileStorage> ProbedStorage(const std::string& dir,
                                               std::function<int(int)> probe,
                                               std::atomic<int>& calls) {
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/" + dir;
        fs::create_directories(config.storage_filepath);
        auto storage =
            std::make_unique<FileStorage>(config, nullptr, "localhost:9004");
        SetDiskProbe(*storage, [probe, &calls] { return probe(++calls); });
        return storage;
    }

    static std::vector<int> DiskRootFds(FileStorage& fileStorage) {
        std::vector<int> fds;
        for (const auto& root : fileStorage.disk_roots_) {
            fds.push_back(root.fd);
        }
        return fds;
    }

    static tl::expected<void, ErrorCode> InitStorageBackend(
        FileStorage& fileStorage) {
        return fileStorage.storage_backend_->Init();
    }

    static void DropHeldDiskRootFds(FileStorage& fileStorage) {
        for (auto& root : fileStorage.disk_roots_) {
            if (root.fd >= 0) ::close(root.fd);
            root.fd = -1;
        }
    }

    // Combined PR5 busy retention + PR9 fencing: one carry item may also
    // have busy budget metadata. The fence must NACK it only once.
    void RunFenceBusyCarryRecreationScenario() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        auto& service = master.service()->GetMasterServiceForTest();
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> c_segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        std::unique_ptr<void, decltype(&std::free)> d_segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(c_segment, nullptr);
        ASSERT_NE(d_segment, nullptr);
        SimpleAllocator c_allocator(kSegmentSize), d_allocator(kSegmentSize);
        const auto c_endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        const auto d_endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto c_created =
            Client::Create(c_endpoint, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        auto d_created =
            Client::Create(d_endpoint, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(c_created);
        ASSERT_TRUE(d_created);
        auto c = *c_created;
        auto d = *d_created;
        ASSERT_TRUE(c->MountSegment(c_segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(d->MountSegment(d_segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(c->RegisterLocalMemory(c_allocator.getBase(), kSegmentSize,
                                           "cpu:0", false, false));
        ASSERT_TRUE(d->RegisterLocalMemory(d_allocator.getBase(), kSegmentSize,
                                           "cpu:0", false, false));
        ASSERT_TRUE(c->MountLocalDiskSegment(true));
        ASSERT_TRUE(d->MountLocalDiskSegment(true));
        void* c_data = c_allocator.allocate(128);
        void* d_data = d_allocator.allocate(128);
        ASSERT_NE(c_data, nullptr);
        ASSERT_NE(d_data, nullptr);
        std::memset(c_data, 'c', 128);
        std::memset(d_data, 'd', 128);
        const std::string key = "fence_busy_carry_recreated";
        ReplicateConfig config_c;
        config_c.replica_num = 1;
        config_c.preferred_segments = {c_endpoint};
        ReplicateConfig config_d = config_c;
        config_d.preferred_segments = {d_endpoint};
        std::vector<Slice> c_slices{{c_data, 128}};
        std::vector<Slice> d_slices{{d_data, 128}};
        ASSERT_TRUE(c->Put(key, c_slices, config_c));
        std::vector<OffloadTaskItem> c_tasks;
        ASSERT_TRUE(c->OffloadObjectHeartbeat(true, c_tasks));
        ASSERT_EQ(c_tasks.size(), 1u);
        const auto storage_key =
            TenantId(c_tasks[0].tenant_id).MakeScopedKey(key);
        auto has_offload = [&] {
            auto object = test::MasterServiceTestPeer::ReadObject(
                service, {TenantId::Default(), key});
            return object && object->state().offloading_task.has_value();
        };
        ASSERT_TRUE(has_offload());
        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/fence_busy_carry";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, c, c_endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 2;
        bucket_config.flush_partial_buckets = false;
        auto backend =
            std::make_shared<BucketStorageBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        storage.enable_offloading_ = true;
        ASSERT_TRUE(storage.OffloadObjects(c_tasks));
        ASSERT_EQ(storage.deferred_task_by_storage_key_.size(), 1u);
        // Reproduce the valid busy->ordinary carry state. Existing
        // BusyPrimaryTailCarryKeepsBudget exercises how it arises.
        storage.busy_offloads_[storage_key] = FileStorage::BusyOffload{
            c_tasks[0], std::chrono::steady_clock::now(), 0};
        storage.OnDiskError(ENODEV, "preadv");
        storage.ApplyDiskFence();
        ASSERT_FALSE(has_offload());  // first NACK released old generation
        ASSERT_TRUE(storage.deferred_task_by_storage_key_.empty());
        ASSERT_TRUE(storage.busy_offloads_.empty());

        // Another request can recreate K after that first NACK. Use a
        // different healthy client, so C's unmount cannot clear D's task.
        ASSERT_TRUE(c->Remove(key));
        ASSERT_TRUE(d->Put(key, d_slices, config_d));
        std::vector<OffloadTaskItem> d_tasks;
        ASSERT_TRUE(d->OffloadObjectHeartbeat(true, d_tasks));
        ASSERT_EQ(d_tasks.size(), 1u);
        ASSERT_TRUE(has_offload());
        // Continue the draining half of the same heartbeat. There must be
        // no old held-task record left to NACK K a second time.
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_TRUE(has_offload()) << "fence NACKed the same carry/busy item "
                                      "twice and erased D's new task";
        std::vector<StorageObjectMetadata> nack{
            StorageObjectMetadata{-1, 0, 0, -1, ""}};
        EXPECT_TRUE(d->NotifyOffloadSuccess(d_tasks, nack));
        c_allocator.deallocate(c_data, 128);
        d_allocator.deallocate(d_data, 128);
        EXPECT_TRUE(c->UnmountSegment(c_segment.get(), kSegmentSize));
        EXPECT_TRUE(d->UnmountSegment(d_segment.get(), kSegmentSize));
        EXPECT_TRUE(c->unregisterLocalMemory(c_allocator.getBase()));
        EXPECT_TRUE(d->unregisterLocalMemory(d_allocator.getBase()));
    }

    struct DiskFenceOutcome {
        bool fenced = false;
        int filesystem_checks = 0;
        int synced_checks = 0;          // checks that ran syncfs first
        int backend_loads = 0;          // after two reads
        bool gauge_exported = false;    // before any disk error
        bool segment_mounted = true;    // after two heartbeats
        bool offload_released = false;  // queued offload task, after them
        int64_t fenced_gauge = -1;
        bool fenced_offload_reached_backend = false;
        bool fenced_span_load_reached_backend = false;
        size_t carried_before_fence = 0;  // carry_before_fence only
        size_t carried_after_fence = 0;   // carried tasks + pooled keys
    };

    static constexpr int kRealFilesystemCheck = -1;

    // True if a serialized metric text has a sample (not only # HELP/# TYPE)
    // for the metric.
    static bool HasSample(const std::string& text, const std::string& name) {
        return text.rfind(name, 0) == 0 ||
               text.find("\n" + name) != std::string::npos;
    }

    // A store with a memory segment and a mounted LOCAL_DISK segment whose
    // disk reads fail with read_errno while the filesystem check answers
    // check_errno (kRealFilesystemCheck: the real check on the live test
    // directory). One put leaves an offload task queued at the master for
    // this store. Runs two reads, then two heartbeats, and records what
    // happened. With carry_before_fence, one heartbeat first takes the task
    // and defers its key to the backend's ungrouped pool (#3006 carry).
    void RunDiskErrorScenario(const std::string& name, int read_errno,
                              int check_errno, DiskFenceOutcome& out,
                              bool carry_before_fence = false) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client_result =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(client_result.has_value());
        auto client = client_result.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true).has_value());

        // The put queues an offload task for this store that holds a
        // reference on the memory replica. Once the store is no longer
        // registered, Upsert is refused until the master releases the task
        // (while the task is still queued, Upsert would cancel it itself).
        const std::string offload_key = "offload_key";
        const std::string value(64, 'v');
        void* buffer = allocator.allocate(value.size());
        ASSERT_NE(buffer, nullptr);
        std::memcpy(buffer, value.data(), value.size());
        std::vector<Slice> slices{{buffer, value.size()}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        ASSERT_TRUE(client->Put(offload_key, slices, replicate));

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/" + name;
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        SsdMetric metric;
        FileStorage file_storage(config, client, local_rpc_addr, &metric);
        std::string metrics_text;
        metric.serialize(metrics_text);
        out.gauge_exported =
            HasSample(metrics_text, "mooncake_ssd_disk_fenced");
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = carry_before_fence ? 2 : 1;
        auto backend = std::make_shared<FailingReadBackend>(
            config, bucket_config, read_errno);
        file_storage.storage_backend_ = backend;
        backend->SetDiskErrorObserver([&file_storage](int err, const char* op) {
            file_storage.OnDiskError(err, op);
        });
        ASSERT_TRUE(backend->Init());
        if (check_errno != kRealFilesystemCheck) {
            file_storage.test_filesystem_check_ = [&out,
                                                   check_errno](bool sync) {
                ++out.filesystem_checks;
                out.synced_checks += sync ? 1 : 0;
                return check_errno;
            };
        }
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }
        if (carry_before_fence) {
            (void)file_storage.Heartbeat();
            out.carried_before_fence =
                file_storage.deferred_task_by_storage_key_.size();
        }

        for (int i = 0; i < 2; ++i) {
            std::string read_buffer(64, '\0');
            std::unordered_map<std::string, Slice> batch{
                {"key", Slice{read_buffer.data(), read_buffer.size()}}};
            EXPECT_FALSE(file_storage.BatchLoad(batch).has_value());
        }
        for (int i = 0; i < 2; ++i) {
            (void)file_storage.Heartbeat();
        }

        out.fenced = file_storage.disk_fenced_.load();
        out.backend_loads = backend->loads;
        out.carried_after_fence =
            file_storage.deferred_task_by_storage_key_.size() +
            backend->UngroupedOffloadingObjectsSize();
        std::vector<OffloadTaskItem> items;
        out.segment_mounted =
            client->OffloadObjectHeartbeat(true, items).has_value();
        out.offload_released =
            client->Upsert(offload_key, slices, replicate).has_value();
        out.fenced_gauge = metric.ssd_disk_fenced.value();
        if (out.fenced && !carry_before_fence) {
            // Offload work already in hand must not reach a fenced disk. The
            // key has a memory replica on this store, so without the fence
            // this offload would reach the backend.
            auto offload = file_storage.OffloadObjects(
                {OffloadTaskItem{.tenant_id = TenantId::Default().value(),
                                 .key = offload_key,
                                 .size = static_cast<int64_t>(value.size())}});
            EXPECT_FALSE(offload.has_value());
            out.fenced_offload_reached_backend = backend->offloads > 0;
            // Neither may a byte-window read.
            std::string span_buffer(64, '\0');
            std::unordered_map<std::string, StorageValueSpan> spans{
                {"key", StorageValueSpan{
                            0, span_buffer.size(),
                            Slice{span_buffer.data(), span_buffer.size()}}}};
            EXPECT_FALSE(file_storage.BatchLoadSpans(spans).has_value());
            out.fenced_span_load_reached_backend = backend->span_loads > 0;
        }
        allocator.deallocate(buffer, value.size());
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    // An EIO from second_op arrives while the check for an EIO from first_op
    // is running (simulated by re-entering from inside the check). Check i
    // answers check_errnos[i], or 0 past the end; synced records whether
    // each check ran syncfs. Returns whether the disk tier is fenced.
    static bool FailDuringFilesystemCheck(FileStorage& fileStorage,
                                          const char* first_op,
                                          const char* second_op,
                                          std::vector<int> check_errnos,
                                          std::vector<bool>& synced) {
        fileStorage.test_filesystem_check_ =
            [&fileStorage, second_op, check_errnos, &synced](bool sync) {
                synced.push_back(sync);
                if (synced.size() == 1) fileStorage.OnDiskError(EIO, second_op);
                return synced.size() <= check_errnos.size()
                           ? check_errnos[synced.size() - 1]
                           : 0;
            };
        fileStorage.OnDiskError(EIO, first_op);
        return fileStorage.disk_fenced_.load();
    }

    void AssertHeartbeatEvictsAllKeys(
        FileStorage& fileStorage, const std::vector<std::string>& expected_keys,
        const std::unordered_map<std::string, std::vector<Slice>>&
            batch_object) {
        ASSERT_TRUE(fileStorage.storage_backend_->Init());
        {
            MutexLocker locker(&fileStorage.offloading_mutex_);
            fileStorage.enable_offloading_ = true;
        }

        auto offload_result = fileStorage.storage_backend_->BatchOffload(
            batch_object,
            [&fileStorage](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>& metadatas) {
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = fileStorage.local_rpc_addr_;
                }
                auto result =
                    fileStorage.client_->NotifyOffloadSuccess(keys, metadatas);
                if (!result) {
                    return result.error();
                }
                return ErrorCode::OK;
            });
        ASSERT_TRUE(offload_result.has_value());
        ASSERT_EQ(offload_result.value(),
                  static_cast<int64_t>(expected_keys.size()));

        for (const auto& key : expected_keys) {
            auto query_result = fileStorage.client_->Query(key);
            ASSERT_TRUE(query_result.has_value());
            bool has_local_disk_replica = false;
            for (const auto& replica : query_result->replicas) {
                has_local_disk_replica |= replica.is_local_disk_replica();
            }
            EXPECT_TRUE(has_local_disk_replica);
        }

        auto heartbeat_result = fileStorage.Heartbeat();
        ASSERT_TRUE(heartbeat_result.has_value());

        for (const auto& key : expected_keys) {
            auto exists = fileStorage.storage_backend_->IsExist(key);
            ASSERT_TRUE(exists.has_value());
            EXPECT_FALSE(exists.value());

            auto query_result = fileStorage.client_->Query(key);
            ASSERT_FALSE(query_result.has_value());
            EXPECT_EQ(query_result.error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }

    void TearDown() override {
        google::ShutdownGoogleLogging();
        LOG(INFO) << "Clear test data...";
        for (const auto& entry : fs::directory_iterator(data_path)) {
            if (entry.is_regular_file()) {
                fs::remove(entry.path());
            }
        }
    }
    void RunPutHealWipeScenario(const std::string& data_path,
                                StorageBackendType backend_type,
                                const std::string& suffix) {
        std::filesystem::path master_root =
            std::filesystem::path(data_path) / ("heal_master" + suffix);
        std::filesystem::create_directories(master_root);

        testing::InProcMaster master;
        auto master_config = InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_root_fs_dir(master_root.string())
                                 .build();
        ASSERT_TRUE(master.Start(master_config));

        std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(client.has_value());
        ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

        // Memory segment and registered buffers, so the retried PutStart can
        // allocate a memory replica and Get can read it back.
        constexpr size_t kSegSize = 64 * 1024 * 1024;
        void* seg_ptr = allocate_buffer_allocator_memory(kSegSize);
        ASSERT_NE(seg_ptr, nullptr);
        ASSERT_TRUE(
            client.value()->MountSegment(seg_ptr, kSegSize, "tcp").has_value());
        SimpleAllocator allocator(16 * 1024 * 1024);
        ASSERT_TRUE(client.value()
                        ->RegisterLocalMemory(allocator.getBase(),
                                              16 * 1024 * 1024, "cpu:0", false,
                                              false)
                        .has_value());

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = backend_type;
        config.storage_filepath = data_path + "/heal_ssd" + suffix;
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client.value(), local_rpc_addr);
        ASSERT_TRUE(file_storage.storage_backend_->Init());
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }

        // Offload one key so master tracks a LOCAL_DISK replica backed by a
        // real file on the client SSD.
        const std::string key = "heal_key" + suffix;
        std::string original(512, 'x');
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(key,
                             std::vector<Slice>{Slice{original.data(), 512}});
        auto offload_result = file_storage.storage_backend_->BatchOffload(
            batch_object,
            [&file_storage](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas) {
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = file_storage.local_rpc_addr_;
                }
                auto result =
                    file_storage.client_->NotifyOffloadSuccess(keys, metadatas);
                return result ? ErrorCode::OK : result.error();
            });
        ASSERT_TRUE(offload_result.has_value());

        // Wire the probe the way RealClient does in production: existence
        // against this process's offload files.
        client.value()->SetLocalDiskProbe(
            [&file_storage](const std::string& k) -> std::optional<bool> {
                auto exists = file_storage.Exists(k);
                if (!exists) {
                    return std::nullopt;
                }
                return !*exists;
            });

        auto query = client.value()->Query(key);
        ASSERT_TRUE(query.has_value());
        bool has_local_disk = false;
        for (const auto& replica : query->replicas) {
            has_local_disk |= replica.is_local_disk_replica();
        }
        ASSERT_TRUE(has_local_disk);

        // Simulate the #3709 divergence: the SSD file is wiped physically while
        // master keeps the metadata.
        file_storage.storage_backend_->RemoveAll();
        auto exists = file_storage.Exists(key);
        ASSERT_TRUE(exists.has_value());
        ASSERT_FALSE(exists.value());
        // QueryResult is not assignable, so re-query into a fresh variable.
        auto query_after_wipe = client.value()->Query(key);
        ASSERT_TRUE(query_after_wipe.has_value());

        // Put the same key again: the dangling replica must be evicted and the
        // Put must really store new data.
        void* buf = allocator.allocate(512);
        ASSERT_NE(buf, nullptr);
        std::string updated(512, 'y');
        std::memcpy(buf, updated.data(), 512);
        std::vector<Slice> slices{Slice{buf, 512}};
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        auto put = client.value()->Put(key, slices, cfg);
        ASSERT_TRUE(put.has_value())
            << "Put over a dangling replica failed: " << toString(put.error());
        allocator.deallocate(buf, 512);

        // The new data is readable through the normal Get path.
        void* read_buf = allocator.allocate(512);
        ASSERT_NE(read_buf, nullptr);
        std::vector<Slice> read_slices{Slice{read_buf, 512}};
        auto get = client.value()->Get(key, read_slices);
        ASSERT_TRUE(get.has_value())
            << "Get after self-heal failed: " << toString(get.error());
        EXPECT_EQ(std::memcmp(read_slices[0].ptr, updated.data(), 512), 0);
        allocator.deallocate(read_buf, 512);

        auto unmount = client.value()->UnmountSegment(seg_ptr, kSegSize);
        EXPECT_TRUE(unmount.has_value());
        std::free(seg_ptr);
    }
    void RunBatchPutHealWipeScenario(const std::string& data_path,
                                     bool with_key_metadata = false,
                                     bool with_affinity_only = false) {
        std::filesystem::path master_root =
            std::filesystem::path(data_path) / "heal_master_batch";
        std::filesystem::create_directories(master_root);

        testing::InProcMaster master;
        auto master_config = InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_root_fs_dir(master_root.string())
                                 .build();
        ASSERT_TRUE(master.Start(master_config));

        std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(client.has_value());
        ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

        constexpr size_t kSegSize = 64 * 1024 * 1024;
        void* seg_ptr = allocate_buffer_allocator_memory(kSegSize);
        ASSERT_NE(seg_ptr, nullptr);
        ASSERT_TRUE(
            client.value()->MountSegment(seg_ptr, kSegSize, "tcp").has_value());
        SimpleAllocator allocator(16 * 1024 * 1024);
        ASSERT_TRUE(client.value()
                        ->RegisterLocalMemory(allocator.getBase(),
                                              16 * 1024 * 1024, "cpu:0", false,
                                              false)
                        .has_value());

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kFilePerKey;
        config.storage_filepath = data_path + "/heal_ssd_batch";
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client.value(), local_rpc_addr);
        ASSERT_TRUE(file_storage.storage_backend_->Init());
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }

        // Offload two keys, then wipe the backing files to recreate the #3709
        // divergence on both.
        const std::vector<std::string> wiped_keys = {"heal_batch_a",
                                                     "heal_batch_b"};
        std::string original(512, 'x');
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        for (const auto& key : wiped_keys) {
            batch_object.emplace(
                key, std::vector<Slice>{Slice{original.data(), 512}});
        }
        auto offload_result = file_storage.storage_backend_->BatchOffload(
            batch_object,
            [&file_storage](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas) {
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = file_storage.local_rpc_addr_;
                }
                auto result =
                    file_storage.client_->NotifyOffloadSuccess(keys, metadatas);
                return result ? ErrorCode::OK : result.error();
            });
        ASSERT_TRUE(offload_result.has_value());

        client.value()->SetLocalDiskProbe(
            [&file_storage](const std::string& k) -> std::optional<bool> {
                auto exists = file_storage.Exists(k);
                if (!exists) {
                    return std::nullopt;
                }
                return !*exists;
            });

        file_storage.storage_backend_->RemoveAll();
        auto exists = file_storage.Exists(wiped_keys[0]);
        ASSERT_TRUE(exists.has_value());
        ASSERT_FALSE(exists.value());

        // One batch with both wiped keys and a fresh key.
        const std::string fresh_key = "heal_batch_fresh";
        const std::string updated(512, 'y');
        std::vector<ObjectKey> keys = {fresh_key, wiped_keys[0], wiped_keys[1]};
        std::vector<std::vector<Slice>> batched_slices;
        std::vector<void*> buffers;
        for (size_t i = 0; i < keys.size(); ++i) {
            void* buf = allocator.allocate(512);
            ASSERT_NE(buf, nullptr);
            std::memcpy(buf, updated.data(), 512);
            buffers.push_back(buf);
            batched_slices.push_back({Slice{buf, 512}});
        }
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        if (with_affinity_only) {
            cfg.residency_affinity_ids =
                std::vector<std::string>{"fresh-unit", "unit-a", "unit-b"};
        }
        if (with_key_metadata) {
            cfg.session_ids =
                std::vector<std::string>{"fresh", "wiped-a", "wiped-b"};
            cfg.group_ids =
                std::vector<std::string>{"fresh-group", "a-group", "b-group"};
            cfg.per_key_preferred_hca_names =
                std::vector<std::vector<std::string>>{
                    {"mlx5_0"}, {}, {"mlx5_1"}};
        }
        auto results = client.value()->BatchPut(keys, batched_slices, cfg);
        ASSERT_EQ(results.size(), keys.size());
        for (size_t i = 0; i < results.size(); ++i) {
            ASSERT_TRUE(results[i].has_value())
                << "BatchPut over a dangling replica failed for " << keys[i]
                << ": " << toString(results[i].error());
        }

        // Every key, healed or fresh, reads the new data back.
        for (const auto& key : keys) {
            void* read_buf = allocator.allocate(512);
            ASSERT_NE(read_buf, nullptr);
            std::vector<Slice> read_slices{Slice{read_buf, 512}};
            auto get = client.value()->Get(key, read_slices);
            ASSERT_TRUE(get.has_value())
                << "Get after batch self-heal failed for " << key << ": "
                << toString(get.error());
            EXPECT_EQ(std::memcmp(read_slices[0].ptr, updated.data(), 512), 0);
            allocator.deallocate(read_buf, 512);
        }
        for (void* buf : buffers) {
            allocator.deallocate(buf, 512);
        }

        auto unmount = client.value()->UnmountSegment(seg_ptr, kSegSize);
        EXPECT_TRUE(unmount.has_value());
        std::free(seg_ptr);
    }
};

TEST_F(FileStorageTest, SkippedOffloadAllDuplicatesReleaseSourceTasks) {
    RunSkippedOffloadScenario(2, false);
}

TEST_F(FileStorageTest, SkippedOffloadMixedBatchReleasesSourceTasks) {
    RunSkippedOffloadScenario(1, false);
}

TEST_F(FileStorageTest, SkippedOffloadFreshBatchKeepsSuccessNotifications) {
    RunSkippedOffloadScenario(0, false);
}

TEST_F(FileStorageTest, SkippedOffloadPartialFileWriteReleasesSourceTasks) {
    RunSkippedOffloadScenario(1, false, StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, SkippedOffloadAllFileWritesFailReleasesSourceTasks) {
    RunSkippedOffloadScenario(2, false, StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, SkippedOffloadWriteFailureReleasesAllSourceTasks) {
    RunSkippedOffloadScenario(1, true);
}

TEST_F(FileStorageTest, IsEnableOffloading) {
    std::unordered_map<std::string, std::string> all_object;
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    FileStorage fileStorage1(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage1, keys, sizes, batch_data));
    auto enable_offloading_result1 =
        FileStorageIsEnableOffloading(fileStorage1);
    ASSERT_TRUE(enable_offloading_result1 && enable_offloading_result1.value());

    // bucket_keys_limit/bucket_size_limit moved to BucketBackendConfig.
    // With current semantics, backend prevents offloading once it would exceed
    // limits, so we validate IsEnableOffloading directly under tight limits.

    // Case 2: total_keys_limit < bucket_keys_limit => cannot offload
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    file_storage_config.total_keys_limit = 9;
    FileStorage fileStorage2(file_storage_config, nullptr, "localhost:9003");
    auto enable_offloading_result2 =
        FileStorageIsEnableOffloading(fileStorage2);
    ASSERT_TRUE(enable_offloading_result2 &&
                !enable_offloading_result2.value());

    // Case 3: total_size_limit < bucket_size_limit => cannot offload
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "969");
    file_storage_config.total_keys_limit = 10'000'000;
    file_storage_config.total_size_limit = 100;
    FileStorage fileStorage3(file_storage_config, nullptr, "localhost:9003");
    auto enable_offloading_result3 =
        FileStorageIsEnableOffloading(fileStorage3);
    ASSERT_TRUE(enable_offloading_result3 &&
                !enable_offloading_result3.value());
}

TEST_F(FileStorageTest, DistributedBackendSelectsControlPlaneFromStorageMode) {
    SetEnv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "distributed_storage_backend");
    SetEnv("MOONCAKE_DISTRIBUTED_ROOT_DIR", data_path + "/distributed");

    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = 4 * 1024 * 1024;
    EXPECT_FALSE(config.enable_dfs);

    SetEnv("MOONCAKE_DISTRIBUTED_FS_TYPE", "posix");
    {
        FileStorage file_storage(config, nullptr, "localhost:9003");
        EXPECT_TRUE(FileStorageUsesDfsControlPlane(file_storage));
    }

#ifdef HAVE_OSS_ADAPTER
    SetEnv("MOONCAKE_DISTRIBUTED_FS_TYPE", "oss");
    FileStorage file_storage(config, nullptr, "localhost:9003");
    EXPECT_FALSE(FileStorageUsesDfsControlPlane(file_storage));

    auto enable_offloading = FileStorageIsEnableOffloading(file_storage);
    ASSERT_TRUE(enable_offloading);
    EXPECT_TRUE(*enable_offloading);
#endif

    SetEnv("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");
    {
        FileStorage file_storage(config, nullptr, "localhost:9003");
        EXPECT_TRUE(FileStorageUsesDfsControlPlane(file_storage));
    }
}

TEST_F(FileStorageTest, BatchGetUsesPinnedArenaAndFallsBackWhenFull) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));

    size_t payload_size = 0;
    for (const auto size : sizes) {
        payload_size += static_cast<size_t>(size);
    }
    const size_t arena_size = payload_size * 3 / 2;
    std::vector<char> restore_arena(arena_size + 4096);
    const auto arena_begin =
        (reinterpret_cast<uintptr_t>(restore_arena.data()) + 4095) & ~4095ULL;
    SetPinnedRestoreArena(fileStorage, reinterpret_cast<void*>(arena_begin),
                          arena_size);

    auto pinned_result = fileStorage.BatchGetLocal(keys, sizes);
    ASSERT_TRUE(pinned_result);
    ASSERT_EQ(pinned_result->pointers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_GE(pinned_result->pointers[i], arena_begin);
        EXPECT_LT(pinned_result->pointers[i], arena_begin + arena_size);
        EXPECT_EQ(
            std::string(reinterpret_cast<char*>(pinned_result->pointers[i]),
                        sizes[i]),
            batch_data.at(keys[i]));
    }

    auto fallback_result = fileStorage.BatchGetLocal(keys, sizes);
    ASSERT_TRUE(fallback_result);
    ASSERT_EQ(fallback_result->pointers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_TRUE(fallback_result->pointers[i] < arena_begin ||
                    fallback_result->pointers[i] >= arena_begin + arena_size);
        EXPECT_EQ(
            std::string(reinterpret_cast<char*>(fallback_result->pointers[i]),
                        sizes[i]),
            batch_data.at(keys[i]));
    }
}

TEST_F(FileStorageTest, AllocateBatchAvoidsDirectIoPaddingForPosixReads) {
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 64 * 1024;
    file_storage_config.use_uring = false;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    for (size_t i = 0; i < 16; ++i) {
        keys.emplace_back("key" + std::to_string(i));
        sizes.emplace_back(4 * 1024);
    }

    auto allocate_result = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_result)
        << "POSIX reads should not reserve O_DIRECT padding";
    EXPECT_EQ(allocate_result.value()->total_size,
              file_storage_config.local_buffer_size);
    ASSERT_EQ(allocate_result.value()->handles.size(), keys.size());
    for (const auto& handle : allocate_result.value()->handles) {
        EXPECT_EQ(handle.size(), 4 * 1024);
    }
}

TEST_F(FileStorageTest, OrdinaryRestoreCapacityRecoversAfterRelease) {
    RunOrdinaryRestoreCapacityRecovery(false);
}

TEST_F(FileStorageTest, PrimaryRefreshDoesNotRetainOrdinaryRestoreCapacity) {
    RunOrdinaryRestoreCapacityRecovery(true);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_bucket_keys_limit) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 35; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.scanmeta_iterator_keys_limit = 969;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 3);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);
    for (size_t i = 35; i < 40; ++i) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 4);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_deduplicates_carryover) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    offloading_objects.emplace("duplicate", 1);

    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_TRUE(buckets_keys.empty());
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 1);

    for (size_t i = 0; i < 9; ++i) {
        offloading_objects.emplace("new" + std::to_string(i), 1);
    }
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));

    ASSERT_EQ(buckets_keys.size(), 1);
    ASSERT_EQ(buckets_keys.front().size(), 10);
    std::unordered_set<std::string> unique_keys(buckets_keys.front().begin(),
                                                buckets_keys.front().end());
    EXPECT_EQ(unique_keys.size(), 10);
    EXPECT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_flushes_replayed_tail) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    offloading_objects.emplace("tail-0", 1);
    offloading_objects.emplace("tail-1", 1);

    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_TRUE(buckets_keys.empty());
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 2);

    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 1);
    EXPECT_EQ(buckets_keys.front().size(), 2);
    EXPECT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_bucket_size_limit) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 35; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 3);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);
    for (size_t i = 35; i < 40; ++i) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 4);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest,
       GroupOffloadingKeysByBucket_bucket_size_limit_and_bucket_keys_limit) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 500; i++) {
        offloading_objects.emplace("test" + std::to_string(i), i);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "9");
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "496");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    for (size_t i = 0; i < buckets_keys.size(); i++) {
        auto bucket_keys = buckets_keys.at(i);
        ASSERT_TRUE(bucket_keys.size() <= 9);
        size_t total_size = 0;
        std::string keys;
        for (const auto& bucket_key : bucket_keys) {
            total_size += offloading_objects.at(bucket_key);
            keys += bucket_key + ",";
        }
        ASSERT_TRUE(total_size <= 496);
    }
}

TEST_F(FileStorageTest,
       GroupOffloadingKeysByBucket_ungrouped_offloading_objects) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 1; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    offloading_objects.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    for (size_t i = 0; i < 7; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
}

TEST_F(FileStorageTest, EmptyHeartbeatFlushesDeferredTail) {
    RunDeferredHeartbeatTailScenario();
}

TEST_F(FileStorageTest, BusyPrimaryRetriedAfterBackupRegistration) {
    RunBusyPrimaryScenario(BusyMode::kRetriedAfterRegistration);
}

TEST_F(FileStorageTest, BusyPrimaryTailCarryKeepsRetryCount) {
    RunBusyPrimaryScenario(BusyMode::kTailCarryKeepsBudget);
}

TEST_F(FileStorageTest, BusyPrimaryGivenUpAfterRetryLimit) {
    RunBusyPrimaryScenario(BusyMode::kRetryLimit);
}

TEST_F(FileStorageTest, BusyPrimaryGivenUpAfterTimeBudget) {
    RunBusyPrimaryScenario(BusyMode::kTimeBudget);
}

TEST_F(FileStorageTest, BusyPrimaryReleasedByDrain) {
    RunBusyPrimaryScenario(BusyMode::kDrain);
}

TEST_F(FileStorageTest, BusyPrimaryBudgetStartsWhenFoundBusy) {
    RunBusyPrimaryScenario(BusyMode::kSlowCallRecordsBusyTime);
}

TEST_F(FileStorageTest, BusyPrimaryBudgetCheckedBeforeEachBucket) {
    RunBusyPrimaryScenario(BusyMode::kDeadlineWithinCall);
}

TEST_F(FileStorageTest, PrimaryOffloadLeavesUserReadUnmarked) {
    RunPrimaryOffloadLeavesUserReadUnmarkedScenario();
}

TEST_F(FileStorageTest, OffloadObjects_capacity_limit_releases_deferred_tasks) {
    RunDeferredOffloadFailureScenario(true);
}

TEST_F(FileStorageTest, OffloadObjects_write_failure_preserves_deferred_tasks) {
    RunDeferredOffloadFailureScenario(false);
}

// Regression (upstream #3006): keys deferred to the ungrouped pool must be
// reported to the caller so their offload tasks can be carried across the
// deferral. Before this, deferred keys were NACKed on deferral and then
// silently dropped on re-emission (no task) — never written to SSD.
TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_reports_deferred_keys) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 35; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    std::vector<std::string> deferred_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    // 35 keys / limit 10: 3 full buckets, the 5-key tail is deferred.
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 3);
    ASSERT_EQ(deferred_keys.size(), 5);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);
    // Deferred keys are exactly the keys in no bucket.
    std::unordered_set<std::string> bucketed;
    for (const auto& bucket : buckets_keys) {
        bucketed.insert(bucket.begin(), bucket.end());
    }
    for (const auto& key : deferred_keys) {
        EXPECT_EQ(bucketed.count(key), 0u) << key;
        EXPECT_EQ(offloading_objects.count(key), 1u) << key;
    }

    // Empty input: the grouping loop never runs, so the pool is untouched —
    // nothing is emitted, nothing re-reported. The caller must therefore
    // RETAIN its carried tasks rather than rebuild from deferred_keys alone.
    buckets_keys.clear();
    deferred_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, {}, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 0);
    ASSERT_EQ(deferred_keys.size(), 0);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);

    // Input too small to fill the bucket: pool + new input are all
    // RE-deferred, and all must be RE-reported.
    offloading_objects.clear();
    for (size_t i = 100; i < 102; i++) {
        offloading_objects.emplace("late" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    deferred_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 0);
    ASSERT_EQ(deferred_keys.size(), 7);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 7);

    // Enough new input to fill one exact bucket: pool + new input are
    // emitted; the pool empties and nothing is deferred.
    offloading_objects.clear();
    for (size_t i = 200; i < 203; i++) {
        offloading_objects.emplace("fill" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    deferred_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 1);
    ASSERT_EQ(buckets_keys[0].size(), 10);
    ASSERT_EQ(deferred_keys.size(), 0);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

// Regression (upstream #3006): the NACK sweep must exempt deferred keys —
// carrying their tasks to the next cycle — while still NACKing keys the
// backend deliberately skipped.
TEST_F(FileStorageTest, PartitionUnbucketedTasks_carries_deferred_not_nacked) {
    auto make_task = [](const std::string& key) {
        return OffloadTaskItem{.tenant_id = "default", .key = key, .size = 1};
    };
    std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key{
        {"bucketed", make_task("bucketed")},
        {"deferred", make_task("deferred")},
        {"skipped_a", make_task("skipped_a")},
        {"skipped_b", make_task("skipped_b")},
    };
    // "pooled_waiting" was carried from an earlier cycle; this cycle the
    // backend neither emitted nor re-reported it (empty effective input
    // leaves the pool untouched), so it must be RETAINED, not NACKed.
    task_by_storage_key.emplace("pooled_waiting", make_task("pooled_waiting"));
    const std::unordered_map<std::string, OffloadTaskItem> previously_carried{
        {"pooled_waiting", make_task("pooled_waiting")}};
    const std::unordered_set<std::string> all_bucket_keys{"bucketed"};
    const std::vector<std::string> deferred_keys{"deferred"};

    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    FileStoragePartitionUnbucketedTasks(task_by_storage_key, all_bucket_keys,
                                        deferred_keys, previously_carried, {},
                                        failed_tasks, carried_tasks);

    // The deferred key is carried with its original task; the un-emitted
    // previously carried key is retained. Neither is NACKed.
    ASSERT_EQ(carried_tasks.size(), 2u);
    ASSERT_EQ(carried_tasks.count("deferred"), 1u);
    ASSERT_EQ(carried_tasks.count("pooled_waiting"), 1u);
    EXPECT_EQ(carried_tasks.at("deferred").key, "deferred");
    for (const auto& task : failed_tasks) {
        EXPECT_NE(task.key, "deferred");
        EXPECT_NE(task.key, "pooled_waiting");
        EXPECT_NE(task.key, "bucketed");
    }
    // Deliberately skipped keys are still NACKed.
    ASSERT_EQ(failed_tasks.size(), 2u);
}

// Regression (review follow-up on the re-drain collision path): a carried key
// re-drained this cycle and then skipped outright by the backend — re-PUT at a
// size over bucket_size_limit, which GroupOffloadingKeysByBucket drops without
// bucketing OR deferring — must NACK the FRESH task and must not retain the
// stale one. Retention here would be doubly wrong: the stale task is stranded
// forever (its pooled copy was dropped on collision, so the pool can never
// re-emit it) and its presence in carried_tasks suppresses the fresh task's
// NACK, losing the task and leaking its source-replica refcount.
TEST_F(FileStorageTest, PartitionUnbucketedTasks_redrained_then_skipped) {
    OffloadTaskItem stale{.tenant_id = "default", .key = "x", .size = 1};
    OffloadTaskItem fresh{.tenant_id = "default", .key = "x", .size = 5};
    // The carry merge already resolved the collision: the fresh task won the
    // task map, the pooled copy was removed, and "x" was recorded as
    // re-drained.
    const std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key{
        {"x", fresh}};
    const std::unordered_map<std::string, OffloadTaskItem> previously_carried{
        {"x", stale}};
    const std::unordered_set<std::string> redrained_carried_keys{"x"};
    // Over the size limit: neither bucketed nor deferred.
    const std::unordered_set<std::string> all_bucket_keys{};
    const std::vector<std::string> deferred_keys{};

    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    FileStoragePartitionUnbucketedTasks(
        task_by_storage_key, all_bucket_keys, deferred_keys, previously_carried,
        redrained_carried_keys, failed_tasks, carried_tasks);

    EXPECT_TRUE(carried_tasks.empty())
        << "a re-drained key has no pooled copy left to wait for; retaining "
           "the stale task strands it and suppresses the fresh NACK";
    ASSERT_EQ(failed_tasks.size(), 1u);
    EXPECT_EQ(failed_tasks[0].key, "x");
    EXPECT_EQ(failed_tasks[0].size, 5)
        << "the fresh task must be the one NACKed";
}

// The exclusion must be keyed on "re-drained this cycle", NOT on "present in
// task_by_storage_key": the carry merge inserts every non-collision carried
// task into that map, so testing membership there would void retention for
// every carried key and re-introduce the task-less drop this PR fixes. This
// pins the distinction — same shape as above but WITHOUT the collision.
TEST_F(FileStorageTest, PartitionUnbucketedTasks_merged_carry_still_retained) {
    OffloadTaskItem carried{.tenant_id = "default", .key = "y", .size = 1};
    // Post-merge state for a non-collision carried key: it IS in
    // task_by_storage_key, but it was not re-drained.
    const std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key{
        {"y", carried}};
    const std::unordered_map<std::string, OffloadTaskItem> previously_carried{
        {"y", carried}};
    const std::unordered_set<std::string> all_bucket_keys{};
    const std::vector<std::string> deferred_keys{};

    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    FileStoragePartitionUnbucketedTasks(task_by_storage_key, all_bucket_keys,
                                        deferred_keys, previously_carried, {},
                                        failed_tasks, carried_tasks);

    ASSERT_EQ(carried_tasks.size(), 1u);
    EXPECT_EQ(carried_tasks.count("y"), 1u);
    EXPECT_TRUE(failed_tasks.empty())
        << "the pool still holds this key; NACKing it re-introduces #3006";
}

// Regression (upstream #3006, integration): drive the deferral carry through
// OffloadObjects itself. A cycle in which every key defers emits no bucket,
// so nothing touches the master client — which makes the integrated path
// (carry merge, deferral report plumbing, partition, carry assignment)
// testable without a client. Phases 3 and 4 exercise re-drained keys: their
// pooled copies are removed and the fresh tasks and sizes are re-deferred.
TEST_F(FileStorageTest, OffloadObjects_deferred_tail_tasks_carried) {
    auto make_task = [](const std::string& key) {
        return OffloadTaskItem{.tenant_id = "default", .key = key, .size = 1};
    };
    auto carried_user_keys =
        [](const std::unordered_map<std::string, OffloadTaskItem>& carry) {
            std::unordered_set<std::string> keys;
            for (const auto& [_, task] : carry) keys.insert(task.key);
            return keys;
        };

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    // Phase 1: two tasks, far below bucket capacity -> the whole drain is
    // the tail: no bucket emitted, both tasks carried, none NACKed (no
    // client call happens -- client_ is null, so reaching it would crash).
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage,
                                          {make_task("d1"), make_task("d2")}));
    auto carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 2u);
    EXPECT_EQ(carried_user_keys(carry),
              (std::unordered_set<std::string>{"d1", "d2"}));
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 2);

    // Phase 2: one more task; pool + new input still cannot fill a bucket,
    // so all three are re-deferred and re-carried.
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage, {make_task("d3")}));
    carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 3u);
    EXPECT_EQ(carried_user_keys(carry),
              (std::unordered_set<std::string>{"d1", "d2", "d3"}));
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 3);

    // Phase 3: re-drain a carried key. The fresh entry replaces its pooled
    // copy and is grouped with the other carried keys. All are re-deferred,
    // so every task survives without a NACK.
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage, {make_task("d1")}));
    carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 3u);
    EXPECT_EQ(carried_user_keys(carry),
              (std::unordered_set<std::string>{"d1", "d2", "d3"}));
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 3);

    // Phase 4 (re-drain collision semantics): a carried key re-PUT with a
    // DIFFERENT size while deferred. The fresh drain must win entirely —
    // pooled copy (stale size) removed, fresh task carried — rather than
    // the fresh task winning the task map while the stale size wins the
    // packing accounting.
    OffloadTaskItem d2_fresh{.tenant_id = "default", .key = "d2", .size = 2};
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage, {d2_fresh}));
    carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 3u);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 3);
    for (const auto& [_, task] : carry) {
        if (task.key == "d2") {
            EXPECT_EQ(task.size, 2) << "fresh drained task must supersede "
                                       "the stale carried/pooled copy";
        }
    }

    // The remaining collision corner — a re-drained key the backend then skips
    // outright (re-PUT over bucket_size_limit) — cannot be driven here: by
    // construction it produces a NACK, and the NACK path dereferences the null
    // client_ this fixture relies on. It is covered at unit level by
    // PartitionUnbucketedTasks_redrained_then_skipped.
}

TEST_F(FileStorageTest, HeartbeatRunsDiskWatermarkEvictionWithoutOffloadWork) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "heartbeat_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    auto mount_result = client.value()->MountLocalDiskSegment(true);
    ASSERT_TRUE(mount_result.has_value())
        << "MountLocalDiskSegment failed: " << toString(mount_result.error());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/heartbeat_watermark";
    config.local_buffer_size = 4 * 1024 * 1024;
    config.disk_eviction_high_watermark_ratio = 1e-12;
    config.disk_eviction_low_watermark_ratio = 0.5e-12;
    fs::create_directories(config.storage_filepath);

    FileStorage file_storage(config, client.value(), local_rpc_addr);

    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    std::vector<std::unique_ptr<char[]>> buffers;
    std::vector<std::string> expected_keys = {
        "heartbeat_key_1", "heartbeat_key_2", "heartbeat_key_3"};
    for (size_t i = 0; i < expected_keys.size(); ++i) {
        auto buffer = std::make_unique<char[]>(512);
        std::memset(buffer.get(), static_cast<int>('a' + i), 512);
        batch_object.emplace(expected_keys[i],
                             std::vector<Slice>{Slice{buffer.get(), 512}});
        buffers.push_back(std::move(buffer));
    }

    AssertHeartbeatEvictsAllKeys(file_storage, expected_keys, batch_object);
}

// A drain deregisters the disk tier; the heartbeat re-mounts the segment
// whenever the master answers SEGMENT_NOT_FOUND. These pin the interleavings
// where the two overlap: the drain must win in every schedule.

TEST_F(FileStorageTest, HeartbeatAfterDrainDoesNotRemount) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "drain_hb_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/drain_hb";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);

    ASSERT_TRUE(file_storage.DrainLocalDiskSegment(0).has_value());

    // A tick after the drain is a no-op: it must not take the
    // SEGMENT_NOT_FOUND recovery branch and re-mount the segment.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());

    std::vector<OffloadTaskItem> offload_items;
    auto heartbeat_rpc =
        client.value()->OffloadObjectHeartbeat(true, offload_items);
    ASSERT_FALSE(heartbeat_rpc.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat_rpc.error());
}

TEST_F(FileStorageTest, DrainSurvivesParkedHeartbeatTick) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "drain_race_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/drain_race";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);

    // A tick that passed its entry draining_ check is parked on
    // offloading_mutex_ while the drain runs (see the fixture helper). It
    // must not resume into the SEGMENT_NOT_FOUND recovery branch and
    // re-mount the segment the drain deregistered.
    auto drain_result = DrainWhileHeartbeatTickParked(file_storage);
    ASSERT_TRUE(drain_result.has_value());

    std::vector<OffloadTaskItem> offload_items;
    auto heartbeat_rpc =
        client.value()->OffloadObjectHeartbeat(true, offload_items);
    ASSERT_FALSE(heartbeat_rpc.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat_rpc.error());
}

// Two failovers in a row: the rescan for the first new master is finishing
// when the second one takes over and the heartbeat re-mounts the disk tier.
// That heartbeat starts no rescan (one is still running), so the finishing
// rescan must not clear the pending state, and must itself rescan for the
// second master at once rather than leave it to the next tick (up to one
// heartbeat interval, longer than the clients' failover hold).
TEST_F(FileStorageTest, RescanFinishingAcrossSecondRemountRescansAgain) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "rescan_epoch_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/rescan_epoch";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());

    // First failover: the master forgets our disk tier.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    // The first rescan stops right after it reported everything, before it
    // resolves the pending state. Only this (main) thread touches
    // rescan_future_ and runs Heartbeat(), as the one heartbeat thread does
    // in production.
    std::atomic<int> hook_calls{0};
    std::promise<void> reached, release;
    auto release_f = release.get_future().share();
    SetRescanDoneHook(file_storage, [&] {
        if (hook_calls++ != 0) return;
        reached.set_value();
        release_f.wait();
    });
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    reached.get_future().wait();

    // Second failover right then: this tick re-mounts the disk tier but
    // starts no rescan, since the first one is still running.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    EXPECT_EQ(hook_calls.load(), 1);
    EXPECT_TRUE(ResyncPending(file_storage));
    release.set_value();

    // The same task rescans for the current master, without another tick.
    WaitRescan(file_storage);
    EXPECT_EQ(hook_calls.load(), 2)
        << "the rescan for the first master did not rescan for the second";
    EXPECT_FALSE(ResyncPending(file_storage));

    // Nothing left: the next tick starts no rescan.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_EQ(hook_calls.load(), 2);
    EXPECT_FALSE(ResyncPending(file_storage));
}

// Second failover hits right in the exit-handoff window: the first rescan
// worker already saw no pending resync and cleared rescan_active_, but its
// std::async lambda has not returned yet (rescan_future_ is not ready). The
// heartbeat's EnsureMetadataRescan() must join and start the new worker
// immediately instead of deferring to the next heartbeat tick.
TEST_F(FileStorageTest, RescanExitHandoffStartsNewRescanWithoutNextTick) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "rescan_exit_handoff_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/rescan_exit_handoff";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());

    std::atomic<int> rounds{0};
    SetRescanDoneHook(file_storage, [&] { ++rounds; });
    std::atomic<int> exits{0};
    std::promise<void> in_exit, allow_exit;
    auto allow_exit_f = allow_exit.get_future().share();
    SetRescanExitHook(file_storage, [&] {
        if (exits++ != 0) return;
        in_exit.set_value();
        allow_exit_f.wait();
    });

    // First failover: let the first worker reach the exit window.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    in_exit.get_future().wait();
    EXPECT_EQ(rounds.load(), 1);
    EXPECT_FALSE(ResyncPending(file_storage));

    // Second failover while the first worker is still inside its exit window:
    // run Heartbeat() on a helper thread since EnsureMetadataRescan() waits
    // for the exiting lambda to finish before launching the second worker.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    auto hb = std::async(std::launch::async,
                         [&] { return FileStorageHeartbeat(file_storage); });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    allow_exit.set_value();
    ASSERT_TRUE(hb.get().has_value());

    WaitRescan(file_storage);
    EXPECT_EQ(rounds.load(), 2)
        << "second failover during exit window waited for next tick";
    EXPECT_FALSE(ResyncPending(file_storage));
}

// Single remount while a write B has displaced key K from pinned backup bucket
// A (which holds K and J): the initial pinned pass skips A so B can still roll
// K back into A as a backup, then waits for B to resolve and reports A before
// ending the round. With only one failover remount, the new master sees both J
// and rolled-back K.
TEST_F(FileStorageTest,
       DisplacedPinnedBucketReportedAfterRollbackInOneRemount) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "displaced_one_remount_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/displaced_one_remount";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    std::string buf_k(4096, 'k'), buf_j(4096, 'j'), buf_b(4096, 'b');
    std::unordered_map<std::string, std::vector<Slice>> batch_a{
        {"k_disp", {Slice{buf_k.data(), buf_k.size()}}},
        {"j_stay", {Slice{buf_j.data(), buf_j.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(batch_a,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());

    // Start backup write B displacing k_disp from A, pause it in its ACK.
    std::promise<void> b_acking, b_go;
    auto b_go_f = b_go.get_future().share();
    std::thread b_writer([&] {
        std::unordered_map<std::string, std::vector<Slice>> batch_b{
            {"k_disp", {Slice{buf_b.data(), buf_b.size()}}},
        };
        auto r = backend->BatchOffloadBackup(
            batch_b, [&](const std::vector<std::string>&,
                         std::vector<StorageObjectMetadata>&) {
                b_acking.set_value();
                b_go_f.wait();
                return ErrorCode::RPC_FAIL;
            });
        EXPECT_FALSE(r.has_value());
    });
    b_acking.get_future().wait();

    // Single failover remount: master forgets our disk tier and keys.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());

    // Let the initial scan skip A and park waiting for B, then fail B so it
    // rolls k_disp back into A.
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    EXPECT_TRUE(ResyncPending(file_storage))
        << "round completed before displaced pinned bucket was reported";
    b_go.set_value();
    b_writer.join();

    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    auto has_j = client.value()->IsExist("j_stay");
    ASSERT_TRUE(has_j.has_value());
    EXPECT_TRUE(has_j.value()) << "j_stay missed after single remount";
    auto has_k = client.value()->IsExist("k_disp");
    ASSERT_TRUE(has_k.has_value());
    EXPECT_TRUE(has_k.value())
        << "rolled-back k_disp missed after single remount";
}

// EnforceBackupPinCap already obtained the pinned bucket list when a failover
// remount advances the rereg epoch: the stale cap pass must not demote those
// buckets, so the failover report still recovers them as primaries.
TEST_F(FileStorageTest, PinCapStartedBeforeRemountDoesNotDemotePinnedBackup) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "pincap_race_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/pincap_race";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    std::string payload(4096, 'p');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"pin_cap_k", {Slice{payload.data(), payload.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(batch,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());
    // Capacity small enough that EnforceBackupPinCap wants to demote the
    // bucket.
    ConfigurePinCapForTest(file_storage, /*capacity_bytes=*/1024,
                           /*high_ratio=*/0.9, /*low_ratio=*/0.5);

    std::promise<void> listed, resume_cap;
    auto resume_cap_f = resume_cap.get_future().share();
    SetPinCapAfterListHook(file_storage, [&] {
        listed.set_value();
        resume_cap_f.wait();
    });

    std::thread cap_thread(
        [&] { file_storage.RunEnforceBackupPinCapForTest(); });
    listed.get_future().wait();

    // Failover remount occurs while EnforceBackupPinCap is parked after
    // listing.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    resume_cap.set_value();
    cap_thread.join();

    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_EQ(file_storage.GetBackupScanStats().demoted_cap, 0u)
        << "stale cap pass demoted pinned backup after remount";
    auto exists = client.value()->IsExist("pin_cap_k");
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value())
        << "pinned backup lost to concurrent pin-cap demotion";
}

// Disabling MC_REREGISTER_HOT_FIRST must only change primary scan ordering and
// must NOT disable MC_REREGISTER_BACKUP_AS_PRIMARY.
TEST_F(FileStorageTest, HotFirstOffStillReportsPinnedBackupsAsPrimary) {
    struct EnvRestore {
        const char* name;
        std::optional<std::string> prev;
        explicit EnvRestore(const char* n) : name(n) {
            if (const char* v = std::getenv(n)) prev = v;
        }
        ~EnvRestore() {
            if (prev) {
                setenv(name, prev->c_str(), 1);
            } else {
                unsetenv(name);
            }
        }
    } r_hot("MC_REREGISTER_HOT_FIRST"), r_bk("MC_REREGISTER_BACKUP_AS_PRIMARY");
    setenv("MC_REREGISTER_HOT_FIRST", "0", 1);
    setenv("MC_REREGISTER_BACKUP_AS_PRIMARY", "1", 1);

    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "hot_first_off_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/hot_first_off";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    std::string p1(4096, '1'), p2(4096, '2');
    std::unordered_map<std::string, std::vector<Slice>> bk_batch{
        {"bk_keep", {Slice{p1.data(), p1.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(bk_batch,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());
    std::unordered_map<std::string, std::vector<Slice>> pr_batch{
        {"pr_keep", {Slice{p2.data(), p2.size()}}},
    };
    ASSERT_TRUE(backend
                    ->BatchOffload(pr_batch,
                                   [](const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&) {
                                       return ErrorCode::OK;
                                   })
                    .has_value());

    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));

    auto has_bk = client.value()->IsExist("bk_keep");
    ASSERT_TRUE(has_bk.has_value());
    EXPECT_TRUE(has_bk.value())
        << "MC_REREGISTER_HOT_FIRST=0 disabled pinned backup recovery";
    auto has_pr = client.value()->IsExist("pr_keep");
    ASSERT_TRUE(has_pr.has_value());
    EXPECT_TRUE(has_pr.value());
    EXPECT_EQ(backend->GetBackupUsage().pinned_buckets, 0u);
}

// Single point of effect (P3): Heartbeat() publishes BeginReregEpoch(new_epoch)
// on the backend BEFORE storing FileStorage::rescan_epoch_. Even if paused
// right between the two publishes:
//   (1) an EnforceBackupPinCap that already listed pinned buckets before
//       BeginReregEpoch is rejected by DemoteBackupBucket under backend mutex_;
//   (2) a fresh EnforceBackupPinCap entering between the two publishes (while
//       MetadataResyncPending() is still false) sees rereg_pending_ == true
//       and returns without demoting.
// Also verifies rereg_pending_ remains true if the same-epoch rescan fails and
// clears once a rescan for that epoch succeeds.
TEST_F(FileStorageTest, PinCapBlockedBetweenBackendAndStorageEpochPublish) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "pincap_single_point_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/pincap_single_point";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    std::string payload(4096, 's');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"sp_pin_k", {Slice{payload.data(), payload.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(batch,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());
    ConfigurePinCapForTest(file_storage, /*capacity_bytes=*/1024,
                           /*high_ratio=*/0.9, /*low_ratio=*/0.5);

    // (1) Cap thread enters BEFORE BeginReregEpoch and parks after listing.
    std::promise<void> cap1_listed, cap1_resume;
    auto cap1_resume_f = cap1_resume.get_future().share();
    SetPinCapAfterListHook(file_storage, [&] {
        cap1_listed.set_value();
        cap1_resume_f.wait();
    });
    std::thread cap1([&] { file_storage.RunEnforceBackupPinCapForTest(); });
    cap1_listed.get_future().wait();

    // Pause Heartbeat() right between BeginReregEpoch and rescan_epoch_.store.
    std::promise<void> between_publishes, resume_hb;
    auto resume_hb_f = resume_hb.get_future().share();
    SetAfterBeginReregEpochHook(file_storage, [&] {
        between_publishes.set_value();
        resume_hb_f.wait();
    });

    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    auto hb = std::async(std::launch::async,
                         [&] { return FileStorageHeartbeat(file_storage); });
    between_publishes.get_future().wait();

    // At this exact point MetadataResyncPending() is still false, yet the
    // backend already published (epoch=1, pending=true).
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_TRUE(backend->GetReregState().pending);

    // Release cap1: must be rejected under backend mutex_.
    cap1_resume.set_value();
    cap1.join();
    EXPECT_EQ(file_storage.GetBackupScanStats().demoted_cap, 0u);
    EXPECT_EQ(backend->GetBackupUsage().pinned_buckets, 1u);

    // (2) Fresh cap pass entering right in the gap must also refuse
    // immediately.
    SetPinCapAfterListHook(file_storage, {});
    file_storage.RunEnforceBackupPinCapForTest();
    EXPECT_EQ(file_storage.GetBackupScanStats().demoted_cap, 0u);
    EXPECT_EQ(backend->GetBackupUsage().pinned_buckets, 1u);

    // Resume heartbeat and wait for rescan to succeed -> rereg_pending_ clears.
    resume_hb.set_value();
    ASSERT_TRUE(hb.get().has_value());
    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_FALSE(backend->GetReregState().pending);
    auto exists = client.value()->IsExist("sp_pin_k");
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value());

    // Late CompleteReregEpoch from an older epoch must not clear rereg_pending_
    // for a newer epoch; only completing the current epoch clears it.
    SetAfterBeginReregEpochHook(file_storage, {});
    const uint64_t cur = backend->GetReregState().epoch;
    backend->BeginReregEpoch(cur + 1);
    backend->CompleteReregEpoch(cur);
    EXPECT_TRUE(backend->GetReregState().pending);
    backend->CompleteReregEpoch(cur + 1);
    EXPECT_FALSE(backend->GetReregState().pending);
}

// Fix 1: If an already-running rescan worker finishes the newly bumped epoch
// while Heartbeat() is still in ReportSsdCapacity (before calling
// EnsureMetadataRescan), EnsureMetadataRescan() sees !MetadataResyncPending()
// and does not launch a redundant full rescan.
TEST_F(FileStorageTest, EnsureMetadataRescanSkipsAlreadyCompletedEpoch) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "skip_done_epoch_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/skip_done_epoch";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());

    // Start failover 1 and park the worker right before resolving epoch 1.
    std::atomic<int> rounds{0};
    std::promise<void> r1_reached, r1_release, r2_done;
    auto r1_release_f = r1_release.get_future().share();
    SetRescanDoneHook(file_storage, [&] {
        const int n = ++rounds;
        if (n == 1) {
            r1_reached.set_value();
            r1_release_f.wait();
        } else if (n == 2) {
            r2_done.set_value();
        }
    });
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    r1_reached.get_future().wait();

    // Failover 2: pause Heartbeat right before EnsureMetadataRescan (as if
    // ReportSsdCapacity took long enough for the running worker to pick up
    // epoch 2, finish it, and exit).
    SetBeforeEnsureRescanHook(file_storage, [&] {
        r1_release.set_value();
        r2_done.get_future().wait();
        WaitRescan(file_storage);
    });
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);

    EXPECT_EQ(rounds.load(), 2)
        << "EnsureMetadataRescan launched a redundant 3rd full rescan";
    EXPECT_FALSE(ResyncPending(file_storage));
}

// Fix 4: When a second failover remount bumps rescan_epoch_ mid-scan, the
// superseded round aborts at the next report_batch boundary instead of sending
// remaining cold batches, releases its in-flight buckets from
// registering_buckets_ so they stay evictable, and immediately starts a fresh
// round for the new master.
TEST_F(FileStorageTest, SecondRemountAbortsStaleRescanAtBatchBoundary) {
    struct EnvRestore {
        const char* name;
        std::optional<std::string> prev;
        explicit EnvRestore(const char* n) : name(n) {
            if (const char* v = std::getenv(n)) prev = v;
        }
        ~EnvRestore() {
            if (prev) {
                setenv(name, prev->c_str(), 1);
            } else {
                unsetenv(name);
            }
        }
    } r_batch("MC_REREGISTER_BATCH_KEYS"),
        r_max("MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE"),
        r_policy("MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY");
    setenv("MC_REREGISTER_BATCH_KEYS", "1", 1);
    // Cap at 6 buckets under LRU so writing 8 more after the rescan forces
    // eviction of every original bucket (proving none stayed stuck in
    // registering_buckets_ and lru_index_ stays intact).
    setenv("MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE", "32768", 1);
    setenv("MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY", "lru", 1);

    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "abort_stale_batch_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/abort_stale_batch";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    // Write 6 separate primary buckets so batch_keys=1 sends 6 batches per
    // full round.
    constexpr int kBuckets = 6;
    std::vector<std::string> bufs(kBuckets, std::string(4096, 'x'));
    for (int i = 0; i < kBuckets; ++i) {
        std::unordered_map<std::string, std::vector<Slice>> b{
            {"ab_k_" + std::to_string(i),
             {Slice{bufs[i].data(), bufs[i].size()}}},
        };
        ASSERT_TRUE(backend
                        ->BatchOffload(b,
                                       [](const std::vector<std::string>&,
                                          std::vector<StorageObjectMetadata>&) {
                                           return ErrorCode::OK;
                                       })
                        .has_value());
    }

    std::atomic<int> total_batches_sent{0};
    std::promise<void> batch1_done, release_batch1;
    auto release_batch1_f = release_batch1.get_future().share();
    SetAfterReportBatchHook(file_storage, [&](int /*batch_index*/) {
        const int n = ++total_batches_sent;
        if (n == 1) {
            batch1_done.set_value();
            release_batch1_f.wait();
        }
    });

    // Failover 1: let batch 1 complete, then trigger failover 2 while round 1
    // still has 5 remaining cold batches.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    batch1_done.get_future().wait();

    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    release_batch1.set_value();

    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_FALSE(backend->GetReregState().pending);
    // Round 1 sent 1 batch then aborted before batch 2; round 2 sent all 6 ->
    // 7 batches total instead of 12.
    EXPECT_EQ(total_batches_sent.load(), 1 + kBuckets)
        << "superseded round did not abort remaining cold batches";
    for (int i = 0; i < kBuckets; ++i) {
        auto ex = client.value()->IsExist("ab_k_" + std::to_string(i));
        ASSERT_TRUE(ex.has_value());
        EXPECT_TRUE(ex.value()) << "missing key ab_k_" << i;
    }

    // Prove none of the aborted round's buckets stayed pinned in
    // registering_buckets_: writing 8 fresh buckets evicts all original ones.
    std::vector<std::string> post_bufs(8, std::string(4096, 'y'));
    for (int i = 0; i < 8; ++i) {
        std::unordered_map<std::string, std::vector<Slice>> b{
            {"post_k_" + std::to_string(i),
             {Slice{post_bufs[i].data(), post_bufs[i].size()}}},
        };
        ASSERT_TRUE(backend
                        ->BatchOffload(b,
                                       [](const std::vector<std::string>&,
                                          std::vector<StorageObjectMetadata>&) {
                                           return ErrorCode::OK;
                                       })
                        .has_value());
    }
    for (int i = 0; i < kBuckets; ++i) {
        EXPECT_FALSE(backend->IsExist("ab_k_" + std::to_string(i)).value())
            << "aborted batch bucket ab_k_" << i
            << " remained stuck in registering_buckets_";
    }
}

// P2-1: If an exception escapes during a background metadata rescan round,
// StartMetadataRescan() must catch it, clear rescan_active_, keep
// rereg_pending_ true, and allow the next heartbeat tick to retry and finish
// re-registration cleanly instead of wedging rescan_active_ forever.
TEST_F(FileStorageTest, RescanExceptionClearsActiveAndRecoversOnNextHeartbeat) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "rescan_throw_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/rescan_throw";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    std::string p1(4096, 't'), p2(4096, 'u');
    std::unordered_map<std::string, std::vector<Slice>> b1{
        {"throw_k1", {Slice{p1.data(), p1.size()}}},
    };
    std::unordered_map<std::string, std::vector<Slice>> b2{
        {"throw_k2", {Slice{p2.data(), p2.size()}}},
    };
    ASSERT_TRUE(backend
                    ->BatchOffload(b1,
                                   [](const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&) {
                                       return ErrorCode::OK;
                                   })
                    .has_value());
    ASSERT_TRUE(backend
                    ->BatchOffload(b2,
                                   [](const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&) {
                                       return ErrorCode::OK;
                                   })
                    .has_value());

    // Make the first rescan throw inside ReRegisterOffloadedObjects (via the
    // batch hook, simulating an exception from ScanMeta/filesystem).
    std::atomic<int> hook_calls{0};
    SetAfterReportBatchHook(file_storage, [&](int /*batch_index*/) {
        if (hook_calls++ == 0) {
            throw std::runtime_error("simulated scan exception");
        }
    });
    struct EnvRestore {
        std::optional<std::string> prev;
        EnvRestore() {
            if (const char* v = std::getenv("MC_REREGISTER_BATCH_KEYS")) {
                prev = v;
            }
            setenv("MC_REREGISTER_BATCH_KEYS", "1", 1);
        }
        ~EnvRestore() {
            if (prev) {
                setenv("MC_REREGISTER_BATCH_KEYS", prev->c_str(), 1);
            } else {
                unsetenv("MC_REREGISTER_BATCH_KEYS");
            }
        }
    } r_batch;

    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    // Round 1 threw -> still pending (both resync flag and backend
    // rereg_pending_), and throw_k2 was not registered yet.
    EXPECT_TRUE(ResyncPending(file_storage));
    EXPECT_TRUE(backend->GetReregState().pending);

    // Next heartbeat tick must launch retry and succeed (not wedged by
    // rescan_active_ == true).
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage))
        << "rescan_active_ stayed wedged after exception";
    EXPECT_FALSE(backend->GetReregState().pending);
    auto has_k1 = client.value()->IsExist("throw_k1");
    auto has_k2 = client.value()->IsExist("throw_k2");
    ASSERT_TRUE(has_k1.has_value());
    ASSERT_TRUE(has_k2.has_value());
    EXPECT_TRUE(has_k1.value());
    EXPECT_TRUE(has_k2.value());
}

// P2-2 end-to-end: First rescan round fails; while retry is pending for the
// same failover epoch, the new master commits a fresh pinned backup bucket
// B_new on this client. On the same-epoch retry, pre-failover backup B_old is
// recovered as a primary on the new master, while B_new stays a pinned backup
// and is NOT registered as a duplicate LOCAL_DISK primary on the new master.
TEST_F(FileStorageTest,
       SameEpochRescanRetryDoesNotConvertNewMastersFreshBackup) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "fresh_bk_retry_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/fresh_bk_retry";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    // Pre-failover pinned backup bucket B_old (backup_rereg_epoch == 0).
    std::string p_old(4096, 'o'), p_new(4096, 'n');
    std::unordered_map<std::string, std::vector<Slice>> b_old{
        {"old_bk_k", {Slice{p_old.data(), p_old.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(b_old,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());

    // Throw inside test_after_report_batch_hook_ (inside handler, before
    // flush() converts B_old) so the first rescan attempt fails while B_old
    // remains a pinned backup via ReleaseGuard.
    std::atomic<int> batch_hooks{0};
    SetAfterReportBatchHook(file_storage, [&](int /*batch_index*/) {
        if (batch_hooks++ == 0) {
            throw std::runtime_error("fail first round before conversion");
        }
    });

    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    ASSERT_TRUE(ResyncPending(file_storage));
    ASSERT_EQ(backend->GetBackupUsage().pinned_buckets, 1u);

    // While epoch 1 retry is still pending, commit a fresh pinned backup bucket
    // B_new acknowledged by the new master (backup_rereg_epoch == 1).
    std::unordered_map<std::string, std::vector<Slice>> b_new{
        {"new_bk_k", {Slice{p_new.data(), p_new.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(b_new,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());
    ASSERT_EQ(backend->GetBackupUsage().pinned_buckets, 2u);

    // Retry for the same epoch 1: B_old must be recovered and converted, while
    // B_new must stay pinned and NOT be registered as a primary LOCAL_DISK
    // replica on the new master.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_FALSE(backend->GetReregState().pending);
    EXPECT_EQ(backend->GetBackupUsage().pinned_buckets, 1u)
        << "fresh backup from current epoch was unpinned/converted on retry";

    auto has_old = client.value()->IsExist("old_bk_k");
    ASSERT_TRUE(has_old.has_value());
    EXPECT_TRUE(has_old.value());
    auto has_new = client.value()->IsExist("new_bk_k");
    ASSERT_TRUE(has_new.has_value());
    EXPECT_FALSE(has_new.value())
        << "fresh backup from current epoch was misreported as primary";
}

// High-priority regression + P3 root-cause fix:
// When OffloadObjectHeartbeat returns SEGMENT_NOT_FOUND and the subsequent
// MountLocalDiskSegment succeeds on the new master but its reply is lost
// (RPC_FAIL), the next heartbeat gets OK without SEGMENT_NOT_FOUND.
// Heartbeat() must:
//   1. Stamp BeginReregEpoch(new_epoch) BEFORE MountLocalDiskSegment, so any
//      fresh backup dispatched by the new master before the mount reply is
//      confirmed gets backup_rereg_epoch == new_epoch and is NOT misconverted;
//   2. Remember remount_rescan_needed_ and start the full metadata rescan on
//      the next OK heartbeat instead of skipping recovery for the master's
//      lifetime.
TEST_F(FileStorageTest,
       LostMountReplyStillTriggersRescanAndProtectsFreshBackup) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "lost_mount_reply_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/lost_mount_reply";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    // Pre-failover primary bucket and pinned backup bucket (epoch 0).
    std::string p_pr(4096, 'a'), p_old(4096, 'b'), p_new(4096, 'c');
    std::unordered_map<std::string, std::vector<Slice>> b_pr{
        {"lm_pr_k", {Slice{p_pr.data(), p_pr.size()}}},
    };
    ASSERT_TRUE(backend
                    ->BatchOffload(b_pr,
                                   [](const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&) {
                                       return ErrorCode::OK;
                                   })
                    .has_value());
    std::unordered_map<std::string, std::vector<Slice>> b_old{
        {"lm_old_bk_k", {Slice{p_old.data(), p_old.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(b_old,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());

    // Simulate server-side MountLocalDiskSegment succeeding while the client
    // receives RPC_FAIL (lost reply).
    SetMountLocalDiskOverride(
        file_storage, [&](bool enable) -> tl::expected<void, ErrorCode> {
            EXPECT_TRUE(
                client.value()->MountLocalDiskSegment(enable).has_value());
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        });

    // Failover: master forgets our disk tier and keys.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    auto hb1 = FileStorageHeartbeat(file_storage);
    ASSERT_FALSE(hb1.has_value());
    EXPECT_EQ(hb1.error(), ErrorCode::RPC_FAIL);
    // Backend epoch is ALREADY advanced with rereg_pending_ == true before
    // MountLocalDiskSegment returned!
    EXPECT_TRUE(backend->GetReregState().pending);
    EXPECT_EQ(backend->GetReregState().epoch, 1u);

    // Before the next heartbeat runs, the new master (which DID mount our disk
    // segment) dispatches a fresh backup B_new that commits locally: because
    // BeginReregEpoch(1) ran before MountLocalDiskSegment, B_new is stamped
    // with backup_rereg_epoch == 1.
    std::unordered_map<std::string, std::vector<Slice>> b_new{
        {"lm_new_bk_k", {Slice{p_new.data(), p_new.size()}}},
    };
    ASSERT_TRUE(
        backend
            ->BatchOffloadBackup(b_new,
                                 [](const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&) {
                                     return ErrorCode::OK;
                                 })
            .has_value());
    ASSERT_EQ(backend->GetBackupUsage().pinned_buckets, 2u);

    // Next heartbeat gets OK directly (no SEGMENT_NOT_FOUND), yet still runs
    // the deferred metadata rescan for epoch 1.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_FALSE(backend->GetReregState().pending);

    // Pre-failover primary and old pinned backup are recovered; fresh backup
    // from the new master stays pinned and is NOT misreported as primary.
    auto has_pr = client.value()->IsExist("lm_pr_k");
    ASSERT_TRUE(has_pr.has_value());
    EXPECT_TRUE(has_pr.value())
        << "primary key permanently missed after lost mount reply";
    auto has_old = client.value()->IsExist("lm_old_bk_k");
    ASSERT_TRUE(has_old.has_value());
    EXPECT_TRUE(has_old.value())
        << "old pinned backup permanently missed after lost mount reply";
    auto has_new = client.value()->IsExist("lm_new_bk_k");
    ASSERT_TRUE(has_new.has_value());
    EXPECT_FALSE(has_new.value()) << "fresh backup written during lost-mount "
                                     "window misreported as primary";
    EXPECT_EQ(backend->GetBackupUsage().pinned_buckets, 1u);
}

// P2-2: If std::async inside StartMetadataRescan() throws std::system_error
// (e.g. thread creation failure), EnsureMetadataRescan() must catch it, reset
// rescan_active_ to false, keep resync/rereg_pending_ pending, and let the next
// heartbeat tick recover cleanly instead of terminating the heartbeat thread or
// wedging rescan_active_ forever.
TEST_F(FileStorageTest, AsyncLaunchFailureResetsActiveAndRecoversOnNextTick) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "async_launch_fail_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/async_launch_fail";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    std::string p(4096, 'l');
    std::unordered_map<std::string, std::vector<Slice>> b{
        {"launch_fail_k", {Slice{p.data(), p.size()}}},
    };
    ASSERT_TRUE(backend
                    ->BatchOffload(b,
                                   [](const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&) {
                                       return ErrorCode::OK;
                                   })
                    .has_value());

    // Simulate std::async throwing std::system_error on the first launch.
    std::atomic<int> launches{0};
    SetBeforeAsyncLaunchHook(file_storage, [&] {
        if (launches++ == 0) {
            throw std::system_error(
                std::make_error_code(std::errc::resource_unavailable_try_again),
                "simulated thread creation failure");
        }
    });

    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    // Must not throw out of Heartbeat(); resync & backend pending stay true.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    EXPECT_TRUE(ResyncPending(file_storage));
    EXPECT_TRUE(backend->GetReregState().pending);
    EXPECT_EQ(launches.load(), 1);

    // Next heartbeat retries launching the rescan and completes recovery.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_EQ(launches.load(), 2);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_FALSE(backend->GetReregState().pending);
    auto exists = client.value()->IsExist("launch_fail_k");
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value());
}

// Consecutive failover with a delayed/lost second MountLocalDiskSegment reply:
// Old worker (epoch 1) is paused between batch 1 and batch 2 of cold buckets.
// Second failover detects SEGMENT_NOT_FOUND, advances rescan_cancel_epoch_ to 2
// BEFORE MountLocalDiskSegment, succeeds mounting on the new master, and holds
// / drops the reply (rescan_epoch_ is still 1). Releasing the old worker must
// abort immediately before sending batch 2 (0 extra cold batches sent to the
// new master before mount confirmation); then the next OK heartbeat launches
// epoch 2 and recovers all keys.
TEST_F(FileStorageTest, SecondFailoverCancelsOldWorkerBeforeDelayedMountReply) {
    struct EnvRestore {
        const char* name;
        std::optional<std::string> prev;
        explicit EnvRestore(const char* n) : name(n) {
            if (const char* v = std::getenv(n)) prev = v;
        }
        ~EnvRestore() {
            if (prev) {
                setenv(name, prev->c_str(), 1);
            } else {
                unsetenv(name);
            }
        }
    } r_batch("MC_REREGISTER_BATCH_KEYS");
    setenv("MC_REREGISTER_BATCH_KEYS", "1", 1);

    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "cancel_before_mount_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/cancel_before_mount";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    auto backend = BucketBackend(file_storage);
    ASSERT_NE(backend, nullptr);

    constexpr int kBuckets = 6;
    std::vector<std::string> bufs(kBuckets, std::string(4096, 'c'));
    for (int i = 0; i < kBuckets; ++i) {
        std::unordered_map<std::string, std::vector<Slice>> b{
            {"cm_k_" + std::to_string(i),
             {Slice{bufs[i].data(), bufs[i].size()}}},
        };
        ASSERT_TRUE(backend
                        ->BatchOffload(b,
                                       [](const std::vector<std::string>&,
                                          std::vector<StorageObjectMetadata>&) {
                                           return ErrorCode::OK;
                                       })
                        .has_value());
    }

    // Pause epoch 1 worker right after batch 1 completes (between batch 1 and
    // batch 2), and track how many times a rescan worker is launched.
    std::atomic<int> worker_launches{0};
    SetBeforeAsyncLaunchHook(file_storage, [&] { ++worker_launches; });
    std::atomic<int> batches_sent{0};
    std::promise<void> batch1_done, release_worker;
    auto release_worker_f = release_worker.get_future().share();
    SetAfterReportBatchHook(file_storage, [&](int /*batch_index*/) {
        if (++batches_sent == 1) {
            batch1_done.set_value();
            release_worker_f.wait();
        }
    });

    // Failover 1: mounts normally, worker sends batch 1 then pauses.
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    batch1_done.get_future().wait();
    ASSERT_EQ(worker_launches.load(), 1);
    ASSERT_EQ(batches_sent.load(), 1);

    // Failover 2, attempt 1: mount fails before confirmation (RPC_FAIL), so
    // rescan_epoch_ is still 1 while rescan_cancel_epoch_ is already 2.
    std::atomic<int> mount_attempts{0};
    SetMountLocalDiskOverride(
        file_storage, [&](bool enable) -> tl::expected<void, ErrorCode> {
            const int attempt = ++mount_attempts;
            if (attempt == 1) {
                // First failure leaves segment unmounted on master.
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            // Second failure simulates server-side mount with lost reply.
            EXPECT_TRUE(
                client.value()->MountLocalDiskSegment(enable).has_value());
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        });
    ASSERT_TRUE(client.value()->UnmountLocalDiskSegment().has_value());
    auto hb2 = FileStorageHeartbeat(file_storage);
    ASSERT_FALSE(hb2.has_value());
    EXPECT_EQ(hb2.error(), ErrorCode::RPC_FAIL);

    // Release epoch 1 worker while epoch 2 mount reply is still unconfirmed:
    // it must abort BEFORE sending batch 2 (0 extra cold batches sent to the
    // new master) and exit cleanly.
    release_worker.set_value();
    WaitRescan(file_storage);
    EXPECT_EQ(batches_sent.load(), 1)
        << "old worker kept sending cold batches while epoch 2 mount reply was "
           "unconfirmed";
    EXPECT_EQ(worker_launches.load(), 1);
    EXPECT_TRUE(backend->GetReregState().pending);

    // Failover 2, attempt 2: heartbeat retries while mount is still
    // unconfirmed (rescan_epoch_ == 1 != rescan_cancel_epoch_ == 2 -> 3).
    // EnsureMetadataRescan("retry") at Heartbeat() entry MUST NOT relaunch the
    // already-canceled epoch 1 worker (no wasted bucket scan/sort per tick).
    auto hb3 = FileStorageHeartbeat(file_storage);
    ASSERT_FALSE(hb3.has_value());
    EXPECT_EQ(hb3.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(worker_launches.load(), 1)
        << "Heartbeat relaunched already-canceled worker while newer mount "
           "remained unconfirmed";
    EXPECT_EQ(batches_sent.load(), 1);
    EXPECT_TRUE(backend->GetReregState().pending);

    // Next normal heartbeat gets OK, confirms mount for epoch 3, and launches
    // exactly one new worker recovering all 6 keys.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());
    WaitRescan(file_storage);
    EXPECT_FALSE(ResyncPending(file_storage));
    EXPECT_FALSE(backend->GetReregState().pending);
    EXPECT_EQ(worker_launches.load(), 2);
    EXPECT_EQ(batches_sent.load(), 1 + kBuckets);
    for (int i = 0; i < kBuckets; ++i) {
        auto ex = client.value()->IsExist("cm_k_" + std::to_string(i));
        ASSERT_TRUE(ex.has_value());
        EXPECT_TRUE(ex.value()) << "missing key cm_k_" << i;
    }
}

// The heartbeat thread's wait merges two early wakeups: a re-mount on a
// new master (WakeHeartbeat sets heartbeat_wake_) and a fence the heartbeat
// has not applied yet (disk_fenced_ && !draining_). Either must cut the
// interval short; the one-shot wake flag is consumed, while an unapplied
// fence keeps the wait short until a tick applies it (draining_), after
// which the full interval applies again (no spinning).
TEST_F(FileStorageTest, HeartbeatWaitWakesOnRemountAndUnappliedFence) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path + "/heartbeat_wait";
    config.heartbeat_interval_seconds = 2;
    fs::create_directories(config.storage_filepath);
    FileStorage storage(config, nullptr, "localhost:9003");
    SetHeartbeatRunning(storage, true);

    using Clock = std::chrono::steady_clock;
    const auto kShort = std::chrono::milliseconds(1000);  // half an interval
    // Runs one wait on another thread, `trigger` 50 ms into it; returns how
    // long the wait took.
    auto timed_wait = [&](const std::function<void()>& trigger) {
        std::promise<void> entered;
        auto entered_f = entered.get_future();
        Clock::time_point start;
        auto done = std::async(std::launch::async, [&] {
            start = Clock::now();
            entered.set_value();
            WaitForNextHeartbeat(storage);
            return Clock::now();
        });
        entered_f.wait();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        if (trigger) trigger();
        const auto end = done.get();
        return end - start;
    };

    // Re-mount wakeup: returns early and consumes the flag.
    EXPECT_LT(timed_wait([&] { WakeHeartbeat(storage); }), kShort);
    EXPECT_FALSE(HeartbeatWakePending(storage));
    // With nothing pending, the full interval applies.
    EXPECT_GE(timed_wait({}), kShort);

    // Fence latched by the I/O path (OnDiskError sets it, then wakes) at the
    // same time as a re-mount wakeup: one early return...
    EXPECT_LT(timed_wait([&] {
                  SetFenceState(storage, /*fenced=*/true, /*draining=*/false);
                  WakeHeartbeat(storage);
              }),
              kShort);
    EXPECT_FALSE(HeartbeatWakePending(storage));
    // ...and, the flag consumed, the unapplied fence alone still returns at
    // once, so the next tick runs ApplyDiskFence without waiting.
    EXPECT_LT(timed_wait({}), kShort);
    EXPECT_LT(timed_wait({}), kShort);

    // Fence applied by a tick (draining_): back to the full interval.
    SetFenceState(storage, /*fenced=*/true, /*draining=*/true);
    EXPECT_GE(timed_wait({}), kShort);
    // A wakeup still cuts it short (e.g. shutdown, or a later re-mount).
    EXPECT_LT(timed_wait([&] { WakeHeartbeat(storage); }), kShort);

    // Shutdown returns at once even without a notify.
    SetHeartbeatRunning(storage, false);
    EXPECT_LT(timed_wait({}), kShort);
}

TEST_F(FileStorageTest, NotifyEvictedDiskReplicasUsesTenantScopedKeys) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "tenant_notify_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    auto mount_result = client.value()->MountLocalDiskSegment(true);
    ASSERT_TRUE(mount_result.has_value())
        << "MountLocalDiskSegment failed: " << toString(mount_result.error());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/tenant_notify";
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);

    const std::string key = "shared_key";
    std::vector<OffloadTaskItem> tasks = {
        {.tenant_id = "tenant_a", .key = key, .size = 128},
        {.tenant_id = "tenant_b", .key = key, .size = 128},
    };
    std::vector<StorageObjectMetadata> metadatas;
    metadatas.reserve(tasks.size());
    for (const auto& task : tasks) {
        metadatas.push_back(StorageObjectMetadata{
            .bucket_id = 0,
            .offset = 0,
            .key_size = static_cast<int64_t>(task.key.size()),
            .data_size = task.size,
            .transport_endpoint = local_rpc_addr,
        });
    }
    ASSERT_TRUE(client.value()->NotifyOffloadSuccess(tasks, metadatas));

    for (const auto& task : tasks) {
        auto before = client.value()->BatchQuery({key}, task.tenant_id);
        ASSERT_EQ(before.size(), 1);
        ASSERT_TRUE(before[0].has_value());
        bool has_local_disk_replica = false;
        for (const auto& replica : before[0]->replicas) {
            has_local_disk_replica |= replica.is_local_disk_replica();
        }
        ASSERT_TRUE(has_local_disk_replica);
    }

    auto notify_result = FileStorageNotifyEvictedDiskReplicas(
        file_storage, {TenantId("tenant_a").MakeScopedKey(key),
                       TenantId("tenant_b").MakeScopedKey(key)});
    ASSERT_TRUE(notify_result.has_value());

    for (const auto& task : tasks) {
        auto after = client.value()->BatchQuery({key}, task.tenant_id);
        ASSERT_EQ(after.size(), 1);
        ASSERT_FALSE(after[0].has_value());
        EXPECT_EQ(after[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

// Regression test for issue #2827: under concurrent/repeat offload of the same
// keys, the bucket backend rejects a whole bucket atomically with
// OBJECT_ALREADY_EXISTS (see BucketStorageBackend duplicate-key tests). That
// error must be treated as a per-bucket soft failure so OffloadObjects reports
// the keys back to the master and continues, rather than aborting the whole
// offload cycle and leaving master/SSD metadata inconsistent (which surfaced as
// spurious INVALID_KEY on the read path). It stays alongside INVALID_READ,
// while genuinely fatal errors (e.g. KEYS_ULTRA_LIMIT, INTERNAL_ERROR) do not.
TEST_F(FileStorageTest, DuplicateOffloadErrorIsPerBucketSoftError) {
    EXPECT_TRUE(
        CallIsPerBucketSoftOffloadError(ErrorCode::OBJECT_ALREADY_EXISTS));
    EXPECT_TRUE(CallIsPerBucketSoftOffloadError(ErrorCode::INVALID_READ));

    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::KEYS_ULTRA_LIMIT));
    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::INTERNAL_ERROR));
    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::INVALID_KEY));
    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::OK));
}

TEST_F(FileStorageTest, BatchLoad_WithStorageBackendAdaptor) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_backend_type = StorageBackendType::kFilePerKey;
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "FileStorageTestDir";

    auto total_path = fs::path(data_path) / file_per_key_config.fsdir;
    fs::create_directories(total_path);

    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    auto offload_res =
        FileStorageBatchOffload(fileStorage, keys, sizes, batch_data);
    ASSERT_TRUE(offload_res) << "FileStorageBatchOffload failed";

    auto allocate_res = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_res) << "FileStorageAllocateBatch failed";

    auto batch = std::move(allocate_res.value());

    auto load_res = FileStorageBatchLoad(fileStorage, batch->slices);
    ASSERT_TRUE(load_res) << "FileStorageBatchLoad failed";

    for (const auto& it : batch->slices) {
        const std::string& key = it.first;
        const Slice& slice = it.second;
        std::string data(static_cast<char*>(slice.ptr), slice.size);

        auto found = batch_data.find(key);
        ASSERT_TRUE(found != batch_data.end())
            << "key not found in batch_data: " << key;
        EXPECT_EQ(data, found->second);
    }
}

TEST_F(FileStorageTest, BatchLoadRecordsSsdMetrics) {
    // Setup: write data to storage backend via BatchOffloadUtil
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;

    // Create FileStorage WITH SsdMetric
    SsdMetric ssd_metric;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003",
                            &ssd_metric);

    // Write test data to disk
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    // Allocate buffers and call BatchLoad (read path)
    auto allocate_res = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_res);

    auto load_result =
        FileStorageBatchLoad(fileStorage, allocate_res.value()->slices);
    ASSERT_TRUE(load_result);

    // Verify SSD read metrics were recorded
    EXPECT_EQ(ssd_metric.ssd_read_ops.value(),
              static_cast<int64_t>(allocate_res.value()->slices.size()));

    // Verify bytes: sum of all slice sizes
    int64_t expected_bytes = 0;
    for (const auto& [key, slice] : allocate_res.value()->slices) {
        expected_bytes += slice.size;
    }
    EXPECT_EQ(ssd_metric.ssd_read_bytes.value(), expected_bytes);
    EXPECT_GT(expected_bytes, 0);

    // Verify latency histogram has exactly 1 observation (one BatchLoad call)
    auto buckets = ssd_metric.ssd_read_latency_us.get_bucket_counts();
    int64_t total_observations = 0;
    for (auto& b : buckets) {
        total_observations += b->value();
    }
    EXPECT_EQ(total_observations, 1);

    // Write metrics should remain 0 (BatchOffloadUtil bypasses FileStorage)
    EXPECT_EQ(ssd_metric.ssd_write_ops.value(), 0);
    EXPECT_EQ(ssd_metric.ssd_write_bytes.value(), 0);

    LOG(INFO) << "SSD read metrics after BatchLoad: ops="
              << ssd_metric.ssd_read_ops.value()
              << ", bytes=" << ssd_metric.ssd_read_bytes.value();
}

TEST_F(FileStorageTest, BatchLoadFailureDoesNotRecordSsdMetrics) {
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;

    SsdMetric ssd_metric;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003",
                            &ssd_metric);

    // Init storage backend so we can call BatchLoad
    // But load with keys that don't exist on disk -> should fail
    std::unordered_map<std::string, Slice> batch_object;
    char dummy_buf[4096] = {};
    batch_object["nonexistent_key_1"] = Slice{dummy_buf, 4096};
    batch_object["nonexistent_key_2"] = Slice{dummy_buf, 8192};

    auto result = FileStorageBatchLoad(fileStorage, batch_object);
    // Expect failure (keys don't exist on disk)
    EXPECT_FALSE(result);

    // Metrics should remain 0 - failed operations are not counted
    EXPECT_EQ(ssd_metric.ssd_read_ops.value(), 0);
    EXPECT_EQ(ssd_metric.ssd_read_bytes.value(), 0);

    auto buckets = ssd_metric.ssd_read_latency_us.get_bucket_counts();
    int64_t total_observations = 0;
    for (auto& b : buckets) {
        total_observations += b->value();
    }
    EXPECT_EQ(total_observations, 0);

    LOG(INFO) << "SSD metrics after failed BatchLoad: ops="
              << ssd_metric.ssd_read_ops.value()
              << ", bytes=" << ssd_metric.ssd_read_bytes.value();
}

TEST_F(FileStorageTest, NullSsdMetricDoesNotCrash) {
    // FileStorage with nullptr SsdMetric should work fine (no metrics recorded)
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;

    // nullptr SsdMetric (default)
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    auto allocate_res = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_res);

    auto load_result =
        FileStorageBatchLoad(fileStorage, allocate_res.value()->slices);
    ASSERT_TRUE(load_result);
    // No crash = success. No metrics pointer, so nothing to verify.
}

// Issue #3709: a RemoveAll-style physical wipe of the SSD files while master
// still tracks the key's LOCAL_DISK replica leaves a dangling entry. A Put
// for the same key must not report success while storing nothing: the client
// evicts the dangling replica and retries PutStart, so the new data is
// actually written.

TEST_F(FileStorageTest, RemoveAllPreservesManagedSsdPayload) {
    RunManagedRemoveAllScenario();
}

TEST_F(FileStorageTest, RemoveAllOrdinarySsdReclaimedAtWatermark) {
    RunOrdinaryRemoveAllReclaimScenario(StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, RemoveAllOrdinaryBucketReclaimedAtWatermark) {
    RunOrdinaryRemoveAllReclaimScenario(StorageBackendType::kBucket);
}

TEST_F(FileStorageTest, RemoveAllReclaimsOrdinaryFileBesideManagedFiles) {
    RunManagedRemoveAllScenario(true);
}

TEST_F(FileStorageTest, RemoveAllReclaimsOrdinaryFileAfterProtectedPrefix) {
    RunManagedRemoveAllScenario(true, true);
}

TEST_F(FileStorageTest, PutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    // The per-key file backend reports the wiped file as OBJECT_NOT_FOUND /
    // FILE_OPEN_FAIL, the original proof set.
    RunPutHealWipeScenario(data_path, StorageBackendType::kFilePerKey,
                           "_per_key");
}

TEST_F(FileStorageTest,
       PutAfterPhysicalWipeHealsDanglingLocalDiskReplicaOnBucket) {
    // The bucket backend's BatchLoad reports a missing key as INVALID_KEY
    // (fanganpai's production trace in #3709); the heal must still fire.
    RunPutHealWipeScenario(data_path, StorageBackendType::kBucket, "_bucket");
}

TEST_F(FileStorageTest,
       BatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    // The BatchPut twin of the scenario above: OBJECT_ALREADY_EXISTS results
    // on the batch path must not be converted to success for keys whose
    // backing file is gone. Two wiped keys and one fresh key go through one
    // batch; every key must really store.
    RunBatchPutHealWipeScenario(data_path);
}

TEST_F(FileStorageTest,
       SessionAndHcaBatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    RunBatchPutHealWipeScenario(data_path, true);
}

TEST_F(FileStorageTest,
       AffinityOnlyBatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    RunBatchPutHealWipeScenario(data_path, false, true);
}

TEST_F(FileStorageTest, ClassifyDiskErrno) {
    using Action = FileStorage::DiskErrorAction;
    for (int err : {ENODEV, ENXIO, EROFS, ESHUTDOWN}) {
        EXPECT_EQ(FileStorage::ClassifyDiskErrno(err), Action::kFence) << err;
    }
    for (int err : {EIO, EUCLEAN, EBADMSG, ENODATA, EREMOTEIO, EILSEQ,
                    ETIMEDOUT, ENOLINK}) {
        EXPECT_EQ(FileStorage::ClassifyDiskErrno(err), Action::kCheckFilesystem)
            << err;
    }
    // 0 is a logical failure (short read/write) with no syscall error.
    for (int err : {0, ENOSPC, EDQUOT, EFBIG, ENOENT, EEXIST, EACCES, EMFILE,
                    ENFILE, ENOMEM, EBADF, EISDIR, EINTR}) {
        EXPECT_EQ(FileStorage::ClassifyDiskErrno(err), Action::kIgnore) << err;
    }
}

// EIO on a filesystem that is shut down: the first failure fences the disk
// tier. Reads stop reaching the disk at once, offload stops, the heartbeat
// hands the queued offload task back to the master (releasing the memory
// replica it pinned), unmounts the segment and never re-mounts it.
TEST_F(FileStorageTest, DiskFenceEioOnDeadFilesystemFencesDiskTier) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_eio_dead", EIO, EIO, out);
    EXPECT_TRUE(out.fenced);
    EXPECT_EQ(out.filesystem_checks, 1);
    EXPECT_EQ(out.synced_checks, 0);  // a read failure checks without syncfs
    EXPECT_EQ(out.backend_loads, 1);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_TRUE(out.offload_released);
    EXPECT_EQ(out.fenced_gauge, 1);
    EXPECT_FALSE(out.fenced_offload_reached_backend);
    EXPECT_FALSE(out.fenced_span_load_reached_backend);
}

// EIO while the filesystem is alive (real fstat on the live directory): one
// bad file, not a dead disk. Nothing is fenced.
TEST_F(FileStorageTest, DiskFenceEioOnLiveFilesystemDoesNotFence) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_eio_live", EIO, kRealFilesystemCheck, out);
    EXPECT_FALSE(out.fenced);
    EXPECT_EQ(out.backend_loads, 2);
    EXPECT_TRUE(out.segment_mounted);
    EXPECT_TRUE(out.gauge_exported);
    EXPECT_EQ(out.fenced_gauge, 0);
}

// ENOSPC never fences and never consults the filesystem check, even when
// that check would fail: eviction can free space.
TEST_F(FileStorageTest, DiskFenceEnospcIsIgnored) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_enospc", ENOSPC, EIO, out);
    EXPECT_FALSE(out.fenced);
    EXPECT_EQ(out.filesystem_checks, 0);
    EXPECT_EQ(out.backend_loads, 2);
    EXPECT_TRUE(out.segment_mounted);
}

// ENODEV fences without a filesystem check, even when that check passes.
TEST_F(FileStorageTest, DiskFenceEnodevFencesWithoutFilesystemCheck) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_enodev", ENODEV, 0, out);
    EXPECT_TRUE(out.fenced);
    EXPECT_EQ(out.filesystem_checks, 0);
    EXPECT_EQ(out.backend_loads, 1);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_TRUE(out.offload_released);
}

// A read failure on a live filesystem (fstat up) fences only when the disk
// probe fails twice in a row: here the probe's write fails as on a disk
// that fails every I/O.
TEST_F(FileStorageTest, DiskFenceReadEioFencesWhenTheDiskProbeFailsTwice) {
    std::atomic<int> calls{0};
    auto storage = ProbedStorage("probe_dead", [](int) { return EIO; }, calls);
    InjectDiskError(*storage, EIO, "read");
    EXPECT_TRUE(IsDiskFenced(*storage));
    EXPECT_EQ(calls.load(), 2);
}

// One failed probe is one bad spot under the probe file, not a dead disk:
// the retry on a new file passes and nothing is fenced.
TEST_F(FileStorageTest, DiskFenceOneFailedProbeDoesNotFence) {
    std::atomic<int> calls{0};
    auto storage = ProbedStorage(
        "probe_spot", [](int n) { return n == 1 ? EIO : 0; }, calls);
    InjectDiskError(*storage, EIO, "preadv");
    EXPECT_FALSE(IsDiskFenced(*storage));
    EXPECT_EQ(calls.load(), 2);
}

// A probe that fails for a reason that says nothing about the disk (a full
// filesystem, no O_TMPFILE) is no evidence: no retry, no fence.
TEST_F(FileStorageTest, DiskFenceInconclusiveProbeDoesNotFence) {
    for (const int err : {ENOSPC, EOPNOTSUPP, EACCES}) {
        SCOPED_TRACE(strerror(err));
        std::atomic<int> calls{0};
        auto storage = ProbedStorage(
            "probe_inconclusive", [err](int) { return err; }, calls);
        InjectDiskError(*storage, EIO, "read");
        EXPECT_FALSE(IsDiskFenced(*storage));
        EXPECT_EQ(calls.load(), 1);
    }
}

// Errors that never reach the filesystem check never probe.
TEST_F(FileStorageTest, DiskFenceIgnoredErrorsDoNotProbe) {
    std::atomic<int> calls{0};
    auto storage =
        ProbedStorage("probe_ignored", [](int) { return EIO; }, calls);
    for (const int err : {ENOENT, ENOSPC, EINVAL}) {
        InjectDiskError(*storage, err, "read");
    }
    EXPECT_FALSE(IsDiskFenced(*storage));
    EXPECT_EQ(calls.load(), 0);
}

// Failures within kDiskProbeInterval of a probe share its result; a failure
// after it probes again, and that probe can fence.
TEST_F(FileStorageTest, DiskFenceProbesAtMostOncePerInterval) {
    std::atomic<int> calls{0};
    std::atomic<bool> dead{false};
    auto storage = ProbedStorage(
        "probe_rate", [&dead](int) { return dead.load() ? EIO : 0; }, calls);
    for (int i = 0; i < 5; ++i) InjectDiskError(*storage, EIO, "read");
    EXPECT_EQ(calls.load(), 1);
    dead.store(true);
    InjectDiskError(*storage, EIO, "read");  // within the interval
    EXPECT_FALSE(IsDiskFenced(*storage));
    EXPECT_EQ(calls.load(), 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    InjectDiskError(*storage, EIO, "read");
    EXPECT_TRUE(IsDiskFenced(*storage));
    EXPECT_EQ(calls.load(), 3);
}

// The real probe passes on a live directory, leaves no file behind, and
// keeps passing after the directory is renamed (it goes through the held
// fd). A whole check of a live root therefore passes too.
TEST_F(FileStorageTest, DiskProbePassesOnALiveDirectory) {
    const auto root = fs::path(data_path) / "probe_live";
    const auto renamed = fs::path(data_path) / "probe_live_renamed";
    fs::create_directories(root);
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = root.string();
    FileStorage storage(config, nullptr, "localhost:9004");
    EXPECT_EQ(ProbeDiskOnceOf(storage), 0);
    EXPECT_TRUE(fs::is_empty(root));
    fs::rename(root, renamed);
    EXPECT_EQ(ProbeDiskOnceOf(storage), 0);
    EXPECT_EQ(CheckFilesystemOf(storage, /*sync_first=*/false), 0);
    EXPECT_TRUE(fs::is_empty(renamed));
}

// The retry probes while the first probe's file is still held, so its
// block is another one: two failures are two places on the disk.
TEST_F(FileStorageTest, DiskProbeRetryGetsAnotherBlock) {
    const auto root = fs::path(data_path) / "probe_blocks";
    fs::create_directories(root);
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = root.string();
    FileStorage storage(config, nullptr, "localhost:9004");
    int first = -1;
    int second = -1;
    ASSERT_EQ(ProbeDiskOnceOf(storage, &first), 0);
    ASSERT_EQ(ProbeDiskOnceOf(storage, &second), 0);
    ASSERT_GE(first, 0);
    ASSERT_GE(second, 0);
    const auto a = FirstPhysicalOffset(first);
    const auto b = FirstPhysicalOffset(second);
    ::close(first);
    ::close(second);
    if (!a || !b) GTEST_SKIP() << "FIEMAP reports no extents here";
    EXPECT_NE(*a, *b);
}

// This branch treats storage_filepath as one directory, including commas.
// Holding its fd keeps the filesystem check valid if the path is renamed.
TEST_F(FileStorageTest, DiskFenceHoldsSingleOffloadRoot) {
    const auto root = fs::path(data_path) / "fence_root_a,fence_root_b";
    const auto renamed = fs::path(data_path) / "fence_root_renamed";
    fs::create_directories(root);
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = root.string();
    FileStorage file_storage(config, nullptr, "localhost:9004");
    const std::vector<int> fds = DiskRootFds(file_storage);
    ASSERT_EQ(fds.size(), 1u);
    EXPECT_GE(fds[0], 0);
    fs::rename(root, renamed);
    EXPECT_EQ(CheckFilesystemOf(file_storage, /*sync_first=*/false), 0);
    EXPECT_EQ(CheckFilesystemOf(file_storage, /*sync_first=*/true), 0);
}

TEST_F(FileStorageTest, DiskFenceReopensRootWhenHeldFdUnavailable) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path + "/fence_late_root";
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, nullptr, "localhost:9004");
    // The constructor can pass path validation and then fail to hold a root
    // fd (e.g. transient EMFILE). Reproduce that state without process-wide
    // fd exhaustion that would interfere with the other test threads.
    DropHeldDiskRootFds(file_storage);
    ASSERT_EQ(DiskRootFds(file_storage), std::vector<int>{-1});
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    ASSERT_TRUE(fs::is_directory(config.storage_filepath));
    EXPECT_EQ(CheckFilesystemOf(file_storage, /*sync_first=*/true), 0);
    // A healthy filesystem does not turn a file error into
    // a tier-wide fence; the reopened fd is scoped to the check.
    InjectDiskError(file_storage, EIO, "pwritev");
    EXPECT_FALSE(IsDiskFenced(file_storage));
}

// A carried task that is also a busy retry is one task: the fence NACKs it
// once, so a later NACK cannot release a new task of the key (all-PR
// review, P2-1).
TEST_F(FileStorageTest, DiskFenceDoesNotNackCarriedBusyTwice) {
    RunFenceBusyCarryRecreationScenario();
}

// A task carried across a bucket deferral (#3006) is NACKed by the fence:
// nothing re-emits the pool afterwards, and the task would pin its source
// replica until the master's TTL reaper.
TEST_F(FileStorageTest, DiskFenceNacksCarriedOffloadTasks) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_carry", EIO, EIO, out,
                         /*carry_before_fence=*/true);
    EXPECT_EQ(out.carried_before_fence, 1u);
    EXPECT_TRUE(out.fenced);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_EQ(out.carried_after_fence, 0u);
    EXPECT_TRUE(out.offload_released);
}

// Concurrent failures do not run parallel filesystem checks: one that finds
// a check running is queued behind it. Once the running check fences, the
// queued failure needs no check. A write failure's check runs syncfs first.
TEST_F(FileStorageTest, DiskFenceRunsOneCheckAtATime) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    FileStorage file_storage(config, nullptr, "localhost:9003");
    std::vector<bool> synced;
    EXPECT_TRUE(FailDuringFilesystemCheck(file_storage, "pwritev", "preadv",
                                          {EIO}, synced));
    EXPECT_EQ(synced, std::vector<bool>{true});
}

// A write failure that arrives during a read failure's fstat-only check is
// checked after it, with syncfs: XFS is usually still up until syncfs forces
// the log write, so only the write's check can find the dead device.
TEST_F(FileStorageTest, DiskFenceChecksWriteFailureQueuedBehindReadCheck) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    FileStorage file_storage(config, nullptr, "localhost:9003");
    std::vector<bool> synced;
    EXPECT_TRUE(FailDuringFilesystemCheck(file_storage, "preadv", "pwritev",
                                          {0, EIO}, synced));
    EXPECT_EQ(synced, (std::vector<bool>{false, true}));
}

// When the queued check passes too, the checking slot is released: a later
// failure runs its own check.
TEST_F(FileStorageTest, DiskFenceQueuedCheckReleasesTheCheckingSlot) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    FileStorage file_storage(config, nullptr, "localhost:9003");
    std::vector<bool> synced;
    EXPECT_FALSE(FailDuringFilesystemCheck(file_storage, "preadv", "pwritev",
                                           {0, 0}, synced));
    EXPECT_EQ(synced, (std::vector<bool>{false, true}));
    InjectDiskError(file_storage, EIO, "read");
    EXPECT_EQ(synced, (std::vector<bool>{false, true, false}));
    EXPECT_FALSE(IsDiskFenced(file_storage));
}

// A drain whose unmount RPC fails keeps its latch: the heartbeat must
// not re-mount, and once the master answers again the heartbeat retries the
// unmount. The master is restarted and the segment re-mounted behind the
// store's back, standing in for a master that kept the registration after
// the store's RPC failed (e.g. timed out during the master's sweep).
TEST_F(FileStorageTest, DrainUnmountFailureKeepsLatchAndRetries) {
    auto master_root = fs::path(data_path) / "drain_retry_master";
    fs::create_directories(master_root);
    auto master_config = [&](int rpc, int metadata, int metrics) {
        auto builder = InProcMasterConfigBuilder()
                           .set_enable_offload(true)
                           .set_root_fs_dir(master_root.string());
        if (rpc > 0) {
            builder.set_rpc_port(rpc)
                .set_http_metadata_port(metadata)
                .set_http_metrics_port(metrics);
        }
        return builder.build();
    };
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(master_config(0, 0, 0)));
    const int rpc_port = master.rpc_port();
    const int metadata_port = master.http_metadata_port();
    const int metrics_port = master.http_metrics_port();

    const std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/drain_retry";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    // A heartbeat that is not skipped runs a full pass, which needs an
    // initialized backend (Init() does this in production).
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());

    master.Stop();
    ASSERT_FALSE(file_storage.DrainLocalDiskSegment(0).has_value());
    EXPECT_TRUE(IsDraining(file_storage));
    (void)FileStorageHeartbeat(file_storage);  // master down: no-op
    EXPECT_TRUE(IsDraining(file_storage));

    ASSERT_TRUE(
        master.Start(master_config(rpc_port, metadata_port, metrics_port)));
    bool remounted = false;
    for (int i = 0; i < 100 && !remounted; ++i) {
        remounted = client.value()->MountLocalDiskSegment(true).has_value();
        if (!remounted) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    }
    ASSERT_TRUE(remounted) << "client did not reach the restarted master";

    for (int i = 0; i < 2; ++i) {
        (void)FileStorageHeartbeat(file_storage);
    }
    EXPECT_TRUE(IsDraining(file_storage));
    std::vector<OffloadTaskItem> offload_items;
    auto heartbeat_rpc =
        client.value()->OffloadObjectHeartbeat(true, offload_items);
    ASSERT_FALSE(heartbeat_rpc.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat_rpc.error());
}

}  // namespace mooncake

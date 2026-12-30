// Bucket backend support for SSD backup buckets: counted separately, hidden
// from the re-registration scan, deleted at restart.

#include <glog/logging.h>
#include <functional>
#include <future>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <thread>
#include <string>
#include <unordered_map>
#include <vector>

#include "storage_backend.h"

namespace mooncake::test {
namespace fs = std::filesystem;

class StorageBackendBackupTest : public ::testing::Test {
   protected:
    void SetUp() override {
        dir_ = fs::temp_directory_path() /
               ("mc_backup_bucket_test_" + std::to_string(::getpid()));
        fs::remove_all(dir_);
        fs::create_directories(dir_);
        config_.storage_filepath = dir_.string();
    }
    void TearDown() override { fs::remove_all(dir_); }

    // Write one bucket with `n` keys; returns the bucket id.
    int64_t Write(BucketStorageBackend& backend, const std::string& prefix,
                  int n, bool backup) {
        data_.clear();
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (int i = 0; i < n; ++i) {
            data_.push_back(std::string(4096, static_cast<char>('a' + i)));
        }
        for (int i = 0; i < n; ++i) {
            batch[prefix + std::to_string(i)] = {
                Slice{data_[i].data(), data_[i].size()}};
        }
        auto handler = [](const std::vector<std::string>&,
                          std::vector<StorageObjectMetadata>&) {
            return ErrorCode::OK;
        };
        auto res = backup ? backend.BatchOffloadBackup(batch, handler)
                          : backend.BatchOffload(batch, handler);
        EXPECT_TRUE(res.has_value());
        return res.value_or(-1);
    }

    size_t ScanKeys(BucketStorageBackend& backend) {
        std::vector<std::string> keys;
        std::vector<StorageObjectMetadata> metas;
        std::vector<int64_t> buckets;
        auto r = backend.BucketScan(0, keys, metas, buckets, 100000);
        EXPECT_TRUE(r.has_value());
        return keys.size();
    }

    fs::path dir_;
    FileStorageConfig config_;
    BucketBackendConfig bucket_config_;
    std::vector<std::string> data_;
};

TEST_F(StorageBackendBackupTest, BackupBucketLifecycle) {
    int64_t backup_id = -1;
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        Write(backend, "primary_", 3, false);
        EXPECT_EQ(backend.GetBackupUsedBytes(), 0);
        backup_id = Write(backend, "backup_", 2, true);
        ASSERT_GT(backup_id, 0);
        EXPECT_GE(backend.GetBackupUsedBytes(), 2 * 4096);
        EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
        EXPECT_EQ(backend.GetBackupUsage().pinned_bytes,
                  backend.GetBackupUsage().total_bytes);
        EXPECT_TRUE(fs::exists(dir_ / (std::to_string(backup_id) + ".backup")));

        // Backup keys are readable locally but not re-registered by a scan.
        auto exists = backend.IsExist("backup_0");
        ASSERT_TRUE(exists.has_value());
        EXPECT_TRUE(exists.value());
        EXPECT_EQ(ScanKeys(backend), 3u);
    }
    // Restart: the backup bucket and its marker are gone; primary survives.
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        EXPECT_EQ(backend.GetBackupUsedBytes(), 0);
        EXPECT_EQ(ScanKeys(backend), 3u);
        auto exists = backend.IsExist("backup_0");
        ASSERT_TRUE(exists.has_value());
        EXPECT_FALSE(exists.value());
        EXPECT_FALSE(
            fs::exists(dir_ / (std::to_string(backup_id) + ".backup")));
        EXPECT_FALSE(fs::exists(dir_ / (std::to_string(backup_id) + ".meta")));
    }
}

TEST_F(StorageBackendBackupTest, PinnedSurvivesEvictionUntilDemoted) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    // Room for about three 2-key buckets.
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t backup_id = Write(backend, "bk_", 2, true);
    ASSERT_GT(backup_id, 0);
    for (int r = 0; r < 6; ++r) {
        Write(backend, "p" + std::to_string(r) + "_", 2, false);
    }
    // Primaries were evicted to make room; the pinned backup was not.
    EXPECT_TRUE(backend.IsExist("bk_0").value());
    EXPECT_FALSE(backend.IsExist("p0_0").value());
    auto pinned = backend.ListPinnedBackupBuckets(32);
    ASSERT_EQ(pinned.size(), 1u);
    EXPECT_EQ(pinned[0].bucket_id, backup_id);
    EXPECT_EQ(pinned[0].sample_keys.size(), 2u);

    // Refresh touches only backup buckets.
    EXPECT_EQ(backend.RefreshBackupKeys({"bk_0", "bk_1", "p5_0", "nope"}), 2u);

    // Demoted with the oldest possible time: the next write evicts it first.
    ASSERT_TRUE(backend.DemoteBackupBucket(backup_id, int64_t{0}));
    EXPECT_FALSE(backend.DemoteBackupBucket(backup_id));
    EXPECT_EQ(backend.GetBackupUsage().pinned_bytes, 0);
    EXPECT_GT(backend.GetBackupUsage().total_bytes, 0);
    Write(backend, "q_", 2, false);
    EXPECT_FALSE(backend.IsExist("bk_0").value());
    EXPECT_TRUE(backend.IsExist("p5_0").value());
    // Counters follow the eviction.
    EXPECT_EQ(backend.GetBackupUsage().total_bytes, 0);
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
}

TEST_F(StorageBackendBackupTest, FifoSkipsPinned) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "bk_", 2, true);  // oldest bucket, pinned
    for (int r = 0; r < 6; ++r) {
        Write(backend, "p" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_TRUE(backend.IsExist("bk_0").value());
    EXPECT_FALSE(backend.IsExist("p0_0").value());
}

TEST_F(StorageBackendBackupTest, PrimaryRefreshDoesNotTouchBackupMapping) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "primary_", 1, false);
    Write(backend, "backup_", 1, true);
    const auto before = backend.ListPinnedBackupBuckets(1);
    ASSERT_EQ(before.size(), 1u);

    // A delayed primary refresh can find a backup under the same local key.
    // It must neither count nor refresh that backup (backup refresh has its
    // own path), and missing/previously-evicted keys stay harmless no-ops.
    EXPECT_EQ(backend.RefreshKeys({"primary_0", "backup_0", "missing"}), 1u);
    const auto after = backend.ListPinnedBackupBuckets(1);
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0].last_access_ns, before[0].last_access_ns);
    EXPECT_EQ(backend.RefreshKeys({"backup_0", "missing"}), 0u);
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
}

TEST_F(StorageBackendBackupTest, SampleRotatesWithSeed) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "s_", 20, true);  // 20 keys, sample 5 -> strides of 4
    auto keys_for = [&](uint64_t seed) {
        auto pinned = backend.ListPinnedBackupBuckets(5, seed);
        EXPECT_EQ(pinned.size(), 1u);
        return pinned.at(0).sample_keys;
    };
    const auto a = keys_for(0), b = keys_for(1), c = keys_for(4);
    ASSERT_EQ(a.size(), 5u);
    EXPECT_NE(a, b);  // different offset within each stride
    EXPECT_EQ(a, c);  // offset wraps with the stride length
    std::set<std::string> all;
    for (uint64_t seed = 0; seed < 4; ++seed) {
        for (const auto& k : keys_for(seed)) all.insert(k);
    }
    EXPECT_EQ(all.size(), 20u);  // every key is sampled by some seed
}

// A copy the master refused as stale is unmapped, so a backup of the new
// version of the same key can be written afterwards instead of being skipped
// as a duplicate.
TEST_F(StorageBackendBackupTest, ForgetStaleBackupThenRewrite) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "v_", 2, true);
    std::vector<std::string> committed;
    auto handler = [&](const std::vector<std::string>& keys,
                       std::vector<StorageObjectMetadata>&) {
        committed = keys;
        return ErrorCode::OK;
    };
    std::string v2(4096, 'z');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"v_0", {Slice{v2.data(), v2.size()}}}};
    EXPECT_EQ(backend.ForgetBackupKeys({"v_0", "absent"}), 1u);
    EXPECT_FALSE(backend.IsExist("v_0").value());
    EXPECT_TRUE(backend.IsExist("v_1").value());
    ASSERT_TRUE(backend.BatchOffloadBackup(batch, handler).has_value());
    EXPECT_EQ(committed, std::vector<std::string>{"v_0"});
}

// R1-F04: Remove + Put of a key whose old backup is still mapped here. The
// new version's backup replaces the old mapping and is registered, instead of
// being skipped as a duplicate (which left the new version unprotected). A
// failed registration restores the old mapping.
TEST_F(StorageBackendBackupTest, NewVersionBackupReplacesOldBackupMapping) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "nv_", 2, true);  // old backups: nv_0 = 'a', nv_1 = 'b'
    std::string v2(4096, 'z');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"nv_0", {Slice{v2.data(), v2.size()}}}};
    auto read_first = [&](const std::string& key) {
        std::unordered_map<std::string, Slice> read{
            {key, Slice{std::malloc(4096), 4096}}};
        EXPECT_TRUE(backend.BatchLoad(read).has_value());
        const char c = static_cast<char*>(read[key].ptr)[0];
        std::free(read[key].ptr);
        return c;
    };
    // Registration refused: the old backup stays mapped and readable.
    auto refuse = [](const std::vector<std::string>&,
                     std::vector<StorageObjectMetadata>&) {
        return ErrorCode::INVALID_PARAMS;
    };
    EXPECT_FALSE(backend.BatchOffloadBackup(batch, refuse).has_value());
    EXPECT_EQ(read_first("nv_0"), 'a');
    // Registration accepted: the new version is registered and served.
    std::vector<std::string> committed;
    auto ok = [&](const std::vector<std::string>& keys,
                  std::vector<StorageObjectMetadata>&) {
        committed = keys;
        return ErrorCode::OK;
    };
    ASSERT_TRUE(backend.BatchOffloadBackup(batch, ok).has_value());
    EXPECT_EQ(committed, std::vector<std::string>{"nv_0"});
    EXPECT_EQ(read_first("nv_0"), 'z');
    EXPECT_EQ(read_first("nv_1"), 'b');  // the rest of the old bucket stays
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 2u);
}

// P2-03 (review 2026-11-25): the scanner samples only keys still mapped to a
// bucket. After a newer backup replaced a key, or a stale write was undone,
// the old (or refused) bucket must not offer that key: the master answers
// residency per key and would report the newer copy's state. Covers "old
// bucket keeps part of its keys", "old bucket keeps none", "all keys of a
// write refused as stale" and "refused write puts the old mapping back".
TEST_F(StorageBackendBackupTest, SampleOnlyKeysStillMappedToTheBucket) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t old_id = Write(backend, "rk_", 2, true);  // rk_0, rk_1
    ASSERT_GT(old_id, 0);
    auto sample_of = [&](int64_t id) {
        std::set<std::string> keys;
        bool found = false;
        for (const auto& b : backend.ListPinnedBackupBuckets(32)) {
            if (b.bucket_id != id) continue;
            found = true;
            keys.insert(b.sample_keys.begin(), b.sample_keys.end());
        }
        EXPECT_TRUE(found) << "bucket " << id << " not pinned";
        return keys;
    };
    auto ok = [](const std::vector<std::string>&,
                 std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; };
    std::string v2(4096, 'z');
    std::unordered_map<std::string, std::vector<Slice>> one{
        {"rk_0", {Slice{v2.data(), v2.size()}}}};
    auto new_id = backend.BatchOffloadBackup(one, ok);
    ASSERT_TRUE(new_id.has_value());
    // Partly replaced: the old bucket offers only rk_1.
    EXPECT_EQ(sample_of(old_id), std::set<std::string>{"rk_1"});
    EXPECT_EQ(sample_of(*new_id), std::set<std::string>{"rk_0"});
    // Fully replaced: the old bucket offers nothing.
    std::unordered_map<std::string, std::vector<Slice>> other{
        {"rk_1", {Slice{v2.data(), v2.size()}}}};
    ASSERT_TRUE(backend.BatchOffloadBackup(other, ok).has_value());
    EXPECT_TRUE(sample_of(old_id).empty());

    // A write whose keys the master all refused as stale: nothing maps to
    // the new bucket; the displaced mapping (st_0 in its old bucket) is put
    // back and offered again by that bucket.
    const int64_t st_old = Write(backend, "st_", 1, true);
    std::vector<std::string> rejected;
    auto refuse_all = [&](const std::vector<std::string>& keys,
                          std::vector<StorageObjectMetadata>&) {
        rejected = keys;
        return ErrorCode::OK;
    };
    std::unordered_map<std::string, std::vector<Slice>> stale{
        {"st_0", {Slice{v2.data(), v2.size()}}}};
    auto st_new =
        backend.BatchOffloadBackup(stale, refuse_all, nullptr, &rejected);
    ASSERT_TRUE(st_new.has_value());
    ASSERT_EQ(rejected, std::vector<std::string>{"st_0"});
    EXPECT_TRUE(sample_of(*st_new).empty());
    EXPECT_EQ(sample_of(st_old), std::set<std::string>{"st_0"});
    // R11-GREEN-ONLY-BEGIN
    for (const auto& b : backend.ListPinnedBackupBuckets(0)) {
        const size_t want =
            b.bucket_id == old_id || b.bucket_id == *st_new ? 0u : 1u;
        EXPECT_EQ(b.live_keys, want) << "bucket " << b.bucket_id;
        EXPECT_TRUE(b.sample_keys.empty());  // sample_keys = 0
    }
    // R11-GREEN-ONLY-END
}

// R4 + review P1: a primary write over a key held here as a backup replaces
// the backup mapping only when the primary bucket commits. A failed
// registration restores the backup mapping; a successful one survives a
// restart while the rest of the backup bucket is dropped.
TEST_F(StorageBackendBackupTest, BackupKeyRewrittenAsPrimarySurvivesRestart) {
    std::string v(4096, 'p');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"kp_0", {Slice{v.data(), v.size()}}}};
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        Write(backend, "kp_", 2, true);  // backup bucket holding kp_0, kp_1
        // Grouping for a primary offload does not skip a backup-held key.
        std::vector<std::vector<std::string>> groups;
        std::vector<std::string> deferred;
        ASSERT_TRUE(
            backend
                .AllocateOffloadingBuckets({{"kp_0", 4096}}, groups, &deferred)
                .has_value());
        size_t grouped = deferred.size();
        for (const auto& g : groups) grouped += g.size();
        EXPECT_EQ(grouped, 1u);
        backend.ClearUngroupedOffloadingObjects();
        // Registration fails: the backup mapping is still there.
        auto fail = [](const std::vector<std::string>&,
                       std::vector<StorageObjectMetadata>&) {
            return ErrorCode::RPC_FAIL;
        };
        EXPECT_FALSE(backend.BatchOffload(batch, fail).has_value());
        EXPECT_TRUE(backend.IsExist("kp_0").value());
        EXPECT_EQ(ScanKeys(backend), 0u);  // still only a backup
        std::unordered_map<std::string, Slice> read{
            {"kp_0", Slice{std::malloc(4096), 4096}}};
        ASSERT_TRUE(backend.BatchLoad(read).has_value());
        EXPECT_EQ(static_cast<char*>(read["kp_0"].ptr)[0], 'a');  // backup data
        std::free(read["kp_0"].ptr);
        // Registration succeeds: now a primary.
        std::vector<std::string> committed;
        auto ok = [&](const std::vector<std::string>& keys,
                      std::vector<StorageObjectMetadata>&) {
            committed = keys;
            return ErrorCode::OK;
        };
        ASSERT_TRUE(backend.BatchOffload(batch, ok).has_value());
        EXPECT_EQ(committed, std::vector<std::string>{"kp_0"});
        EXPECT_EQ(ScanKeys(backend), 1u);
    }
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    EXPECT_TRUE(backend.IsExist("kp_0").value());   // primary kept
    EXPECT_FALSE(backend.IsExist("kp_1").value());  // backup dropped
}

// T1: a primary offload of a backup-held key that is deferred (too small to
// fill a bucket) leaves the backup mapping untouched and readable.
TEST_F(StorageBackendBackupTest, DeferredPrimaryKeepsBackupReadable) {
    bucket_config_.bucket_size_limit = 1LL << 30;  // nothing fills a bucket
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "kd_", 2, true);
    std::vector<std::vector<std::string>> groups;
    std::vector<std::string> deferred;
    ASSERT_TRUE(
        backend.AllocateOffloadingBuckets({{"kd_0", 4096}}, groups, &deferred)
            .has_value());
    EXPECT_TRUE(groups.empty());
    EXPECT_EQ(deferred, std::vector<std::string>{"kd_0"});
    EXPECT_TRUE(backend.IsExist("kd_0").value());
    std::unordered_map<std::string, Slice> read{
        {"kd_0", Slice{std::malloc(4096), 4096}}};
    ASSERT_TRUE(backend.BatchLoad(read).has_value());
    EXPECT_EQ(static_cast<char*>(read["kd_0"].ptr)[0], 'a');
    std::free(read["kd_0"].ptr);
}

// Review P1 (rollback window): while a failed primary write is rolled back,
// a concurrent reader never sees the backup-held key as missing.
TEST_F(StorageBackendBackupTest, RollbackNeverHidesBackup) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "kw_", 2, true);
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> missing{0}, checks{0};
    std::thread reader([&] {
        while (!stop.load()) {
            auto e = backend.IsExist("kw_0");
            if (!e.has_value() || !e.value()) ++missing;
            ++checks;
        }
    });
    std::string v(4096, 'p');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"kw_0", {Slice{v.data(), v.size()}}}};
    auto fail = [](const std::vector<std::string>&,
                   std::vector<StorageObjectMetadata>&) {
        return ErrorCode::RPC_FAIL;
    };
    for (int i = 0; i < 200; ++i) {
        EXPECT_FALSE(backend.BatchOffload(batch, fail).has_value());
    }
    stop = true;
    reader.join();
    EXPECT_GT(checks.load(), 0u);
    EXPECT_EQ(missing.load(), 0u);
    EXPECT_TRUE(backend.IsExist("kw_0").value());
}

// Review P2: the old backup bucket is evicted while the key points at the
// new primary bucket (so that eviction does not report it), then the primary
// registration fails. The rollback must report the key as evicted so the
// master stops advertising a backup this client no longer has.
TEST_F(StorageBackendBackupTest, LostBackupReportedAfterFailedRewrite) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t backup_id = Write(backend, "kl_", 2, true);
    std::string v(4096, 'p');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"kl_0", {Slice{v.data(), v.size()}}}};
    auto fail_after_evicting_backup = [&](const std::vector<std::string>&,
                                          std::vector<StorageObjectMetadata>&) {
        EXPECT_TRUE(backend.DeleteBucket(backup_id).has_value());
        return ErrorCode::RPC_FAIL;
    };
    auto ok = [](const std::vector<std::string>&,
                 std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; };
    std::string nv(4096, 'n');
    std::unordered_map<std::string, std::vector<Slice>> rewrite{
        {"kl_0", {Slice{nv.data(), nv.size()}}}};
    std::vector<std::string> reported;
    auto on_evicted = [&](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        reported.insert(reported.end(), keys.begin(), keys.end());
        // Review P2 (follow-up): until this notification is done, a new
        // backup of the same key must not land here, or the notification
        // would drop its master record.
        EXPECT_FALSE(backend.BatchOffloadBackup(rewrite, ok).has_value());
        return {};
    };
    EXPECT_FALSE(
        backend.BatchOffload(batch, fail_after_evicting_backup, on_evicted)
            .has_value());
    EXPECT_FALSE(backend.IsExist("kl_0").value());
    EXPECT_EQ(reported, std::vector<std::string>{"kl_0"});
    // Reservation released afterwards: the key can be backed up again.
    EXPECT_TRUE(backend.BatchOffloadBackup(rewrite, ok).has_value());
    EXPECT_TRUE(backend.IsExist("kl_0").value());
}

// Review P2 (in-flight write): a new backup Q of the same key is admitted
// (and written) while the key still points at the unregistered primary P,
// and commits only after P's rollback reserved the key for the lost-backup
// report. Q must not be committed or registered, or that report would drop
// Q's master record.
TEST_F(StorageBackendBackupTest, InflightBackupNotCommittedDuringLostReport) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t backup_id = Write(backend, "kq_", 2, true);
    std::string pv(4096, 'p'), qv(4096, 'q');
    std::unordered_map<std::string, std::vector<Slice>> primary{
        {"kq_0", {Slice{pv.data(), pv.size()}}}};
    std::unordered_map<std::string, std::vector<Slice>> q_batch{
        {"kq_0", {Slice{qv.data(), qv.size()}}}};

    std::promise<void> q_at_commit, release_q;
    auto release_q_future = release_q.get_future().share();
    std::vector<std::string> q_registered;
    std::future<tl::expected<int64_t, ErrorCode>> q_write;
    auto q_complete = [&](const std::vector<std::string>& keys,
                          std::vector<StorageObjectMetadata>&) {
        q_registered.insert(q_registered.end(), keys.begin(), keys.end());
        return ErrorCode::OK;
    };
    auto p_fails_after_q_admitted = [&](const std::vector<std::string>&,
                                        std::vector<StorageObjectMetadata>&) {
        // P is committed (key -> P), not registered. The old backup
        // bucket goes away, and Q gets admitted and written meanwhile.
        EXPECT_TRUE(backend.DeleteBucket(backup_id).has_value());
        backend.SetBeforeCommitHookForTest([&] {
            q_at_commit.set_value();
            release_q_future.wait();
        });
        q_write = std::async(std::launch::async, [&] {
            return backend.BatchOffloadBackup(q_batch, q_complete);
        });
        q_at_commit.get_future().wait();
        backend.SetBeforeCommitHookForTest(nullptr);
        return ErrorCode::RPC_FAIL;  // P's registration fails: rollback
    };
    std::vector<std::string> reported;
    auto on_evicted = [&](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        reported.insert(reported.end(), keys.begin(), keys.end());
        // The rollback has reserved the key; now let Q try to commit.
        release_q.set_value();
        EXPECT_EQ(q_write.wait_for(std::chrono::seconds(10)),
                  std::future_status::ready);
        return {};
    };
    EXPECT_FALSE(
        backend.BatchOffload(primary, p_fails_after_q_admitted, on_evicted)
            .has_value());
    ASSERT_TRUE(q_write.valid());
    (void)q_write.get();
    EXPECT_EQ(reported, std::vector<std::string>{"kq_0"});
    EXPECT_TRUE(q_registered.empty());
    EXPECT_FALSE(backend.IsExist("kq_0").value());
}

// Review F4: a primary bucket still waiting for its master registration is
// not evictable. Otherwise evicting it (here: the only unpinned bucket next
// to a pinned backup) races the rollback, which then cannot restore the
// backup mapping it replaced.
TEST_F(StorageBackendBackupTest, RegisteringPrimaryIsNotEvicted) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    constexpr size_t kMax = 64 * 1024;
    bucket_config_.max_total_size = kMax;
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "kr_", 1, true);  // pinned backup holding kr_0
    std::string pv(4096, 'p');
    // Fits next to the backup only once the 4 KiB primary is gone, so without
    // the fix the registering primary is the one bucket evicted for it.
    std::string xv(kMax - 2048, 'x');
    std::unordered_map<std::string, std::vector<Slice>> primary{
        {"kr_0", {Slice{pv.data(), pv.size()}}}};
    std::unordered_map<std::string, std::vector<Slice>> other{
        {"kx_0", {Slice{xv.data(), xv.size()}}}};
    auto ok = [](const std::vector<std::string>&,
                 std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; };
    auto fail_after_pressure = [&](const std::vector<std::string>&,
                                   std::vector<StorageObjectMetadata>&) {
        // The pinned backup and the registering primary are the only
        // buckets; neither may be evicted, so this write fails.
        EXPECT_FALSE(backend.BatchOffload(other, ok).has_value());
        EXPECT_TRUE(backend.IsExist("kr_0").value());
        return ErrorCode::RPC_FAIL;
    };
    EXPECT_FALSE(
        backend.BatchOffload(primary, fail_after_pressure).has_value());
    // The rollback put the backup mapping back.
    EXPECT_TRUE(backend.IsExist("kr_0").value());
}

// Review F5: when reporting a lost backup fails, the key stays reserved and
// is reported again by the next offload; only then can it be written here.
TEST_F(StorageBackendBackupTest, FailedLostReportIsRetried) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t backup_id = Write(backend, "kf_", 2, true);
    std::string v(4096, 'p');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"kf_0", {Slice{v.data(), v.size()}}}};
    auto ok = [](const std::vector<std::string>&,
                 std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; };
    auto fail_after_evicting_backup = [&](const std::vector<std::string>&,
                                          std::vector<StorageObjectMetadata>&) {
        EXPECT_TRUE(backend.DeleteBucket(backup_id).has_value());
        return ErrorCode::RPC_FAIL;
    };
    std::vector<std::vector<std::string>> reports;
    bool master_up = false;
    auto on_evicted = [&](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        reports.push_back(keys);
        if (!master_up) return tl::make_unexpected(ErrorCode::RPC_FAIL);
        return {};
    };
    EXPECT_FALSE(
        backend.BatchOffload(batch, fail_after_evicting_backup, on_evicted)
            .has_value());
    ASSERT_EQ(reports.size(), 1u);
    // Still reserved: a new copy of the key cannot land here yet.
    std::string nv(4096, 'n');
    std::unordered_map<std::string, std::vector<Slice>> again{
        {"kf_0", {Slice{nv.data(), nv.size()}}}};
    EXPECT_FALSE(backend.BatchOffloadBackup(again, ok).has_value());
    // The next offload that can report retries first.
    master_up = true;
    std::unordered_map<std::string, std::vector<Slice>> unrelated{
        {"kz_0", {Slice{nv.data(), nv.size()}}}};
    EXPECT_TRUE(backend.BatchOffload(unrelated, ok, on_evicted).has_value());
    ASSERT_EQ(reports.size(), 2u);
    EXPECT_EQ(reports[1], std::vector<std::string>{"kf_0"});
    EXPECT_TRUE(backend.BatchOffloadBackup(again, ok).has_value());
}

static size_t CountExt(const fs::path& dir, const std::string& ext) {
    size_t n = 0;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ext) ++n;
    }
    return n;
}

// F2: a crash part-way through deleting a backup bucket (here: data gone,
// metadata and marker left) must not let the bucket come back as a primary.
TEST_F(StorageBackendBackupTest, PartiallyDeletedBackupNeverLoadsAsPrimary) {
    int64_t id = -1;
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        Write(backend, "p_", 2, false);
        id = Write(backend, "bk_", 2, true);
    }
    // Simulate the crash window: only the data file was unlinked.
    for (const auto& e : fs::directory_iterator(dir_)) {
        if (e.path().stem() == std::to_string(id) &&
            e.path().extension() != ".meta" &&
            e.path().extension() != ".backup") {
            fs::remove(e.path());
        }
    }
    ASSERT_TRUE(fs::exists(dir_ / (std::to_string(id) + ".backup")));
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    EXPECT_FALSE(backend.IsExist("bk_0").value());
    EXPECT_EQ(ScanKeys(backend), 2u);  // only the primary bucket
    EXPECT_FALSE(fs::exists(dir_ / (std::to_string(id) + ".meta")));
    EXPECT_FALSE(fs::exists(dir_ / (std::to_string(id) + ".backup")));
}

// F10: RemoveAll and eviction leave no .backup markers behind.
TEST_F(StorageBackendBackupTest, RemoveAllAndEvictionDropMarkers) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t a = Write(backend, "ba_", 2, true);
    ASSERT_TRUE(backend.DemoteBackupBucket(a, int64_t{0}));
    for (int r = 0; r < 4; ++r)
        Write(backend, "p" + std::to_string(r) + "_", 2, false);
    EXPECT_FALSE(backend.IsExist("ba_0").value());  // evicted
    EXPECT_FALSE(fs::exists(dir_ / (std::to_string(a) + ".backup")));
    Write(backend, "bb_", 2, true);
    std::ofstream(dir_ / "999999.backup").put('x');  // stray, no files
    backend.RemoveAll();
    EXPECT_EQ(CountExt(dir_, ".backup"), 0u);
    EXPECT_EQ(CountExt(dir_, ".meta"), 0u);
}

// R10-Q1: a foreign file that only looks like a marker ("<id>-x.backup",
// "0<id>.backup", an out-of-range number) never deletes the primary bucket
// <id>, and is left alone; a canonical marker still deletes its backup.
TEST_F(StorageBackendBackupTest, NonCanonicalMarkerNeverDeletesPrimary) {
    int64_t primary = -1, backup = -1;
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        primary = Write(backend, "p_", 2, false);
        backup = Write(backend, "bk_", 2, true);
    }
    const std::string id = std::to_string(primary);
    const std::vector<std::string> foreign{
        id + "-not-a-bucket.backup", "0" + id + ".backup", "+" + id + ".backup",
        "99999999999999999999.backup"};
    for (const auto& f : foreign) std::ofstream(dir_ / f).put('x');
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    EXPECT_TRUE(fs::exists(dir_ / (id + ".meta")));
    EXPECT_TRUE(fs::exists(dir_ / (id + ".bucket")));
    EXPECT_EQ(ScanKeys(backend), 2u);
    std::unordered_map<std::string, Slice> read{
        {"p_0", Slice{std::malloc(4096), 4096}},
        {"p_1", Slice{std::malloc(4096), 4096}}};
    ASSERT_TRUE(backend.BatchLoad(read).has_value());
    EXPECT_EQ(std::string(static_cast<char*>(read["p_0"].ptr), 4096),
              std::string(4096, 'a'));
    EXPECT_EQ(std::string(static_cast<char*>(read["p_1"].ptr), 4096),
              std::string(4096, 'b'));
    for (auto& [k, s] : read) std::free(s.ptr);
    for (const auto& f : foreign) EXPECT_TRUE(fs::exists(dir_ / f)) << f;
    // The canonical marker of the real backup bucket did its job.
    EXPECT_FALSE(backend.IsExist("bk_0").value());
    EXPECT_FALSE(fs::exists(dir_ / (std::to_string(backup) + ".backup")));
    EXPECT_FALSE(fs::exists(dir_ / (std::to_string(backup) + ".meta")));
}

// R5-Q1: a backup whose cleanup at startup fails (here its data path is a
// non-empty directory, so it cannot be unlinked) keeps its marker, and its id
// stays reserved: the next new bucket gets a higher id and is never deleted
// on a later start as if it were that backup.
TEST_F(StorageBackendBackupTest, FailedMarkerCleanupReservesItsId) {
    int64_t high = -1;
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        high = Write(backend, "p_", 2, false) + 1000;
    }
    const std::string h = std::to_string(high);
    fs::create_directories(dir_ / (h + ".bucket") / "x");
    std::ofstream(dir_ / (h + ".backup")).put('x');
    int64_t next = -1;
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        EXPECT_TRUE(fs::exists(dir_ / (h + ".backup")));  // cleanup failed
        next = Write(backend, "n_", 2, false);
        EXPECT_GT(next, high);
    }
    fs::remove_all(dir_ / (h + ".bucket"));
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    EXPECT_TRUE(backend.IsExist("n_0").value());
    EXPECT_TRUE(fs::exists(dir_ / (std::to_string(next) + ".meta")));
    EXPECT_EQ(ScanKeys(backend), 4u);
    EXPECT_FALSE(fs::exists(dir_ / (h + ".backup")));  // now cleaned up
}

#ifdef USE_URING
// Concurrent primary and backup writes with use_uring enabled, verified by
// reading every byte back. Note: OpenFile currently opens write files as
// PosixFile (io_uring is used on reads), so this exercises concurrent Posix
// writes + io_uring reads today and will also cover the aligned_io_buffer_
// guard in WriteBucket if write-side io_uring is enabled in the future.
TEST_F(StorageBackendBackupTest, ConcurrentUringWritesKeepTheirBytes) {
    config_.use_uring = true;
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    constexpr int kRounds = 60;
    constexpr int kKeys = 4;
    constexpr size_t kValue = 1
                              << 20;  // 4 MiB buckets, under the 32 MiB buffer
    auto handler = [](const std::vector<std::string>&,
                      std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };
    auto fill = [](bool backup, int round, int key) {
        return static_cast<char>((backup ? 0x80 : 0x00) |
                                 ((round * kKeys + key) & 0x7f));
    };
    std::atomic<bool> failed{false};
    auto writer = [&](bool backup) {
        for (int r = 0; r < kRounds; ++r) {
            std::vector<std::string> values;
            values.reserve(kKeys);
            std::unordered_map<std::string, std::vector<Slice>> batch;
            for (int k = 0; k < kKeys; ++k) {
                values.emplace_back(kValue, fill(backup, r, k));
            }
            for (int k = 0; k < kKeys; ++k) {
                batch[(backup ? "bk_" : "pk_") + std::to_string(r) + "_" +
                      std::to_string(k)] = {
                    Slice{values[k].data(), values[k].size()}};
            }
            auto res = backup ? backend.BatchOffloadBackup(batch, handler)
                              : backend.BatchOffload(batch, handler);
            if (!res.has_value()) failed = true;
        }
    };
    std::thread a([&] { writer(false); });
    std::thread b([&] { writer(true); });
    a.join();
    b.join();
    ASSERT_FALSE(failed.load());
    size_t bad = 0;
    for (bool backup : {false, true}) {
        for (int r = 0; r < kRounds; ++r) {
            for (int k = 0; k < kKeys; ++k) {
                const std::string key = (backup ? "bk_" : "pk_") +
                                        std::to_string(r) + "_" +
                                        std::to_string(k);
                // io_uring reads whole 4 KiB blocks with O_DIRECT into the
                // destination and points the slice at the value inside it:
                // the buffer must be aligned and padded.
                void* buf = nullptr;
                ASSERT_EQ(posix_memalign(&buf, 4096, kValue + 2 * 4096), 0);
                std::unordered_map<std::string, Slice> read{
                    {key, Slice{buf, kValue}}};
                const bool ok = backend.BatchLoad(read).has_value();
                const char* p = static_cast<const char*>(read[key].ptr);
                const char want = fill(backup, r, k);
                if (!ok || std::any_of(p, p + kValue,
                                       [want](char c) { return c != want; })) {
                    ++bad;
                }
                std::free(buf);
            }
        }
    }
    EXPECT_EQ(bad, 0u) << "objects with bytes from another bucket";
}
#endif  // USE_URING

// Cost of the per-tick backup bookkeeping at production-like bucket counts.
// Off by default: MC_SSD_BACKUP_BENCH=1 [MC_SSD_BACKUP_BENCH_BUCKETS=N]
// [MC_SSD_BACKUP_BENCH_DIR=path].
TEST(StorageBackendBackupBench, BookkeepingCost) {
    if (std::getenv("MC_SSD_BACKUP_BENCH") == nullptr) {
        GTEST_SKIP() << "set MC_SSD_BACKUP_BENCH=1";
    }
    using Clock = std::chrono::steady_clock;
    const char* n_env = std::getenv("MC_SSD_BACKUP_BENCH_BUCKETS");
    const int total = n_env ? std::atoi(n_env) : 40000;
    const int pinned = 1200;  // ~300 GB of 256 MB backup buckets
    const char* dir_env = std::getenv("MC_SSD_BACKUP_BENCH_DIR");
    fs::path dir = dir_env ? fs::path(dir_env) : fs::temp_directory_path();
    dir /= "mc_backup_bench_" + std::to_string(::getpid());
    fs::remove_all(dir);
    fs::create_directories(dir);

    FileStorageConfig config;
    config.storage_filepath = dir.string();
    BucketBackendConfig bucket_config;
    bucket_config.eviction_policy = BucketEvictionPolicy::LRU;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init().has_value());

    std::string payload(4096, 'x');
    auto handler = [](const std::vector<std::string>&,
                      std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };
    std::vector<std::string> read_keys;
    const auto fill_start = Clock::now();
    for (int b = 0; b < total; ++b) {
        const bool backup = b % (total / pinned) == 0;
        const int keys = backup ? 64 : 1;
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (int k = 0; k < keys; ++k) {
            batch["b" + std::to_string(b) + "_" + std::to_string(k)] = {
                Slice{payload.data(), payload.size()}};
        }
        auto res = backup ? backend.BatchOffloadBackup(batch, handler)
                          : backend.BatchOffload(batch, handler);
        ASSERT_TRUE(res.has_value()) << b;
        if (!backup && b % 97 == 0)
            read_keys.push_back("b" + std::to_string(b) + "_0");
    }
    const double fill_s =
        std::chrono::duration<double>(Clock::now() - fill_start).count();

    auto time_us = [](auto&& fn, int reps) {
        std::vector<double> v;
        for (int r = 0; r < reps; ++r) {
            auto t0 = Clock::now();
            fn();
            v.push_back(
                std::chrono::duration<double, std::micro>(Clock::now() - t0)
                    .count());
        }
        std::sort(v.begin(), v.end());
        return std::make_pair(v[v.size() / 2], v.back());
    };
    auto usage = time_us([&] { (void)backend.GetBackupUsage(); }, 50);
    auto list32 =
        time_us([&] { (void)backend.ListPinnedBackupBuckets(32); }, 20);
    auto list0 = time_us([&] { (void)backend.ListPinnedBackupBuckets(0); }, 20);
    const auto u = backend.GetBackupUsage();

    // Write latency (exclusive lock on commit) with and without a poller
    // that does what the backup thread does each tick, but 100x as often.
    auto write_p99 = [&](bool poll) {
        std::atomic<bool> stop{false};
        std::thread poller([&] {
            while (poll && !stop.load()) {
                (void)backend.GetBackupUsage();
                (void)backend.GetBackupUsage();
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        });
        std::vector<double> v;
        for (int r = 0; r < 300; ++r) {
            std::unordered_map<std::string, std::vector<Slice>> batch;
            batch["w" + std::to_string(poll) + "_" + std::to_string(r)] = {
                Slice{payload.data(), payload.size()}};
            auto t0 = Clock::now();
            EXPECT_TRUE(backend.BatchOffload(batch, handler).has_value());
            v.push_back(
                std::chrono::duration<double, std::micro>(Clock::now() - t0)
                    .count());
        }
        stop = true;
        poller.join();
        std::sort(v.begin(), v.end());
        return std::make_pair(v[v.size() / 2], v[v.size() * 99 / 100]);
    };
    auto w_off = write_p99(false);
    auto w_on = write_p99(true);

    printf("BENCH buckets=%d pinned_buckets=%zu fill_s=%.1f\n", total,
           u.pinned_buckets, fill_s);
    printf("BENCH GetBackupUsage p50_us=%.0f max_us=%.0f\n", usage.first,
           usage.second);
    printf("BENCH ListPinned(32) p50_us=%.0f max_us=%.0f\n", list32.first,
           list32.second);
    printf("BENCH ListPinned(0) p50_us=%.0f max_us=%.0f\n", list0.first,
           list0.second);
    printf("BENCH write no_poll p50_us=%.0f p99_us=%.0f\n", w_off.first,
           w_off.second);
    printf("BENCH write poll_100Hz p50_us=%.0f p99_us=%.0f\n", w_on.first,
           w_on.second);
    fs::remove_all(dir);
}

// PR #6 review r4797796180: a primary write of a key whose SSD backup is
// still awaiting the master's answer (the key stays reserved) leaves the key
// uncommitted and reports it busy, without committing or taking over the
// unconfirmed backup. After the backup resolves, a retry takes over.
namespace {
std::string ReadKey(BucketStorageBackend& backend, const std::string& key) {
    std::string out(4096, '\0');
    std::unordered_map<std::string, Slice> read{
        {key, {out.data(), out.size()}}};
    if (!backend.BatchLoad(read)) return "";
    return out;
}
}  // namespace

TEST_F(StorageBackendBackupTest, PrimaryLeavesKeyReservedByBackupBusy) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    std::string backup(4096, 'b'), primary(4096, 'p'), other(4096, 'o');
    std::unordered_map<std::string, std::vector<Slice>> primary_batch{
        {"k", {Slice{primary.data(), primary.size()}}},
        {"j", {Slice{other.data(), other.size()}}}};
    std::vector<std::string> committed, busy;
    auto primary_handler = [&](const std::vector<std::string>& keys,
                               std::vector<StorageObjectMetadata>&) {
        committed.insert(committed.end(), keys.begin(), keys.end());
        return ErrorCode::OK;
    };
    std::unordered_map<std::string, std::vector<Slice>> backup_batch{
        {"k", {Slice{backup.data(), backup.size()}}}};
    ASSERT_TRUE(backend
                    .BatchOffloadBackup(
                        backup_batch,
                        [&](const std::vector<std::string>&,
                            std::vector<StorageObjectMetadata>&) {
                            // The backup is mapped and still reserved.
                            EXPECT_TRUE(backend
                                            .BatchOffloadReportingBusy(
                                                primary_batch, primary_handler,
                                                nullptr, &busy)
                                            .has_value());
                            return ErrorCode::OK;
                        })
                    .has_value());
    EXPECT_EQ(busy, std::vector<std::string>{"k"});
    EXPECT_EQ(committed, std::vector<std::string>{"j"});
    EXPECT_EQ(ReadKey(backend, "k"), backup);
    EXPECT_EQ(ReadKey(backend, "j"), other);

    // Resolved: the retry takes the key over as a primary copy.
    committed.clear();
    std::unordered_map<std::string, std::vector<Slice>> retry{
        {"k", {Slice{primary.data(), primary.size()}}}};
    ASSERT_TRUE(
        backend
            .BatchOffloadReportingBusy(retry, primary_handler, nullptr, &busy)
            .has_value());
    EXPECT_TRUE(busy.empty());
    EXPECT_EQ(committed, std::vector<std::string>{"k"});
    EXPECT_EQ(ReadKey(backend, "k"), primary);
}

// The same while the backup has reserved the key but not mapped it yet:
// before the fix the primary committed in this window and the backup was
// then skipped as a duplicate.
TEST_F(StorageBackendBackupTest, PrimaryLeavesKeyReservedBeforeBackupMapped) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    std::string backup(4096, 'b'), primary(4096, 'p');
    std::unordered_map<std::string, std::vector<Slice>> primary_batch{
        {"k", {Slice{primary.data(), primary.size()}}}};
    std::vector<std::string> committed, busy;
    auto primary_handler = [&](const std::vector<std::string>& keys,
                               std::vector<StorageObjectMetadata>&) {
        committed.insert(committed.end(), keys.begin(), keys.end());
        return ErrorCode::OK;
    };
    bool fired = false;
    backend.SetBeforeCommitHookForTest([&] {
        if (fired) return;  // the primary write's own commit
        fired = true;
        EXPECT_TRUE(backend
                        .BatchOffloadReportingBusy(
                            primary_batch, primary_handler, nullptr, &busy)
                        .has_value());
    });
    std::unordered_map<std::string, std::vector<Slice>> backup_batch{
        {"k", {Slice{backup.data(), backup.size()}}}};
    ASSERT_TRUE(
        backend
            .BatchOffloadBackup(backup_batch,
                                [](const std::vector<std::string>&,
                                   std::vector<StorageObjectMetadata>&) {
                                    return ErrorCode::OK;
                                })
            .has_value());
    backend.SetBeforeCommitHookForTest(nullptr);
    ASSERT_TRUE(fired);
    EXPECT_EQ(busy, std::vector<std::string>{"k"});
    EXPECT_TRUE(committed.empty());
    EXPECT_EQ(ReadKey(backend, "k"), backup);
}

// A key stored here as a primary copy is an idempotent skip, not busy.
TEST_F(StorageBackendBackupTest, PrimaryOfStoredKeyIsNotBusy) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "s_", 1, false);
    std::string again(4096, 'x');
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"s_0", {Slice{again.data(), again.size()}}}};
    std::vector<std::string> busy{"stale"};
    bool called = false;
    ASSERT_TRUE(backend
                    .BatchOffloadReportingBusy(
                        batch,
                        [&](const std::vector<std::string>&,
                            std::vector<StorageObjectMetadata>&) {
                            called = true;
                            return ErrorCode::OK;
                        },
                        nullptr, &busy)
                    .has_value());
    EXPECT_TRUE(busy.empty());
    EXPECT_FALSE(called);
    EXPECT_EQ(ReadKey(backend, "s_0"), std::string(4096, 'a'));
}

// Master failover: pinned backups are reported first, most recent first, and
// become local primaries once the master accepted them.
TEST_F(StorageBackendBackupTest, PinnedBackupsReportedAsPrimaryHotFirst) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    int64_t old_bk = -1, new_bk = -1, demoted = -1;
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        const int64_t primary = Write(backend, "p_", 2, false);
        old_bk = Write(backend, "old_", 2, true);
        demoted = Write(backend, "dm_", 2, true);
        new_bk = Write(backend, "new_", 2, true);
        ASSERT_TRUE(backend.DemoteBackupBucket(demoted));

        std::vector<std::vector<std::string>> batches;
        auto handler = [&](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>& metas) {
            EXPECT_EQ(keys.size(), metas.size());
            batches.push_back(keys);
            return ErrorCode::OK;
        };
        std::vector<int64_t> converted;
        ASSERT_TRUE(backend.ReportPinnedBackupsAsPrimary(handler, 1, &converted)
                        .has_value());
        // One bucket per batch (batch_keys=1), newest first, demoted skipped.
        ASSERT_EQ(batches.size(), 2u);
        EXPECT_EQ(batches[0][0].substr(0, 4), "new_");
        EXPECT_EQ(batches[1][0].substr(0, 4), "old_");
        EXPECT_EQ(converted, (std::vector<int64_t>{new_bk, old_bk}));
        // Now primaries: no backup accounting (the marker stays, see
        // below); the demoted backup stays a backup.
        EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
        EXPECT_TRUE(backend.ListPinnedBackupBuckets(0).empty());
        EXPECT_GT(backend.GetBackupUsage().total_bytes, 0);  // the demoted
        // Converted buckets keep their marker (a restart drops them).
        EXPECT_TRUE(fs::exists(dir_ / (std::to_string(new_bk) + ".backup")));
        EXPECT_TRUE(fs::exists(dir_ / (std::to_string(old_bk) + ".backup")));
        EXPECT_TRUE(fs::exists(dir_ / (std::to_string(demoted) + ".backup")));
        EXPECT_EQ(ScanKeys(backend), 6u);  // p_, old_, new_

        // The primary pass skips converted buckets and backups.
        std::vector<std::string> rest;
        std::sort(converted.begin(), converted.end());
        ASSERT_TRUE(backend
                        .ScanMetaHotFirst(
                            [&](const std::vector<std::string>& keys,
                                std::vector<StorageObjectMetadata>&) {
                                rest.insert(rest.end(), keys.begin(),
                                            keys.end());
                                return ErrorCode::OK;
                            },
                            100, converted)
                        .has_value());
        std::sort(rest.begin(), rest.end());
        EXPECT_EQ(rest, (std::vector<std::string>{"p_0", "p_1"}));
        (void)primary;
    }
    // A restart drops converted buckets like backups: their .meta may list
    // keys this client had dropped or replaced, which must not come back.
    {
        BucketStorageBackend backend(config_, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());
        EXPECT_FALSE(backend.IsExist("new_0").value());
        EXPECT_FALSE(backend.IsExist("old_1").value());
        EXPECT_FALSE(backend.IsExist("dm_0").value());
        EXPECT_TRUE(backend.IsExist("p_0").value());
        EXPECT_EQ(ScanKeys(backend), 2u);
        EXPECT_FALSE(fs::exists(dir_ / (std::to_string(new_bk) + ".backup")));
    }
}

// The failover re-registration reports primary buckets most recently used
// first, by the access time reads (BatchLoad) and RefreshDisk probes
// (RefreshKeys) keep, not by bucket id (write order).
TEST_F(StorageBackendBackupTest, ScanMetaHotFirstOrdersPrimariesByAccessTime) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t a = Write(backend, "a_", 1, false);  // oldest write
    const int64_t b = Write(backend, "b_", 1, false);
    const int64_t c = Write(backend, "c_", 1, false);  // newest write
    ASSERT_LT(a, b);
    ASSERT_LT(b, c);
    auto order = [&] {
        std::vector<std::string> out;
        EXPECT_TRUE(backend
                        .ScanMetaHotFirst(
                            [&](const std::vector<std::string>& keys,
                                std::vector<StorageObjectMetadata>&) {
                                out.insert(out.end(), keys.begin(), keys.end());
                                return ErrorCode::OK;
                            },
                            1, {})
                        .has_value());
        return out;
    };
    EXPECT_EQ(order(), (std::vector<std::string>{"c_0", "b_0", "a_0"}));

    // A RefreshDisk probe makes the oldest write the hottest...
    ASSERT_EQ(backend.RefreshKeys({"a_0"}), 1u);
    EXPECT_EQ(order(), (std::vector<std::string>{"a_0", "c_0", "b_0"}));
    // ...and a read then makes b hotter still.
    std::unordered_map<std::string, Slice> read{
        {"b_0", Slice{std::malloc(4096), 4096}}};
    ASSERT_TRUE(backend.BatchLoad(read).has_value());
    std::free(read["b_0"].ptr);
    EXPECT_EQ(order(), (std::vector<std::string>{"b_0", "a_0", "c_0"}));

    // hot_first=false orders by ascending bucket_id regardless of access time.
    std::vector<std::string> by_id;
    ASSERT_TRUE(backend
                    .ScanMetaHotFirst(
                        [&](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>&) {
                            by_id.insert(by_id.end(), keys.begin(), keys.end());
                            return ErrorCode::OK;
                        },
                        1, {}, /*hot_first=*/false)
                    .has_value());
    EXPECT_EQ(by_id, (std::vector<std::string>{"a_0", "b_0", "c_0"}));
}

// Primary buckets being reported by ScanMetaHotFirst must stay protected from
// concurrent watermark eviction until the batch RPC finishes (otherwise
// eviction removes the files on disk while the delayed re-registration puts a
// ghost replica back on the master), and primary buckets whose initial write
// ACK is still in flight must be skipped (otherwise a rollback deletes files
// that ScanMetaHotFirst just reported).
TEST_F(StorageBackendBackupTest,
       ScanMetaHotFirstProtectsReportedBucketsAndSkipsUnackedPrimary) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());

    // Committed primary bucket P that will be scanned.
    ASSERT_GT(Write(backend, "p_", 2, false), 0);

    // Unacked primary write U whose complete_handler blocks while the scan runs
    // and then fails, rolling U back.
    std::vector<std::string> u_storage;
    u_storage.push_back(std::string(4096, 'u'));
    std::unordered_map<std::string, std::vector<Slice>> u_batch;
    u_batch["u_0"] = {Slice{u_storage[0].data(), u_storage[0].size()}};
    std::promise<void> u_acking, u_go;
    auto u_go_f = u_go.get_future().share();
    std::thread u_writer([&] {
        auto r = backend.BatchOffload(u_batch,
                                      [&](const std::vector<std::string>&,
                                          std::vector<StorageObjectMetadata>&) {
                                          u_acking.set_value();
                                          u_go_f.wait();
                                          return ErrorCode::RPC_FAIL;
                                      });
        EXPECT_FALSE(r.has_value());
    });
    u_acking.get_future().wait();

    std::vector<std::string> reported;
    auto scan_res = backend.ScanMetaHotFirst(
        [&](const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>&) {
            reported.insert(reported.end(), keys.begin(), keys.end());
            // Trigger evictions while P's report RPC is in flight: P must
            // survive until flush() finishes.
            for (int r = 0; r < 4; ++r) {
                Write(backend, "ev" + std::to_string(r) + "_", 2, false);
            }
            EXPECT_TRUE(backend.IsExist("p_0").value())
                << "primary bucket evicted while its re-registration RPC was "
                   "in flight";
            return ErrorCode::OK;
        },
        100, {});
    ASSERT_TRUE(scan_res.has_value());
    u_go.set_value();
    u_writer.join();

    EXPECT_EQ(std::count(reported.begin(), reported.end(), "p_0"), 1);
    EXPECT_EQ(std::count(reported.begin(), reported.end(), "u_0"), 0)
        << "unacked primary write reported before its ACK resolved";
    EXPECT_FALSE(backend.IsExist("u_0").value());

    // After ScanMetaHotFirst finishes, P is back in lru_index_ and evictable.
    for (int r = 0; r < 4; ++r) {
        Write(backend, "post" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_FALSE(backend.IsExist("p_0").value());
}

TEST_F(StorageBackendBackupTest, RefusedPinnedReportKeepsBackup) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t bk = Write(backend, "bk_", 2, true);
    std::vector<int64_t> converted;
    auto res = backend.ReportPinnedBackupsAsPrimary(
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) {
            return ErrorCode::SEGMENT_NOT_FOUND;
        },
        100, &converted);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_TRUE(converted.empty());
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
    EXPECT_TRUE(fs::exists(dir_ / (std::to_string(bk) + ".backup")));
    EXPECT_EQ(ScanKeys(backend), 0u);
}

TEST_F(StorageBackendBackupTest, ConvertedBackupIsEvictable) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "bk_", 2, true);
    std::vector<int64_t> converted;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [](const std::vector<std::string>&,
                           std::vector<StorageObjectMetadata>&) {
                            return ErrorCode::OK;
                        },
                        100, &converted)
                    .has_value());
    ASSERT_EQ(converted.size(), 1u);
    for (int r = 0; r < 6; ++r) {
        Write(backend, "p" + std::to_string(r) + "_", 2, false);
    }
    // No longer pinned: LRU evicted it like any primary.
    EXPECT_FALSE(backend.IsExist("bk_0").value());
    EXPECT_TRUE(backend.IsExist("p5_0").value());
}

// A pinned bucket demoted while its pinned-first report is in flight (pin
// cap, scanner) must not be evicted before the report finishes: the master
// is being told its keys are here. It is protected during the report, then
// converted and evictable.
TEST_F(StorageBackendBackupTest, PinnedReportProtectsBucketDemotedMidReport) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    const int64_t bk = Write(backend, "bk_", 2, true);
    ASSERT_GT(bk, 0);
    std::vector<int64_t> converted;
    auto res = backend.ReportPinnedBackupsAsPrimary(
        [&](const std::vector<std::string>&,
            std::vector<StorageObjectMetadata>&) {
            EXPECT_TRUE(backend.DemoteBackupBucket(bk, int64_t{0}));
            for (int r = 0; r < 4; ++r) {
                Write(backend, "m" + std::to_string(r) + "_", 2, false);
            }
            EXPECT_TRUE(backend.IsExist("bk_0").value())
                << "evicted while its report was in flight";
            return ErrorCode::OK;
        },
        100, &converted);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(converted, (std::vector<int64_t>{bk}));
    EXPECT_EQ(backend.GetBackupUsage().total_bytes, 0);
    // Its LRU time is the report start, older than the writes above: the
    // next writes evict it like any primary.
    for (int r = 0; r < 4; ++r) {
        Write(backend, "n" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_FALSE(backend.IsExist("bk_0").value());
    // Evicting a converted bucket removes its kept marker too.
    EXPECT_FALSE(fs::exists(dir_ / (std::to_string(bk) + ".backup")));
}

// Converted pinned buckets become the most recently used buckets, above
// every primary that existed at failover (their own time is the backup write
// time), and keep their own relative order.
TEST_F(StorageBackendBackupTest, ConvertedPinnedBucketsBecomeHottest) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 4 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "b1_", 2, true);  // pinned backups, written first
    Write(backend, "b2_", 2, true);
    Write(backend, "p1_", 2, false);  // primaries, newer than the backups
    Write(backend, "p2_", 2, false);
    for (const char* k : {"b1_0", "b2_0", "p1_0", "p2_0"}) {
        ASSERT_TRUE(backend.IsExist(k).value()) << k << " (room for four)";
    }
    std::vector<int64_t> converted;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [](const std::vector<std::string>&,
                           std::vector<StorageObjectMetadata>&) {
                            return ErrorCode::OK;
                        },
                        100, &converted)
                    .has_value());
    ASSERT_EQ(converted.size(), 2u);
    const auto exists = [&](const char* k) {
        return backend.IsExist(k).value();
    };
    Write(backend, "q_", 2, false);  // evicts the oldest: p1, not b1
    EXPECT_FALSE(exists("p1_0"));
    EXPECT_TRUE(exists("b1_0"));
    Write(backend, "r_", 2, false);  // then p2
    EXPECT_FALSE(exists("p2_0"));
    EXPECT_TRUE(exists("b1_0"));
    EXPECT_TRUE(exists("b2_0"));
    Write(backend, "s_", 2, false);  // then the older converted one
    EXPECT_FALSE(exists("b1_0"));
    EXPECT_TRUE(exists("b2_0"));
}

// A backup write still waiting for its NotifyBackupDone ACK owns its bucket
// (a refused ACK rolls it back): the failover report must not claim it.
TEST_F(StorageBackendBackupTest, PinnedReportSkipsBackupAwaitingAck) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    Write(backend, "done_", 2, true);
    data_.clear();
    std::unordered_map<std::string, std::vector<Slice>> batch;
    std::vector<std::string> payload = {std::string(4096, 'x'),
                                        std::string(4096, 'y')};
    batch["acking_0"] = {Slice{payload[0].data(), payload[0].size()}};
    batch["acking_1"] = {Slice{payload[1].data(), payload[1].size()}};
    std::vector<std::string> reported;
    std::vector<int64_t> converted;
    auto res = backend.BatchOffloadBackup(
        batch, [&](const std::vector<std::string>&,
                   std::vector<StorageObjectMetadata>&) {
            // The ACK is in flight: a failover report runs now.
            EXPECT_TRUE(backend
                            .ReportPinnedBackupsAsPrimary(
                                [&](const std::vector<std::string>& keys,
                                    std::vector<StorageObjectMetadata>&) {
                                    reported.insert(reported.end(),
                                                    keys.begin(), keys.end());
                                    return ErrorCode::OK;
                                },
                                100, &converted)
                            .has_value());
            return ErrorCode::OK;
        });
    ASSERT_TRUE(res.has_value());
    std::sort(reported.begin(), reported.end());
    EXPECT_EQ(reported, (std::vector<std::string>{"done_0", "done_1"}));
    EXPECT_EQ(converted.size(), 1u);
    // The acked bucket is still a pinned backup.
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
}

// Helpers for the displaced-backup interleavings below: one backup write of
// `keys` whose master ACK runs `on_ack` and returns its result.
namespace {
tl::expected<int64_t, ErrorCode> BackupWrite(
    BucketStorageBackend& backend, const std::vector<std::string>& keys,
    std::vector<std::string>& storage, char fill,
    const std::function<ErrorCode()>& on_ack) {
    std::unordered_map<std::string, std::vector<Slice>> batch;
    storage.reserve(storage.size() + keys.size());
    for (const auto& k : keys) {
        storage.push_back(std::string(4096, fill));
        batch[k] = {Slice{storage.back().data(), storage.back().size()}};
    }
    return backend.BatchOffloadBackup(
        batch, [&](const std::vector<std::string>&,
                   std::vector<StorageObjectMetadata>&) { return on_ack(); });
}
}  // namespace

// Backup bucket A holds K and J. A new backup write B of K takes K over;
// while B's ACK is in flight a failover report runs. A must be left alone:
// B's registration fails, the rollback puts K back into A, which must still
// be a backup for that. A later report then takes A whole.
TEST_F(StorageBackendBackupTest, PinnedReportSkipsBucketWithDisplacedKeys) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    std::vector<std::string> storage;
    storage.reserve(16);
    ASSERT_TRUE(BackupWrite(backend, {"K", "J"}, storage, 'a', [] {
                    return ErrorCode::OK;
                }).has_value());
    std::vector<std::string> reported;
    auto report = [&](std::vector<int64_t>* converted) {
        return backend.ReportPinnedBackupsAsPrimary(
            [&](const std::vector<std::string>& keys,
                std::vector<StorageObjectMetadata>&) {
                reported.insert(reported.end(), keys.begin(), keys.end());
                return ErrorCode::OK;
            },
            100, converted);
    };
    std::vector<int64_t> converted;
    auto b = BackupWrite(backend, {"K"}, storage, 'b', [&] {
        EXPECT_TRUE(report(&converted).has_value());
        return ErrorCode::RPC_FAIL;  // B's registration fails
    });
    EXPECT_FALSE(b.has_value());
    EXPECT_TRUE(reported.empty()) << "A was reported while K was displaced";
    EXPECT_TRUE(converted.empty());
    EXPECT_TRUE(backend.IsExist("K").value()) << "rollback lost K";
    EXPECT_TRUE(backend.IsExist("J").value());
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);

    ASSERT_TRUE(report(&converted).has_value());
    std::sort(reported.begin(), reported.end());
    EXPECT_EQ(reported, (std::vector<std::string>{"J", "K"}));
    EXPECT_EQ(converted.size(), 1u);
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
}

// Same, but B takes K over after the report read A and before it converts
// A: the conversion waits until B is resolved, so B's rollback still finds
// A a backup; then A is converted.
TEST_F(StorageBackendBackupTest, PinnedReportDefersConversionUntilWriteEnds) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    std::vector<std::string> storage_a, storage_b;
    storage_a.reserve(4);
    storage_b.reserve(4);
    auto a = BackupWrite(backend, {"K", "J"}, storage_a, 'a',
                         [] { return ErrorCode::OK; });
    ASSERT_TRUE(a.has_value());
    const int64_t a_id = a.value();
    const auto a_pinned = [&] {
        for (const auto& bk : backend.ListPinnedBackupBuckets(0)) {
            if (bk.bucket_id == a_id) return true;
        }
        return false;
    };

    std::promise<void> b_acking, b_go;
    auto b_go_f = b_go.get_future().share();
    std::thread writer;
    std::vector<int64_t> converted;
    auto res = backend.ReportPinnedBackupsAsPrimary(
        [&](const std::vector<std::string>&,
            std::vector<StorageObjectMetadata>&) {
            // A is read; now B takes K over and waits in its ACK.
            writer = std::thread([&] {
                auto r = BackupWrite(backend, {"K"}, storage_b, 'b', [&] {
                    b_acking.set_value();
                    b_go_f.wait();
                    return ErrorCode::RPC_FAIL;
                });
                EXPECT_FALSE(r.has_value());
            });
            b_acking.get_future().wait();
            return ErrorCode::OK;
        },
        100, &converted);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(converted.size(), 1u);
    // A waits (B, in its ACK, is a pinned backup too).
    EXPECT_TRUE(a_pinned())
        << "converted while B could still roll K back into it";
    b_go.set_value();
    writer.join();
    EXPECT_TRUE(backend.IsExist("K").value()) << "rollback lost K";
    EXPECT_TRUE(backend.IsExist("J").value());
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
    EXPECT_EQ(backend.GetBackupUsage().total_bytes, 0);
}

// Same interleaving as above, plus A is demoted while the failover report RPC
// is in flight: once the report finishes and marks A convert_pending, A is no
// longer in registering_buckets_ and has pinned == false, yet it must still be
// kept out of eviction (both LRU and FIFO) until B resolves and converts A.
TEST_F(StorageBackendBackupTest,
       PinnedReportProtectsDemotedConvertPendingBucketFromEviction) {
    for (BucketEvictionPolicy policy :
         {BucketEvictionPolicy::LRU, BucketEvictionPolicy::FIFO}) {
        SCOPED_TRACE(policy == BucketEvictionPolicy::LRU ? "LRU" : "FIFO");
        fs::path subdir =
            dir_ / (policy == BucketEvictionPolicy::LRU ? "cp_lru" : "cp_fifo");
        fs::create_directories(subdir);
        FileStorageConfig cfg = config_;
        cfg.storage_filepath = subdir.string();
        BucketBackendConfig bcfg = bucket_config_;
        bcfg.eviction_policy = policy;
        bcfg.max_total_size = 3 * (2 * 4096 + 1024);
        BucketStorageBackend backend(cfg, bcfg);
        ASSERT_TRUE(backend.Init().has_value());

        std::vector<std::string> storage_a, storage_b;
        storage_a.reserve(4);
        storage_b.reserve(4);
        auto a = BackupWrite(backend, {"K", "J"}, storage_a, 'a',
                             [] { return ErrorCode::OK; });
        ASSERT_TRUE(a.has_value());
        const int64_t a_id = a.value();

        std::promise<void> b_acking, b_go;
        auto b_go_f = b_go.get_future().share();
        std::thread writer;
        std::vector<int64_t> converted;
        auto res = backend.ReportPinnedBackupsAsPrimary(
            [&](const std::vector<std::string>&,
                std::vector<StorageObjectMetadata>&) {
                EXPECT_TRUE(backend.DemoteBackupBucket(a_id, int64_t{0}));
                writer = std::thread([&] {
                    auto r = BackupWrite(backend, {"K"}, storage_b, 'b', [&] {
                        b_acking.set_value();
                        b_go_f.wait();
                        return ErrorCode::RPC_FAIL;
                    });
                    EXPECT_FALSE(r.has_value());
                });
                b_acking.get_future().wait();
                return ErrorCode::OK;
            },
            100, &converted);
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(converted, (std::vector<int64_t>{a_id}));

        // A is now unpinned and convert_pending, outside registering_buckets_.
        // Trigger evictions before B rolls back; A must survive.
        for (int r = 0; r < 4; ++r) {
            Write(backend, "e" + std::to_string(r) + "_", 2, false);
        }
        EXPECT_TRUE(backend.IsExist("J").value())
            << "convert_pending bucket evicted before displacing write "
               "resolved";

        b_go.set_value();
        writer.join();
        EXPECT_TRUE(backend.IsExist("K").value())
            << "rollback lost K because convert_pending bucket was evicted";
        EXPECT_TRUE(backend.IsExist("J").value());
        EXPECT_EQ(backend.GetBackupUsage().total_bytes, 0);

        // After conversion completes, A is a normal evictable primary again.
        for (int r = 0; r < 6; ++r) {
            Write(backend, "f" + std::to_string(r) + "_", 2, false);
        }
        EXPECT_FALSE(backend.IsExist("J").value());
        EXPECT_FALSE(fs::exists(subdir / (std::to_string(a_id) + ".backup")));
    }
}

// Two consecutive failovers while a displacing write W on bucket A (holding K
// and J) is still stuck in its ACK: failover 1 leaves A convert_pending (both
// when A stayed pinned and when A was demoted mid-report); failover 2 starts
// before W times out, skips A into skipped_displaced and skips A in
// ScanMetaHotFirst (still a backup), then W rolls K back into A and converts A
// to converted_backup while failover 2 is waiting. Failover 2's follow-up
// ReportPinnedBackupsAsPrimary(..., only_buckets={A}) must still report both J
// and K to the second master.
TEST_F(StorageBackendBackupTest,
       ConvertPendingBucketAcrossSecondFailoverStillReported) {
    for (bool demoted_in_first : {false, true}) {
        SCOPED_TRACE(demoted_in_first ? "demoted_in_first" : "pinned_in_first");
        fs::path subdir = dir_ / (demoted_in_first ? "cp2_demoted" : "cp2_pin");
        fs::create_directories(subdir);
        FileStorageConfig cfg = config_;
        cfg.storage_filepath = subdir.string();
        BucketStorageBackend backend(cfg, bucket_config_);
        ASSERT_TRUE(backend.Init().has_value());

        std::vector<std::string> storage_a, storage_b;
        storage_a.reserve(4);
        storage_b.reserve(4);
        auto a = BackupWrite(backend, {"K", "J"}, storage_a, 'a',
                             [] { return ErrorCode::OK; });
        ASSERT_TRUE(a.has_value());
        const int64_t a_id = a.value();

        // Failover 1: A is reported to master B; mid-RPC, W displaces K (and
        // optionally A is demoted), so flush() marks A convert_pending.
        std::promise<void> w_acking, w_go;
        auto w_go_f = w_go.get_future().share();
        std::thread writer;
        std::vector<int64_t> conv1;
        ASSERT_TRUE(backend
                        .ReportPinnedBackupsAsPrimary(
                            [&](const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&) {
                                if (demoted_in_first) {
                                    EXPECT_TRUE(backend.DemoteBackupBucket(
                                        a_id, int64_t{0}));
                                }
                                writer = std::thread([&] {
                                    auto r = BackupWrite(
                                        backend, {"K"}, storage_b, 'b', [&] {
                                            w_acking.set_value();
                                            w_go_f.wait();
                                            return ErrorCode::RPC_FAIL;
                                        });
                                    EXPECT_FALSE(r.has_value());
                                });
                                w_acking.get_future().wait();
                                return ErrorCode::OK;
                            },
                            100, &conv1)
                        .has_value());
        EXPECT_EQ(conv1, (std::vector<int64_t>{a_id}));

        // Failover 2 to master C while W is still pending:
        std::vector<std::string> reported_to_c;
        auto collect = [&](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>&) {
            reported_to_c.insert(reported_to_c.end(), keys.begin(), keys.end());
            return ErrorCode::OK;
        };
        std::vector<int64_t> conv2, skipped2;
        ASSERT_TRUE(
            backend
                .ReportPinnedBackupsAsPrimary(collect, 100, &conv2, &skipped2)
                .has_value());
        EXPECT_EQ(skipped2, (std::vector<int64_t>{a_id}))
            << "convert_pending bucket missed skipped_displaced in failover 2";
        std::sort(conv2.begin(), conv2.end());
        ASSERT_TRUE(backend.ScanMetaHotFirst(collect, 100, conv2).has_value());
        EXPECT_TRUE(reported_to_c.empty());

        // W times out against dead master B, rolls K back into A, and
        // release_displaced_locked() finishes converting A to converted_backup.
        w_go.set_value();
        writer.join();
        ASSERT_TRUE(backend.WaitDisplacedBucketsResolved(skipped2,
                                                         [] { return false; }));

        // Failover 2's follow-up pass for skipped_displaced must still report A
        // (both J and rolled-back K) to master C even though A already finished
        // converting, and deduplicate repeated bucket IDs in only_buckets.
        std::vector<int64_t> dup_only = {a_id, a_id, 999999};
        std::vector<int64_t> skipped_again;
        ASSERT_TRUE(backend
                        .ReportPinnedBackupsAsPrimary(collect, 100, &conv2,
                                                      &skipped_again, &dup_only)
                        .has_value());
        EXPECT_TRUE(skipped_again.empty());
        std::sort(reported_to_c.begin(), reported_to_c.end());
        EXPECT_EQ(reported_to_c, (std::vector<std::string>{"J", "K"}))
            << "convert_pending bucket silently dropped across second failover";
        EXPECT_EQ(backend.GetBackupUsage().total_bytes, 0);
    }
}

// P2-1: If the report handler throws during ReportPinnedBackupsAsPrimary or
// ScanMetaHotFirst, the RAII ReleaseGuard must remove the batch's buckets from
// registering_buckets_ (and restore dropped LRU entries) so they remain
// evictable afterwards.
TEST_F(StorageBackendBackupTest,
       ScanAndPinnedReportReleaseBucketsOnHandlerException) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());

    const int64_t pr = Write(backend, "ex_pr_", 2, false);
    ASSERT_GT(pr, 0);
    const int64_t bk = Write(backend, "ex_bk_", 2, true);
    ASSERT_GT(bk, 0);

    // 1. Exception in ScanMetaHotFirst handler (after triggering eviction that
    // drops `pr` from lru_index_ while protected).
    EXPECT_THROW(
        {
            (void)backend.ScanMetaHotFirst(
                [&](const std::vector<std::string>&,
                    std::vector<StorageObjectMetadata>&) -> ErrorCode {
                    for (int r = 0; r < 3; ++r) {
                        Write(backend, "e1_" + std::to_string(r) + "_", 2,
                              false);
                    }
                    throw std::runtime_error("injected scan throw");
                },
                100, {});
        },
        std::runtime_error);
    // `pr` must have left registering_buckets_ and returned to lru_index_.
    for (int r = 0; r < 4; ++r) {
        Write(backend, "e2_" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_FALSE(backend.IsExist("ex_pr_0").value())
        << "primary bucket stuck in registering_buckets_ after handler throw";

    // 2. Exception in ReportPinnedBackupsAsPrimary handler: `bk` stays a pinned
    // backup and can still be demoted and evicted afterwards.
    std::vector<int64_t> converted;
    EXPECT_THROW(
        {
            (void)backend.ReportPinnedBackupsAsPrimary(
                [&](const std::vector<std::string>&,
                    std::vector<StorageObjectMetadata>&) -> ErrorCode {
                    throw std::runtime_error("injected pinned throw");
                },
                100, &converted);
        },
        std::runtime_error);
    EXPECT_TRUE(converted.empty());
    EXPECT_TRUE(backend.DemoteBackupBucket(bk, int64_t{0}));
    for (int r = 0; r < 4; ++r) {
        Write(backend, "e3_" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_FALSE(backend.IsExist("ex_bk_0").value())
        << "backup bucket stuck in registering_buckets_ after handler throw";
}

// First-time conversion of a pinned backup (parked_lru_node empty) must
// allocate its lru_index_ node BEFORE clearing backup/pinned or backup
// accounting: if that first allocation throws std::bad_alloc, the bucket stays
// an intact pinned backup so the next rescan retries and converts it, and the
// resulting primary remains evictable by LRU rather than orphaned out of
// lru_index_.
TEST_F(StorageBackendBackupTest,
       ConvertFirstLruAllocFailureKeepsBackupAndRemainsEvictableAfterRetry) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 3 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());

    const int64_t bk = Write(backend, "first_lru_", 2, true);
    ASSERT_GT(bk, 0);
    ASSERT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
    const int64_t pinned_bytes_before = backend.GetBackupUsage().pinned_bytes;
    ASSERT_GT(pinned_bytes_before, 0);

    // Fail the very first fresh LRU node allocation inside
    // ConvertBackupToPrimaryLocked with std::bad_alloc.
    std::atomic<int> alloc_calls{0};
    backend.SetBeforeConvertLruAllocHookForTest([&] {
        if (alloc_calls.fetch_add(1) == 0) {
            throw std::bad_alloc();
        }
    });

    std::vector<int64_t> converted1;
    EXPECT_THROW(
        {
            (void)backend.ReportPinnedBackupsAsPrimary(
                [](const std::vector<std::string>&,
                   std::vector<StorageObjectMetadata>&) {
                    return ErrorCode::OK;
                },
                100, &converted1);
        },
        std::bad_alloc);
    EXPECT_EQ(alloc_calls.load(), 1);
    EXPECT_TRUE(converted1.empty());
    // Strong exception guarantee: role and accounting remain untouched so the
    // retry sees the bucket as a pinned backup and converts it properly.
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
    EXPECT_EQ(backend.GetBackupUsage().pinned_bytes, pinned_bytes_before);

    // Retry succeeds on the second attempt and inserts the bucket into
    // lru_index_.
    std::vector<int64_t> converted2;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [](const std::vector<std::string>&,
                           std::vector<StorageObjectMetadata>&) {
                            return ErrorCode::OK;
                        },
                        100, &converted2)
                    .has_value());
    EXPECT_EQ(alloc_calls.load(), 2);
    EXPECT_EQ(converted2, (std::vector<int64_t>{bk}));
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
    EXPECT_EQ(backend.GetBackupUsage().total_bytes, 0);

    // Evictable by LRU: pushing more primary buckets must evict the converted
    // bucket instead of leaving it permanently detached from lru_index_.
    for (int r = 0; r < 6; ++r) {
        Write(backend, "ev_after_retry_" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_FALSE(backend.IsExist("first_lru_0").value())
        << "converted bucket detached from lru_index_ after retry";
}

// When ReportPinnedBackupsAsPrimary marks a never-in-LRU pinned backup A as
// convert_pending (because a concurrent write B displaced one of A's keys
// mid-RPC), it must pre-allocate and park A's LRU node BEFORE setting
// convert_pending so B's ACK cleanup converts A allocation-free (never
// throwing std::bad_alloc out of BatchOffloadImpl / BackupTick or skipping B's
// registering_buckets_ cleanup).
TEST_F(StorageBackendBackupTest,
       DeferredConvertPreallocatesLruNodeSoAckCleanupIsAllocationFree) {
    bucket_config_.eviction_policy = BucketEvictionPolicy::LRU;
    bucket_config_.max_total_size = 4 * (2 * 4096 + 1024);
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());

    // Pinned backup A (never entered lru_index_, parked_lru_node empty).
    std::vector<std::string> storage_a, storage_b;
    storage_a.reserve(4);
    storage_b.reserve(4);
    auto a = BackupWrite(backend, {"K", "J"}, storage_a, 'a',
                         [] { return ErrorCode::OK; });
    ASSERT_TRUE(a.has_value());
    const int64_t a_id = a.value();

    // During A's report RPC, concurrent write B displaces K and pauses in its
    // ACK handler so flush() marks A convert_pending (and pre-allocates A's
    // parked_lru_node).
    std::atomic<int> alloc_calls{0};
    std::atomic<bool> fail_alloc{false};
    backend.SetBeforeConvertLruAllocHookForTest([&] {
        alloc_calls.fetch_add(1);
        if (fail_alloc.load()) {
            throw std::bad_alloc();
        }
    });

    std::promise<void> b_acking, b_go;
    auto b_go_f = b_go.get_future().share();
    std::thread writer;
    std::vector<int64_t> converted;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [&](const std::vector<std::string>&,
                            std::vector<StorageObjectMetadata>&) {
                            writer = std::thread([&] {
                                auto r = BackupWrite(backend, {"K"}, storage_b,
                                                     'b', [&] {
                                                         b_acking.set_value();
                                                         b_go_f.wait();
                                                         return ErrorCode::OK;
                                                     });
                                ASSERT_TRUE(r.has_value());
                            });
                            b_acking.get_future().wait();
                            return ErrorCode::OK;
                        },
                        100, &converted)
                    .has_value());
    EXPECT_EQ(converted, (std::vector<int64_t>{a_id}));
    // Pre-allocation happened during flush() before setting convert_pending.
    EXPECT_EQ(alloc_calls.load(), 1);

    // Now fail ANY further LRU node allocation: B's ACK cleanup must convert A
    // using A's pre-allocated parked_lru_node without allocating or throwing.
    fail_alloc.store(true);
    b_go.set_value();
    writer.join();
    EXPECT_EQ(alloc_calls.load(), 1)
        << "B's ACK cleanup attempted a fresh LRU node allocation during "
           "deferred conversion";
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);  // only B remains
    // Turn off fault injection and verify A is in lru_index_ and evictable.
    fail_alloc.store(false);
    for (int r = 0; r < 6; ++r) {
        Write(backend, "ev_def_" + std::to_string(r) + "_", 2, false);
    }
    EXPECT_FALSE(backend.IsExist("J").value())
        << "deferred-converted bucket A was not inserted into lru_index_";
}

// P2-2: Backups committed during an active failover epoch (backup_rereg_epoch
// == started_epoch) belong to the NEW master and must NOT be misreported as
// primaries or unpinned during retries of that same epoch, while pre-failover
// backups (backup_rereg_epoch < started_epoch) are recovered normally. On a
// subsequent failover (started_epoch + 1), the newer backup becomes eligible.
TEST_F(StorageBackendBackupTest,
       PinnedReportSkipsFreshBackupsCommittedInCurrentReregEpoch) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());

    // Pre-failover backup committed at rereg_epoch == 0.
    const int64_t old_bk = Write(backend, "old_bk_", 2, true);
    ASSERT_GT(old_bk, 0);

    // Failover 1 begins (epoch = 1): a fresh backup acknowledged by the new
    // master is committed locally while rereg_epoch_ == 1.
    backend.BeginReregEpoch(1);
    const int64_t new_bk = Write(backend, "new_bk_", 2, true);
    ASSERT_GT(new_bk, 0);

    // Same-epoch report (before_rereg_epoch = 1): only old_bk is reported and
    // converted; new_bk stays a pinned backup untouched.
    std::vector<std::string> reported1;
    std::vector<int64_t> converted1;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [&](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>&) {
                            reported1.insert(reported1.end(), keys.begin(),
                                             keys.end());
                            return ErrorCode::OK;
                        },
                        100, &converted1, nullptr, nullptr, uint64_t{1})
                    .has_value());
    EXPECT_EQ(converted1, (std::vector<int64_t>{old_bk}));
    EXPECT_EQ(std::count(reported1.begin(), reported1.end(), "old_bk_0"), 1);
    EXPECT_EQ(std::count(reported1.begin(), reported1.end(), "new_bk_0"), 0)
        << "fresh backup from current epoch misreported as primary";
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
    backend.CompleteReregEpoch(1);

    // Failover 2 begins (epoch = 2): now new_bk (backup_rereg_epoch == 1 < 2)
    // is a pre-failover backup and is recovered as primary.
    backend.BeginReregEpoch(2);
    std::vector<std::string> reported2;
    std::vector<int64_t> converted2;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [&](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>&) {
                            reported2.insert(reported2.end(), keys.begin(),
                                             keys.end());
                            return ErrorCode::OK;
                        },
                        100, &converted2, nullptr, nullptr, uint64_t{2})
                    .has_value());
    EXPECT_EQ(converted2, (std::vector<int64_t>{new_bk}));
    EXPECT_EQ(std::count(reported2.begin(), reported2.end(), "new_bk_0"), 1);
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
    backend.CompleteReregEpoch(2);
}

// A pinned backup bucket whose keys all moved to a newer backup (here K was
// re-backed up into B and that registration committed) protects nothing.
// The failover report must not register it or convert it to the hottest
// primary; it stays a pinned backup for the scanner to demote.
TEST_F(StorageBackendBackupTest, PinnedReportSkipsBucketWithoutLiveKeys) {
    BucketStorageBackend backend(config_, bucket_config_);
    ASSERT_TRUE(backend.Init().has_value());
    std::vector<std::string> storage;
    storage.reserve(4);
    const auto ok = [] { return ErrorCode::OK; };
    auto a = BackupWrite(backend, {"K"}, storage, 'a', ok);
    ASSERT_TRUE(a.has_value());
    auto b = BackupWrite(backend, {"K"}, storage, 'b', ok);
    ASSERT_TRUE(b.has_value());
    ASSERT_NE(*a, *b);
    ASSERT_EQ(backend.GetBackupUsage().pinned_buckets, 2u);

    std::vector<std::string> reported;
    std::vector<int64_t> converted;
    ASSERT_TRUE(backend
                    .ReportPinnedBackupsAsPrimary(
                        [&](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metas) {
                            for (size_t i = 0; i < keys.size(); ++i) {
                                EXPECT_EQ(metas[i].bucket_id, *b) << keys[i];
                            }
                            reported.insert(reported.end(), keys.begin(),
                                            keys.end());
                            return ErrorCode::OK;
                        },
                        100, &converted)
                    .has_value());
    EXPECT_EQ(reported, std::vector<std::string>{"K"});  // once, from B
    EXPECT_EQ(converted, std::vector<int64_t>{*b});

    // A is still a pinned backup, not a primary.
    const auto pinned = backend.ListPinnedBackupBuckets(0);
    ASSERT_EQ(pinned.size(), 1u);
    EXPECT_EQ(pinned[0].bucket_id, *a);
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 1u);
    EXPECT_TRUE(fs::exists(dir_ / (std::to_string(*a) + ".backup")));
    // ...and was not left claimed: the scanner can demote it.
    EXPECT_TRUE(backend.DemoteBackupBucket(*a));
    EXPECT_EQ(backend.GetBackupUsage().pinned_buckets, 0u);
    // K reads B's bytes.
    std::unordered_map<std::string, Slice> read{
        {"K", Slice{std::malloc(4096), 4096}}};
    ASSERT_TRUE(backend.BatchLoad(read).has_value());
    EXPECT_EQ(static_cast<char*>(read["K"].ptr)[0], 'b');
    std::free(read["K"].ptr);
}

}  // namespace mooncake::test

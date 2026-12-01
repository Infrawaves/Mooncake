// buffer_allocator_test.cpp
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <barrier>
#include <cstddef>
#include <cstring>
#include <chrono>
#include <functional>
#include <limits>
#include <latch>
#include <memory>
#include <system_error>
#include <thread>
#include <vector>

#include "allocator.h"
#include "master_metric_manager.h"
#include "replica.h"
#include "types.h"

namespace mooncake {

namespace {

LiveAllocation ToLiveAllocation(uintptr_t base,
                                const AllocatedBuffer::Descriptor& descriptor) {
    return {descriptor.buffer_address_ - base, descriptor.size_};
}

}  // namespace

// Test fixture for BufferAllocator tests
class BufferAllocatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Initialize glog for logging
        google::InitGoogleLogging("BufferAllocatorTest");
        FLAGS_logtostderr = 1;  // Output logs to stderr
    }

    void TearDown() override {
        // Cleanup glog
        google::ShutdownGoogleLogging();
    }

    // Helper function to create a BufferAllocator for testing
    std::shared_ptr<BufferAllocatorBase> CreateTestAllocator(
        const std::string& segment_name, size_t base_offset, size_t size,
        BufferAllocatorType allocator_type) {
        const size_t base = 0x100000000ULL + base_offset;  // 4GB + offset
        auto allocator = CreateBufferAllocator(allocator_type, segment_name,
                                               base, size, segment_name);
        if (!allocator) {
            throw std::invalid_argument("Invalid allocator test parameters");
        }
        return std::move(*allocator);
    }

    void VerifyAllocatedBuffer(const AllocatedBuffer& bufHandle,
                               size_t alloc_size,
                               const std::string& segment_name,
                               const std::string& transport_endpoint) {
        auto descriptor = bufHandle.get_descriptor();
        EXPECT_EQ(bufHandle.getSegmentName(), segment_name);
        EXPECT_EQ(descriptor.transport_endpoint_, transport_endpoint);
        EXPECT_EQ(descriptor.size_, alloc_size);
        EXPECT_NE(bufHandle.data(), nullptr);
    }

    std::vector<BufferAllocatorType> allocator_types_ = {
        BufferAllocatorType::CACHELIB, BufferAllocatorType::OFFSET};
};

TEST_F(BufferAllocatorTest, DescriptorFollowsPublishedAndClearedLocality) {
    auto allocator = CreateTestAllocator("receiver", 0, 16 * 1024 * 1024,
                                         BufferAllocatorType::OFFSET);
    Replica replica(allocator->allocate(1024), ReplicaStatus::COMPLETE);
    EXPECT_FALSE(replica.get_descriptor().get_memory_descriptor().locality);
    const SegmentLocality locality{7, {"mlx5_0"}};
    allocator->SetLocality(locality);
    auto descriptor = replica.get_descriptor();
    auto retained_locality = allocator->GetLocalityHandle();
    EXPECT_EQ(descriptor.get_memory_descriptor().locality, locality);
    EXPECT_EQ(descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "receiver");
    allocator->SetLocality(std::nullopt);
    ASSERT_TRUE(retained_locality);
    EXPECT_EQ(*retained_locality, locality);
    EXPECT_FALSE(replica.get_descriptor().get_memory_descriptor().locality);
    allocator->SetLocality(locality);
    EXPECT_EQ(replica.get_descriptor().get_memory_descriptor().locality,
              locality);
}

// Test basic allocation and deallocation functionality
TEST_F(BufferAllocatorTest, AllocateAndDeallocate) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "1";
        size_t size = 1024 * 1024 * 16;  // 16MB (multiple of 4MB)
        auto allocator =
            CreateTestAllocator(segment_name, 0, size, allocator_type);

        // Allocate memory block
        size_t alloc_size = 1024;
        auto bufHandle = allocator->allocate(alloc_size);
        auto descriptor = bufHandle->get_descriptor();
        // Verify allocation success and properties
        ASSERT_NE(bufHandle, nullptr);
        VerifyAllocatedBuffer(*bufHandle, alloc_size, segment_name,
                              segment_name);

        // Release memory
        bufHandle.reset();
    }
}

// Test multiple allocations within the buffer
TEST_F(BufferAllocatorTest, AllocateMultiple) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "1";
        size_t size = 1024 * 1024 * 16;  // 16MB (must be multiple of 4MB)
        auto allocator =
            CreateTestAllocator(segment_name, 0, size, allocator_type);

        // Allocate multiple memory blocks
        size_t alloc_size = 1024 * 1024;  // 1MB per block
        std::vector<std::unique_ptr<AllocatedBuffer>> handles;

        // Attempt to allocate 8 blocks (should succeed as total size is less
        // than buffer size)
        for (int i = 0; i < 8; ++i) {
            auto bufHandle = allocator->allocate(alloc_size);
            ASSERT_NE(bufHandle, nullptr);
            VerifyAllocatedBuffer(*bufHandle, alloc_size, segment_name,
                                  segment_name);
            handles.push_back(std::move(bufHandle));
        }

        // Clean up allocated memory
        handles.clear();
        LOG(INFO) << "Cleaned up handles in AllocateMultiple test";
    }
}

TEST_F(BufferAllocatorTest, OffsetLargestFreeRegionRemainsExact) {
    constexpr size_t CAPACITY = 16 * 1024 * 1024;
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "exact-largest-free-region", 0x140000000ULL, CAPACITY,
        "exact-largest-free-region");

    EXPECT_EQ(allocator->getLargestFreeRegion(), CAPACITY);

    auto buffer = allocator->allocate(CAPACITY / 2);
    ASSERT_NE(buffer, nullptr);
    const auto internal_allocator = allocator->getOffsetAllocator();

    // Successful allocations intentionally leave the fast-fail hint high, but
    // the segment-selection query must still return the authoritative value.
    EXPECT_GT(internal_allocator->getLargestFreeRegion(),
              allocator->getLargestFreeRegion());
    EXPECT_EQ(allocator->getLargestFreeRegion(),
              internal_allocator->storageReport().largestFreeRegion);

    buffer.reset();
    EXPECT_EQ(allocator->getLargestFreeRegion(), CAPACITY);
}

TEST_F(BufferAllocatorTest, ImportOffsetAllocationsAtOriginalAddresses) {
    constexpr uintptr_t kBase = 0x180000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    const std::string segment = "restore-segment";
    const std::string endpoint = "restore-endpoint";

    auto original = std::make_shared<OffsetBufferAllocator>(
        segment, kBase, kCapacity, endpoint);
    auto first = original->allocate(123);
    auto removed = original->allocate(5003);
    auto last = original->allocate(777);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(removed, nullptr);
    ASSERT_NE(last, nullptr);

    const std::vector<AllocatedBuffer::Descriptor> descriptors = {
        first->get_descriptor(), last->get_descriptor()};
    std::vector<LiveAllocation> allocations = {
        ToLiveAllocation(kBase, descriptors[0]),
        ToLiveAllocation(kBase, descriptors[1])};
    const auto removed_descriptor = removed->get_descriptor();
    removed.reset();

    auto restored = ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                                endpoint, allocations);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), descriptors.size());
    EXPECT_EQ(restored->allocator->size(),
              descriptors[0].size_ + descriptors[1].size_);
    EXPECT_EQ(restored->buffers[0]->get_descriptor().buffer_address_,
              descriptors[0].buffer_address_);
    EXPECT_EQ(restored->buffers[1]->get_descriptor().buffer_address_,
              descriptors[1].buffer_address_);

    auto new_buffer = restored->allocator->allocate(removed_descriptor.size_);
    ASSERT_NE(new_buffer, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(new_buffer->data()),
              removed_descriptor.buffer_address_);
}

TEST_F(BufferAllocatorTest, ImportOffsetAllocationsValidatesRangesAndOrder) {
    constexpr uintptr_t kBase = 0x190000000ULL;
    constexpr size_t kCapacity = 4096;
    const std::string segment = "restore-validation";
    const std::string endpoint = "restore-validation-endpoint";
    auto allocation = [&](uintptr_t address, uint64_t size) {
        return LiveAllocation{address - kBase, size};
    };

    std::vector<LiveAllocation> unsorted = {allocation(kBase + 512, 64),
                                            allocation(kBase + 128, 64)};
    auto restored = ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                                endpoint, unsorted);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), unsorted.size());
    EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers[0]->data()),
              kBase + unsorted[0].offset_from_base);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers[1]->data()),
              kBase + unsorted[1].offset_from_base);

    std::vector<LiveAllocation> overlapping = {allocation(kBase + 128, 100),
                                               allocation(kBase + 200, 32)};
    EXPECT_FALSE(ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                             endpoint, overlapping)
                     .has_value());

    std::vector<LiveAllocation> normalized_past_end = {
        allocation(kBase + kCapacity - 100, 100)};
    EXPECT_FALSE(ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                             endpoint, normalized_past_end)
                     .has_value());

    EXPECT_FALSE(ImportOffsetBufferAllocator(
                     segment, std::numeric_limits<size_t>::max() - 100, 200,
                     endpoint, {})
                     .has_value());
    std::vector<LiveAllocation> allocation_overflow = {
        {std::numeric_limits<uintptr_t>::max() - kBase - 10, 20}};
    EXPECT_FALSE(ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                             endpoint, allocation_overflow)
                     .has_value());
}

TEST_F(BufferAllocatorTest, ImportedOffsetHandleReleasesItsExactAddress) {
    constexpr uintptr_t kBase = 0x1A0000000ULL;
    constexpr size_t kCapacity = 4096;
    const std::string endpoint = "restore-release";
    std::vector<LiveAllocation> allocations = {{0, 64}, {512, 64}};
    auto restored = ImportOffsetBufferAllocator(
        "restore-release", kBase, kCapacity, endpoint, allocations);
    ASSERT_TRUE(restored.has_value());

    restored->buffers[0].reset();
    auto replacement = restored->allocator->allocate(64);
    ASSERT_NE(replacement, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(replacement->data()),
              kBase + allocations[0].offset_from_base);
}

TEST_F(BufferAllocatorTest, ImportOffsetAllocationsHasNoArbitraryGapLimit) {
    constexpr uintptr_t kBase = 0x1B0000000ULL;
    constexpr size_t kGapCount = 65537;
    const std::string endpoint = "restore-many-gaps";
    std::vector<LiveAllocation> allocations;
    allocations.reserve(kGapCount);
    for (size_t i = 0; i < kGapCount; ++i) {
        allocations.push_back({1 + i * 2, 1});
    }

    auto restored = ImportOffsetBufferAllocator(
        "restore-many-gaps", kBase, kGapCount * 2 + 1, endpoint, allocations);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->buffers.size(), allocations.size());
    EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers.back()->data()),
              kBase + allocations.back().offset_from_base);
}

TEST_F(BufferAllocatorTest, CachelibCreateRejectsInvalidMemoryLayout) {
    constexpr size_t kSlabSize = facebook::cachelib::Slab::kSize;
    constexpr uintptr_t kBase = 0x1C0000000ULL;

    auto expect_invalid = [](size_t base, size_t size) {
        auto result = CachelibBufferAllocator::Create("cachelib-invalid", base,
                                                      size, "endpoint");
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    };

    expect_invalid(kBase + 1, kSlabSize);
    expect_invalid(kBase, kSlabSize + 1);
    expect_invalid(std::numeric_limits<size_t>::max() - kSlabSize,
                   2 * kSlabSize);
    if constexpr (std::numeric_limits<size_t>::max() / kSlabSize >
                  std::numeric_limits<unsigned int>::max()) {
        const size_t too_many_slabs =
            (static_cast<size_t>(std::numeric_limits<unsigned int>::max()) +
             1) *
            kSlabSize;
        expect_invalid(kBase, too_many_slabs);
    }
}

TEST_F(BufferAllocatorTest, ImportCachelibAllocationsAtOriginalAddresses) {
    constexpr uintptr_t kBase = 0x1C0000000ULL;
    constexpr size_t kCapacity = 4 * facebook::cachelib::Slab::kSize;
    const std::string segment = "cachelib-restore";
    const std::string endpoint = "cachelib-restore-endpoint";
    auto created =
        CachelibBufferAllocator::Create(segment, kBase, kCapacity, endpoint);
    ASSERT_TRUE(created.has_value());
    auto original = std::move(*created);

    auto small_first = original->allocate(64);
    auto small_hole = original->allocate(64);
    auto small_last = original->allocate(64);
    auto large_first = original->allocate(4096);
    auto large_hole = original->allocate(4096);
    auto large_last = original->allocate(4096);
    ASSERT_NE(small_first, nullptr);
    ASSERT_NE(small_hole, nullptr);
    ASSERT_NE(small_last, nullptr);
    ASSERT_NE(large_first, nullptr);
    ASSERT_NE(large_hole, nullptr);
    ASSERT_NE(large_last, nullptr);

    std::vector<AllocatedBuffer::Descriptor> descriptors = {
        large_last->get_descriptor(), small_first->get_descriptor(),
        large_first->get_descriptor(), small_last->get_descriptor()};
    std::vector<LiveAllocation> allocations;
    allocations.reserve(descriptors.size());
    for (const auto& descriptor : descriptors) {
        allocations.push_back(ToLiveAllocation(kBase, descriptor));
    }
    small_hole.reset();
    large_hole.reset();

    auto restored = ImportCachelibBufferAllocator(segment, kBase, kCapacity,
                                                  endpoint, allocations);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), descriptors.size());
    for (size_t i = 0; i < descriptors.size(); ++i) {
        EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers[i]->data()),
                  descriptors[i].buffer_address_);
    }

    auto new_buffer = restored->allocator->allocate(64);
    ASSERT_NE(new_buffer, nullptr);
    const auto new_address = reinterpret_cast<uintptr_t>(new_buffer->data());
    for (const auto& descriptor : descriptors) {
        EXPECT_NE(new_address, descriptor.buffer_address_);
    }

    const uintptr_t released = descriptors[1].buffer_address_;
    restored->buffers[1].reset();
    auto replacement = restored->allocator->allocate(descriptors[1].size_);
    ASSERT_NE(replacement, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(replacement->data()), released);
}

TEST_F(BufferAllocatorTest, ImportCachelibAllocationsRejectsInvalidLayouts) {
    constexpr uintptr_t kBase = 0x1D0000000ULL;
    constexpr size_t kCapacity = 4 * facebook::cachelib::Slab::kSize;
    const std::string endpoint = "cachelib-invalid-endpoint";
    auto allocation = [&](uintptr_t address, uint64_t size) {
        return LiveAllocation{address - kBase, size};
    };
    auto import = [&](const std::vector<LiveAllocation>& allocations) {
        return ImportCachelibBufferAllocator("cachelib-invalid", kBase,
                                             kCapacity, endpoint, allocations);
    };

    EXPECT_FALSE(
        import({allocation(kBase, 64), allocation(kBase, 4096)}).has_value());
    EXPECT_FALSE(import({allocation(kBase + 1, 64)}).has_value());
    EXPECT_FALSE(
        import({allocation(kBase, 64), allocation(kBase, 64)}).has_value());
    EXPECT_FALSE(import({allocation(kBase + kCapacity, 64)}).has_value());
}

TEST_F(BufferAllocatorTest, CachelibImportRejectsChunkInSlabTail) {
    constexpr uintptr_t kBase = 0x1E0000000ULL;
    constexpr size_t kCapacity = 2 * facebook::cachelib::Slab::kSize;
    constexpr uint32_t kAllocSize = facebook::cachelib::Slab::kSize - 16;
    const size_t header_size = sizeof(facebook::cachelib::SlabHeader) * 2 + 1;
    auto headers = std::make_unique<char[]>(header_size);
    facebook::cachelib::MemoryAllocator allocator(
        facebook::cachelib::MemoryAllocator::Config({kAllocSize}),
        headers.get(), header_size, reinterpret_cast<void*>(kBase), kCapacity);
    const auto pool = allocator.addPool("main", kCapacity);

    EXPECT_FALSE(allocator.importAllocations(
        pool, {{reinterpret_cast<void*>(kBase + kAllocSize), kAllocSize}}));
}

TEST_F(BufferAllocatorTest, CachelibImportRejectsNonMemoryReplicaType) {
    constexpr uintptr_t kBase = 0x1F0000000ULL;
    constexpr size_t kCapacity = 2 * facebook::cachelib::Slab::kSize;
    const std::string endpoint = "cachelib-memory-only";
    std::vector<LiveAllocation> allocations = {{0, 64}};

    EXPECT_FALSE(ImportCachelibBufferAllocator("cachelib-memory-only", kBase,
                                               kCapacity, endpoint, allocations,
                                               ReplicaType::NOF_SSD)
                     .has_value());
}

// Test allocation request larger than available space
TEST_F(BufferAllocatorTest, AllocateTooLarge) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "3";
        size_t size = 1024 * 1024 * 16;  // 16MB (must be multiple of 4MB)

        auto allocator = CreateTestAllocator(segment_name, 0x20000000ULL, size,
                                             allocator_type);

        // Attempt to allocate more than total buffer size
        size_t alloc_size = size + 1;
        auto bufHandle = allocator->allocate(alloc_size);
        EXPECT_EQ(bufHandle, nullptr);
    }
}

// Test repeated allocation and deallocation until the total allocated size
// larger than the buffer size
TEST_F(BufferAllocatorTest, RepeatAllocateAndDeallocate) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "test";
        size_t size = 1024 * 1024 * 16;  // 16MB (must be multiple of 4MB)
        auto allocator = CreateTestAllocator(segment_name, 0x20000000ULL, size,
                                             allocator_type);

        // Allocate and deallocate multiple times
        size_t alloc_size = 1024;
        for (size_t i = 0; i < size / alloc_size * 2; ++i) {
            auto bufHandle = allocator->allocate(alloc_size);
            ASSERT_NE(bufHandle, nullptr);
            VerifyAllocatedBuffer(*bufHandle, alloc_size, segment_name,
                                  segment_name);
        }
    }
}

// Test parallel allocation and deallocation
TEST_F(BufferAllocatorTest, ParallelAllocation) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "test";
        size_t size = 1024 * 1024 * 32;  // 32MB (must be multiple of 4MB)
        auto allocator = CreateTestAllocator(segment_name, 0x20000000ULL, size,
                                             allocator_type);

        const int num_threads = 4;
        const auto test_duration = std::chrono::seconds(1);
        std::vector<std::thread> threads;
        std::atomic<int> success_count{0};
        std::atomic<bool> saw_invalid_buffer{false};

        // Create 4 threads, each performing repeated allocation and
        // deallocation for 1 second
        for (int thread_id = 0; thread_id < num_threads; ++thread_id) {
            threads.emplace_back([&allocator, test_duration, segment_name,
                                  &success_count, &saw_invalid_buffer]() {
                auto start_time = std::chrono::steady_clock::now();

                while (std::chrono::steady_clock::now() - start_time <
                       test_duration) {
                    size_t alloc_size = 477;
                    auto bufHandle = allocator->allocate(alloc_size);
                    if (!bufHandle) {
                        std::this_thread::yield();
                        continue;
                    }

                    auto descriptor = bufHandle->get_descriptor();
                    if (bufHandle->getSegmentName() != segment_name ||
                        descriptor.transport_endpoint_ != segment_name ||
                        descriptor.size_ != alloc_size ||
                        bufHandle->data() == nullptr) {
                        saw_invalid_buffer.store(true,
                                                 std::memory_order_relaxed);
                        bufHandle.reset();
                        break;
                    }
                    success_count.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        // Wait for all threads to complete
        for (auto& thread : threads) {
            thread.join();
        }

        LOG(INFO) << "Completed parallel allocation/deallocation test for "
                  << (allocator_type == BufferAllocatorType::CACHELIB
                          ? "CACHELIB"
                          : "OFFSET");
        EXPECT_FALSE(saw_invalid_buffer.load(std::memory_order_relaxed));
        EXPECT_GT(success_count.load(std::memory_order_relaxed), 0);
    }
}

// Test fixture for SimpleAllocator tests
class SimpleAllocatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("SimpleAllocatorTest");
        FLAGS_logtostderr = 1;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

// Test basic memory allocation and deallocation
TEST_F(SimpleAllocatorTest, BasicAllocationAndDeallocation) {
    const size_t total_size = 1024 * 1024 * 16;  // 16MB (multiple of 4MB)
    SimpleAllocator allocator(total_size);

    // Test basic allocation
    size_t alloc_size = 1024;  // 1KB
    void* ptr = allocator.allocate(alloc_size);
    ASSERT_NE(ptr, nullptr);

    // Verify memory alignment
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 8, 0)
        << "Memory not 8-byte aligned";

    // Verify memory is usable
    std::memset(ptr, 0xFF, alloc_size);

    // Clean up
    allocator.deallocate(ptr, alloc_size);
}

// Test multiple allocations and deallocations
TEST_F(SimpleAllocatorTest, MultipleAllocations) {
    const size_t total_size = 1024 * 1024 * 16;  // 16MB
    SimpleAllocator allocator(total_size);

    std::vector<std::pair<void*, size_t>> allocations;
    const size_t alloc_size = 1024 * 1024;  // 1MB per block

    // Allocate multiple blocks
    for (int i = 0; i < 8; ++i) {
        void* ptr = allocator.allocate(alloc_size);
        ASSERT_NE(ptr, nullptr) << "Failed to allocate block " << i;
        allocations.emplace_back(ptr, alloc_size);
    }

    // Verify and deallocate all blocks
    for (const auto& [ptr, size] : allocations) {
        EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 8, 0)
            << "Memory not 8-byte aligned";
        allocator.deallocate(ptr, size);
    }
}

// Test allocation request larger than available space
TEST_F(SimpleAllocatorTest, AllocationTooLarge) {
    const size_t total_size = 1024 * 1024 * 16;  // 16MB
    SimpleAllocator allocator(total_size);

    void* ptr = allocator.allocate(total_size + 1);
    EXPECT_EQ(ptr, nullptr);
}

// Stress test with many small allocations
TEST_F(SimpleAllocatorTest, StressTest) {
    const size_t total_size = 1024 * 1024 * 256;  // 256MB for stress testing
    SimpleAllocator allocator(total_size);

    std::vector<std::pair<void*, size_t>> allocations;
    const size_t num_allocations = 100;

    // Perform multiple allocations of varying sizes
    for (size_t i = 0; i < num_allocations; ++i) {
        size_t size = 1024 * (1 + (i % 10));  // Vary between 1KB and 10KB
        void* ptr = allocator.allocate(size);
        if (ptr) {
            EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 8, 0)
                << "Memory not 8-byte aligned";
            allocations.emplace_back(ptr, size);
        }
    }

    // Clean up all allocations in reverse order
    while (!allocations.empty()) {
        auto [ptr, size] = allocations.back();
        allocator.deallocate(ptr, size);
        allocations.pop_back();
    }
}

TEST_F(BufferAllocatorTest, StorageUsageTrackerCrossThreadAccounting) {
    auto tracker = std::make_shared<StorageUsageTracker>();
    constexpr uintptr_t kBase = 0x200000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    constexpr size_t kAllocSize = 4096;

    // Allocate on one thread and release on another so per-thread stripes
    // receive asymmetric increments and decrements that must sum to zero.
    {
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "cross-thread-seg", kBase, kCapacity, "127.0.0.1:50051");
        allocator->AttachUsageTracker(tracker);
        EXPECT_EQ(tracker->GetUsage().capacity_bytes, kCapacity);

        std::vector<std::unique_ptr<AllocatedBuffer>> buffers(64);
        std::thread producer([&]() {
            for (auto& buf : buffers) {
                buf = allocator->allocate(kAllocSize);
                ASSERT_NE(buf, nullptr);
            }
        });
        producer.join();
        EXPECT_EQ(tracker->GetUsage().used_bytes, buffers.size() * kAllocSize);

        std::thread consumer([&]() { buffers.clear(); });
        consumer.join();
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    }
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);

    // Concurrent multi-segment allocations across many threads must sum
    // accurately across stripes while live and settle to zero when released
    // from different threads.
    constexpr size_t kThreads = 16;
    constexpr size_t kBlocksPerThread = 128;
    {
        std::vector<std::shared_ptr<OffsetBufferAllocator>> allocators;
        allocators.reserve(kThreads);
        for (size_t i = 0; i < kThreads; ++i) {
            auto a = std::make_shared<OffsetBufferAllocator>(
                "sharded-seg-" + std::to_string(i),
                kBase + (i + 1) * (64ULL * 1024 * 1024), kCapacity,
                "127.0.0.1:50051");
            a->AttachUsageTracker(tracker);
            allocators.push_back(std::move(a));
        }
        EXPECT_EQ(tracker->GetUsage().capacity_bytes, kThreads * kCapacity);

        std::vector<std::vector<std::unique_ptr<AllocatedBuffer>>> held(
            kThreads);
        std::vector<std::thread> producers;
        producers.reserve(kThreads);
        for (size_t i = 0; i < kThreads; ++i) {
            producers.emplace_back([&, i]() {
                held[i].reserve(kBlocksPerThread);
                for (size_t k = 0; k < kBlocksPerThread; ++k) {
                    auto buf = allocators[i]->allocate(kAllocSize);
                    ASSERT_NE(buf, nullptr);
                    held[i].push_back(std::move(buf));
                }
            });
        }
        for (auto& w : producers) {
            w.join();
        }
        EXPECT_EQ(tracker->GetUsage().used_bytes,
                  kThreads * kBlocksPerThread * kAllocSize);

        // Release each batch from a fresh set of threads so decrements land on
        // different per-thread stripes than the producers.
        std::vector<std::thread> consumers;
        consumers.reserve(kThreads);
        for (size_t i = 0; i < kThreads; ++i) {
            consumers.emplace_back(
                [&, idx = (i + 1) % kThreads]() { held[idx].clear(); });
        }
        for (auto& w : consumers) {
            w.join();
        }
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    }
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
}

TEST_F(BufferAllocatorTest, StorageUsageSurvivesThreadWavesAndCrossThreadFree) {
    constexpr size_t kThreads = 96;
    constexpr size_t kWaves = 2;
    constexpr size_t kBlocks = 8;
    constexpr size_t kBlockSize = 4096;
    constexpr size_t kCapacity = 256 * 1024;
    constexpr size_t kLiveBytes = kThreads * kBlocks * kBlockSize;
    // A relaxed concurrent scan need not equal any one instant's live bytes.
    // Its conservative bound here is all bytes ever allocated by this test,
    // not the current live set or a watermark threshold.
    constexpr size_t kIssuedBytes = kWaves * kLiveBytes;
    auto tracker = std::make_shared<StorageUsageTracker>();
    std::vector<std::shared_ptr<OffsetBufferAllocator>> allocators;
    std::vector<std::array<std::unique_ptr<AllocatedBuffer>, kBlocks>> held(
        kThreads);
    for (size_t i = 0; i < kThreads; ++i) {
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "thread-wave-" + std::to_string(i), 0x300000000ULL + i * kCapacity,
            kCapacity, "127.0.0.1:50051");
        allocator->AttachUsageTracker(tracker);
        allocators.push_back(std::move(allocator));
    }
    ASSERT_EQ(tracker->GetUsage().capacity_bytes, kThreads * kCapacity);

    std::atomic<size_t> samples{0}, invalid_samples{0}, allocation_failures{0};
    std::latch observer_ready(1);
    std::jthread observer([&](std::stop_token stop) {
        do {
            const auto usage = tracker->GetUsage();
            if (usage.capacity_bytes != kThreads * kCapacity ||
                usage.used_bytes > kIssuedBytes ||
                usage.used_bytes % kBlockSize != 0) {
                invalid_samples.fetch_add(1, std::memory_order_relaxed);
            }
            if (samples.fetch_add(1, std::memory_order_relaxed) == 0) {
                observer_ready.count_down();
            }
            std::this_thread::yield();
        } while (!stop.stop_requested());
    });
    observer_ready.wait();

    for (size_t wave = 0; wave < kWaves; ++wave) {
        SCOPED_TRACE(wave);
        std::barrier phase(static_cast<std::ptrdiff_t>(kThreads + 1));
        std::latch launch(1);
        std::atomic<bool> cancelled{false};
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        try {
            for (size_t i = 0; i < kThreads; ++i) {
                workers.emplace_back([&, i] {
                    launch.wait();
                    if (cancelled.load()) return;
                    for (auto& buffer : held[i]) {
                        buffer = allocators[i]->allocate(kBlockSize);
                        if (!buffer) {
                            allocation_failures.fetch_add(
                                1, std::memory_order_relaxed);
                        }
                    }
                    phase.arrive_and_wait();  // All allocations completed.
                    phase.arrive_and_wait();  // Main thread checked the sum.
                    // A different worker releases every owner's buffers.
                    for (auto& buffer : held[(i + 1) % kThreads]) {
                        buffer.reset();
                    }
                    phase.arrive_and_wait();
                });
            }
        } catch (const std::system_error& error) {
            // No worker enters a barrier until all threads were created.
            cancelled.store(true);
            launch.count_down();
            for (auto& worker : workers) worker.join();
            FAIL() << "Could not create the controlled thread wave: "
                   << error.what();
        }
        launch.count_down();
        phase.arrive_and_wait();
        EXPECT_EQ(allocation_failures.load(), 0u);
        EXPECT_EQ(tracker->GetUsage().used_bytes, kLiveBytes);
        for (const auto& allocator : allocators) {
            EXPECT_EQ(allocator->size(), kBlocks * kBlockSize);
        }
        phase.arrive_and_wait();
        phase.arrive_and_wait();
        for (auto& worker : workers) worker.join();
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
        EXPECT_EQ(tracker->GetUsage().capacity_bytes, kThreads * kCapacity);
    }

    observer.request_stop();
    observer.join();
    EXPECT_GT(samples.load(), 0u);
    EXPECT_EQ(invalid_samples.load(), 0u);
    allocators.clear();
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
}

TEST_F(BufferAllocatorTest, UsageRegistrationDetachesWithOutstandingBuffers) {
    constexpr size_t kCapacity = 256 * 1024;
    constexpr size_t kBlockSize = 4096;
    auto tracker = std::make_shared<StorageUsageTracker>();
    auto other_tracker = std::make_shared<StorageUsageTracker>();
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "late-attach", 0x400000000ULL, kCapacity, "127.0.0.1:50051");
    auto first = allocator->allocate(kBlockSize);
    auto last = allocator->allocate(kBlockSize);
    ASSERT_TRUE(first);
    ASSERT_TRUE(last);
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    allocator->AttachUsageTracker(nullptr);
    allocator->AttachUsageTracker(tracker);
    // Attachment accounts existing allocations once and cannot be redirected.
    allocator->AttachUsageTracker(tracker);
    allocator->AttachUsageTracker(other_tracker);
    EXPECT_EQ(tracker->GetUsage().used_bytes, 2 * kBlockSize);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, kCapacity);
    EXPECT_EQ(other_tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(other_tracker->GetUsage().capacity_bytes, 0u);

    std::weak_ptr<OffsetBufferAllocator> retained = allocator;
    std::thread release_first(
        [buffer = std::move(first)]() mutable { buffer.reset(); });
    release_first.join();
    EXPECT_FALSE(retained.expired());
    EXPECT_TRUE(last->isAllocatorValid());
    EXPECT_EQ(last->size(), kBlockSize);
    EXPECT_EQ(last->getSegmentName(), "late-attach");
    EXPECT_EQ(tracker->GetUsage().used_bytes, kBlockSize);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, kCapacity);

    // Buffers hold weak allocator references. Destroying the allocator must
    // detach its remaining bytes and capacity, even before all handles die.
    std::thread detach(
        [owner = std::move(allocator)]() mutable { owner.reset(); });
    detach.join();
    EXPECT_TRUE(retained.expired());
    EXPECT_FALSE(last->isAllocatorValid());
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);

    // The stale handle cannot debit the already-detached tracker again.
    std::thread release_last(
        [buffer = std::move(last)]() mutable { buffer.reset(); });
    release_last.join();
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

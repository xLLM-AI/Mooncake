// transfer_task_test.cpp
#include "transfer_task.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <memory>
#include <new>
#include <numeric>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "client_buffer.h"
#include "types.h"
#include "pinned_buffer_pool.h"
#if defined(USE_CUDA) || defined(MOONCAKE_TEST_CUDA_H2D)
#include <cuda_runtime_api.h>
#endif

namespace mooncake {

class TransferSubmitterTestPeer {
   public:
    static void BeforeStoreState(TransferSubmitter& submitter,
                                 std::function<void(BatchID)> fn) {
        submitter.before_store_state_for_test_ = std::move(fn);
    }

    static ClientBufferAllocator* StorePool(
        const TransferSubmitter& submitter) {
        return submitter.store_buffer_allocator_.get();
    }
};

// Test fixture for TransferTask tests
// TODO: Currently, this test does not cover TransferSubmitter and
// TransferEngine integration. Will add more tests in the future.
class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* old_value = std::getenv(name)) {
            had_old_value_ = true;
            old_value_ = old_value;
        }
        if (value) {
            setenv(name_.c_str(), value, 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    ~ScopedEnvVar() {
        if (had_old_value_) {
            setenv(name_.c_str(), old_value_.c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    bool had_old_value_ = false;
    std::string old_value_;
};

class TransferTaskTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Initialize glog for logging
        google::InitGoogleLogging("TransferTaskTest");
        FLAGS_logtostderr = 1;  // Output logs to stderr
        unsetenv("MC_STORE_MEMCPY");
    }

    void TearDown() override {
        unsetenv("MC_STORE_MEMCPY");
        // Cleanup glog
        google::ShutdownGoogleLogging();
    }
};

TEST(TransferIntentTest, UsesStableNamedValues) {
    EXPECT_EQ(static_cast<int>(TransferIntent::kUnspecified),
              transfer_intent_values::kUnspecified);
    EXPECT_EQ(static_cast<int>(TransferIntent::kForegroundGet),
              transfer_intent_values::kForegroundGet);
    EXPECT_EQ(static_cast<int>(TransferIntent::kBackgroundPrefetch),
              transfer_intent_values::kBackgroundPrefetch);
    EXPECT_EQ(static_cast<int>(TransferIntent::kMigration),
              transfer_intent_values::kMigration);
}

TEST(TransferIntentTest, ParsesLegacyIntegerValues) {
    EXPECT_EQ(TransferIntentFromInt(0), TransferIntent::kUnspecified);
    EXPECT_EQ(TransferIntentFromInt(1), TransferIntent::kForegroundGet);
    EXPECT_EQ(TransferIntentFromInt(2), TransferIntent::kBackgroundPrefetch);
    EXPECT_EQ(TransferIntentFromInt(3), TransferIntent::kMigration);
    EXPECT_FALSE(TransferIntentFromInt(-1).has_value());
    EXPECT_FALSE(TransferIntentFromInt(4).has_value());
}

TEST(TransferScatterApiTest, SubmitterOwnsScatterOperation) {
    using ScatterRanges = std::vector<TransferEngine::ScatterTransferRange>;
    static_assert(std::is_same_v<
                  decltype(std::declval<TransferSubmitter&>().submitScatter(
                      std::declval<const ScatterRanges&>())),
                  TransferEngine::ScatterTransferOperation>);
    static_assert(
        std::is_same_v<
            decltype(std::declval<TransferSubmitter&>().submitNativeScatter(
                std::declval<const ScatterRanges&>(),
                TransferIntent::kForegroundGet)),
            StoreScatterTransferOperation>);
}

// Test MemcpyOperationState functionality
TEST_F(TransferTaskTest, MemcpyOperationState) {
    auto state = std::make_shared<MemcpyOperationState>();

    // Initially not completed
    EXPECT_FALSE(state->is_completed());
    EXPECT_EQ(state->get_strategy(), TransferStrategy::LOCAL_MEMCPY);

    // Set completed with success
    state->set_completed(ErrorCode::OK);
    EXPECT_TRUE(state->is_completed());
    EXPECT_EQ(state->get_result(), ErrorCode::OK);
}

// Test MemcpyWorkerPool basic functionality
TEST_F(TransferTaskTest, MemcpyWorkerPoolBasic) {
    MemcpyWorkerPool pool;

    const size_t data_size = 512;
    std::vector<char> src_data(data_size, 'X');
    std::vector<char> dest_data(data_size, 'Y');

    auto state = std::make_shared<MemcpyOperationState>();

    // Create memcpy operations
    std::vector<MemcpyOperation> operations;
    operations.emplace_back(dest_data.data(), src_data.data(), data_size);

    // Create and submit task
    MemcpyTask task(std::move(operations), state);
    pool.submitTask(std::move(task));

    // Wait for completion
    state->wait_for_completion();

    // Verify completion and result
    EXPECT_TRUE(state->is_completed());
    EXPECT_EQ(state->get_result(), ErrorCode::OK);

    // Verify data was copied correctly
    for (size_t i = 0; i < data_size; ++i) {
        EXPECT_EQ(dest_data[i], 'X');
    }
}

// Test multiple memcpy operations in one task
TEST_F(TransferTaskTest, MemcpyWorkerPoolMultipleOperations) {
    MemcpyWorkerPool pool;

    const size_t num_ops = 3;
    const size_t data_size = 256;

    std::vector<std::vector<char>> src_buffers(num_ops);
    std::vector<std::vector<char>> dest_buffers(num_ops);

    // Initialize source buffers with different patterns
    for (size_t i = 0; i < num_ops; ++i) {
        src_buffers[i].resize(data_size, 'A' + i);
        dest_buffers[i].resize(data_size, 'Z');
    }

    auto state = std::make_shared<MemcpyOperationState>();

    // Create multiple memcpy operations
    std::vector<MemcpyOperation> operations;
    for (size_t i = 0; i < num_ops; ++i) {
        operations.emplace_back(dest_buffers[i].data(), src_buffers[i].data(),
                                data_size);
    }

    // Create and submit task
    MemcpyTask task(std::move(operations), state);
    pool.submitTask(std::move(task));

    // Wait for completion
    state->wait_for_completion();

    // Verify completion and result
    EXPECT_TRUE(state->is_completed());
    EXPECT_EQ(state->get_result(), ErrorCode::OK);

    // Verify all data was copied correctly
    for (size_t i = 0; i < num_ops; ++i) {
        for (size_t j = 0; j < data_size; ++j) {
            EXPECT_EQ(dest_buffers[i][j], 'A' + i);
        }
    }
}

TEST_F(TransferTaskTest, TransferScatterHandlesFragmentedCpuBuffers) {
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    constexpr size_t kBufferSize = 512;
    constexpr size_t kFragmentCount = 128;
    std::vector<char> source(kBufferSize), destination(kBufferSize, 0);
    std::iota(source.begin(), source.end(), 0);
    std::vector<size_t> completions(kFragmentCount, 0);
    std::vector<size_t> destination_offsets, source_offsets,
        lengths(kFragmentCount, 1);
    for (size_t i = 0; i < kFragmentCount; ++i) {
        destination_offsets.push_back(i * 2);
        source_offsets.push_back(i * 3);
    }

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17931"), 0);
    if (!engine.isUsingTent()) {
        ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), destination.size(),
                                         "cpu:0"),
              0);

    const bool uncancellable = engine.isUsingTent();
    const auto result = engine.transferScatter({{
        .opcode = TransferRequest::READ,
        .remote_segment = engine.getLocalIpAndPort(),
        .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
        .remote_size = source.size(),
        .local_buffer = destination.data(),
        .local_capacity = destination.size(),
        .local_offsets = destination_offsets,
        .remote_offsets = source_offsets,
        .lengths = lengths,
        .on_fragment_complete =
            [&](size_t i, const Status& status) {
                EXPECT_EQ(status.ok(), !uncancellable);
                if (uncancellable) {
                    EXPECT_TRUE(status.IsNotImplemented());
                }
                ++completions[i];
            },
    }});
    // Standard TENT TCP deliberately rejects the cancellable scatter API.
    EXPECT_EQ(result.ok(), !uncancellable);
    if (uncancellable) {
        EXPECT_TRUE(result.IsNotImplemented());
    }
    for (size_t i = 0; i < kFragmentCount; ++i) {
        EXPECT_EQ(destination[destination_offsets[i]],
                  uncancellable ? 0 : source[source_offsets[i]]);
        EXPECT_EQ(completions[i], 1u);
    }
}

#ifdef USE_TENT
TEST_F(TransferTaskTest, NativeScatterPreservesSharedRemoteSegment) {
    ScopedEnvVar use_tent("MC_USE_TENT", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar ipv6("MC_USE_IPV6", nullptr);
    ScopedEnvVar tcp_bind("MC_TCP_BIND_ADDRESS", "127.0.0.1");
    TransferEngine client(false), server(false);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_EQ(server.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_TRUE(client.isUsingTent());
    constexpr size_t kSize = 128;
    std::vector<char> source(kSize, 'T'), destination(kSize, 0);
    ASSERT_EQ(server.registerLocalMemory(source.data(), kSize, "cpu:0"), 0);
    ASSERT_EQ(client.registerLocalMemory(destination.data(), kSize, "cpu:0"),
              0);

    const auto peer = server.getLocalIpAndPort();
    const auto shared_handle = client.openSegment(peer);
    ASSERT_NE(shared_handle, static_cast<uint64_t>(ERR_INVALID_ARGUMENT));
    std::vector<SegmentBufferInfo> buffers;
    ASSERT_EQ(client.getSegmentBuffers(shared_handle, buffers), 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{kSize};
    std::shared_ptr<StorageBackend> backend;
    {
        TransferSubmitter submitter(client, backend,
                                    client.getLocalIpAndPort());
        for (bool invalid_range : {false, true}) {
            lengths[0] = invalid_range ? kSize + 1 : kSize;
            {
                auto operation = submitter.submitNativeScatter(
                    {{.opcode = TransferRequest::READ,
                      .remote_segment = peer,
                      .remote_base_offset =
                          reinterpret_cast<uintptr_t>(source.data()),
                      .remote_size = kSize,
                      .local_buffer = destination.data(),
                      .local_capacity = kSize,
                      .local_offsets = offsets,
                      .remote_offsets = offsets,
                      .lengths = lengths}},
                    TransferIntent::kForegroundGet);
                EXPECT_EQ(operation.wait().ok(), !invalid_range);
                // Another caller may still use the same idempotently opened
                // handle after this operation finishes or is destroyed.
                EXPECT_EQ(client.getSegmentBuffers(shared_handle, buffers), 0);
            }
            EXPECT_EQ(client.getSegmentBuffers(shared_handle, buffers), 0);
            EXPECT_EQ(client.openSegment(peer), shared_handle);
        }
    }
    EXPECT_EQ(destination, source);
    EXPECT_EQ(client.closeSegment(shared_handle), 0);
    EXPECT_EQ(client.unregisterLocalMemory(destination.data()), 0);
    EXPECT_EQ(server.unregisterLocalMemory(source.data()), 0);
}

TEST_F(TransferTaskTest, TransferSubmitterScatterUsesTentDataPath) {
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17934"), 0);
    if (!engine.isUsingTent()) GTEST_SKIP() << "TENT is unavailable";

    constexpr size_t kSize = 128;
    std::vector<char> source(kSize, 'T'), destination(kSize, 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{kSize};
    ASSERT_EQ(engine.registerLocalMemory(source.data(), kSize, "cpu:0"), 0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), kSize, "cpu:0"),
              0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, engine.getLocalIpAndPort());
    auto operation = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = engine.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
          .remote_size = kSize,
          .local_buffer = destination.data(),
          .local_capacity = kSize,
          .local_offsets = offsets,
          .remote_offsets = offsets,
          .lengths = lengths}},
        TransferIntent::kForegroundGet);
    ASSERT_TRUE(operation.wait().ok());
    EXPECT_EQ(destination, source);
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, TransferSubmitterScatterContainsCallbackFailure) {
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17935"), 0);
    if (!engine.isUsingTent()) GTEST_SKIP() << "TENT is unavailable";

    std::vector<char> source(8, 'T'), destination(8, 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{8};
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), destination.size(),
                                         "cpu:0"),
              0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, engine.getLocalIpAndPort());
    auto operation = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = engine.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
          .remote_size = source.size(),
          .local_buffer = destination.data(),
          .local_capacity = destination.size(),
          .local_offsets = offsets,
          .remote_offsets = {},
          .lengths = lengths,
          .on_fragment_complete =
              [](size_t, const Status&) {
                  throw std::runtime_error("callback failure");
              }}},
        TransferIntent::kForegroundGet);
    EXPECT_FALSE(operation.wait().ok());
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, TransferSubmitterScatterRejectsInvalidRangeIntent) {
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17936"), 0);
    if (!engine.isUsingTent()) GTEST_SKIP() << "TENT is unavailable";

    std::vector<char> source(8, 'T'), destination(8, 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{8};
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), destination.size(),
                                         "cpu:0"),
              0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, engine.getLocalIpAndPort());
    auto operation = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = engine.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
          .remote_size = source.size(),
          .local_buffer = destination.data(),
          .local_capacity = destination.size(),
          .local_offsets = offsets,
          .remote_offsets = offsets,
          .lengths = lengths,
          .intent_type = 4}},
        TransferIntent::kForegroundGet);

    const auto status = operation.wait();
    EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
    EXPECT_EQ(destination, std::vector<char>(destination.size(), 0));
    EXPECT_EQ(engine.unregisterLocalMemory(source.data()), 0);
    EXPECT_EQ(engine.unregisterLocalMemory(destination.data()), 0);
    EXPECT_EQ(engine.freeEngine(), 0);
}
#endif

#ifdef USE_CUDA
TEST_F(TransferTaskTest, TransferScatterHandlesFragmentedGpuBuffers) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    constexpr size_t kBufferSize = 512;
    constexpr size_t kFragmentCount = 128;
    std::vector<char> source(kBufferSize), cpu_destination(kBufferSize, 0);
    std::iota(source.begin(), source.end(), 0);
    void *gpu_source = nullptr, *gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_source, kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMalloc(&gpu_destination, kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMemcpy(gpu_source, source.data(), kBufferSize,
                         cudaMemcpyHostToDevice),
              cudaSuccess);

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17932"), 0);
    if (!engine.isUsingTent()) {
        ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(cpu_destination.data(),
                                         cpu_destination.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(gpu_source, kBufferSize, "cuda:0"), 0);
    ASSERT_EQ(
        engine.registerLocalMemory(gpu_destination, kBufferSize, "cuda:0"), 0);

    std::vector<size_t> destination_offsets, source_offsets,
        lengths(kFragmentCount, 1);
    std::vector<char> expected(kBufferSize, 0), actual(kBufferSize);
    for (size_t i = 0; i < kFragmentCount; ++i) {
        destination_offsets.push_back(i * 2);
        source_offsets.push_back(i * 3);
        expected[i * 2] = source[i * 3];
    }
    auto make_transfer = [&](void* remote_source, void* local_destination) {
        return TransferEngine::ScatterTransferRange{
            .opcode = TransferRequest::READ,
            .remote_segment = engine.getLocalIpAndPort(),
            .remote_base_offset = reinterpret_cast<uintptr_t>(remote_source),
            .remote_size = kBufferSize,
            .local_buffer = local_destination,
            .local_capacity = kBufferSize,
            .local_offsets = destination_offsets,
            .remote_offsets = source_offsets,
            .lengths = lengths,
            .on_fragment_complete = {},
        };
    };

    auto invalid_transfer = make_transfer(source.data(), gpu_destination);
    invalid_transfer.remote_offsets = {};
    EXPECT_TRUE(engine.transferScatter({invalid_transfer}).IsInvalidArgument());

    ASSERT_EQ(cudaMemset(gpu_destination, 0, kBufferSize), cudaSuccess);
    ASSERT_TRUE(
        engine.transferScatter({make_transfer(source.data(), gpu_destination)})
            .ok());
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kBufferSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, expected);

    ASSERT_TRUE(engine
                    .transferScatter(
                        {make_transfer(gpu_source, cpu_destination.data())})
                    .ok());
    EXPECT_EQ(cpu_destination, expected);

    ASSERT_EQ(cudaMemset(gpu_destination, 0, kBufferSize), cudaSuccess);
    auto operation =
        engine.submitScatter({make_transfer(gpu_source, gpu_destination)});
    ASSERT_EQ(engine.freeEngine(), 0);
    ASSERT_TRUE(operation.wait().ok());
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kBufferSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, expected);

    EXPECT_EQ(cudaFree(gpu_source), cudaSuccess);
    EXPECT_EQ(cudaFree(gpu_destination), cudaSuccess);
}
#endif

#ifdef USE_TCP
TEST_F(TransferTaskTest, OwnedStoreGetAndPutRespectAdmissionDeadline) {
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar disable_tent("MC_USE_TENT", "0");
    ScopedEnvVar disable_memcpy("MC_STORE_MEMCPY", "0");
    ScopedEnvVar staging_budget("MC_STORE_STAGING_MB", "4");
    ScopedEnvVar tcp_bind("MC_TCP_BIND_ADDRESS", "127.0.0.1");
    TransferEngine server(false), client(false);
    ASSERT_EQ(server.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    std::vector<char> remote(128, 'r'), local(128, 'l');
    ASSERT_EQ(server.registerLocalMemory(remote.data(), remote.size(), "cpu:0"),
              0);
    Replica::Descriptor replica;
    auto& memory = replica.get_memory_descriptor().buffer_descriptor;
    memory.size_ = remote.size();
    memory.buffer_address_ = reinterpret_cast<uintptr_t>(remote.data());
    memory.transport_endpoint_ = server.getLocalIpAndPort();
    std::vector<Slice> slices{{local.data(), local.size()}};
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(client, backend, client.getLocalIpAndPort());
    ASSERT_TRUE(submitter.usesOwnedStoreTransfers());
    EXPECT_FALSE(submitter.enableClassicRdmaHostBufferStaging());
    for (auto op : {TransferRequest::READ, TransferRequest::WRITE}) {
        auto expired = submitter.submit(replica, slices, op, nullptr, 0,
                                        TransferIntent::kUnspecified,
                                        std::chrono::steady_clock::now());
        EXPECT_FALSE(expired.has_value());
    }
    EXPECT_EQ(local, std::vector<char>(128, 'l'));
    EXPECT_EQ(remote, std::vector<char>(128, 'r'));

    auto get = submitter.submit(replica, slices, TransferRequest::READ);
    ASSERT_TRUE(get.has_value());
    EXPECT_EQ(get->get(), ErrorCode::OK);
    EXPECT_EQ(local, remote);
    std::fill(local.begin(), local.end(), 'w');
    // Inject bad_alloc after allocation and before submit. A batch with no
    // tasks must be released immediately, without touching the remote bytes.
    std::weak_ptr<Transport::BatchDesc> failed_batch;
    TransferSubmitterTestPeer::BeforeStoreState(submitter, [&](BatchID batch) {
        failed_batch = Transport::toBatchDesc(batch).cleanup_owner;
        EXPECT_FALSE(failed_batch.expired());
        throw std::bad_alloc();
    });
    EXPECT_THROW(submitter.submit(replica, slices, TransferRequest::WRITE),
                 std::bad_alloc);
    TransferSubmitterTestPeer::BeforeStoreState(submitter, {});
    EXPECT_TRUE(failed_batch.expired());
    EXPECT_EQ(client.getDeferredCleanupStats().pending_batches, 0u);
    EXPECT_EQ(remote, std::vector<char>(128, 'r'));

    auto put = submitter.submit(replica, slices, TransferRequest::WRITE);
    ASSERT_TRUE(put.has_value());
    std::fill(local.begin(), local.end(), 'x');
    EXPECT_EQ(put->get(), ErrorCode::OK);
    EXPECT_EQ(remote, std::vector<char>(128, 'w'));

    // Even if the backend fills staging before the deadline, a caller that
    // observes expiry must not publish the payload to its borrowed buffer.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    auto late_read =
        submitter.submit(replica, slices, TransferRequest::READ, nullptr, 0,
                         TransferIntent::kForegroundGet, deadline);
    ASSERT_TRUE(late_read.has_value());
    std::this_thread::sleep_until(deadline);
    EXPECT_EQ(late_read->get(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(local, std::vector<char>(128, 'x'));

    // Reserve the pool as if another transfer still owned its staging.
    auto* pool = TransferSubmitterTestPeer::StorePool(submitter);
    ASSERT_NE(pool, nullptr);
    auto held = pool->allocate(pool->size());
    ASSERT_TRUE(held.has_value());
    const auto cutoff =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(20);
    EXPECT_FALSE(submitter.submit(replica, slices, TransferRequest::READ,
                                  nullptr, 0, TransferIntent::kForegroundGet,
                                  cutoff));
    EXPECT_GE(std::chrono::steady_clock::now(), cutoff);
    std::thread release([&held] {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        held.reset();
    });
    auto retried = submitter.submit(replica, slices, TransferRequest::READ);
    release.join();
    ASSERT_TRUE(retried.has_value());
    EXPECT_EQ(retried->get(), ErrorCode::OK);
    EXPECT_EQ(local, remote);
}
#endif

TEST_F(TransferTaskTest, ClassicRdmaHostStagingIsOptIn) {
    const char* ip = std::getenv("MC_TEST_CLASSIC_RDMA_IP");
    if (!ip || !*ip) GTEST_SKIP() << "requires a local RDMA test address";

    ScopedEnvVar unset_force_tcp("MC_FORCE_TCP", nullptr);
    ScopedEnvVar disable_tent("MC_USE_TENT", "0");
    ScopedEnvVar disable_memcpy("MC_STORE_MEMCPY", "0");
    ScopedEnvVar staging_budget("MC_STORE_STAGING_MB", "4");
    ScopedEnvVar rdma_bind("MC_RDMA_BIND_ADDRESS", ip);
    const std::string endpoint = std::string(ip) + ":0";
    // Backing outlives the engines and their memory registrations.
    std::vector<char> remote(4096, 'r'), local(4096, 'l');
    TransferEngine server(true), client(true);
    for (auto* engine : {&server, &client}) {
        ASSERT_EQ(engine->init("P2PHANDSHAKE", endpoint, "", 0, "rdma"), 0);
        if (!engine->getTransport("rdma")) {
            ASSERT_NE(engine->installTransport("rdma", nullptr), nullptr);
        }
        ASSERT_FALSE(engine->isUsingTent());
        ASSERT_FALSE(engine->isTcpOnly());
    }
    ASSERT_EQ(server.registerLocalMemory(remote.data(), remote.size(), "cpu:0"),
              0);
    Replica::Descriptor replica;
    auto& memory = replica.get_memory_descriptor().buffer_descriptor;
    memory.size_ = remote.size();
    memory.buffer_address_ = reinterpret_cast<uintptr_t>(remote.data());
    memory.transport_endpoint_ = server.getLocalIpAndPort();
    std::vector<Slice> slices{{local.data(), local.size()}};
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter normal(client, backend, client.getLocalIpAndPort());
    TransferSubmitter submitter(client, backend, client.getLocalIpAndPort());
    EXPECT_FALSE(normal.usesOwnedStoreBuffers());
    EXPECT_FALSE(normal.usesOwnedStoreTransfers());
    EXPECT_FALSE(submitter.usesOwnedStoreBuffers());
    EXPECT_EQ(TransferSubmitterTestPeer::StorePool(submitter), nullptr);
    ASSERT_TRUE(submitter.enableClassicRdmaHostBufferStaging());
    const auto* registered_pool =
        TransferSubmitterTestPeer::StorePool(submitter);
    ASSERT_NE(registered_pool, nullptr);
    ASSERT_TRUE(submitter.enableClassicRdmaHostBufferStaging());
    EXPECT_EQ(TransferSubmitterTestPeer::StorePool(submitter), registered_pool);
    EXPECT_TRUE(submitter.usesOwnedStoreBuffers());
    // Staging owns the caller's CPU memory, not the remote descriptor lease.
    EXPECT_FALSE(submitter.usesOwnedStoreTransfers());
    EXPECT_FALSE(normal.usesOwnedStoreBuffers());

    // The default client still posts the registered caller buffer directly.
    // Wait for success before changing it; mutating a borrowed in-flight
    // source would violate the normal client's contract.
    ASSERT_EQ(client.registerLocalMemory(local.data(), local.size(), "cpu:0"),
              0);
    bool default_staged = false;
    TransferSubmitterTestPeer::BeforeStoreState(
        normal, [&](BatchID) { default_staged = true; });
    auto direct_load = normal.submit(replica, slices, TransferRequest::READ);
    ASSERT_TRUE(direct_load.has_value());
    ASSERT_EQ(direct_load->get(), ErrorCode::OK);
    EXPECT_EQ(local, remote);
    direct_load.reset();
    std::fill(local.begin(), local.end(), 'd');
    auto direct_put = normal.submit(replica, slices, TransferRequest::WRITE);
    ASSERT_TRUE(direct_put.has_value());
    ASSERT_EQ(direct_put->get(), ErrorCode::OK);
    EXPECT_EQ(remote, std::vector<char>(remote.size(), 'd'));
    direct_put.reset();
    EXPECT_FALSE(default_staged);
    EXPECT_EQ(client.unregisterLocalMemory(local.data()), 0);

    // The staged route must work even with an unregistered borrowed buffer.
    bool opt_in_staged = false;
    TransferSubmitterTestPeer::BeforeStoreState(submitter, [&](BatchID batch) {
        opt_in_staged = !Transport::toBatchDesc(batch).cleanup_owner.expired();
    });
    std::fill(local.begin(), local.end(), 'l');
    auto load = submitter.submit(replica, slices, TransferRequest::READ);
    ASSERT_TRUE(load.has_value());
    ASSERT_EQ(load->get(), ErrorCode::OK);
    EXPECT_EQ(local, remote);
    EXPECT_TRUE(opt_in_staged);

    std::fill(local.begin(), local.end(), 'w');
    auto put = submitter.submit(replica, slices, TransferRequest::WRITE);
    ASSERT_TRUE(put.has_value());
    // Staging snapshots WRITE before submission; only the original bytes
    // must be delivered, even if the caller reuses its buffer immediately.
    std::fill(local.begin(), local.end(), 'x');
    ASSERT_EQ(put->get(), ErrorCode::OK);
    EXPECT_EQ(remote, std::vector<char>(remote.size(), 'w'));

    // Expiry prevents publication into the caller's bytes, even if the
    // transport completed the read into its registered staging in time.
    std::fill(local.begin(), local.end(), 'l');
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    auto expired =
        submitter.submit(replica, slices, TransferRequest::READ, nullptr, 0,
                         TransferIntent::kForegroundGet, deadline);
    ASSERT_TRUE(expired.has_value());
    std::this_thread::sleep_until(deadline);
    EXPECT_EQ(expired->get(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(local, std::vector<char>(local.size(), 'l'));
}

// Same-host endpoints from different processes are not locally addressable.
TEST_F(TransferTaskTest, IsSameProcessEndpoint) {
    // Empty inputs -> not same-process (cannot prove locality).
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint("", ""));
    EXPECT_FALSE(
        TransferSubmitter::isSameProcessEndpoint("", "192.168.1.10:12345"));
    EXPECT_FALSE(
        TransferSubmitter::isSameProcessEndpoint("192.168.1.10:12345", ""));

    // Identical ip:port -> same process.
    EXPECT_TRUE(TransferSubmitter::isSameProcessEndpoint("192.168.1.10:12345",
                                                         "192.168.1.10:12345"));

    // Same host, different port -> different process, NOT local.
    // This is the regression case fixed by this change.
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint(
        "192.168.1.10:12345", "192.168.1.10:12346"));

    // Different hosts -> not local.
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint(
        "192.168.1.10:12345", "192.168.1.11:12345"));

    // Hostname endpoints (non-P2P metadata mode) compare as full strings.
    EXPECT_TRUE(TransferSubmitter::isSameProcessEndpoint("host-a", "host-a"));
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint("host-a", "host-b"));
}

TEST_F(TransferTaskTest, BatchGetOffloadObjectHonorsLocalMemcpySetting) {
    setenv("MC_STORE_MEMCPY", "1", 1);
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17933"), 0);
    const std::string endpoint = engine.getLocalIpAndPort();

    std::vector<char> source(512, 'A');
    std::vector<char> destination(512, 0);
    const std::vector<std::string> keys{"key"};
    const std::vector<uint64_t> pointers{
        reinterpret_cast<uintptr_t>(source.data())};
    const std::unordered_map<std::string, std::vector<Slice>> slices{
        {"key", {{nullptr, 0}, {destination.data(), destination.size()}}}};

    for (const auto access : {OffloadBufferAccess::kLocalAddress,
                              OffloadBufferAccess::kTransferEngine}) {
        std::shared_ptr<StorageBackend> backend;
        TransferSubmitter submitter(engine, backend, endpoint);
        std::fill(destination.begin(), destination.end(), 0);
        auto future = submitter.submit_batch_get_offload_object(
            endpoint, keys, pointers, slices, access,
            TransferIntent::kBackgroundPrefetch);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->strategy(), TransferStrategy::LOCAL_MEMCPY);
        EXPECT_EQ(future->get(), ErrorCode::OK);
        EXPECT_EQ(destination, source);
        EXPECT_FALSE(submitter.submit_batch_get_offload_object(
            endpoint, keys, {std::numeric_limits<uint64_t>::max() - 7},
            {{"key", {{destination.data(), 16}}}},
            OffloadBufferAccess::kLocalAddress,
            TransferIntent::kBackgroundPrefetch));
    }
    EXPECT_EQ(destination, source);

    setenv("MC_STORE_MEMCPY", "0", 1);
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, endpoint);
    EXPECT_FALSE(submitter.submit_batch_get_offload_object(
        endpoint, keys, pointers, slices, OffloadBufferAccess::kLocalAddress,
        TransferIntent::kBackgroundPrefetch));
    EXPECT_EQ(engine.freeEngine(), 0);
}

#ifdef MOONCAKE_TEST_CUDA_H2D
TEST_F(TransferTaskTest, BatchGetOffloadObjectCopiesPinnedHostToGpu) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    setenv("MC_STORE_MEMCPY", "1", 1);
    constexpr size_t kSourceOffset = 128;
    constexpr size_t kSize = 4096;
    auto pinned_buffer =
        PinnedBufferPool::AllocatePinned(kSourceOffset + kSize);
    ASSERT_NE(pinned_buffer.pinned_host.addr, nullptr);
    void* pinned_source = pinned_buffer.data;
    void* gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_destination, kSize), cudaSuccess);
    std::memset(static_cast<char*>(pinned_source) + kSourceOffset, 0x5a, kSize);

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17934"), 0);
    const std::string endpoint = engine.getLocalIpAndPort();
    {
        std::shared_ptr<StorageBackend> backend;
        TransferSubmitter submitter(engine, backend, endpoint);
        auto future = submitter.submit_batch_get_offload_object(
            endpoint, {"gpu"},
            {reinterpret_cast<uintptr_t>(static_cast<char*>(pinned_source) +
                                         kSourceOffset)},
            {{"gpu", {{gpu_destination, kSize}}}},
            OffloadBufferAccess::kLocalAddress,
            TransferIntent::kBackgroundPrefetch);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->get(), ErrorCode::OK);
    }

    std::vector<unsigned char> actual(kSize);
    EXPECT_EQ(cudaMemcpy(actual.data(), gpu_destination, kSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, std::vector<unsigned char>(kSize, 0x5a));
    EXPECT_EQ(engine.freeEngine(), 0);
    EXPECT_EQ(cudaFree(gpu_destination), cudaSuccess);
}
#endif
TEST_F(TransferTaskTest, CanUseLocalMemcpyRequiresSameProcessEndpoint) {
    ScopedEnvVar memcpy_enabled("MC_STORE_MEMCPY", "1");

    TransferEngine engine(false);
    ASSERT_EQ(
        engine.init("P2PHANDSHAKE", "127.0.0.1:30991", "127.0.0.1", 30991), 0);
    ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);

    std::shared_ptr<StorageBackend> storage_backend;
    TransferSubmitter submitter(engine, storage_backend, "127.0.0.1:30991");

    const auto local_endpoint = engine.getLocalIpAndPort();
    ASSERT_FALSE(local_endpoint.empty());
    EXPECT_TRUE(submitter.canUseLocalMemcpy(local_endpoint));

    EXPECT_FALSE(submitter.canUseLocalMemcpy("127.0.0.1:30992"));
    EXPECT_FALSE(submitter.canUseLocalMemcpy(""));
}

TEST_F(TransferTaskTest, CanUseLocalMemcpyHonorsMemcpyEnv) {
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");

    TransferEngine engine(false);
    ASSERT_EQ(
        engine.init("P2PHANDSHAKE", "127.0.0.1:30993", "127.0.0.1", 30993), 0);
    ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);

    std::shared_ptr<StorageBackend> storage_backend;
    TransferSubmitter submitter(engine, storage_backend, "127.0.0.1:30993");

    EXPECT_FALSE(submitter.canUseLocalMemcpy(engine.getLocalIpAndPort()));
}

TEST_F(TransferTaskTest, BatchWriteHonorsLocalMemcpySetting) {
    ScopedEnvVar memcpy_enabled("MC_STORE_MEMCPY", "1");

    TransferEngine engine(false);
    ASSERT_EQ(
        engine.init("P2PHANDSHAKE", "127.0.0.1:30995", "127.0.0.1", 30995), 0);

    std::vector<char> source(512, 'A');
    std::vector<char> destination(source.size(), 0);
    MemoryDescriptor memory;
    memory.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(destination.data());
    memory.buffer_descriptor.size_ = destination.size();
    memory.buffer_descriptor.transport_endpoint_ = engine.getLocalIpAndPort();
    memory.buffer_descriptor.protocol_ = "tcp";
    Replica::Descriptor replica;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::PROCESSING;

    std::shared_ptr<StorageBackend> storage_backend;
    {
        TransferSubmitter submitter(engine, storage_backend,
                                    engine.getLocalIpAndPort());
        std::vector<std::vector<Slice>> slices{
            {{source.data(), source.size()}}};
        auto future =
            submitter.submit_batch({replica}, slices, TransferRequest::WRITE,
                                   TransferIntent::kUnspecified);

        ASSERT_TRUE(future);
        EXPECT_EQ(future->strategy(), TransferStrategy::LOCAL_MEMCPY);
        EXPECT_EQ(future->get(), ErrorCode::OK);
    }
    EXPECT_EQ(destination, source);
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, RemoteTransferWaitCompletesCorrectly) {
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");
    ScopedEnvVar tent_config("MC_TENT_CONF", nullptr);
    constexpr size_t kSize = 16 * 1024 * 1024;
    std::vector<char> local(kSize, 0), remote(kSize, 'A');
    TransferEngine client(false), server(false);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_EQ(server.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!client.isUsingTent()) {
        ASSERT_NE(client.installTransport("tcp", nullptr), nullptr);
        ASSERT_NE(server.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(client.registerLocalMemory(local.data(), local.size(), "cpu:0"),
              0);
    ASSERT_EQ(server.registerLocalMemory(remote.data(), remote.size(), "cpu:0"),
              0);

    MemoryDescriptor memory;
    memory.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(remote.data());
    memory.buffer_descriptor.size_ = remote.size();
    memory.buffer_descriptor.transport_endpoint_ = server.getLocalIpAndPort();
    memory.buffer_descriptor.protocol_ = "tcp";
    Replica::Descriptor replica;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::COMPLETE;
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(client, backend, client.getLocalIpAndPort());
    std::vector<Slice> slices{{local.data(), local.size()}};

    for (auto opcode : {TransferRequest::READ, TransferRequest::WRITE}) {
        if (opcode == TransferRequest::WRITE) {
            std::fill(local.begin(), local.end(), 'B');
        }
        auto future = submitter.submit(replica, slices, opcode);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->strategy(), TransferStrategy::TRANSFER_ENGINE);
        ASSERT_EQ(future->get(), ErrorCode::OK);
        EXPECT_EQ(local, remote);
    }
    EXPECT_EQ(client.unregisterLocalMemory(local.data()), 0);
    EXPECT_EQ(server.unregisterLocalMemory(remote.data()), 0);
}

// Test TransferStrategy enum and stream operator
TEST_F(TransferTaskTest, TransferStrategyEnum) {
    // Test enum values
    EXPECT_EQ(static_cast<int>(TransferStrategy::LOCAL_MEMCPY), 0);
    EXPECT_EQ(static_cast<int>(TransferStrategy::TRANSFER_ENGINE), 1);
    EXPECT_EQ(static_cast<int>(TransferStrategy::FILE_READ), 2);
    EXPECT_EQ(static_cast<int>(TransferStrategy::EMPTY), 3);
    EXPECT_EQ(static_cast<int>(TransferStrategy::SPDK_NVMF), 4);

    // Test stream operator
    std::ostringstream oss;
    oss << TransferStrategy::LOCAL_MEMCPY;
    EXPECT_EQ(oss.str(), "LOCAL_MEMCPY");

    oss.str("");
    oss << TransferStrategy::TRANSFER_ENGINE;
    EXPECT_EQ(oss.str(), "TRANSFER_ENGINE");

    oss.str("");
    oss << TransferStrategy::SPDK_NVMF;
    EXPECT_EQ(oss.str(), "SPDK_NVMF");

    oss.str("");
    oss << TransferStrategy::FILE_READ;
    EXPECT_EQ(oss.str(), "FILE_READ");

    oss.str("");
    oss << TransferStrategy::EMPTY;
    EXPECT_EQ(oss.str(), "EMPTY");
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

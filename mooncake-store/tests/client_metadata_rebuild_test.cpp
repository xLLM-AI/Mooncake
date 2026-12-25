#include <gtest/gtest.h>
#include <future>
#include <glog/logging.h>

#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "allocator.h"
#include "client_service.h"
#include "../src/config/client_object_checksum_config.h"
#include "client_test_peer.h"
#include "types.h"
#include "common/client_buffer_allocation.h"

#include "common/network.h"  // allocate_buffer_allocator_memory, SimpleAllocator
#include "test_server_helpers.h"  // InProcMaster, InProcMasterConfigBuilder
#include "master_config.h"
#include "tenant/quota_policy_store.h"

DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");

namespace mooncake {
using ClientTestAccess = ClientTransportInitTestPeer;

namespace testing {

namespace {

class ScopedEnvironment {
   public:
    explicit ScopedEnvironment(const char* name, const char* value = nullptr)
        : name_(name) {
        if (const char* old = std::getenv(name)) previous_ = old;
        Set(value);
    }
    ~ScopedEnvironment() { Set(previous_ ? previous_->c_str() : nullptr); }
    ScopedEnvironment(const ScopedEnvironment&) = delete;

   private:
    void Set(const char* value) {
        if (value)
            ::setenv(name_, value, 1);
        else
            ::unsetenv(name_);
    }
    const char* name_;
    std::optional<std::string> previous_;
};

TEST(ClientRebuildSwitchTest, DisabledUnlessExplicitlyEnabled) {
    ScopedEnvironment setting("MC_ENABLE_HA_REBUILD");
    InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    for (const std::string value : {"", "0", "1"}) {
        if (value.empty())
            ::unsetenv("MC_ENABLE_HA_REBUILD");
        else
            ::setenv("MC_ENABLE_HA_REBUILD", value.c_str(), 1);
        auto client = Client::Create(
            "127.0.0.1:" + std::to_string(getFreeTcpPort()), "P2PHANDSHAKE",
            FLAGS_protocol, std::nullopt, master.master_address());
        ASSERT_TRUE(client);
        EXPECT_EQ((*client)->IsHaRebuildEnabled(), value == "1");
        EXPECT_TRUE(ClientTestAccess::Snapshot(**client).empty());
    }
}

struct TestValues {
    SimpleAllocator& allocator;
    std::vector<std::vector<Slice>> slices;
    TestValues(SimpleAllocator& allocator,
               const std::vector<std::string>& values)
        : allocator(allocator) {
        for (const auto& value : values) {
            void* data = allocator.allocate(value.size());
            if (!data) throw std::bad_alloc();
            std::memcpy(data, value.data(), value.size());
            slices.push_back({{data, value.size()}});
        }
    }
    TestValues(const TestValues&) = delete;
    ~TestValues() {
        for (const auto& value : slices)
            allocator.deallocate(value.front().ptr, value.front().size);
    }
};

std::vector<tl::expected<void, ErrorCode>> WriteStrings(
    std::shared_ptr<Client>& client, SimpleAllocator& allocator,
    const std::vector<std::string>& keys,
    const std::vector<std::string>& values, bool upsert, bool batch,
    const ReplicateConfig& config = {}) {
    TestValues buffers(allocator, values);
    if (batch)
        return upsert ? client->BatchUpsert(keys, buffers.slices, config)
                      : client->BatchPut(keys, buffers.slices, config);
    std::vector<tl::expected<void, ErrorCode>> results;
    for (size_t i = 0; i < keys.size(); ++i)
        results.push_back(
            upsert ? client->Upsert(keys[i], buffers.slices[i], config)
                   : client->Put(keys[i], buffers.slices[i], config));
    return results;
}

tl::expected<void, ErrorCode> PutString(std::shared_ptr<Client>& client,
                                        SimpleAllocator& allocator,
                                        const std::string& key,
                                        const std::string& value,
                                        const ReplicateConfig& config = {},
                                        bool upsert = false) {
    return WriteStrings(client, allocator, {key}, {value}, upsert, false,
                        config)
        .front();
}

bool GetAndVerify(std::shared_ptr<Client>& client, SimpleAllocator& allocator,
                  const std::string& key, const std::string& expected) {
    void* buf = allocator.allocate(expected.size());
    if (!buf) return false;
    std::vector<Slice> slices{Slice{buf, expected.size()}};
    auto res = client->Get(key, slices);
    bool ok = res.has_value() && slices[0].size == expected.size() &&
              std::memcmp(slices[0].ptr, expected.data(), expected.size()) == 0;
    allocator.deallocate(buf, expected.size());
    return ok;
}

template <typename Predicate>
bool WaitUntil(
    Predicate ready, int attempts = 100,
    std::chrono::milliseconds interval = std::chrono::milliseconds(50)) {
    while (attempts-- > 0) {
        if (ready()) return true;
        std::this_thread::sleep_for(interval);
    }
    return false;
}

bool WaitForAllKeysRebuilt(std::shared_ptr<Client>& client,
                           SimpleAllocator& allocator,
                           const std::vector<std::string>& keys,
                           const std::vector<std::string>& values) {
    return WaitUntil(
        [&] {
            for (size_t i = 0; i < keys.size(); ++i)
                if (!GetAndVerify(client, allocator, keys[i], values[i]))
                    return false;
            return true;
        },
        40, std::chrono::milliseconds(500));
}

}  // namespace

class RebuildClientFixture : public ::testing::Test {
   protected:
    virtual InProcMasterConfig MasterConfig() const {
        return InProcMasterConfigBuilder().build();
    }
    bool StartMaster() {
        if (!master_.Start(MasterConfig())) return false;
        master_address_ = master_.master_address();
        return true;
    }
    void TearDown() override { master_.Stop(); }
    void RestartMasterEmpty() {
        master_.Stop();
        std::this_thread::sleep_for(std::chrono::seconds(3));
        auto config = MasterConfig();
        config.rpc_port = master_.rpc_port();
        // Only clients' RPC endpoint must survive; observers use fresh ports.
        ASSERT_TRUE(master_.Start(config));
    }
    ::testing::AssertionResult CreateClient(
        std::shared_ptr<Client>& client,
        std::unique_ptr<SimpleAllocator>& allocator,
        const std::string& hostname, void** segment = nullptr) {
        auto created = Client::Create(hostname, "P2PHANDSHAKE", FLAGS_protocol,
                                      std::nullopt, master_address_);
        if (!created) return ::testing::AssertionFailure() << "Client::Create";
        client = *created;
        allocator = std::make_unique<SimpleAllocator>(kAlloc);
        if (!client->RegisterLocalMemory(allocator->getBase(), kAlloc, "cpu:0",
                                         false, false))
            return ::testing::AssertionFailure() << "RegisterLocalMemory";
        if (segment) {
            *segment = allocate_buffer_allocator_memory(kSeg);
            if (!*segment ||
                !client->MountSegment(*segment, kSeg, FLAGS_protocol))
                return ::testing::AssertionFailure() << "MountSegment";
        }
        return ::testing::AssertionSuccess();
    }
    static constexpr size_t kSeg = 128 * 1024 * 1024;
    // Each of the five payload-size classes needs a separate 16 MiB slab.
    static constexpr size_t kAlloc = 128 * 1024 * 1024;
    InProcMaster master_;
    std::string master_address_;
};

class ClientMetadataRebuildTest : public RebuildClientFixture {
   protected:
    void SetUp() override {
        ASSERT_TRUE(StartMaster());
        ASSERT_TRUE(
            CreateClient(client_, allocator_, "127.0.0.1:19100", &seg_ptr_));
    }
    void TearDown() override {
        if (client_ && seg_ptr_) client_->UnmountSegment(seg_ptr_, kSeg);
        RebuildClientFixture::TearDown();
    }
    std::shared_ptr<Client> client_;
    std::unique_ptr<SimpleAllocator> allocator_;
    void* seg_ptr_{nullptr};
};

TEST_F(ClientMetadataRebuildTest, ChecksumDependsOnlyOnExplicitSetting) {
    const auto results = WriteStrings(client_, *allocator_, {"one", "two"},
                                      {"abcd", "efgh"}, false, true);
    ASSERT_EQ(results.size(), 2);
    for (const auto& result : results) ASSERT_TRUE(result);
    ASSERT_TRUE(WaitUntil(
        [&] { return ClientTestAccess::Snapshot(*client_).size() == 2; }));
    const auto rows = ClientTestAccess::Snapshot(*client_);
    const bool enabled = ClientObjectChecksumConfig::IsEnabledAtFirstUse();
    for (const auto& row : rows)
        EXPECT_EQ(row.object_checksum.value_or(std::nullopt).has_value(),
                  enabled);
    if (enabled) {
        const auto& row = rows.front();
        auto* bytes = reinterpret_cast<unsigned char*>(
            RebuildBuffer(row.replicas.front()).buffer_address_);
        *bytes ^= 1;
        TestValues dst(*allocator_, {"0000"});
        auto read = client_->Get(row.key, dst.slices.front());
        ASSERT_FALSE(read);
        EXPECT_EQ(read.error(), ErrorCode::CHECKSUM_MISMATCH);
    }
}

class ClientUpsertRebuildTest : public ClientMetadataRebuildTest,
                                public ::testing::WithParamInterface<bool> {};

TEST_P(ClientUpsertRebuildTest, CreationAndReplacementSurviveRecovery) {
    const std::vector<std::string> keys{"created", "inplace", "resized"};
    const std::vector<std::string> expected{"created", "new-value",
                                            std::string(4096, 'R')};
    ASSERT_TRUE(PutString(client_, *allocator_, keys[1], "old-value"));
    ASSERT_TRUE(PutString(client_, *allocator_, keys[2], "old"));
    const auto results =
        WriteStrings(client_, *allocator_, keys, expected, true, GetParam());
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(WaitUntil(
        [&] { return ClientTestAccess::Snapshot(*client_).size() == 3; }));
    for (const auto& result : results) ASSERT_TRUE(result);
    RestartMasterEmpty();
    ASSERT_TRUE(WaitForAllKeysRebuilt(client_, *allocator_, keys, expected));
}

INSTANTIATE_TEST_SUITE_P(SingleAndBatch, ClientUpsertRebuildTest,
                         ::testing::Bool());

TEST_F(ClientMetadataRebuildTest, UpsertReplaysAuthoritativePinsAndGroup) {
    for (const auto& key : {"pinned-inplace", "pinned-resized"}) {
        ReplicateConfig pinned;
        pinned.with_hard_pin = true;
        pinned.soft_pin_action = SoftPinAction::ENABLE;
        pinned.group_ids = std::vector<std::string>{"pin-group"};
        ASSERT_TRUE(PutString(client_, *allocator_, key, "original", pinned));
        const std::string replacement = std::string(key) == "pinned-inplace"
                                            ? "replaced"
                                            : std::string(1024, 'R');
        ASSERT_TRUE(
            PutString(client_, *allocator_, key, replacement, {}, true));
    }
    ASSERT_TRUE(WaitUntil(
        [&] { return ClientTestAccess::Snapshot(*client_).size() == 2; }));
    const auto snapshot = ClientTestAccess::Snapshot(*client_);
    ASSERT_EQ(snapshot.size(), 2);
    for (const auto& entry : snapshot) {
        EXPECT_TRUE(entry.with_hard_pin);
        EXPECT_EQ(entry.group_id, "pin-group");
        EXPECT_TRUE(entry.with_soft_pin);
    }
    RestartMasterEmpty();
    ASSERT_TRUE(WaitForAllKeysRebuilt(client_, *allocator_,
                                      {"pinned-inplace", "pinned-resized"},
                                      {"replaced", std::string(1024, 'R')}));
    for (const auto& key : {"pinned-inplace", "pinned-resized"}) {
        const auto removed = client_->Remove(key);
        EXPECT_FALSE(removed);
    }
}

// B owns the sole segment; A only registers its transfer buffers.
class ClientCrossNotifyTest : public RebuildClientFixture {
   protected:
    void SetUp() override {
        ASSERT_TRUE(StartMaster());
        ASSERT_TRUE(CreateClient(clientB_, allocB_, "127.0.0.1:19201", &segB_));
        ASSERT_TRUE(CreateClient(clientA_, allocA_, "127.0.0.1:19202"));
    }
    void TearDown() override {
        if (clientB_ && segB_) clientB_->UnmountSegment(segB_, kSeg);
        RebuildClientFixture::TearDown();
    }
    std::shared_ptr<Client> clientA_, clientB_;
    std::unique_ptr<SimpleAllocator> allocA_, allocB_;
    void* segB_{nullptr};
};

enum class ReadScenario { SELF, REMOTE, DELETE };
class ClientReadRecoveryTest
    : public ClientCrossNotifyTest,
      public ::testing::WithParamInterface<ReadScenario> {};

TEST_P(ClientReadRecoveryTest, ByteExactReadsAndRegistrationsSurviveRestart) {
    const bool remote = GetParam() == ReadScenario::REMOTE;
    auto writer = remote ? clientA_ : clientB_;
    auto& allocator = remote ? *allocA_ : *allocB_;
    std::vector<std::string> keys, values;
    for (int i = 0; i < 50; ++i) {
        keys.push_back("rebuild-" + std::to_string(i));
        values.push_back("value-" + std::to_string(i));
    }
    for (size_t size : {512, 1024, 2048, 4096}) {
        keys.push_back("extent-" + std::to_string(size));
        values.push_back(
            std::string(size, static_cast<char>('A' + values.size() % 26)));
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(PutString(writer, allocator, keys[i], values[i]));
        ASSERT_TRUE(GetAndVerify(writer, allocator, keys[i], values[i]));
    }
    if (GetParam() == ReadScenario::DELETE) {
        for (size_t i = 0; i < keys.size(); i += 2) {
            ASSERT_TRUE(writer->Remove(keys[i], true));
        }
    }
    std::vector<std::string> deleted;
    if (GetParam() == ReadScenario::DELETE) {
        for (int i = int(keys.size()) - 2; i >= 0; i -= 2) {
            deleted.push_back(keys[i]);
            keys.erase(keys.begin() + i);
            values.erase(values.begin() + i);
        }
    }
    ASSERT_TRUE(WaitUntil([&] {
        return ClientTestAccess::Snapshot(*clientB_).size() == keys.size();
    }));
    if (remote) {
        EXPECT_TRUE(ClientTestAccess::Snapshot(*writer).empty());
    }
    const auto registrations = ClientTestAccess::RegisteredBuffers(*writer);
    const auto owner_registrations =
        ClientTestAccess::RegisteredBuffers(*clientB_);
    ASSERT_FALSE(registrations.empty());
    RestartMasterEmpty();
    ASSERT_TRUE(WaitForAllKeysRebuilt(writer, allocator, keys, values));
    for (auto& key : deleted) EXPECT_FALSE(writer->Query(key));
    EXPECT_EQ(ClientTestAccess::RegisteredBuffers(*writer), registrations);
    EXPECT_EQ(ClientTestAccess::RegisteredBuffers(*clientB_),
              owner_registrations);
    if (remote) {
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_TRUE(GetAndVerify(clientB_, *allocB_, keys[i], values[i]));
        }
    }
}

INSTANTIATE_TEST_SUITE_P(OwnerAndDelete, ClientReadRecoveryTest,
                         ::testing::Values(ReadScenario::SELF,
                                           ReadScenario::REMOTE,
                                           ReadScenario::DELETE));

// RAII sets flags before SetUp and restores them after TearDown.
class ClientUpsertHotCacheRebuildTest
    : public ClientCrossNotifyTest,
      public ::testing::WithParamInterface<bool> {
    ScopedEnvironment size_{"MC_STORE_LOCAL_HOT_CACHE_SIZE", "1048576"};
    ScopedEnvironment block_{"MC_STORE_LOCAL_HOT_BLOCK_SIZE", "4096"};
};

TEST_P(ClientUpsertHotCacheRebuildTest, CommitInvalidatesStaleFillAfterCommit) {
    const std::string key = "upsert-fill";
    ASSERT_TRUE(PutString(clientA_, *allocA_, key, "old-value"));
    auto cache = clientA_->GetHotCache();
    ASSERT_NE(cache, nullptr);
    HotCachePutToken stale_token;
    ClientTestAccess::BeforeUpsert(*clientA_, [&] {
        stale_token = cache->AcquirePutToken(key);
        auto* block = cache->GetFreeBlock();
        ASSERT_NE(block, nullptr);
        block->key_ = key;
        block->size = 9;
        std::memcpy(block->addr, "old-value", 9);
        ASSERT_TRUE(cache->PutHotKey(block, stale_token));
    });
    TestValues buffers(*allocA_, {"new-value"});
    const auto result =
        GetParam()
            ? clientA_->BatchUpsert({key}, buffers.slices, ReplicateConfig{})
                  .front()
            : clientA_->Upsert(key, buffers.slices.front(), ReplicateConfig{});
    ClientTestAccess::BeforeUpsert(*clientA_, {});
    ASSERT_TRUE(result);
    EXPECT_FALSE(cache->HasHotKey(key));
    EXPECT_FALSE(cache->IsPutTokenValid(key, stale_token));
    auto* delayed = cache->GetFreeBlock();
    ASSERT_NE(delayed, nullptr);
    delayed->key_ = key;
    delayed->size = 9;
    std::memcpy(delayed->addr, "old-value", 9);
    EXPECT_FALSE(cache->PutHotKey(delayed, stale_token));
    EXPECT_TRUE(GetAndVerify(clientA_, *allocA_, key, "new-value"));
}

INSTANTIATE_TEST_SUITE_P(SingleAndBatch, ClientUpsertHotCacheRebuildTest,
                         ::testing::Bool());

TEST_F(ClientCrossNotifyTest, AllMoveEntrypointsRejectWithMasterGateDisabled) {
    const std::string key = "guarded-move";
    ASSERT_TRUE(PutString(clientA_, *allocA_, key, "source-value"));
    auto ordinary = ClientTestAccess::Move(*clientB_, key, "127.0.0.1:19201",
                                           "127.0.0.1:19202");
    ASSERT_FALSE(ordinary);
    EXPECT_EQ(ordinary.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    auto tenant = ClientTestAccess::Move(*clientB_, key, "default",
                                         "127.0.0.1:19201", "127.0.0.1:19202");
    ASSERT_FALSE(tenant);
    EXPECT_EQ(tenant.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    void* target = allocate_buffer_allocator_memory(kSeg);
    ASSERT_NE(target, nullptr);
    ASSERT_TRUE(clientA_->MountSegment(target, kSeg, FLAGS_protocol));
    const auto task = clientA_->CreateMoveTask(
        key, "default", "127.0.0.1:19201", "127.0.0.1:19202");
    ASSERT_TRUE(task);
    bool failed = false;
    for (int attempt = 0; attempt < 100; ++attempt) {
        const auto status = clientA_->QueryTask(*task);
        if (status && is_finished_status(status->status)) {
            EXPECT_EQ(status->status, TaskStatus::FAILED);
            EXPECT_NE(status->message.find(
                          toString(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE)),
                      std::string::npos);
            failed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_TRUE(failed);
    const auto query = clientA_->Query(key);
    ASSERT_TRUE(query);
    ASSERT_EQ(query->replicas.size(), 1);
    EXPECT_EQ(RebuildBuffer(query->replicas.front()).transport_endpoint_,
              clientB_->GetTransportEndpoint());
    EXPECT_TRUE(GetAndVerify(clientA_, *allocA_, key, "source-value"));
    EXPECT_TRUE(clientA_->UnmountSegment(target, kSeg));
}

class ClientTenantNotifyTest : public ClientCrossNotifyTest {
   protected:
    void SetUp() override {
        policy_path_ = (std::filesystem::temp_directory_path() /
                        ("mooncake-rebuild-tenants-" +
                         UuidToString(generate_uuid()) + ".yaml"))
                           .string();
        TenantQuotaPolicySnapshot policy;
        policy.tenant_quotas = {
            {"default", kSeg}, {"tenant-a", kSeg}, {"tenant-b", kSeg}};
        std::ofstream output(policy_path_);
        output << FormatTenantQuotaPolicyYaml(policy);
        output.close();
        ClientCrossNotifyTest::SetUp();
    }

    void TearDown() override {
        ClientCrossNotifyTest::TearDown();
        std::filesystem::remove(policy_path_);
    }

    InProcMasterConfig MasterConfig() const override {
        auto config = ClientCrossNotifyTest::MasterConfig();
        config.enable_multi_tenants = true;
        config.tenant_quota_connector_uri = policy_path_;
        return config;
    }

    std::string policy_path_;
};

TEST_F(ClientTenantNotifyTest, SameKeyFromTwoTenantsSurvivesOnSharedOwner) {
    std::vector<std::shared_ptr<Client>> writers;
    const std::vector<std::string> tenants{"tenant-a", "tenant-b"};
    const std::vector<std::string> values{std::string(1024, 'A'),
                                          std::string(1024, 'B')};
    for (size_t index = 0; index < tenants.size(); ++index) {
        auto writer =
            Client::Create("127.0.0.1:" + std::to_string(getFreeTcpPort()),
                           "P2PHANDSHAKE", FLAGS_protocol, std::nullopt,
                           master_address_, nullptr, {}, tenants[index]);
        ASSERT_TRUE(writer);
        writers.push_back(*writer);
        ASSERT_TRUE(writers.back()->RegisterLocalMemory(
            allocA_->getBase(), kAlloc, "cpu:0", false, false));
        ASSERT_TRUE(
            PutString(writers.back(), *allocA_, "shared-key", values[index]));
    }
    ASSERT_TRUE(WaitUntil(
        [&] { return ClientTestAccess::Snapshot(*clientB_).size() == 2; }));
    RestartMasterEmpty();
    for (size_t index = 0; index < writers.size(); ++index) {
        ASSERT_TRUE(WaitForAllKeysRebuilt(writers[index], *allocA_,
                                          {"shared-key"}, {values[index]}));
    }
}

class ClientMultiReplicaTest : public RebuildClientFixture {
   protected:
    void SetUp() override {
        ASSERT_TRUE(StartMaster());
        for (int i = 0; i < 2; ++i)
            ASSERT_TRUE(CreateClient(clients_[i], alloc_[i],
                                     "127.0.0.1:1930" + std::to_string(i + 1),
                                     &seg_[i]));
    }
    void TearDown() override {
        for (int i = 0; i < 2; ++i)
            if (clients_[i] && seg_[i])
                clients_[i]->UnmountSegment(seg_[i], kSeg);
        RebuildClientFixture::TearDown();
    }
    int ReplicaCount(const std::string& key) {
        auto result = clients_[0]->Query(key);
        return result ? static_cast<int>(result->replicas.size()) : -1;
    }
    std::shared_ptr<Client> clients_[2];
    std::unique_ptr<SimpleAllocator> alloc_[2];
    void* seg_[2]{nullptr, nullptr};
};

TEST_F(ClientMultiReplicaTest, MultiReplicaMergedOnRebuild) {
    const int kNumKeys = 20;
    std::vector<std::string> keys, values;
    for (int i = 0; i < kNumKeys; ++i) {
        keys.push_back("dual_key_" + std::to_string(i));
        values.push_back("dual_val_" + std::to_string(i));
    }
    ReplicateConfig config;
    config.replica_num = 2;
    for (int i = 0; i < kNumKeys; ++i)
        ASSERT_TRUE(
            PutString(clients_[0], *alloc_[0], keys[i], values[i], config));

    for (int i = 0; i < kNumKeys; ++i)
        ASSERT_EQ(ReplicaCount(keys[i]), 2)
            << "baseline: key should have 2 replicas " << keys[i];

    for (auto& owner : clients_)
        ASSERT_TRUE(WaitUntil([&] {
            return ClientTestAccess::Snapshot(*owner).size() == kNumKeys;
        }));
    RestartMasterEmpty();

    ASSERT_TRUE(WaitUntil(
        [&] {
            for (const auto& key : keys)
                if (ReplicaCount(key) != 2) return false;
            return true;
        },
        40, std::chrono::milliseconds(500)));

    for (int i = 0; i < kNumKeys; ++i)
        EXPECT_TRUE(GetAndVerify(clients_[0], *alloc_[0], keys[i], values[i]));
}

}  // namespace testing
}  // namespace mooncake

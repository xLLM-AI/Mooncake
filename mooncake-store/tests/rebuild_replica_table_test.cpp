#include <gtest/gtest.h>

#include "rebuild_replica_table.h"

namespace mooncake {
namespace {

KeyReplicaEntry MakeEntry(const std::string& tenant, const std::string& key,
                          uint64_t address, uint64_t size, uint64_t id,
                          int64_t epoch = 42) {
    Replica::Descriptor replica;
    replica.id = id;
    replica.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor memory;
    memory.buffer_descriptor = {size, address, "tcp", "owner", epoch, size};
    memory.buffer_descriptor.segment_id_ = UUID{2, 3};
    replica.descriptor_variant = memory;
    KeyReplicaEntry entry;
    entry.key = key;
    entry.tenant_id = tenant;
    entry.size = size;
    entry.version = {epoch, id};
    entry.replicas = {replica};
    return entry;
}

class OrderedRebuildTest : public ::testing::Test {
   protected:
    UUID owner{1, 2};
    RebuildReplicaTable table;
    KeyReplicaEntry a = MakeEntry("t", "a", 128, 64, 1);
    KeyReplicaEntry b = MakeEntry("t", "b", 128, 64, 2);
    void SetUp() override { table.BeginEpoch(42, owner); }
    RebuildAck apply(uint64_t sequence, bool remove,
                     std::vector<KeyReplicaEntry> rows) {
        return table.Apply({42, owner, sequence, remove, std::move(rows)},
                           [](const auto&) { return true; });
    }
};

TEST_F(OrderedRebuildTest, RejectGapRetryLostAckAndRetiredEpoch) {
    EXPECT_EQ(apply(0, false, {a}).status, ErrorCode::INVALID_VERSION);
    EXPECT_EQ(apply(1, false, {a}).applied, 1);
    EXPECT_EQ(apply(3, false, {b}).status, ErrorCode::INVALID_VERSION);
    EXPECT_EQ(apply(2, true, {a}).applied, 2);
    EXPECT_EQ(apply(2, true, {a}).applied, 2);
    EXPECT_EQ(apply(3, false, {b}).applied, 3);
    EXPECT_EQ(apply(1, false, {a}).applied, 3);
    EXPECT_EQ(apply(4, true, {a}).status, ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(table.Snapshot().size(), 1);
    EXPECT_EQ(table.Snapshot()[0].key, "b");
    table.BeginEpoch(43, owner);
    EXPECT_EQ(apply(4, true, {b}).status, ErrorCode::INVALID_VERSION);
    EXPECT_EQ(
        table.Apply({43, {9, 9}, 1, true, {b}}, [](auto&) { return true; })
            .status,
        ErrorCode::INVALID_VERSION);
    EXPECT_EQ(table.Apply({43, owner, 1, true, {b}}, [](auto&) { return true; })
                  .applied,
              1);
    EXPECT_TRUE(table.Snapshot().empty());
}

TEST_F(OrderedRebuildTest, AtomicBatchChecksExtentAndBothNeighbors) {
    auto c = MakeEntry("t", "c", 192, 32, 3);
    auto d = MakeEntry("t", "d", 160, 16, 4);
    RebuildBuffer(d.replicas.front()).allocation_size_ = 64;
    EXPECT_EQ(apply(1, false, {a, d}).applied, 0);
    EXPECT_TRUE(table.Snapshot().empty());
    EXPECT_EQ(apply(1, false, {c, d}).applied, 0);
    EXPECT_EQ(apply(1, false, {a, c}).applied, 1);
    EXPECT_EQ(apply(2, true, {a, a}).applied, 1);
    EXPECT_EQ(apply(2, true, {c, b}).applied, 1);
    EXPECT_EQ(table.Snapshot().size(), 2);
    EXPECT_EQ(apply(2, true, {a, c}).applied, 2);
    EXPECT_TRUE(table.Snapshot().empty());
    auto overflow = MakeEntry("t", "x", UINT64_MAX - 15, 16, 4);
    EXPECT_EQ(apply(3, false, {overflow}).applied, 2);
}

TEST_F(OrderedRebuildTest, TenantReplicaAndMountIsolation) {
    auto second = MakeEntry("t", "a", 192, 64, 5);
    second.version = a.version;
    auto other = MakeEntry("s", "a", 256, 64, 8);
    ASSERT_EQ(apply(1, false, {a, second, other}).applied, 1);
    auto stale = a;
    RebuildBuffer(stale.replicas.front()).segment_id_ = UUID{9, 8};
    EXPECT_EQ(apply(2, true, {stale}).applied, 1);
    EXPECT_EQ(apply(2, true, {a}).applied, 2);
    ASSERT_EQ(table.Snapshot().size(), 2);
    table.ForgetRegion({4, 5}, 192, 64, false);
    ASSERT_EQ(table.Snapshot().size(), 1);
    EXPECT_EQ(table.Snapshot()[0].tenant_id, "s");
}

}  // namespace
}  // namespace mooncake

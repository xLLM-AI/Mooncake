#pragma once

#include <deque>
#include <limits>
#include <map>
#include <set>
#include "rebuild_stream.h"

namespace mooncake {

// Caller serializes Apply, Snapshot, and BeginEpoch with the mount lifecycle.
class RebuildReplicaTable {
   public:
    void BeginEpoch(int64_t epoch, UUID owner) {
        if (epoch <= epoch_ || owner == UUID{}) return;
        epoch_ = epoch;
        owner_ = owner;
        last_ = 0;
        retired_.clear();
    }

    template <typename Owns>
    RebuildAck Apply(const RebuildBatch& batch, Owns owns) {
        RebuildAck ack{epoch_, owner_, last_};
        if (!epoch_ || batch.epoch != epoch_ || batch.owner != owner_ ||
            !batch.sequence) {
            ack.status = ErrorCode::INVALID_VERSION;
            return ack;
        }
        if (batch.sequence <= last_) return ack;
        if (batch.sequence != last_ + 1) {
            ack.status = ErrorCode::INVALID_VERSION;
            return ack;
        }
        if (batch.entries.empty()) {
            ack.status = ErrorCode::INVALID_PARAMS;
            return ack;
        }

        // Roll back just the touched entries, never copy the whole table.
        std::vector<uint64_t> inserted;
        std::set<uint64_t> removals;
        for (const auto& entry : batch.entries) {
            // Unmount has already forgotten every row for this incarnation.
            // Delayed messages may share a batch with a still active mount.
            if (!retired_.empty() && entry.replicas.size() == 1 &&
                entry.replicas.front().is_memory_replica()) {
                const auto& id =
                    RebuildBuffer(entry.replicas.front()).segment_id_;
                if (id && std::find(retired_.begin(), retired_.end(), *id) !=
                              retired_.end())
                    continue;
            }
            if (entry.replicas.size() != 1 ||
                !entry.replicas.front().is_memory_replica() ||
                !owns(entry.replicas.front()) ||
                !(batch.invalidate
                      ? Matches(entry) &&
                            removals
                                .insert(RebuildBuffer(entry.replicas.front())
                                            .buffer_address_)
                                .second
                      : Insert(entry))) {
                for (auto address : inserted) Remove(addresses_.find(address));
                ack.status = ErrorCode::INVALID_PARAMS;
                return ack;
            }
            if (!batch.invalidate)
                inserted.push_back(
                    RebuildBuffer(entry.replicas.front()).buffer_address_);
        }
        for (auto address : removals) Remove(addresses_.find(address));
        ack.applied = ++last_;
        return ack;
    }

    std::vector<KeyReplicaEntry> Snapshot() const {
        std::vector<KeyReplicaEntry> entries;
        entries.reserve(addresses_.size());
        for (const auto& [_, entry] : addresses_) entries.push_back(entry);
        return entries;
    }

    void ForgetSnapshotEntry(const KeyReplicaEntry& entry) {
        for (const auto& replica : entry.replicas) {
            if (!replica.is_memory_replica()) continue;
            auto copy = entry;
            copy.replicas = {replica};
            if (Matches(copy))
                Remove(addresses_.find(RebuildBuffer(replica).buffer_address_));
        }
    }

    void ForgetRegion(const UUID& id, uint64_t base, uint64_t size, bool last) {
        // Bound mount history. Older unknown incarnations fail closed.
        if (retired_.size() == 128) retired_.pop_front();
        retired_.push_back(id);
        if (last) {
            addresses_.clear();
            key_addresses_.clear();
            return;
        }
        auto it = addresses_.lower_bound(base);
        while (it != addresses_.end() && it->first - base < size) Remove(it++);
    }

   private:
    using Identity = std::pair<std::string, std::string>;
    using Index = std::map<uint64_t, KeyReplicaEntry>;

    bool Insert(const KeyReplicaEntry& entry) {
        const auto& replica = entry.replicas.front();
        const auto& buffer = RebuildBuffer(replica);
        const auto base = buffer.buffer_address_;
        const auto size = buffer.allocationExtent();
        if (!entry.size || entry.size != buffer.size_ || size < entry.size ||
            !buffer.segment_id_ || *buffer.segment_id_ == UUID{} || !base ||
            entry.version.first <= 0 ||
            replica.status != ReplicaStatus::COMPLETE ||
            size > std::numeric_limits<uint64_t>::max() - base)
            return false;
        auto next = addresses_.lower_bound(base);
        if (next != addresses_.end() && next->first < base + size) return false;
        if (next != addresses_.begin()) {
            const auto& [start, prior] = *std::prev(next);
            if (RebuildBuffer(prior.replicas.front()).allocationExtent() >
                base - start)
                return false;
        }
        auto& locations = key_addresses_[{entry.tenant_id, entry.key}];
        if (!locations.empty() &&
            addresses_.at(*locations.begin()).version != entry.version)
            return false;
        locations.insert(base);
        addresses_.emplace_hint(next, base, entry);
        return true;
    }

    void Remove(Index::iterator it) {
        const auto& entry = it->second;
        auto key = key_addresses_.find({entry.tenant_id, entry.key});
        key->second.erase(it->first);
        if (key->second.empty()) key_addresses_.erase(key);
        addresses_.erase(it);
    }

    bool Matches(const KeyReplicaEntry& entry) {
        const auto& replica = entry.replicas.front();
        const auto& buffer = RebuildBuffer(replica);
        auto it = addresses_.find(buffer.buffer_address_);
        if (it == addresses_.end()) return false;
        const auto& current = it->second;
        const auto& recorded = current.replicas.front();
        const auto& prior = RebuildBuffer(recorded);
        if (entry.tenant_id != current.tenant_id || entry.key != current.key ||
            entry.version != current.version || replica.id != recorded.id ||
            prior.segment_id_ != buffer.segment_id_ ||
            prior.allocationExtent() != buffer.allocationExtent())
            return false;
        return entry.size == current.size && prior.size_ == buffer.size_ &&
               prior.allocationEpoch() == buffer.allocationEpoch();
    }

    std::deque<UUID> retired_;
    int64_t epoch_{};
    UUID owner_{};
    uint64_t last_{};
    std::map<Identity, std::set<uint64_t>> key_addresses_;
    Index addresses_;
};

}  // namespace mooncake

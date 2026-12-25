#pragma once
#include "rebuild_stream.h"
#include <condition_variable>
#include <deque>
#include <map>
#include <thread>

namespace mooncake {

// Destruction of a memory replica hands the allocation to its retirement
// callback. It must not enter either allocator before the invalidate ACK.
class RebuildDispatch {
   public:
    using Key = std::pair<std::string, std::string>;
    explicit RebuildDispatch(int64_t epoch) : epoch_(epoch) {}
    ~RebuildDispatch();
    void Stop();
    bool Attach(const Segment&, UUID);
    bool Pending(const Key&);
    bool Wait(const Key* key = nullptr);
    void Grant(MemoryReplicaData&);
    void Commit(MemoryReplicaData&, KeyReplicaEntry, bool replay);
    void Invalidate(MemoryReplicaData&);

   private:
    struct Hold;
    struct Event {
        std::shared_ptr<KeyReplicaEntry> entry;
        bool invalidate;
        std::shared_ptr<Hold> hold;
    };
    struct Stream {
        UUID owner;
        std::string endpoint;
        std::deque<Event> queue;
        std::condition_variable ready;
        std::thread sender;
        bool failed{};
        uint64_t sequence{};
    };
    void Send(Stream&);

    const int64_t epoch_;
    std::mutex mutex_;
    std::condition_variable completed_;
    std::map<UUID, Stream> streams_;
    std::map<UUID, Stream*> segments_;
    std::map<Key, size_t> pending_;
    std::vector<std::unique_ptr<AllocatedBuffer>> quarantine_;
    bool stopping_{};
};
}  // namespace mooncake

#include "rebuild_dispatch.h"
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>
#include <future>

namespace mooncake {
struct RebuildDispatch::Hold {
    std::unique_ptr<AllocatedBuffer> buffer;
    bool requested{};
    bool confirmed{};
};

RebuildDispatch::~RebuildDispatch() { Stop(); }
void RebuildDispatch::Stop() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        for (auto& [_, stream] : streams_) stream.ready.notify_one();
    }
    for (auto& [_, stream] : streams_)
        if (stream.sender.joinable()) stream.sender.join();
}

bool RebuildDispatch::Attach(const Segment& segment, UUID owner) {
    if (!segment.rebuild_endpoint) return true;
    const auto& endpoint = *segment.rebuild_endpoint;
    if (endpoint.empty() || endpoint.rfind(':') == std::string::npos ||
        owner == UUID{} || segment.id == UUID{})
        return false;
    std::lock_guard lock(mutex_);
    auto [it, created] = streams_.try_emplace(owner);
    auto& stream = it->second;
    if (created) {
        stream.owner = owner;
        stream.endpoint = endpoint;
        stream.sender = std::thread([this, &stream] { Send(stream); });
    }
    return stream.endpoint == endpoint &&
           segments_.emplace(segment.id, &stream).first->second == &stream;
}

bool RebuildDispatch::Pending(const Key& key) {
    std::lock_guard lock(mutex_);
    return pending_.contains(key);
}

bool RebuildDispatch::Wait(const Key* key) {
    std::unique_lock lock(mutex_);
    return completed_.wait_for(lock, std::chrono::seconds(5), [&] {
        return key ? !pending_.contains(*key) : pending_.empty();
    });
}

void RebuildDispatch::Grant(MemoryReplicaData& data) {
    const auto desc = data.buffer->get_descriptor();
    if (!desc.segment_id_) return;
    std::lock_guard lock(mutex_);
    if (!segments_.contains(*desc.segment_id_)) return;
    // Only successful completion replaces this callback. A writer that
    // disappears or revokes after a timeout cannot prove DMA quiescence.
    data.retirement = [this](std::unique_ptr<AllocatedBuffer> buffer) {
        if (!buffer) return;
        std::lock_guard lock(mutex_);
        quarantine_.push_back(std::move(buffer));
    };
}

void RebuildDispatch::Invalidate(MemoryReplicaData& data) {
    if (data.retirement) data.retirement(nullptr);
}

void RebuildDispatch::Commit(MemoryReplicaData& data, KeyReplicaEntry entry,
                             bool replay) {
    const auto id = RebuildBuffer(entry.replicas.front()).segment_id_;
    if (!id) return;
    std::lock_guard lock(mutex_);
    auto pos = segments_.find(*id);
    if (pos == segments_.end()) return;
    auto& stream = *pos->second;
    auto record = std::make_shared<KeyReplicaEntry>(std::move(entry));
    auto hold = std::make_shared<Hold>();
    if (!replay) {
        if (stream.failed || stream.queue.size() >= 65536) {
            // No sequence was issued and no owner mapping can exist.
            data.retirement = {};
            return;
        }
        stream.queue.push_back({record, false, {}});
        stream.ready.notify_one();
    }
    data.retirement = [this, &stream, record,
                       hold](std::unique_ptr<AllocatedBuffer> buffer) {
        std::lock_guard lock(mutex_);
        if (stopping_ || hold->confirmed) return;
        if (buffer) hold->buffer = std::move(buffer);
        if (hold->requested) return;
        hold->requested = true;
        ++pending_[{record->tenant_id, record->key}];
        stream.queue.push_back({record, true, hold});
        stream.ready.notify_one();
    };
}

void RebuildDispatch::Send(Stream& stream) {
    using async_simple::coro::syncAwait;
    const auto split = stream.endpoint.rfind(':');
    std::unique_ptr<coro_rpc::coro_rpc_client> client;
    std::unique_lock lock(mutex_);
    while (true) {
        stream.ready.wait(lock,
                          [&] { return stopping_ || !stream.queue.empty(); });
        if (stopping_) return;
        if (stream.sequence == UINT64_MAX) {
            stream.failed = true;
            return;
        }
        RebuildBatch batch{epoch_,
                           stream.owner,
                           ++stream.sequence,
                           stream.queue.front().invalidate,
                           {}};
        for (auto& event : stream.queue) {
            if (event.invalidate != batch.invalidate ||
                batch.entries.size() == 256)
                break;
            batch.entries.push_back(*event.entry);
        }
        for (unsigned attempt = 0;; ++attempt) {
            lock.unlock();
            if (!client) {
                client = std::make_unique<coro_rpc::coro_rpc_client>();
                if (syncAwait(
                        client->connect(stream.endpoint.substr(0, split),
                                        stream.endpoint.substr(split + 1))))
                    client.reset();
            }
            std::optional<RebuildAck> ack;
            if (client) {
                // Only this owner's sender waits for the completion callback.
                // No key lock is held, and the immutable batch outlives the
                // RPC.
                std::promise<std::optional<RebuildAck>> response;
                auto reply = response.get_future();
                client->call<&RebuildReceiver::Receive>(batch).start(
                    [response = std::move(response)](auto&& result) mutable {
                        if (result.hasError() || !result.value()) {
                            response.set_value(std::nullopt);
                            return;
                        }
                        response.set_value(*result.value());
                    });
                ack = reply.get();
                if (!ack) client.reset();
            }
            lock.lock();
            if (stopping_) return;
            if (ack && ack->status == ErrorCode::OK &&
                ack->owner == stream.owner && ack->epoch == epoch_ &&
                ack->applied == batch.sequence)
                break;
            if (attempt >= 11 ||
                (ack && ack->status == ErrorCode::INVALID_PARAMS)) {
                stream.failed = true;
                LOG(ERROR) << "Rebuild stream frozen at sequence "
                           << batch.sequence;
                return;
            }
            stream.ready.wait_for(
                lock, std::chrono::milliseconds(10 << std::min(attempt, 7u)),
                [&] { return stopping_; });
            if (stopping_) return;
        }
        for (const auto& entry : batch.entries) {
            if (batch.invalidate) {
                auto& hold = *stream.queue.front().hold;
                hold.confirmed = true;
                hold.buffer.reset();
                auto it = pending_.find({entry.tenant_id, entry.key});
                if (!--it->second) pending_.erase(it);
            }
            stream.queue.pop_front();
        }
        if (batch.invalidate) completed_.notify_all();
    }
}
}  // namespace mooncake

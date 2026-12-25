#pragma once

#include <array>
#include <tuple>
#include <glog/logging.h>
#include "client_service.h"

namespace mooncake {

// Shared only by test executables. Reuse the pre-existing baseline peer
// instead of adding production friends or making private Client state public.
class ClientTransportInitTestPeer {
   public:
    static std::shared_ptr<Client> Make() {
        auto client = std::shared_ptr<Client>(
            new Client("127.0.0.1:0", P2PHANDSHAKE, "rdma"));
        client->transfer_engine_ = std::make_shared<TransferEngine>(false);
        return client;
    }
    static ErrorCode Init(Client& client, const std::string& protocol,
                          const std::optional<std::string>& devices) {
        return client.InitTransferEngine("127.0.0.1:0", P2PHANDSHAKE, protocol,
                                         devices);
    }
    static TransferEngine& Engine(Client& client) {
        return *client.transfer_engine_;
    }
    static std::string Id(const Client& client) {
        return UuidToString(client.client_id_);
    }
    static auto Snapshot(Client& client) {
        std::lock_guard lock(client.local_replica_table_mutex_);
        return client.local_replica_table_.Snapshot();
    }
    static void BeforeUpsert(Client& client, std::function<void()> callback) {
        client.before_upsert_end_for_test_ = std::move(callback);
    }

    static auto RegisteredBuffers(Client& client) {
        std::vector<SegmentBufferInfo> buffers;
        CHECK_EQ(client.transfer_engine_->getSegmentBuffers(LOCAL_SEGMENT_ID,
                                                            buffers),
                 0);
        std::vector<std::tuple<uint64_t, uint64_t, std::string>> ranges;
        for (const auto& buffer : buffers)
            ranges.emplace_back(buffer.addr, buffer.length, buffer.location);
        return ranges;
    }
    static auto Move(Client& client, const std::string& key,
                     const std::string& source, const std::string& target) {
        return client.Move(key, source, target);
    }
    static auto Move(Client& client, const std::string& key,
                     const std::string& tenant_id, const std::string& source,
                     const std::string& target) {
        return client.Move(key, tenant_id, source, target);
    }
};
}  // namespace mooncake

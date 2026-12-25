#pragma once

#include "rebuild_types.h"

#include <functional>
#include <memory>

namespace mooncake {

// One stream per master incarnation and owner process. The segment UUID
// inside each descriptor also fences unmount + address reuse.
struct RebuildBatch {
    int64_t epoch{};
    UUID owner{};
    uint64_t sequence{};
    bool invalidate{};
    std::vector<KeyReplicaEntry> entries;
};
YLT_REFL(RebuildBatch, epoch, owner, sequence, invalidate, entries);

struct RebuildAck {
    int64_t epoch{};
    UUID owner{};
    uint64_t applied{};
    ErrorCode status{ErrorCode::OK};
};
YLT_REFL(RebuildAck, epoch, owner, applied, status);

class RebuildReceiver {
   public:
    std::function<RebuildAck(const RebuildBatch&)> apply;
    RebuildAck Receive(const RebuildBatch& batch) { return apply(batch); }
};

}  // namespace mooncake

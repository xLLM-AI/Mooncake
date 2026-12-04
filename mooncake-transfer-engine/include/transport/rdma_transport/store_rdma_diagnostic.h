#pragma once

#include <cstdlib>
#include <cstring>

namespace mooncake {

inline bool storeRdmaDiagnosticEnabled() noexcept {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_STORE_RDMA_DIAG");
        return value && std::strcmp(value, "1") == 0;
    }();
    return enabled;
}

}  // namespace mooncake

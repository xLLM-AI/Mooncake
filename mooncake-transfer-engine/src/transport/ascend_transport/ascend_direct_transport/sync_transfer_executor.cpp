// Copyright 2025 Huawei Technologies Co., Ltd
// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "transport/ascend_transport/ascend_direct_transport/sync_transfer_executor.h"

#include <glog/logging.h>

#include <chrono>

#include "common.h"
#include "transfer_metadata.h"

namespace mooncake {
namespace {
constexpr int32_t kDefaultDisconnectTime = 1000;
}  // namespace

SyncTransferExecutor::SyncTransferExecutor(const InitParams& params)
    : TransferExecutorBase(params) {}

SyncTransferExecutor::~SyncTransferExecutor() {
    SyncTransferExecutor::finalize();
}

int SyncTransferExecutor::initialize() { return initEngines(); }

void SyncTransferExecutor::finalize() {
    if (finalized_) {
        return;
    }
    cleanupConnections();
    finalizeEngines();
    finalized_ = true;
}

TransferExecutorBase::ExecuteResult SyncTransferExecutor::execute(
    size_t local_engine_idx, const std::string& target_adxl_engine_name,
    adxl::TransferOp operation,
    const std::vector<Transport::Slice*>& slice_list) {
    if (local_engine_idx >= adxl_engines_.size()) {
        LOG(ERROR) << "Invalid local_engine_idx: " << local_engine_idx;
        return {.ret = -1, .status = adxl::FAILED, .retryable = false};
    }

    auto* engine = adxl_engines_[local_engine_idx].get();
    if (!params_.auto_connect) {
        int ret = checkAndConnect(local_engine_idx, target_adxl_engine_name);
        if (ret != 0) {
            return {.ret = -1, .status = adxl::FAILED, .retryable = true};
        }
    }

    std::vector<adxl::TransferOpDesc> op_descs;
    op_descs.reserve(slice_list.size());
    for (const auto* slice : slice_list) {
        adxl::TransferOpDesc op_desc{};
        op_desc.local_addr = reinterpret_cast<uintptr_t>(slice->source_addr);
        op_desc.remote_addr =
            reinterpret_cast<uintptr_t>(slice->ascend_direct.dest_addr);
        op_desc.len = slice->length;
        op_descs.emplace_back(op_desc);
    }

    // Connecting can block past cleanup's deadline. The shared fence covers
    // the actual ADXL invocation, not just the earlier executor dispatch.
    auto admission = acquireIoAdmission(slice_list);
    if (!admission.admitted) {
        return {.ret = -1, .status = adxl::FAILED, .retryable = false};
    }
    const auto started = std::chrono::steady_clock::now();
    auto status =
        engine->TransferSync(target_adxl_engine_name.c_str(), operation,
                             op_descs, params_.transfer_timeout);
    admission.locks.clear();

    if (status != adxl::SUCCESS) {
        // Disconnect and metadata-refresh retries can replace the thread-local
        // ACL error. Record this attempt before cleanup, not only the final
        // error reported by processSliceList(). Log only failures.
        uint64_t total_bytes = 0;
        for (const auto* slice : slice_list) {
            total_bytes += slice->length;
        }
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - started)
                .count();
        LOG(ERROR) << "ADXL TransferSync failed, engine_idx="
                   << local_engine_idx << ", target=" << target_adxl_engine_name
                   << ", operation=" << static_cast<int>(operation)
                   << ", slices=" << slice_list.size()
                   << ", bytes=" << total_bytes
                   << ", timeout_ms=" << params_.transfer_timeout
                   << ", elapsed_ms=" << elapsed_ms
                   << ", status=" << static_cast<int>(status)
                   << ", auto_connect=" << params_.auto_connect
                   << ", errmsg=" << aclGetRecentErrMsg();
        if (!params_.auto_connect) {
            disconnect(local_engine_idx, target_adxl_engine_name,
                       kDefaultDisconnectTime);
        }
        // TIMEOUT does not establish that the old operation stopped touching
        // either buffer. A retry could overlap it and mask it with SUCCESS.
        return {
            .ret = -1, .status = status, .retryable = status != adxl::TIMEOUT};
    }

    recordConnectedSegment(local_engine_idx, target_adxl_engine_name);

    if (params_.use_short_connection) {
        disconnect(local_engine_idx, target_adxl_engine_name,
                   params_.connect_timeout);
    }
    for (auto* slice : slice_list) {
        slice->markSuccess();
    }
    return {.ret = 0, .status = status, .retryable = false};
}

}  // namespace mooncake

// Copyright 2026 KVCache.AI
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

#include <gtest/gtest.h>
#include <glog/logging.h>

#include <acl/acl.h>
#include <acl/acl_rt.h>
#include <algorithm>
#include <array>
#include "transfer_engine.h"
#include "transfer_engine_impl.h"
#include "multi_transport.h"
#include <cstdint>
#include <cstdlib>
#include "transport/ascend_transport/ascend_direct_transport/ascend_direct_transport.h"
#include "transport/ascend_transport/ascend_direct_transport/context_manager.h"
#include "transport/ascend_transport/ascend_direct_transport/utils.h"
#include "ascend_allocator.h"
#include "transport/ascend_transport/ascend_direct_transport/sync_transfer_executor.h"
#include "transport/ascend_transport/ascend_direct_transport/async_transfer_executor.h"
#include "transport/ascend_transport/ascend_direct_transport/adxl_compat.h"
#include "transfer_metadata.h"
#include "config.h"
#include <cstring>
#include <deque>
#include <initializer_list>
#include <future>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <pthread.h>
#include <set>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace mooncake;

namespace {
constexpr int kDummyRealRoceEngineCount = 16;
constexpr size_t kTransferBufSize = 4096;
constexpr size_t kRegisterMemSize = 1024 * 1024;
constexpr int kTransferStatusMaxRetries = 1000;

// ACL device/context are per-thread; keep the mock that way so engine worker
// threads do not clobber the test thread's current device.
// ACL exposes a per-thread recent error; cleanup can overwrite it.
static thread_local const char* g_recent_acl_error = "mock acl error message";
static thread_local int g_device_id = 0;
static int g_device_count = 1;
static thread_local bool g_thread_context_bound = true;
static thread_local aclrtContext g_context =
    reinterpret_cast<aclrtContext>(0x10000);
static thread_local aclError g_get_device_result = ACL_ERROR_NONE;
static thread_local aclError g_get_context_result = ACL_ERROR_NONE;
// Submission-thread counters exclude ACL calls made by executor workers.
static thread_local int g_thread_get_device_call_count = 0;
static thread_local int g_thread_get_context_call_count = 0;
static aclError g_memcpy_result = ACL_ERROR_NONE;
static aclError g_memcpy_async_result = ACL_ERROR_NONE;
static int g_memcpy_async_call_count = 0;
static int g_stream_create_count = 0;
static std::vector<std::string> g_memcpy_async_thread_names;
static int g_get_device_call_count = 0;
static int g_set_device_call_count = 0;
static std::set<int> g_set_device_ids;
static std::map<const void*, aclrtMemLocation> g_memory_locations;
static std::mutex g_acl_mutex;
static std::atomic<bool> g_null_recent_error{false};
// 0 = no size limit; otherwise aclrtMallocPhysical fails when size > threshold.
static size_t g_malloc_physical_max_success = 0;
static int g_malloc_physical_call_count = 0;

constexpr uintptr_t kDeviceContextBase = 0x10000;

aclrtContext ContextForDevice(int device_id) {
    return reinterpret_cast<aclrtContext>(kDeviceContextBase +
                                          static_cast<uintptr_t>(device_id));
}

int DeviceForContext(aclrtContext context) {
    const auto value = reinterpret_cast<uintptr_t>(context);
    if (value >= kDeviceContextBase && value < kDeviceContextBase + 1024) {
        return static_cast<int>(value - kDeviceContextBase);
    }
    return -1;
}

namespace mock_acl {
void set_thread_context_bound(bool bound) { g_thread_context_bound = bound; }
void reset() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_recent_acl_error = "mock acl error message";
    g_null_recent_error = false;
    g_device_id = 0;
    g_get_device_result = ACL_ERROR_NONE;
    g_get_context_result = ACL_ERROR_NONE;
    g_thread_get_device_call_count = 0;
    g_thread_get_context_call_count = 0;
    g_device_count = 1;
    g_context = ContextForDevice(0);
    g_thread_context_bound = true;
    g_memcpy_result = ACL_ERROR_NONE;
    g_memcpy_async_result = ACL_ERROR_NONE;
    g_memcpy_async_call_count = 0;
    g_stream_create_count = 0;
    g_memcpy_async_thread_names.clear();
    g_get_device_call_count = 0;
    g_set_device_call_count = 0;
    g_set_device_ids.clear();
    g_memory_locations.clear();
    g_malloc_physical_max_success = 0;
    g_malloc_physical_call_count = 0;
}

void set_malloc_physical_max_success(size_t max_success) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_malloc_physical_max_success = max_success;
}

int malloc_physical_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_malloc_physical_call_count;
}

void set_device_count(int count) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_device_count = count;
}

void set_pointer_location(void* ptr, aclrtMemLocationType type, uint32_t id) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    aclrtMemLocation loc;
    loc.id = id;
    loc.type = type;
    g_memory_locations[ptr] = loc;
}

void set_memcpy_result(aclError result) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_memcpy_result = result;
}

void set_memcpy_async_result(aclError result) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_memcpy_async_result = result;
}

int memcpy_async_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_memcpy_async_call_count;
}

std::vector<std::string> memcpy_async_thread_names() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_memcpy_async_thread_names;
}

int stream_create_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_stream_create_count;
}

int get_get_device_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_get_device_call_count;
}

int get_set_device_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_set_device_call_count;
}

bool all_devices_covered(int begin, int end_exclusive) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    for (int device = begin; device < end_exclusive; ++device) {
        if (g_set_device_ids.find(device) == g_set_device_ids.end()) {
            return false;
        }
    }
    return true;
}
}  // namespace mock_acl

extern "C" {

aclError aclrtGetDeviceCount(uint32_t* count) {
    *count = static_cast<uint32_t>(g_device_count);
    return ACL_ERROR_NONE;
}

aclError aclrtGetDevice(int* deviceId) {
    ++g_thread_get_device_call_count;
    g_get_device_call_count++;
    if (g_get_device_result != ACL_ERROR_NONE) return g_get_device_result;
    *deviceId = g_device_id;
    return ACL_ERROR_NONE;
}

aclError aclrtSetDevice(int deviceId) {
    if (deviceId >= g_device_count) {
        return 1;
    }
    g_device_id = deviceId;
    g_context = ContextForDevice(deviceId);
    g_set_device_call_count++;
    g_set_device_ids.insert(deviceId);
    return ACL_ERROR_NONE;
}

aclError aclrtGetCurrentContext(aclrtContext* context) {
    ++g_thread_get_context_call_count;
    if (g_get_context_result != ACL_ERROR_NONE) return g_get_context_result;
    {
        std::unique_lock<std::mutex> lock(g_get_context_mutex);
        if (g_get_context_block_remaining > 0) {
            --g_get_context_block_remaining;
            g_get_context_entered = true;
            g_get_context_cv.notify_all();
            g_get_context_cv.wait(lock, [] { return g_release_get_context; });
        }
    }
    if (!g_thread_context_bound) {
        *context = nullptr;
        return ACL_ERROR_FAILURE;
    }
    *context = g_context;
    return ACL_ERROR_NONE;
}

aclError aclrtSetCurrentContext(aclrtContext context) {
    g_thread_context_bound = context != nullptr;
    g_context = context;
    const int device_id = DeviceForContext(context);
    if (device_id >= 0) {
        g_device_id = device_id;
    }
    return ACL_ERROR_NONE;
}

aclError aclrtCreateStreamWithConfig(aclrtStream* stream, uint32_t priority,
                                     uint32_t config) {
    (void)priority;
    (void)config;
    *stream = reinterpret_cast<aclrtStream>(0x5678);
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    ++g_stream_create_count;
    return ACL_ERROR_NONE;
}

aclError aclrtDestroyStream(aclrtStream stream) {
    (void)stream;
    return ACL_ERROR_NONE;
}

aclError aclrtSynchronizeStreamWithTimeout(aclrtStream stream,
                                           int32_t timeout) {
    (void)stream;
    (void)timeout;
    return ACL_ERROR_NONE;
}

aclError aclrtStreamAbort(aclrtStream stream) {
    (void)stream;
    return ACL_ERROR_NONE;
}

aclError aclrtMemcpy(void* dst, size_t destMax, const void* src, size_t count,
                     aclrtMemcpyKind kind) {
    (void)destMax;
    (void)kind;
    aclError result;
    {
        std::lock_guard<std::mutex> lock(g_acl_mutex);
        result = g_memcpy_result;
        if (result == ACL_ERROR_NONE) {
            memcpy(dst, src, count);
        }
    }
    return result;
}

aclError aclrtMemcpyAsync(void* dst, size_t destMax, const void* src,
                          size_t count, aclrtMemcpyKind kind,
                          aclrtStream stream) {
    (void)destMax;
    (void)kind;
    (void)stream;
    char thread_name[16] = {};
    pthread_getname_np(pthread_self(), thread_name, sizeof(thread_name));

    aclError result;
    {
        std::lock_guard<std::mutex> lock(g_acl_mutex);
        result = g_memcpy_async_result;
        ++g_memcpy_async_call_count;
        g_memcpy_async_thread_names.emplace_back(thread_name);
        if (result == ACL_ERROR_NONE) {
            memcpy(dst, src, count);
        }
    }
    return result;
}

aclError aclrtPointerGetAttributes(const void* ptr,
                                   aclrtPtrAttributes* attributes) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    auto it = g_memory_locations.find(ptr);
    if (it != g_memory_locations.end()) {
        attributes->location = it->second;
    } else {
        attributes->location.id = 0;
        attributes->location.type = ACL_MEM_LOCATION_TYPE_HOST;
    }
    return ACL_ERROR_NONE;
}

const char* aclGetRecentErrMsg() {
    return g_null_recent_error ? nullptr : g_recent_acl_error;
}

aclError aclrtGetPhyDevIdByLogicDevId(int32_t logic_dev_id,
                                      int32_t* physical_dev_id) {
    *physical_dev_id = logic_dev_id;
    return ACL_ERROR_NONE;
}

aclError aclrtGetLogicDevIdByUserDevId(int32_t user_device,
                                       int32_t* logical_device) {
    if (!logical_device || user_device < 0 || user_device >= g_device_count)
        return ACL_ERROR_FAILURE;
    *logical_device = user_device;
    return ACL_ERROR_NONE;
}

aclError aclrtMemSetAccess(void* address, size_t size, aclrtMemAccessDesc* desc,
                           size_t count) {
    if (!address || !size || !desc || count != 1 ||
        desc->flags != ACL_RT_MEM_ACCESS_FLAGS_READWRITE ||
        desc->location.type != ACL_MEM_LOCATION_TYPE_DEVICE ||
        desc->location.id >= static_cast<uint32_t>(g_device_count))
        return ACL_ERROR_FAILURE;
    return ACL_ERROR_NONE;
}

aclError aclrtMallocPhysical(aclrtDrvMemHandle* handle, size_t size,
                             const aclrtPhysicalMemProp* prop, uint64_t flags) {
    (void)prop;
    (void)flags;
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    ++g_malloc_physical_call_count;
    if (g_malloc_physical_max_success > 0 &&
        size > g_malloc_physical_max_success) {
        return ACL_ERROR_FAILURE;
    }
    *handle = reinterpret_cast<aclrtDrvMemHandle>(malloc(1));
    return *handle ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtReserveMemAddress(void** va, size_t size, size_t alignment,
                                void* hint_addr, uint64_t page_type) {
    (void)alignment;
    (void)hint_addr;
    (void)page_type;
    // Stub VA only — do not malloc(size) (best-effort tests use multi-GB
    // sizes).
    (void)size;
    constexpr size_t kStubVaBytes = 64;
    *va = malloc(kStubVaBytes);
    return *va ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtMapMem(void* va, size_t size, size_t offset,
                     aclrtDrvMemHandle handle, size_t map_offset) {
    (void)va;
    (void)size;
    (void)offset;
    (void)handle;
    (void)map_offset;
    return ACL_ERROR_NONE;
}

aclError aclrtFreePhysical(aclrtDrvMemHandle handle) {
    free(handle);
    return ACL_ERROR_NONE;
}

aclError aclrtReleaseMemAddress(void* va) {
    free(va);
    return ACL_ERROR_NONE;
}

aclError aclrtUnmapMem(void* va) {
    (void)va;
    return ACL_ERROR_NONE;
}

aclError aclrtMallocHost(void** host_ptr, size_t size) {
    *host_ptr = malloc(size);
    return *host_ptr ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtFreeHost(void* host_ptr) {
    free(host_ptr);
    return ACL_ERROR_NONE;
}
}

static adxl::Status g_connect_result = adxl::SUCCESS;
static adxl::Status g_transfer_result = adxl::SUCCESS;
static adxl::Status g_initialize_result = adxl::SUCCESS;
static adxl::Status g_transfer_async_result = adxl::SUCCESS;
static adxl::Status g_get_transfer_status_result = adxl::SUCCESS;
static adxl::Status g_register_mem_result = adxl::SUCCESS;
static adxl::TransferStatus g_transfer_status_enum =
    adxl::TransferStatus::COMPLETED;
static std::deque<adxl::Status> g_deregister_results;
static std::deque<adxl::Status> g_transfer_results;
static std::deque<adxl::Status> g_transfer_async_results;
static std::deque<adxl::Status> g_initialize_results;
static std::vector<std::string> g_initialize_names;
static std::vector<uintptr_t> g_registered_mem_handles;
static std::vector<uintptr_t> g_deregistered_mem_handles;
static std::set<std::string> g_connected;
static std::mutex g_mutex;
static std::function<void()> g_connect_hook;
static std::function<void()> g_register_mem_hook;
static bool g_was_initialize_called = false;
static int g_next_handle = 1;
static int g_connect_count = 0;
static int g_disconnect_count = 0;
static int g_transfer_count = 0;
static std::vector<int> g_transfer_devices;
static int g_transfer_async_count = 0;
static int g_register_mem_count = 0;
static int g_deregister_mem_count = 0;
static bool g_last_local_only = false;
static std::string g_last_connect_target;
static std::vector<std::string> g_connect_targets;
static adxl::Status g_get_capability_result = adxl::SUCCESS;
static int32_t g_get_capability_value = 0;
static std::map<std::string, std::string> g_last_init_options;

namespace adxl_mock {
void set_connect_hook(std::function<void()> hook) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connect_hook = std::move(hook);
}
void set_deregister_sequence(std::initializer_list<adxl::Status> statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_deregister_results.assign(statuses.begin(), statuses.end());
}

void reset() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connect_result = adxl::SUCCESS;
    g_transfer_result = adxl::SUCCESS;
    g_initialize_result = adxl::SUCCESS;
    g_transfer_async_result = adxl::SUCCESS;
    g_get_transfer_status_result = adxl::SUCCESS;
    g_register_mem_result = adxl::SUCCESS;
    g_transfer_status_enum = adxl::TransferStatus::COMPLETED;
    g_deregister_results.clear();
    g_transfer_results.clear();
    g_transfer_async_results.clear();
    g_initialize_results.clear();
    g_initialize_names.clear();
    g_registered_mem_handles.clear();
    g_deregistered_mem_handles.clear();
    g_connected.clear();
    g_connect_hook = {};
    g_register_mem_hook = {};
    g_was_initialize_called = false;
    g_next_handle = 1;
    g_connect_count = 0;
    g_disconnect_count = 0;
    g_transfer_count = 0;
    g_transfer_devices.clear();
    g_transfer_async_count = 0;
    g_register_mem_count = 0;
    g_deregister_mem_count = 0;
    g_last_local_only = false;
    g_last_connect_target.clear();
    g_connect_targets.clear();
    g_get_capability_result = adxl::SUCCESS;
    g_get_capability_value = 0;
    g_last_init_options.clear();
}

void set_capability_result(adxl::Status status, int32_t value) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_get_capability_result = status;
    g_get_capability_value = value;
}

void set_connect_result(adxl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connect_result = status;
}

void set_transfer_result(adxl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_result = status;
    g_transfer_results.clear();
}

void set_transfer_sequence(const std::vector<adxl::Status>& statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_results.assign(statuses.begin(), statuses.end());
}

void set_transfer_async_result(adxl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_async_result = status;
    g_transfer_async_results.clear();
}

void set_transfer_async_sequence(const std::vector<adxl::Status>& statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_async_results.assign(statuses.begin(), statuses.end());
}

void set_get_transfer_status_result(adxl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_get_transfer_status_result = status;
}

void set_transfer_status_enum(adxl::TransferStatus status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_status_enum = status;
}

void set_initialize_result(adxl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_initialize_result = status;
}

void set_initialize_sequence(const std::vector<adxl::Status>& statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_initialize_results.assign(statuses.begin(), statuses.end());
}

std::vector<std::string> get_initialize_names() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_initialize_names;
}

void set_register_mem_result(adxl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_register_mem_result = status;
}

bool was_initialize_called() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_was_initialize_called;
}

int get_transfer_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_transfer_count;
}

int get_transfer_async_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_transfer_async_count;
}

int get_connect_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_connect_count;
}

int get_disconnect_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_disconnect_count;
}

int get_register_mem_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_register_mem_count;
}

bool get_last_local_only() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_local_only;
}

int get_deregister_mem_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_deregister_mem_count;
}

std::vector<uintptr_t> get_registered_mem_handles() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_registered_mem_handles;
}

std::vector<uintptr_t> get_deregistered_mem_handles() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_deregistered_mem_handles;
}

std::string get_last_connect_target() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_connect_target;
}

std::vector<std::string> get_connect_targets() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_connect_targets;
}

std::map<std::string, std::string> get_last_init_options() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_init_options;
}
}  // namespace adxl_mock

}  // namespace

// Override ADXL methods with strong symbols
namespace adxl {

class AdxlEngine::AdxlEngineImpl {};

AdxlEngine::AdxlEngine() = default;
AdxlEngine::~AdxlEngine() = default;

Status AdxlEngine::Initialize(
    const AscendString& name,
    const std::map<AscendString, AscendString>& options) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_was_initialize_called = true;
    g_initialize_names.emplace_back(name.GetString());
    g_last_init_options.clear();
    for (const auto& kv : options) {
        g_last_init_options[std::string(kv.first.GetString())] =
            std::string(kv.second.GetString());
    }
    if (!g_initialize_results.empty()) {
        auto result = g_initialize_results.front();
        g_initialize_results.pop_front();
        return result;
    }
    return g_initialize_result;
}

// The mock engine must not call the real SDK allocator with fake ACL contexts.
static std::map<void*, aclrtDrvMemHandle> mock_allocation_handles;
Status AdxlEngine::MallocMem(MemType, size_t size, void** ptr) {
    aclrtDrvMemHandle handle = nullptr;
    aclrtPhysicalMemProp prop{};
    if (aclrtMallocPhysical(&handle, size, &prop, 0) != ACL_ERROR_NONE)
        return FAILED;
    if (aclrtReserveMemAddress(ptr, size, 0, nullptr, 0) != ACL_ERROR_NONE) {
        aclrtFreePhysical(handle);
        return FAILED;
    }
    std::lock_guard lock(g_mutex);
    mock_allocation_handles.emplace(*ptr, handle);
    return SUCCESS;
}
Status AdxlEngine::FreeMem(void* ptr) {
    std::lock_guard lock(g_mutex);
    auto it = mock_allocation_handles.find(ptr);
    if (it == mock_allocation_handles.end()) return FAILED;
    aclrtFreePhysical(it->second);
    aclrtReleaseMemAddress(ptr);
    mock_allocation_handles.erase(it);
    return SUCCESS;
}

void AdxlEngine::Finalize() {}

Status AdxlEngine::Connect(const AscendString& remote_engine,
                           int32_t timeout_in_millis) {
    (void)timeout_in_millis;
    std::function<void()> hook;
    adxl::Status result;
    {
        std::lock_guard<std::mutex> lock(g_mutex);
        g_connected.insert(std::string(remote_engine.GetString()));
        g_last_connect_target = remote_engine.GetString();
        g_connect_targets.push_back(g_last_connect_target);
        g_connect_count++;
        hook = g_connect_hook;
        result = g_connect_result;
    }
    if (hook) hook();
    return result;
}

Status AdxlEngine::Disconnect(const AscendString& remote_engine,
                              int32_t timeout_in_millis) {
    (void)timeout_in_millis;
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connected.erase(std::string(remote_engine.GetString()));
    g_disconnect_count++;
    g_recent_acl_error = "mock disconnect error";
    return SUCCESS;
}

Status AdxlEngine::TransferSync(const AscendString& remote_engine,
                                TransferOp operation,
                                const std::vector<TransferOpDesc>& op_descs,
                                int32_t timeout_in_millis) {
    (void)remote_engine;
    (void)timeout_in_millis;

    adxl::Status result;
    {
        std::unique_lock<std::mutex> lock(g_mutex);
        g_transfer_count++;
        g_transfer_devices.push_back(g_device_id);
        if (!g_transfer_results.empty()) {
            result = g_transfer_results.front();
            g_transfer_results.pop_front();
        } else {
            result = g_transfer_result;
        }
        if (g_transfer_sync_block_remaining > 0) {
            --g_transfer_sync_block_remaining;
            g_transfer_sync_entered = true;
            g_adxl_cv.notify_all();
            g_adxl_cv.wait(lock, [] { return g_release_transfer_sync; });
        }
    }

    (void)operation;
    (void)op_descs;
    if (result != adxl::SUCCESS) {
        g_recent_acl_error = "mock transfer failure";
    }

    return result;
}

Status AdxlEngine::TransferAsync(const AscendString& remote_engine,
                                 TransferOp operation,
                                 const std::vector<TransferOpDesc>& op_descs,
                                 const TransferArgs& optional_args,
                                 TransferReq& req) {
    (void)remote_engine;
    (void)operation;
    (void)op_descs;
    (void)optional_args;

    adxl::Status result;
    {
        std::lock_guard<std::mutex> lock(g_mutex);
        g_transfer_async_count++;
        g_transfer_devices.push_back(g_device_id);
        if (!g_transfer_async_results.empty()) {
            result = g_transfer_async_results.front();
            g_transfer_async_results.pop_front();
        } else {
            result = g_transfer_async_result;
        }
        req = reinterpret_cast<TransferReq>(
            static_cast<uintptr_t>(g_next_handle++));
    }
    return result;
}

Status AdxlEngine::GetTransferStatus(const TransferReq& req,
                                     TransferStatus& status) {
    (void)req;

    adxl::Status result;
    adxl::TransferStatus status_val;
    {
        std::lock_guard<std::mutex> lock(g_mutex);
        result = g_get_transfer_status_result;
        status_val = g_transfer_status_enum;
    }
    if (result == adxl::SUCCESS) {
        status = status_val;
    }
    return result;
}

Status AdxlEngine::RegisterMem(const MemDesc& mem, MemType type,
                               MemHandle& mem_handle) {
    (void)type;
    if (g_register_mem_hook) g_register_mem_hook();
    std::lock_guard<std::mutex> lock(g_mutex);
    g_register_mem_count++;
    g_last_local_only = mem.local_only;
    if (g_register_mem_result != adxl::SUCCESS) {
        return g_register_mem_result;
    }
    mem_handle =
        reinterpret_cast<MemHandle>(static_cast<uintptr_t>(g_next_handle++));
    g_registered_mem_handles.push_back(reinterpret_cast<uintptr_t>(mem_handle));
    return SUCCESS;
}

Status AdxlEngine::DeregisterMem(MemHandle mem_handle) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_deregister_mem_count++;
    g_deregistered_mem_handles.push_back(
        reinterpret_cast<uintptr_t>(mem_handle));
    if (g_deregister_results.empty()) return SUCCESS;
    const auto result = g_deregister_results.front();
    g_deregister_results.pop_front();
    return result;
}

Status AdxlEngine::GetCapability(FeatureType feature_type, int32_t& value) {
    (void)feature_type;
    std::lock_guard<std::mutex> lock(g_mutex);
    value = g_get_capability_value;
    return g_get_capability_result;
}

}  // namespace adxl

namespace mooncake {
class TransferExecutorBaseTestPeer {
   public:
    static void seedRegistration(
        TransferExecutorBase& executor, void* address,
        const std::vector<std::pair<size_t, adxl::MemHandle>>& handles,
        size_t context_count) {
        executor.local_engine_contexts_.assign(context_count, g_context);
        for (size_t i = 0; i < handles.size(); ++i) {
            executor.adxl_engines_.push_back(
                std::make_shared<adxl::AdxlEngine>());
        }
        executor.addr_to_mem_handles_[address] = handles;
    }

    static void restoreContext(TransferExecutorBase& executor) {
        executor.local_engine_contexts_.push_back(g_context);
    }
};
}  // namespace mooncake

class AscendDirectTransportTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Unit tests mock explicit Connect(); disable auto-connect by default.
        setenv("ASCEND_AUTO_CONNECT", "0", 1);
        unsetenv("MC_CUSTOM_TOPO_JSON");
        mock_acl::reset();
        adxl_mock::reset();

        mock_acl::set_pointer_location(test_buffer_src_,
                                       ACL_MEM_LOCATION_TYPE_HOST, 0);
        mock_acl::set_pointer_location(test_buffer_dst_,
                                       ACL_MEM_LOCATION_TYPE_HOST, 0);

        // Initialize ContextManager so ascend transport install can succeed
        // when ascend_agent_mode or RoCE mode is used
        ASSERT_TRUE(ContextManager::getInstance().initialize())
            << "ContextManager must be initialized for ascend transport tests";

        // Initialize glog and set log output to stderr for visibility in docker
        google::InitGoogleLogging("AscendDirectTransportTest");
        FLAGS_minloglevel = 0;       // INFO level
        FLAGS_logtostderr = 1;       // Output to stderr instead of file
        FLAGS_colorlogtostderr = 1;  // Enable color output
    }

    void TearDown() override {
        unsetenv("ASCEND_AUTO_CONNECT");
        unsetenv("MC_CUSTOM_TOPO_JSON");
        unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
        unsetenv("HCCL_INTRA_ROCE_ENABLE");
        ContextManager::getInstance().finalize();
        google::ShutdownGoogleLogging();
    }

    std::unique_ptr<AscendDirectTransport> createTransport(
        bool use_async = false) {
        if (use_async) {
            setenv("ASCEND_USE_ASYNC_TRANSFER", "1", 1);
        } else {
            unsetenv("ASCEND_USE_ASYNC_TRANSFER");
        }
        auto transport = std::make_unique<AscendDirectTransport>();
        std::string local_server_name = "127.0.0.1:20000";
        auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
        auto topology = std::make_shared<Topology>();

        if (transport->install(local_server_name, metadata, topology) != 0) {
            return nullptr;
        }
        return transport;
    }

    std::unique_ptr<AscendDirectTransport> createRoutingTransport(
        bool use_async = false) {
        globalConfig().ascend_agent_mode = true;
        ContextManager::getInstance().finalize();
        mock_acl::set_device_count(4);
        if (!ContextManager::getInstance().initialize()) return nullptr;
        setenv("ASCEND_BUFFER_POOL", "0:0", 1);
        return createTransport(use_async);
    }

    Status submitRoutingRequests(
        AscendDirectTransport* transport, Transport::BatchID batch_id,
        std::vector<Transport::TransferRequest>& requests, bool task_entry) {
        if (!task_entry) return transport->submitTransfer(batch_id, requests);
        auto& batch = Transport::toBatchDesc(batch_id);
        const size_t first = batch.task_list.size();
        batch.task_list.resize(first + requests.size());
        std::vector<Transport::TransferTask*> tasks;
        for (size_t i = 0; i < requests.size(); ++i) {
            auto& task = batch.task_list[first + i];
            task.request = &requests[i];
            tasks.push_back(&task);
        }
        return transport->submitTransferTask(tasks);
    }

    struct RemoteSegmentSetup {
        int segment_id = 1;
        std::string name = "remote_server";
        std::string host_ip = "192.168.1.100";
        int port = 30000;
    };

    void addRemoteSegment(std::shared_ptr<TransferMetadata> meta,
                          const RemoteSegmentSetup& s) {
        auto remote_desc = std::make_shared<TransferMetadata::SegmentDesc>();
        remote_desc->name = s.name;
        remote_desc->protocol = "ascend";
        remote_desc->rank_info.hostIp = s.host_ip;
        remote_desc->rank_info.hostPort = s.port;
        remote_desc->rank_info.endpoints.push_back(s.host_ip + ":" +
                                                   std::to_string(s.port));
        meta->addLocalSegment(s.segment_id, s.name, std::move(remote_desc));
    }

    void addMultiEndpointRemoteSegment(
        std::shared_ptr<TransferMetadata> meta, int segment_id,
        const std::string& name, const std::string& host_ip,
        const std::vector<std::string>& endpoints, int32_t dest_device_id = -1,
        uint64_t dest_addr = 0, uint64_t dest_len = 0) {
        auto remote_desc = std::make_shared<TransferMetadata::SegmentDesc>();
        remote_desc->name = name;
        remote_desc->protocol = "ascend";
        remote_desc->rank_info.hostIp = host_ip;
        remote_desc->rank_info.endpoints = endpoints;
        if (dest_device_id >= 0 && dest_len > 0) {
            TransferMetadata::BufferDesc buffer;
            buffer.name = "store";
            buffer.addr = dest_addr;
            buffer.length = dest_len;
            buffer.device_id = dest_device_id;
            remote_desc->buffers.push_back(buffer);
        }
        meta->addLocalSegment(segment_id, name, std::move(remote_desc));
    }

    std::shared_ptr<TransferMetadata> startRemoteMetadataServer(
        const RemoteSegmentSetup& s) {
        auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
        auto remote_desc = std::make_shared<TransferMetadata::SegmentDesc>();
        remote_desc->name = s.name;
        remote_desc->protocol = "ascend";
        remote_desc->rank_info.hostIp = s.host_ip;
        remote_desc->rank_info.hostPort = s.port;
        remote_desc->rank_info.endpoints.push_back(s.name);
        metadata->addLocalSegment(LOCAL_SEGMENT_ID, s.name,
                                  std::move(remote_desc));

        TransferMetadata::RpcMetaDesc rpc_desc;
        rpc_desc.ip_or_host_name = s.host_ip;
        rpc_desc.rpc_port = static_cast<uint16_t>(s.port);
        rpc_desc.sockfd = -1;
        EXPECT_EQ(metadata->addRpcMetaEntry(s.name, rpc_desc), 0);
        return metadata;
    }

    struct TransferWaitResult {
        bool finished;
        bool failed;
        Transport::TransferStatus status;
    };

    TransferWaitResult runLocalCopy(AscendDirectTransport* transport, void* src,
                                    void* dst, size_t len) {
        auto batch_id = transport->allocateBatchID(1);
        if (batch_id == 0) {
            return {false, false, {}};
        }
        std::vector<Transport::TransferRequest> requests;
        Transport::TransferRequest req;
        req.opcode = Transport::TransferRequest::WRITE;
        req.source = src;
        req.target_id = 0;
        req.target_offset = reinterpret_cast<uint64_t>(dst);
        req.length = len;
        requests.push_back(req);
        Status s = transport->submitTransfer(batch_id, requests);
        if (!s.ok()) {
            transport->freeBatchID(batch_id);
            return {false, false, {}};
        }
        auto result = waitForTransfer(transport, batch_id);
        transport->freeBatchID(batch_id);
        return result;
    }

    TransferWaitResult runRemoteTransfer(AscendDirectTransport* transport,
                                         void* src, int target_id,
                                         uint64_t target_offset, size_t len) {
        auto batch_id = transport->allocateBatchID(1);
        if (batch_id == 0) {
            return {false, false, {}};
        }
        std::vector<Transport::TransferRequest> requests;
        Transport::TransferRequest req;
        req.opcode = Transport::TransferRequest::WRITE;
        req.source = src;
        req.target_id = target_id;
        req.target_offset = target_offset;
        req.length = len;
        requests.push_back(req);
        Status s = transport->submitTransfer(batch_id, requests);
        if (!s.ok()) {
            transport->freeBatchID(batch_id);
            return {false, false, {}};
        }
        auto result = waitForTransfer(transport, batch_id);
        transport->freeBatchID(batch_id);
        return result;
    }

    void initTestData(size_t size) {
        for (size_t i = 0; i < size; ++i) {
            test_buffer_src_[i] = static_cast<char>(i % 256);
            test_buffer_dst_[i] = 0;
        }
    }

    bool verifyTestData(size_t size) {
        for (size_t i = 0; i < size; ++i) {
            if (test_buffer_dst_[i] != static_cast<char>(i % 256)) {
                return false;
            }
        }
        return true;
    }

    TransferWaitResult waitForTransfer(AscendDirectTransport* transport,
                                       uint64_t batch_id,
                                       size_t task_count = 1) {
        Transport::TransferStatus status{};
        for (size_t task_id = 0; task_id < task_count; ++task_id) {
            bool task_done = false;
            for (int i = 0; i < kTransferStatusMaxRetries; ++i) {
                Status s =
                    transport->getTransferStatus(batch_id, task_id, status);
                if (!s.ok()) {
                    ADD_FAILURE()
                        << "getTransferStatus failed for task " << task_id;
                    return {false, false, status};
                }
                if (status.s == Transport::FAILED ||
                    status.s == Transport::TIMEOUT) {
                    return {true, true, status};
                }
                if (status.s == Transport::COMPLETED) {
                    task_done = true;
                    break;
                }
                usleep(1000);
            }
            if (!task_done) {
                return {false, false, status};
            }
        }
        return {true, false, status};
    }

    struct FreeDeleter {
        void operator()(void* ptr) const { free(ptr); }
    };

    // Returns a buffer starting on a 2 MiB boundary, as HCCS requires for
    // remote-accessible device memory.
    static std::unique_ptr<void, FreeDeleter> allocateDeviceAlignedBuffer() {
        constexpr size_t kAlignment = 2 * 1024 * 1024;
        return std::unique_ptr<void, FreeDeleter>(
            aligned_alloc(kAlignment, 2 * kAlignment));
    }

    size_t getLocalBufferCount(AscendDirectTransport* transport) {
        auto segment_desc =
            transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        if (!segment_desc) {
            return 0;
        }
        return segment_desc->buffers.size();
    }

    alignas(4096) char test_buffer_src_[16 * 1024 * 1024];
    alignas(4096) char test_buffer_dst_[16 * 1024 * 1024];
};

// -----------------------------------------------------------------------------
// Basic API tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Basic_ConstructorAndName) {
    auto transport = std::make_unique<AscendDirectTransport>();
    ASSERT_NE(transport, nullptr);
    EXPECT_STREQ(transport->getName(), "ascend_direct");
}

TEST_F(AscendDirectTransportTest, Basic_InstallSuccess) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    EXPECT_TRUE(adxl_mock::was_initialize_called());
}

TEST_F(AscendDirectTransportTest, Basic_InstallFailsWhenAdxlInitializeFails) {
    adxl_mock::set_initialize_result(adxl::FAILED);

    auto transport = std::make_unique<AscendDirectTransport>();
    std::string local_server_name = "127.0.0.1:20000";
    auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
    auto topology = std::make_shared<Topology>();

    int ret = transport->install(local_server_name, metadata, topology);
    EXPECT_NE(ret, 0);
    EXPECT_EQ(adxl_mock::get_initialize_names().size(), 4u);
}

TEST_F(AscendDirectTransportTest,
       Basic_InstallRetriesPortCollisionAndPublishesSuccessfulEndpoint) {
    adxl_mock::set_initialize_sequence(
        {adxl::FAILED, adxl::FAILED, adxl::SUCCESS});

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto names = adxl_mock::get_initialize_names();
    ASSERT_EQ(names.size(), 3u);
    EXPECT_NE(names[0], names[1]);
    EXPECT_NE(names[0], names[2]);
    EXPECT_NE(names[1], names[2]);

    auto local_desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_EQ(local_desc->rank_info.endpoints.size(), 1u);
    EXPECT_EQ(local_desc->rank_info.endpoints[0], names[2]);
}

TEST_F(AscendDirectTransportTest,
       FindAdxlListenPort_DoesNotShareAdjacentDeviceBoundary) {
    constexpr int kPortsPerDevice = 100;
    std::vector<int> sockets;
    int base_port = 0;
    for (int candidate = 30000; candidate < 50000; candidate += 1000) {
        bool complete = true;
        for (int offset = 0; offset < kPortsPerDevice; ++offset) {
            const int fd = socket(AF_INET, SOCK_STREAM, 0);
            if (fd < 0) {
                complete = false;
                break;
            }
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_port = htons(candidate + offset);
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            if (bind(fd, reinterpret_cast<sockaddr*>(&address),
                     sizeof(address)) != 0) {
                close(fd);
                complete = false;
                break;
            }
            sockets.push_back(fd);
        }
        if (complete) {
            base_port = candidate;
            break;
        }
        for (const int fd : sockets) close(fd);
        sockets.clear();
    }
    if (base_port == 0) {
        FAIL() << "Could not reserve a consecutive test port range";
    }

    // Device 0 owns [base, base + 100). Leaving base + 100 free must not
    // let it fall through into device 1's range.
    const auto selected = FindAdxlListenPort(base_port, 0);
    for (const int fd : sockets) close(fd);
    EXPECT_EQ(selected, 0);
}

TEST_F(AscendDirectTransportTest,
       ContextManager_InitializePreservesCallerContext) {
    ContextManager::getInstance().finalize();
    constexpr int kDeviceCount = 4;
    constexpr int kCallerDeviceId = 1;

    mock_acl::set_device_count(kDeviceCount);
    ASSERT_EQ(aclrtSetDevice(kCallerDeviceId), ACL_ERROR_NONE);

    ASSERT_TRUE(ContextManager::getInstance().initialize());

    int current_device_id = -1;
    ASSERT_EQ(aclrtGetDevice(&current_device_id), ACL_ERROR_NONE);
    EXPECT_EQ(current_device_id, kCallerDeviceId);
}

TEST_F(AscendDirectTransportTest,
       ContextManager_SetCurrentContextByPhysicalId) {
    ContextManager::getInstance().finalize();
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    EXPECT_TRUE(ContextManager::getInstance().setCurrentContextByPhysicalId(2));
    EXPECT_FALSE(
        ContextManager::getInstance().setCurrentContextByPhysicalId(99));
}

// -----------------------------------------------------------------------------
// Install tests (dummy real mode, RoCE)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest,
       Install_DummyRealModeDoesNotRequireCallerDevice) {
    globalConfig().ascend_agent_mode = true;
    // Optional local-copy stream warmup may query the caller device; agent
    // installation must still succeed when no caller device is available.
    g_get_device_result = ACL_ERROR_FAILURE;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, Install_DummyRealRocePublishes16Endpoints) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(kDummyRealRoceEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager with 16 devices for RoCE test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    auto metadata = transport->meta();
    ASSERT_NE(metadata, nullptr);
    auto local_desc = metadata->getSegmentDescByID(0);
    ASSERT_NE(local_desc, nullptr);
    EXPECT_EQ(local_desc->rank_info.endpoints.size(),
              kDummyRealRoceEngineCount);
    EXPECT_TRUE(mock_acl::all_devices_covered(0, kDummyRealRoceEngineCount));
    EXPECT_GE(mock_acl::get_set_device_call_count(), kDummyRealRoceEngineCount);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

// dummy-real + RoCE: per-engine thread dispatcher, each ADXL engine has
// dedicated thread for data transfer
TEST_F(AscendDirectTransportTest,
       Install_DummyRealModeWithRoce_PerEngineThread) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kEngineCount = 4;
    mock_acl::set_device_count(kEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager for per-engine thread test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    auto metadata = transport->meta();
    ASSERT_NE(metadata, nullptr);
    auto local_desc = metadata->getSegmentDescByID(0);
    ASSERT_NE(local_desc, nullptr);
    EXPECT_EQ(local_desc->rank_info.endpoints.size(),
              static_cast<size_t>(kEngineCount))
        << "dummy-real+RoCE uses per-engine threads, one endpoint per engine";
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

// Dummy real mode without RoCE: single endpoint without a caller device.
TEST_F(AscendDirectTransportTest,
       Install_DummyRealModeWithoutRoce_SingleEndpoint) {
    globalConfig().ascend_agent_mode = true;
    mock_acl::set_device_count(1);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");  // Ensure non-RoCE path
    // Optional local-copy stream warmup may query the caller device; agent
    // installation must still succeed when no caller device is available.
    g_get_device_result = ACL_ERROR_FAILURE;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    auto metadata = transport->meta();
    ASSERT_NE(metadata, nullptr);
    auto local_desc = metadata->getSegmentDescByID(0);
    ASSERT_NE(local_desc, nullptr);
    EXPECT_EQ(local_desc->rank_info.endpoints.size(), 1u)
        << "dummy real without RoCE should publish single endpoint";
    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Dummy-real flow tests (dummy registers memory, forwards to real, real
// executes transfer)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, DummyReal_LocalCopy_Success) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runLocalCopy(transport.get(), test_buffer_src_,
                               test_buffer_dst_, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Local copy in dummy-real mode should succeed";
    EXPECT_TRUE(verifyTestData(kTransferBufSize));

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, DummyReal_RemoteTransfer_Success) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Remote transfer in dummy-real mode should succeed";
    EXPECT_GT(adxl_mock::get_transfer_count(), 0)
        << "ADXL transfer should have been called";

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, DummyReal_RemoteTransfer_Async_Success) {
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::COMPLETED);

    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Async remote transfer in dummy-real mode should succeed";
    EXPECT_GT(adxl_mock::get_transfer_async_count(), 0)
        << "ADXL TransferAsync should have been called";

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest,
       DummyReal_SubmitTransfer_UsesRegisteredEngine) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    initTestData(kTransferBufSize);

    const auto saved_context = g_context;
    g_context = nullptr;
    g_get_device_result = 1;
    auto result = runLocalCopy(transport.get(), test_buffer_src_,
                               test_buffer_dst_, kTransferBufSize);
    g_get_device_result = ACL_ERROR_NONE;
    g_context = saved_context;
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Registered local memory must route without aclrtGetDevice";

    globalConfig().ascend_agent_mode = false;
}

// The local buffer in READ is the destination; in WRITE it is the source.
// Both submission APIs must route it when the submitter has no context.
TEST_F(AscendDirectTransportTest, RegisteredHostBatchFromFreshWorker) {
    for (bool roce : {false, true}) {
        if (roce)
            setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
        else
            unsetenv("HCCL_INTRA_ROCE_ENABLE");
        for (bool async : {false, true}) {
            for (bool task_entry : {false, true}) {
                auto transport = createRoutingTransport(async);
                ASSERT_NE(transport, nullptr);
                ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
                ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_,
                                                         kRegisterMemSize,
                                                         "cpu:0", true, true),
                          0);
                ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
                ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_,
                                                         kRegisterMemSize,
                                                         "cpu:0", true, true),
                          0);
                addRemoteSegment(transport->meta(),
                                 {1, "remote_server", "192.168.1.200", 40000});
                std::vector<Transport::TransferRequest> requests(2);
                for (auto& request : requests) {
                    request.target_id = 1;
                    request.target_offset = 0x10000;
                    request.length = kTransferBufSize;
                }
                requests[0].source = test_buffer_src_;
                requests[0].opcode = Transport::TransferRequest::WRITE;
                requests[1].source = test_buffer_dst_;
                requests[1].opcode = Transport::TransferRequest::READ;
                const auto batch_id = transport->allocateBatchID(2);
                {
                    std::lock_guard<std::mutex> lock(g_mutex);
                    g_transfer_devices.clear();
                }
                std::thread worker([&] {
                    g_context = nullptr;
                    g_get_device_result =
                        1;  // would fail the old submission path
                    const int context_calls = g_thread_get_context_call_count;
                    const int device_calls = g_thread_get_device_call_count;
                    ::testing::internal::CaptureStderr();
                    const auto status = submitRoutingRequests(
                        transport.get(), batch_id, requests, task_entry);
                    const auto log = ::testing::internal::GetCapturedStderr();
                    ASSERT_TRUE(status.ok()) << status.message();
                    EXPECT_EQ(log.find("aclrtGetDevice failed"),
                              std::string::npos)
                        << log;
                    EXPECT_EQ(g_thread_get_context_call_count - context_calls,
                              1);
                    EXPECT_EQ(g_thread_get_device_call_count, device_calls);
                    const auto result = waitForTransfer(
                        transport.get(), batch_id, requests.size());
                    EXPECT_TRUE(result.finished);
                    EXPECT_FALSE(result.failed);
                });
                worker.join();
                {
                    std::lock_guard<std::mutex> lock(g_mutex);
                    auto devices = g_transfer_devices;
                    std::sort(devices.begin(), devices.end());
                    EXPECT_EQ(devices, (std::vector<int>{1, 3}));
                }
                EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
            }
        }
    }
}

TEST_F(AscendDirectTransportTest, FallbackRoutesMixedBatchWithoutDeviceLookup) {
    for (bool task_entry : {false, true}) {
        SCOPED_TRACE(task_entry ? "task API" : "batch API");
        globalConfig().ascend_standalone_single_segment = true;
        std::vector<char> shared_buffer(kRegisterMemSize);
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        // Keep two single-engine ranges alongside an all-engine range.
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", false, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_dst_, kRegisterMemSize, "cpu:0", false, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(shared_buffer.data(),
                                                 shared_buffer.size(), "cpu:0",
                                                 true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(5);
        for (auto& request : requests) {
            request.source = shared_buffer.data();
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        requests[0].source = test_buffer_src_;
        requests[1].source = test_buffer_dst_;
        requests[1].opcode = Transport::TransferRequest::READ;
        const auto batch_id = transport->allocateBatchID(2 * requests.size());
        size_t task_count = 0;
        // Context-less submits route each registered buffer independently,
        // including repeated submissions under the same BatchID.
        for (int caller : {0, 2}) {
            ASSERT_EQ(aclrtSetDevice(caller), ACL_ERROR_NONE);
            g_context = nullptr;
            {
                std::lock_guard<std::mutex> lock(g_mutex);
                g_transfer_devices.clear();
            }
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                              requests, task_entry)
                            .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count - device_calls, 0);
            EXPECT_EQ(g_context, nullptr);
            task_count += requests.size();
            const auto result =
                waitForTransfer(transport.get(), batch_id, task_count);
            ASSERT_TRUE(result.finished);
            EXPECT_FALSE(result.failed);
            std::lock_guard<std::mutex> lock(g_mutex);
            auto devices = g_transfer_devices;
            EXPECT_NE(std::find(devices.begin(), devices.end(), 3),
                      devices.end());
            EXPECT_NE(std::find(devices.begin(), devices.end(), 1),
                      devices.end());
            for (int engine : devices) {
                EXPECT_GE(engine, 0);
                EXPECT_LT(engine, 4);
            }
            auto& batch = Transport::toBatchDesc(batch_id);
            for (size_t i = task_count - requests.size(); i < task_count; ++i) {
                ASSERT_EQ(batch.task_list[i].slice_list.size(), 1);
                const int engine =
                    batch.task_list[i].slice_list[0]->ascend_direct.engine_id;
                const size_t request_index = i % requests.size();
                if (request_index == 0)
                    EXPECT_EQ(engine, 3);
                else if (request_index == 1)
                    EXPECT_EQ(engine, 1);
                else {
                    EXPECT_GE(engine, 0);
                    EXPECT_LT(engine, 4);
                }
            }
        }
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, UntrackedHostBuffersShareCallerLookup) {
    for (bool task_entry : {false, true}) {
        SCOPED_TRACE(task_entry ? "task API" : "batch API");
        setenv("MC_ASCEND_BUFFER_POOL", "4:8", 1);
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        // The legacy pool path can submit host buffers without a direct
        // registration. No local routing record exists for these addresses.
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(3);
        for (auto& request : requests) {
            request.source = test_buffer_src_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        const auto batch_id = transport->allocateBatchID(requests.size());
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        const int context_calls = g_thread_get_context_call_count;
        const int device_calls = g_thread_get_device_call_count;
        ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id, requests,
                                          task_entry)
                        .ok());
        EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
        EXPECT_EQ(g_thread_get_device_call_count - device_calls, 1);
        const auto result =
            waitForTransfer(transport.get(), batch_id, requests.size());
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, RegisteredRangesHandleAbsentCallerContext) {
    for (bool task_entry : {false, true}) {
        globalConfig().ascend_standalone_single_segment = true;
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_dst_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(4);
        for (size_t i = 0; i < requests.size(); ++i) {
            auto& request = requests[i];
            request.source = i % 2 == 0 ? test_buffer_src_ : test_buffer_dst_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        for (int failure : {0, 1}) {
            const auto batch_id = transport->allocateBatchID(requests.size());
            {
                std::lock_guard<std::mutex> lock(g_mutex);
                g_transfer_devices.clear();
            }
            std::thread worker([&] {
                SCOPED_TRACE(task_entry ? "task API" : "batch API");
                SCOPED_TRACE(failure);
                // ACL may report an unbound thread as null or a query error.
                if (failure == 0) g_context = nullptr;
                if (failure == 1) g_get_context_result = 1;
                const int context_calls = g_thread_get_context_call_count;
                const int device_calls = g_thread_get_device_call_count;
                ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                                  requests, task_entry)
                                .ok());
                EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
                EXPECT_EQ(g_thread_get_device_call_count - device_calls, 0);
                const auto result =
                    waitForTransfer(transport.get(), batch_id, requests.size());
                EXPECT_TRUE(result.finished);
                EXPECT_FALSE(result.failed);
            });
            worker.join();
            {
                std::lock_guard<std::mutex> lock(g_mutex);
                auto devices = g_transfer_devices;
                ASSERT_FALSE(devices.empty());
                for (int engine : devices) {
                    EXPECT_GE(engine, 0);
                    EXPECT_LT(engine, 4);
                }
            }
            EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
        }
    }
}

TEST_F(AscendDirectTransportTest, MetadataRejectsInvalidSpansBeforeDispatch) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        auto* first = test_buffer_src_ + 0x1000;
        auto* second = test_buffer_src_ + 0x2000;
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(
            transport->registerLocalMemory(first, 0x1000, "cpu:0", true, true),
            0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(
            transport->registerLocalMemory(second, 0x1000, "cpu:0", true, true),
            0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        g_context = nullptr;
        struct InvalidSpan {
            void* address;
            size_t length;
        };
        const std::vector<InvalidSpan> spans = {
            {test_buffer_src_ + 0x0f00, 0x200},  // starts before registration
            {test_buffer_src_ + 0x1f00,
             0x200},  // crosses adjacent registrations
            {test_buffer_src_ + 0x2f00, 0x200},  // extends beyond registration
            {first, 0},
            {reinterpret_cast<void*>(UINTPTR_MAX - 8), 16},
        };
        for (const auto& span : spans) {
            SCOPED_TRACE(task_entry ? "task API" : "batch API");
            const auto batch_id = transport->allocateBatchID(2);
            std::vector<Transport::TransferRequest> requests(2);
            for (auto& request : requests) {
                request.source = first;
                request.length = kTransferBufSize;
                request.opcode = Transport::TransferRequest::WRITE;
                request.target_id = 1;
                request.target_offset = 0x10000;
            }
            // A valid first request must not hide an invalid later span.
            requests[1].source = span.address;
            requests[1].length = span.length;
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            EXPECT_FALSE(submitRoutingRequests(transport.get(), batch_id,
                                               requests, task_entry)
                             .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count, device_calls);
            if (task_entry) {
                for (size_t i = 0; i < requests.size(); ++i) {
                    Transport::TransferStatus status;
                    ASSERT_TRUE(
                        transport->getTransferStatus(batch_id, i, status).ok());
                    EXPECT_EQ(status.s, Transport::FAILED);
                }
            } else {
                EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
            }
            EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
        }
        EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
    }
}

TEST_F(AscendDirectTransportTest, MetadataRejectsInvalidEngineIds) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        g_context = nullptr;
        for (int engine : {-1, 4}) {
            TransferMetadata::BufferDesc buffer{};
            buffer.addr = reinterpret_cast<uintptr_t>(test_buffer_src_);
            buffer.length = kRegisterMemSize;
            buffer.device_id = engine;
            ASSERT_EQ(transport->meta()->addLocalMemoryBuffer(buffer, false),
                      0);
            const auto batch_id = transport->allocateBatchID(1);
            std::vector<Transport::TransferRequest> requests(1);
            requests[0].source = test_buffer_src_;
            requests[0].length = kTransferBufSize;
            const int context_calls = g_thread_get_context_call_count;
            EXPECT_FALSE(submitRoutingRequests(transport.get(), batch_id,
                                               requests, task_entry)
                             .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            if (task_entry) {
                Transport::TransferStatus status;
                ASSERT_TRUE(
                    transport->getTransferStatus(batch_id, 0, status).ok());
                EXPECT_EQ(status.s, Transport::FAILED);
            }
            EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
            ASSERT_EQ(transport->meta()->removeLocalMemoryBuffer(
                          test_buffer_src_, false),
                      0);
        }
    }
}

TEST_F(AscendDirectTransportTest, MetadataScansNestedRegistrationRanges) {
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_ + 0x100, 0x80,
                                             "cpu:0", true, true),
              0);
    ASSERT_TRUE(transport->meta()
                    ->getCachedSegmentDescByID(LOCAL_SEGMENT_ID)
                    ->buffer_range_index.overlaps());
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    const auto saved_context = g_context;
    g_context = nullptr;
    g_get_device_result = 1;
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_ + 0x140, 1, 0x10000, 0x200);
    g_get_device_result = ACL_ERROR_NONE;
    g_context = saved_context;
    EXPECT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    std::lock_guard<std::mutex> lock(g_mutex);
    ASSERT_FALSE(g_transfer_devices.empty());
    EXPECT_EQ(g_transfer_devices.back(), 3);
}

TEST_F(AscendDirectTransportTest, FallbackRefreshesMetadataOnNextSubmit) {
    for (bool task_entry : {false, true}) {
        setenv("MC_ASCEND_BUFFER_POOL", "4:8", 1);
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        for (void* buffer : {test_buffer_src_, test_buffer_dst_}) {
            ASSERT_EQ(transport->registerLocalMemory(buffer, kRegisterMemSize,
                                                     "cpu:0", true, true),
                      0);
        }
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(2);
        for (auto& request : requests) {
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        requests[0].source = test_buffer_src_;
        requests[1].source = test_buffer_dst_;
        const auto batch_id = transport->allocateBatchID(2 * requests.size());
        for (size_t submit = 0; submit < 2; ++submit) {
            g_context = nullptr;
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                              requests, task_entry)
                            .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count, device_calls);
            const auto result = waitForTransfer(transport.get(), batch_id,
                                                (submit + 1) * requests.size());
            ASSERT_TRUE(result.finished);
            EXPECT_FALSE(result.failed);
            auto& batch = Transport::toBatchDesc(batch_id);
            EXPECT_EQ(batch.task_list[submit * 2]
                          .slice_list[0]
                          ->ascend_direct.engine_id,
                      3);
            EXPECT_EQ(batch.task_list[submit * 2 + 1]
                          .slice_list[0]
                          ->ascend_direct.engine_id,
                      submit == 0 ? 3 : 1);
            if (submit == 0) {
                // The next submit under the same BatchID must see the new
                // registration instead of retaining an earlier snapshot.
                ASSERT_EQ(
                    transport->unregisterLocalMemory(test_buffer_dst_, true),
                    0);
                ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
                ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_,
                                                         kRegisterMemSize,
                                                         "cpu:0", true, true),
                          0);
            }
        }
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, BoundContextBatchKeepsCallerEngine) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_dst_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(8);
        for (size_t i = 0; i < requests.size(); ++i) {
            requests[i].source =
                i % 2 == 0 ? test_buffer_src_ : test_buffer_dst_;
            requests[i].opcode = Transport::TransferRequest::WRITE;
            requests[i].target_id = 1;
            requests[i].target_offset = 0x10000;
            requests[i].length = kTransferBufSize;
        }
        // Each submit keeps the caller-selected engine, even when registered
        // ranges name other engines. Caller lookups do not scale with the
        // batch.
        const auto batch_id = transport->allocateBatchID(2 * requests.size());
        size_t task_count = 0;
        for (int caller : {0, 2}) {
            ASSERT_EQ(aclrtSetDevice(caller), ACL_ERROR_NONE);
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                              requests, task_entry)
                            .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count - device_calls, 1);
            task_count += requests.size();
            const auto result =
                waitForTransfer(transport.get(), batch_id, task_count);
            ASSERT_TRUE(result.finished);
            EXPECT_FALSE(result.failed);
            auto& batch = Transport::toBatchDesc(batch_id);
            for (size_t i = task_count - requests.size(); i < task_count; ++i) {
                ASSERT_EQ(batch.task_list[i].slice_list.size(), 1);
                EXPECT_EQ(
                    batch.task_list[i].slice_list[0]->ascend_direct.engine_id,
                    caller);
            }
            EXPECT_EQ(g_context, ContextForDevice(caller));
        }
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, BoundContextDeviceQueryFailureRejectsSubmit) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        const auto batch_id = transport->allocateBatchID(2);
        std::vector<Transport::TransferRequest> requests(2);
        for (auto& request : requests) {
            request.source = test_buffer_src_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        g_get_device_result = 1;
        const int context_calls = g_thread_get_context_call_count;
        const int device_calls = g_thread_get_device_call_count;
        ::testing::internal::CaptureStderr();
        const auto status = submitRoutingRequests(transport.get(), batch_id,
                                                  requests, task_entry);
        const auto log = ::testing::internal::GetCapturedStderr();
        g_get_device_result = ACL_ERROR_NONE;
        EXPECT_NE(log.find("aclrtGetDevice failed"), std::string::npos) << log;
        EXPECT_NE(log.find("mock acl error message"), std::string::npos) << log;
        if (status.ok()) {
            const auto result =
                waitForTransfer(transport.get(), batch_id, requests.size());
            EXPECT_TRUE(result.finished);
        }
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.code(), Status::Code::kContext);
        EXPECT_NE(status.message().find("aclrtGetDevice failed"),
                  std::string_view::npos);
        EXPECT_NE(status.message().find("mock acl error message"),
                  std::string_view::npos);
        EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
        EXPECT_EQ(g_thread_get_device_call_count - device_calls, 1);
        if (task_entry) {
            for (size_t i = 0; i < requests.size(); ++i) {
                Transport::TransferStatus task_status;
                ASSERT_TRUE(
                    transport->getTransferStatus(batch_id, i, task_status)
                        .ok());
                EXPECT_EQ(task_status.s, Transport::FAILED);
            }
        } else {
            EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
        }
        EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, EmbeddedSubmitSkipsCallerAclLookup) {
    for (bool task_entry : {false, true}) {
        auto transport = createTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(2);
        for (auto& request : requests) {
            request.source = test_buffer_src_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        const auto batch_id = transport->allocateBatchID(requests.size());
        g_get_context_result = 1;
        g_get_device_result = 1;
        const int context_calls = g_thread_get_context_call_count;
        const int device_calls = g_thread_get_device_call_count;
        const auto status = submitRoutingRequests(transport.get(), batch_id,
                                                  requests, task_entry);
        g_get_context_result = ACL_ERROR_NONE;
        g_get_device_result = ACL_ERROR_NONE;
        ASSERT_TRUE(status.ok());
        EXPECT_EQ(g_thread_get_context_call_count, context_calls);
        EXPECT_EQ(g_thread_get_device_call_count, device_calls);
        const auto result =
            waitForTransfer(transport.get(), batch_id, requests.size());
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, EmptySubmitHandlesMissingContext) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        const auto batch_id = transport->allocateBatchID(1);
        std::vector<Transport::TransferRequest> requests;
        EXPECT_TRUE(submitRoutingRequests(transport.get(), batch_id, requests,
                                          task_entry)
                        .ok());
        g_context = nullptr;
        const int device_calls = g_thread_get_device_call_count;
        EXPECT_FALSE(submitRoutingRequests(transport.get(), batch_id, requests,
                                           task_entry)
                         .ok());
        EXPECT_EQ(g_thread_get_device_call_count, device_calls);
        EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, RegisteredHostAllEnginesUsesEligibleEngine) {
    globalConfig().ascend_standalone_single_segment = true;
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 4);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        const auto result = runRemoteTransfer(transport.get(), test_buffer_src_,
                                              1, 0x10000, kTransferBufSize);
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
    });
    worker.join();
    std::lock_guard<std::mutex> lock(g_mutex);
    ASSERT_FALSE(g_transfer_devices.empty());
    EXPECT_GE(g_transfer_devices.back(), 0);
    EXPECT_LT(g_transfer_devices.back(), 4);
}

TEST_F(AscendDirectTransportTest, RegisteredHostBufferPoolNeedsNoDirectHandle) {
    setenv("MC_ASCEND_BUFFER_POOL", "4:8", 1);
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        const auto result = runRemoteTransfer(transport.get(), test_buffer_src_,
                                              1, 0x10000, kTransferBufSize);
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
    });
    worker.join();
    std::lock_guard<std::mutex> lock(g_mutex);
    ASSERT_FALSE(g_transfer_devices.empty());
    EXPECT_EQ(g_transfer_devices.back(), 3);
}

TEST_F(AscendDirectTransportTest, UnroutableBatchDoesNotPublishTasks) {
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    const auto batch_id = transport->allocateBatchID(1);
    Transport::TransferRequest request{};
    request.source = test_buffer_src_;
    request.length = kTransferBufSize;
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        EXPECT_FALSE(transport->submitTransfer(batch_id, {request}).ok());
    });
    worker.join();
    EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
    EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
}

TEST_F(AscendDirectTransportTest, UnroutablePublishedBatchFailsEveryTask) {
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    const auto batch_id = transport->allocateBatchID(2);
    auto& batch = Transport::toBatchDesc(batch_id);
    batch.task_list.resize(2);
    std::array<Transport::TransferRequest, 2> requests{};
    std::vector<Transport::TransferTask*> tasks;
    for (size_t i = 0; i < requests.size(); ++i) {
        requests[i].source = test_buffer_src_;
        requests[i].length = i == 0 ? kTransferBufSize : kRegisterMemSize + 1;
        batch.task_list[i].request = &requests[i];
        tasks.push_back(&batch.task_list[i]);
    }
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        EXPECT_FALSE(transport->submitTransferTask(tasks).ok());
    });
    worker.join();
    for (size_t i = 0; i < requests.size(); ++i) {
        Transport::TransferStatus status;
        ASSERT_TRUE(transport->getTransferStatus(batch_id, i, status).ok());
        EXPECT_EQ(status.s, Transport::FAILED);
    }
    EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
    EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
}

TEST_F(AscendDirectTransportTest, DummyReal_Memory_RegisterAndUnregister) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, DummyReal_Roce_LocalCopy_Success) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kEngineCount = 4;
    mock_acl::set_device_count(kEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager for dummy-real RoCE local copy test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runLocalCopy(transport.get(), test_buffer_src_,
                               test_buffer_dst_, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Local copy in dummy-real+RoCE mode (device 0) should succeed";
    EXPECT_TRUE(verifyTestData(kTransferBufSize));

    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest,
       DummyReal_Roce_SameHostSelectsDestBufferEngine) {
    globalConfig().ascend_agent_mode = true;
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    ContextManager::getInstance().finalize();
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:9000", "127.0.0.1:9100",
                                          "127.0.0.1:9200", "127.0.0.1:9300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "dummy_real_same_host",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:9200")
        << "Target engine follows dest buffer device_id, not local engine";

    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest,
       SameSegment_TwoDestBuffers_ConnectsEachEngine) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    ContextManager::getInstance().finalize();
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"10.0.0.1:5000", "10.0.0.1:5100",
                                          "10.0.0.1:5200", "10.0.0.1:5300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "two_dests", "10.0.0.1",
                                  endpoints, /*dest_device_id=*/1, 0x10000,
                                  kTransferBufSize);
    auto remote_desc = transport->meta()->getSegmentDescByID(1);
    ASSERT_NE(remote_desc, nullptr);
    TransferMetadata::BufferDesc second;
    second.name = "store";
    second.addr = 0x20000;
    second.length = kTransferBufSize;
    second.device_id = 2;
    remote_desc->buffers.push_back(second);

    auto batch_id = transport->allocateBatchID(2);
    ASSERT_NE(batch_id, 0);
    std::vector<Transport::TransferRequest> requests(2);
    requests[0].opcode = Transport::TransferRequest::WRITE;
    requests[0].source = test_buffer_src_;
    requests[0].target_id = 1;
    requests[0].target_offset = 0x10000;
    requests[0].length = kTransferBufSize;
    requests[1].opcode = Transport::TransferRequest::WRITE;
    requests[1].source = test_buffer_src_;
    requests[1].target_id = 1;
    requests[1].target_offset = 0x20000;
    requests[1].length = kTransferBufSize;
    ASSERT_TRUE(transport->submitTransfer(batch_id, requests).ok());
    auto result = waitForTransfer(transport.get(), batch_id, /*task_count=*/2);
    transport->freeBatchID(batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);

    auto targets = adxl_mock::get_connect_targets();
    EXPECT_NE(std::find(targets.begin(), targets.end(), "10.0.0.1:5100"),
              targets.end());
    EXPECT_NE(std::find(targets.begin(), targets.end(), "10.0.0.1:5200"),
              targets.end());

    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Memory registration tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Memory_RegisterAndUnregister) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, AsyncEnvironmentZeroDisablesTransfer) {
    TransferExecutorBase::InitParams params;
    unsetenv("ASCEND_USE_ASYNC_TRANSFER");
    TransferExecutorBase::ParseExecutorEnvIntoInitParams(params);
    EXPECT_FALSE(params.use_async_transfer);
    setenv("ASCEND_USE_ASYNC_TRANSFER", "1", 1);
    TransferExecutorBase::ParseExecutorEnvIntoInitParams(params);
    EXPECT_TRUE(params.use_async_transfer);
    setenv("ASCEND_USE_ASYNC_TRANSFER", "0", 1);
    TransferExecutorBase::ParseExecutorEnvIntoInitParams(params);
    EXPECT_FALSE(params.use_async_transfer);
    unsetenv("ASCEND_USE_ASYNC_TRANSFER");
}

TEST_F(AscendDirectTransportTest, Memory_UnregisterWithoutCallerContext) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    mock_acl::set_thread_context_bound(false);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 1);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterPassesLocalOnly) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    // remote_accessible=false is local_only=true on the HIXL MemDesc.
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", false, true),
              0);
    EXPECT_TRUE(adxl_mock::get_last_local_only());

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_FALSE(adxl_mock::get_last_local_only());
}

TEST_F(AscendDirectTransportTest, Memory_RegisterStampsBufferDeviceId) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    constexpr int32_t kStampDeviceId = 2;
    g_device_id = kStampDeviceId;
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    auto segment_desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    EXPECT_EQ(segment_desc->buffers.back().device_id, kStampDeviceId);
}

TEST_F(AscendDirectTransportTest, Memory_DeregisterRetriesOnlyFailedHandles) {
    SyncTransferExecutor executor(TransferExecutorBase::InitParams{});
    const auto first = reinterpret_cast<adxl::MemHandle>(uintptr_t{0x101});
    const auto second = reinterpret_cast<adxl::MemHandle>(uintptr_t{0x102});
    // The current registration path records one handle per address. Seed a
    // valid multi-handle record to exercise defensive cleanup without adding
    // the upstream multi-engine registration feature.
    TransferExecutorBaseTestPeer::seedRegistration(
        executor, test_buffer_src_, {{0, first}, {1, second}}, 2);
    adxl_mock::set_deregister_sequence(
        {adxl::SUCCESS, adxl::FAILED, adxl::SUCCESS});

    EXPECT_NE(executor.deregisterMem(test_buffer_src_), 0);
    EXPECT_EQ(executor.deregisterMem(test_buffer_src_), 0);
    EXPECT_EQ(adxl_mock::get_deregistered_mem_handles(),
              (std::vector<uintptr_t>{0x101, 0x102, 0x102}));
    EXPECT_EQ(executor.deregisterMem(test_buffer_src_), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 3);
}

TEST_F(AscendDirectTransportTest,
       Memory_DeregisterRetainsInvalidContextHandle) {
    SyncTransferExecutor executor(TransferExecutorBase::InitParams{});
    const auto handle = reinterpret_cast<adxl::MemHandle>(uintptr_t{0x103});
    TransferExecutorBaseTestPeer::seedRegistration(executor, test_buffer_src_,
                                                   {{0, handle}}, 0);

    EXPECT_NE(executor.deregisterMem(test_buffer_src_), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 0);
    TransferExecutorBaseTestPeer::restoreContext(executor);
    EXPECT_EQ(executor.deregisterMem(test_buffer_src_), 0);
    EXPECT_EQ(adxl_mock::get_deregistered_mem_handles(),
              (std::vector<uintptr_t>{0x103}));
}

TEST_F(AscendDirectTransportTest, Memory_RegisterFailureRollsBackMetadata) {
    adxl_mock::set_register_mem_result(adxl::FAILED);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    const size_t buffer_count_before = getLocalBufferCount(transport.get());
    EXPECT_NE(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), buffer_count_before);
}

TEST_F(AscendDirectTransportTest,
       Memory_RegisterDoesNotPublishBeforeRegistrationCompletes) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto before = getLocalBufferCount(transport.get());
    std::promise<void> entered, resume;
    auto entered_future = entered.get_future();
    auto resume_future = resume.get_future().share();
    g_register_mem_hook = [&] {
        entered.set_value();
        resume_future.wait();
    };
    auto result = std::async(std::launch::async, [&] {
        return transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                              "cpu:0", true, true);
    });
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_EQ(getLocalBufferCount(transport.get()), before);
    resume.set_value();
    EXPECT_EQ(result.get(), 0);
    g_register_mem_hook = {};
    EXPECT_EQ(getLocalBufferCount(transport.get()), before + 1);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterWithWildcardLocation) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    mock_acl::set_pointer_location(test_buffer_src_, ACL_MEM_LOCATION_TYPE_HOST,
                                   0);
    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "*", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterWithUnsupportedLocation) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "invalid_location", true, true),
              -1);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterWithDeviceLocation) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    mock_acl::set_pointer_location(buffer.get(), ACL_MEM_LOCATION_TYPE_DEVICE,
                                   0);

    EXPECT_EQ(transport->registerLocalMemory(buffer.get(), kRegisterMemSize,
                                             "*", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(buffer.get(), true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterRejectsUnalignedDeviceMem) {
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config":{"protocol_desc":"hccs:device"}})", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    // Mirrors a torch_npu caching-allocator sub-block 512 bytes past a 2 MiB
    // boundary, which HCCS cannot export for remote access.
    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    const size_t buffer_count_before = getLocalBufferCount(transport.get());
    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "npu:0", true, true),
              ERR_INVALID_ARGUMENT);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), buffer_count_before);
}

TEST_F(AscendDirectTransportTest,
       Memory_RegisterAllowsUnalignedLocalOnlyDeviceMem) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    // local_only memory is never exported over HCCS, so alignment is moot.
    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "npu:0", false, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(unaligned, true), 0);
}

TEST_F(AscendDirectTransportTest,
       Memory_RegisterAllowsUnalignedHostMemWithRemoteAccess) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(unaligned, true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_RoceAllowsUnalignedDeviceMem) {
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "npu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(unaligned, true), 0);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
}

TEST_F(AscendDirectTransportTest, Memory_registerLocalMemoryBatch_Success) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    std::vector<Transport::BufferEntry> buffers = {
        {test_buffer_src_, kRegisterMemSize},
        {test_buffer_dst_, kRegisterMemSize},
    };
    EXPECT_EQ(transport->registerLocalMemoryBatch(buffers, "cpu:0"), 0);

    std::vector<void*> addrs = {test_buffer_src_, test_buffer_dst_};
    EXPECT_EQ(transport->unregisterLocalMemoryBatch(addrs), 0);
}

TEST_F(AscendDirectTransportTest, Memory_unregisterLocalMemoryBatch_Success) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    std::vector<Transport::BufferEntry> buffers = {
        {test_buffer_src_, kRegisterMemSize},
    };
    ASSERT_EQ(transport->registerLocalMemoryBatch(buffers, "cpu:0"), 0);

    std::vector<void*> addrs = {test_buffer_src_};
    EXPECT_EQ(transport->unregisterLocalMemoryBatch(addrs), 0);
}

TEST_F(AscendDirectTransportTest,
       DummyReal_Roce_RegisterAndUnregisterUsePerEngineHandles) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kEngineCount = 4;
    mock_acl::set_device_count(kEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager for RoCE memory handle test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    void* store_buffer = ascend_allocate_memory(kRegisterMemSize, "ascend");
    ASSERT_NE(store_buffer, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(store_buffer, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 1);
    auto segment_desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    EXPECT_EQ(segment_desc->buffers.back().device_id, 0);

    ASSERT_EQ(transport->unregisterLocalMemory(store_buffer, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 1);

    auto registered_handles = adxl_mock::get_registered_mem_handles();
    auto deregistered_handles = adxl_mock::get_deregistered_mem_handles();
    std::sort(registered_handles.begin(), registered_handles.end());
    std::sort(deregistered_handles.begin(), deregistered_handles.end());
    EXPECT_EQ(deregistered_handles, registered_handles);

    ascend_free_memory("ascend", store_buffer);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Batch tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Batch_ExceedsCapacity) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);

    std::vector<Transport::TransferRequest> requests;
    for (int i = 0; i < 2; ++i) {
        Transport::TransferRequest req;
        req.opcode = Transport::TransferRequest::WRITE;
        req.source = test_buffer_src_;
        req.target_id = 0;
        req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
        req.length = kTransferBufSize;
        requests.push_back(req);
    }

    Status s = transport->submitTransfer(batch_id, requests);
    EXPECT_FALSE(s.ok());

    transport->freeBatchID(batch_id);
}

TEST_F(AscendDirectTransportTest, Batch_AllocateFree_Success) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0u);

    Status s = transport->freeBatchID(batch_id);
    EXPECT_TRUE(s.ok());
}

// -----------------------------------------------------------------------------
// Edge tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest,
       Edge_getTransferStatus_InvalidTaskId_ReturnsError) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0u);

    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);
    ASSERT_TRUE(transport->submitTransfer(batch_id, requests).ok());

    Transport::TransferStatus status{};
    Status s = transport->getTransferStatus(batch_id, 1, status);
    EXPECT_FALSE(s.ok())
        << "getTransferStatus with invalid task_id should fail";

    auto result = waitForTransfer(transport.get(), batch_id);
    ASSERT_TRUE(result.finished);
    transport->freeBatchID(batch_id);
}

// -----------------------------------------------------------------------------
// Local copy tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, LocalCopy_Sync_aclrtMemcpyFailure) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    mock_acl::set_memcpy_result(ACL_ERROR_RT_DEVICE_TASK_ABORT);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);

    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);

    Status s = transport->submitTransfer(batch_id, requests);
    EXPECT_TRUE(s.ok());

    auto result = waitForTransfer(transport.get(), batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to ACL memcpy failure";
    EXPECT_EQ(result.status.transferred_bytes, 0)
        << "Transferred bytes should be 0 on failure";
    EXPECT_FALSE(verifyTestData(kTransferBufSize))
        << "Destination should not match source on failure";

    mock_acl::set_memcpy_result(ACL_ERROR_NONE);
    transport->freeBatchID(batch_id);
}

TEST_F(AscendDirectTransportTest, LocalCopy_Async_MemcpyFailure) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    mock_acl::set_pointer_location(test_buffer_src_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);
    mock_acl::set_pointer_location(test_buffer_dst_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);

    mock_acl::set_memcpy_async_result(ACL_ERROR_RT_DEVICE_TASK_ABORT);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);

    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);

    Status s = transport->submitTransfer(batch_id, requests);
    EXPECT_TRUE(s.ok());

    auto result = waitForTransfer(transport.get(), batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to ACL async memcpy failure";
    EXPECT_EQ(result.status.transferred_bytes, 0)
        << "Transferred bytes should be 0 on failure";
    EXPECT_FALSE(verifyTestData(kTransferBufSize))
        << "Destination should not match source on failure";

    mock_acl::set_memcpy_async_result(ACL_ERROR_NONE);
    transport->freeBatchID(batch_id);
}

class AscendDirectParallelLocalCopyTest : public AscendDirectTransportTest {
   protected:
    static constexpr size_t kSliceCount = 500;
    static constexpr size_t kSliceSize = 8;
    static constexpr size_t kCopyBytes = kSliceCount * kSliceSize;

    // Copies kSliceCount host slices to device memory in one batch, which is
    // the shape a store batch put produces for a single target.
    TransferWaitResult runHostToDeviceSlices(AscendDirectTransport* transport) {
        mock_acl::set_pointer_location(test_buffer_src_,
                                       ACL_MEM_LOCATION_TYPE_HOST, 0);
        mock_acl::set_pointer_location(test_buffer_dst_,
                                       ACL_MEM_LOCATION_TYPE_DEVICE, 0);
        initTestData(kCopyBytes);

        auto batch_id = transport->allocateBatchID(kSliceCount);
        EXPECT_NE(batch_id, 0);
        std::vector<Transport::TransferRequest> requests;
        for (size_t i = 0; i < kSliceCount; ++i) {
            Transport::TransferRequest req;
            req.opcode = Transport::TransferRequest::WRITE;
            req.source = test_buffer_src_ + i * kSliceSize;
            req.target_id = 0;
            req.target_offset =
                reinterpret_cast<uint64_t>(test_buffer_dst_ + i * kSliceSize);
            req.length = kSliceSize;
            requests.push_back(req);
        }
        EXPECT_TRUE(transport->submitTransfer(batch_id, requests).ok());
        auto result = waitForTransfer(transport, batch_id, kSliceCount);
        transport->freeBatchID(batch_id);
        return result;
    }
};

TEST_F(AscendDirectParallelLocalCopyTest, AsyncCopyUsesSixStreams) {
    const int streams_before = mock_acl::stream_create_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);

    auto result = runHostToDeviceSlices(transport.get());
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_TRUE(verifyTestData(kCopyBytes));
    EXPECT_EQ(mock_acl::memcpy_async_call_count(),
              static_cast<int>(kSliceCount));
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);
    const auto thread_names = mock_acl::memcpy_async_thread_names();
    ASSERT_EQ(thread_names.size(), kSliceCount);
    for (const auto& name : thread_names) {
        EXPECT_EQ(name.compare(0, 7, "mc-cpy-"), 0)
            << "aclrtMemcpyAsync ran on " << name;
    }
}

TEST_F(AscendDirectParallelLocalCopyTest, MultiDeviceDefersPerDeviceStreams) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize());

    const int streams_before = mock_acl::stream_create_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before);

    ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
    auto first = runHostToDeviceSlices(transport.get());
    ASSERT_TRUE(first.finished);
    EXPECT_FALSE(first.failed);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);

    // A copy on another engine creates that engine's streams as well; the
    // engines that are still unused keep none.
    ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
    // Source registration now selects the local engine, not caller TLS.
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    auto second = runHostToDeviceSlices(transport.get(), true, second_dst);
    ASSERT_TRUE(second.finished);
    EXPECT_FALSE(second.failed);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 12);

    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Remote transfer tests (sync and async)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Sync_LogsOriginalErrorBeforeDisconnect) {
    adxl_mock::set_transfer_result(adxl::FAILED);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    testing::internal::CaptureStderr();
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    const std::string logs = testing::internal::GetCapturedStderr();
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_GT(adxl_mock::get_disconnect_count(), 0);

    const size_t begin = logs.find("ADXL TransferSync failed,");
    ASSERT_NE(begin, std::string::npos);
    const std::string attempt_log =
        logs.substr(begin, logs.find('\n', begin) - begin);
    EXPECT_NE(attempt_log.find("errmsg=mock transfer failure"),
              std::string::npos);
    EXPECT_EQ(attempt_log.find("mock disconnect error"), std::string::npos);
    EXPECT_NE(attempt_log.find("status=" +
                               std::to_string(static_cast<int>(adxl::FAILED))),
              std::string::npos);
    EXPECT_NE(attempt_log.find("engine_idx=0"), std::string::npos);
    EXPECT_NE(attempt_log.find("target=192.168.1.100:30000"),
              std::string::npos);
    EXPECT_NE(attempt_log.find("slices=1"), std::string::npos);
    EXPECT_NE(attempt_log.find("bytes=4096"), std::string::npos);
    EXPECT_NE(attempt_log.find("timeout_ms="), std::string::npos);
    EXPECT_NE(attempt_log.find("elapsed_ms="), std::string::npos);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Sync_TransferFailure) {
    adxl_mock::set_transfer_result(adxl::FAILED);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to ADXL failure";
    EXPECT_GT(adxl_mock::get_transfer_count(), 0)
        << "ADXL transfer should have been called";
    EXPECT_EQ(test_buffer_dst_[0], static_cast<char>(0))
        << "Destination buffer should not be modified on transfer failure";
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Sync_ConnectTimeout) {
    adxl_mock::set_connect_result(adxl::TIMEOUT);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to connection timeout";
    EXPECT_EQ(result.status.transferred_bytes, 0)
        << "Transferred bytes should be 0 on connection failure";
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Sync_Success) {
    adxl_mock::set_transfer_result(adxl::SUCCESS);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed) << "Remote transfer should not fail";
    EXPECT_GT(adxl_mock::get_transfer_count(), 0)
        << "ADXL transfer should have been called";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Sync_RetryAfterMetadataRefresh_Success) {
    constexpr int kRemotePort = 43000;
    const RemoteSegmentSetup remote_setup = {1, "127.0.0.1:43000", "127.0.0.1",
                                             kRemotePort};
    auto remote_metadata = startRemoteMetadataServer(remote_setup);
    ASSERT_NE(remote_metadata, nullptr);

    adxl_mock::set_transfer_sequence({adxl::FAILED, adxl::SUCCESS});

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(), remote_setup);

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Retry after metadata refresh should succeed";
    EXPECT_EQ(adxl_mock::get_transfer_count(), 2);
    EXPECT_EQ(adxl_mock::get_connect_count(), 2);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Sync_TimeoutDoesNotRetryOrPoisonNextSlice) {
    const RemoteSegmentSetup remote_setup = {1, "127.0.0.1:43002", "127.0.0.1",
                                             43002};
    auto remote_metadata = startRemoteMetadataServer(remote_setup);
    ASSERT_NE(remote_metadata, nullptr);
    adxl_mock::set_transfer_sequence({adxl::TIMEOUT, adxl::SUCCESS});
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(), remote_setup);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(result.status.s, Transport::TIMEOUT);
    EXPECT_EQ(adxl_mock::get_transfer_count(), 1);

    // Cached slices must clear the old uncertainty before a fresh submission.
    adxl_mock::set_transfer_result(adxl::SUCCESS);
    auto next = runRemoteTransfer(transport.get(), test_buffer_src_, 1, 0x10000,
                                  kTransferBufSize);
    ASSERT_TRUE(next.finished);
    EXPECT_FALSE(next.failed);
    EXPECT_EQ(next.status.s, Transport::COMPLETED);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Async_Success) {
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::COMPLETED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed) << "Async remote transfer should not fail";
    EXPECT_GT(adxl_mock::get_transfer_async_count(), 0)
        << "ADXL TransferAsync should have been called";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_RetryAfterMetadataRefresh_Success) {
    constexpr int kRemotePort = 43001;
    const RemoteSegmentSetup remote_setup = {1, "127.0.0.1:43001", "127.0.0.1",
                                             kRemotePort};
    auto remote_metadata = startRemoteMetadataServer(remote_setup);
    ASSERT_NE(remote_metadata, nullptr);

    adxl_mock::set_transfer_async_sequence({adxl::FAILED, adxl::SUCCESS});
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::COMPLETED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(), remote_setup);

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed) << "Async retry after metadata refresh should "
                                   "succeed";
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), 2);
    EXPECT_EQ(adxl_mock::get_connect_count(), 2);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Async_TransferFailure) {
    adxl_mock::set_transfer_async_result(adxl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to TransferAsync failure";
    EXPECT_EQ(test_buffer_dst_[0], static_cast<char>(0))
        << "Destination buffer should not be modified on transfer failure";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_GetTransferStatusFailure) {
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to GetTransferStatus failure";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_GetStatusFailureWithoutAclErrorMessage) {
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::FAILED);
    g_null_recent_error = true;

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});
    initTestData(kTransferBufSize);
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_FailedStatusWithoutAclErrorMessage) {
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::FAILED);
    g_null_recent_error = true;

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});
    initTestData(kTransferBufSize);
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Async_TransferTimeout) {
    setenv("ASCEND_TRANSFER_TIMEOUT", "100", 1);
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::WAITING);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed) << "Transfer should have failed due to timeout "
                                  "(GetTransferStatus stays WAITING)";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Sync_FailureWithAutoConnect_SkipsDisconnect) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    adxl_mock::set_transfer_result(adxl::FAILED);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_SubmitFailureWithAutoConnect_SkipsDisconnect) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    adxl_mock::set_transfer_async_result(adxl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_GetStatusFailureWithAutoConnect_SkipsDisconnect) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_TimeoutWithAutoConnect_StillDisconnects) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    setenv("ASCEND_TRANSFER_TIMEOUT", "100", 1);
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::WAITING);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

// -----------------------------------------------------------------------------
// Standalone mode tests (non-dummy-real, non-fabric-mem)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest,
       Standalone_RemoteHost_SelectsDestBufferEngine) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 2;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"10.0.0.1:5000", "10.0.0.1:5100",
                                          "10.0.0.1:5200", "10.0.0.1:5300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "remote_host",
                                  "10.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "10.0.0.1:5200");
}

TEST_F(AscendDirectTransportTest, Standalone_SameHost_SelectsDestBufferEngine) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:6000", "127.0.0.1:6100",
                                          "127.0.0.1:6200", "127.0.0.1:6300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "same_host_process",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:6200")
        << "Same-host transfers must not apply a +1 engine offset";
}

TEST_F(AscendDirectTransportTest,
       Standalone_MissingDestBuffer_UsesFrontEndpoint) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 3;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:7000", "127.0.0.1:7100",
                                          "127.0.0.1:7200", "127.0.0.1:7300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "same_host_wrap",
                                  "127.0.0.1", endpoints);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:7000");
}

TEST_F(AscendDirectTransportTest,
       Standalone_SingleEndpoint_IgnoresDestDeviceId) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 3;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:7400"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "single_endpoint",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:7400")
        << "A single remote endpoint is used as-is, even when dest "
           "buffer device_id is not 0";
}

TEST_F(AscendDirectTransportTest,
       Standalone_FabricMem_SameHostSelectsDestBufferEngine) {
    // Fabric mem is a Store-TE feature, so the TE must be store-init for the
    // transport to capture use_fabric_mem_=true.
    globalConfig().ascend_agent_mode = false;
    globalConfig().ascend_store_te_init = true;
    globalConfig().ascend_use_fabric_mem = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:8000", "127.0.0.1:8100",
                                          "127.0.0.1:8200", "127.0.0.1:8300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "fabric_same_host",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:8200")
        << "Fabric-mem target engine follows dest buffer device_id";

    globalConfig().ascend_use_fabric_mem = false;
    globalConfig().ascend_store_te_init = false;
}

// A non-Store (e.g. P2P/HCCS) TE must NOT inherit a Store TE's fabric flag that
// leaked into the process-global config: with ascend_use_fabric_mem=true but
// ascend_store_te_init=false, the transport must capture use_fabric_mem_=false.
// Routing still follows dest buffer device_id (no same-host offset).
TEST_F(AscendDirectTransportTest,
       Standalone_FabricFlagWithoutStoreTe_DoesNotInheritFabric) {
    globalConfig().ascend_agent_mode = false;
    globalConfig().ascend_store_te_init = false;
    globalConfig().ascend_use_fabric_mem = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:9000", "127.0.0.1:9100",
                                          "127.0.0.1:9200", "127.0.0.1:9300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "p2p_no_fabric",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:9200")
        << "Non-Store TE still routes by dest buffer device_id";

    globalConfig().ascend_use_fabric_mem = false;
}

// -----------------------------------------------------------------------------
// Roce mode detection (HCCL_INTRA_ROCE_ENABLE / ASCEND_GLOBAL_RESOURCE_CONFIG)
// -----------------------------------------------------------------------------

TEST(FabricMemBestEffortAllocTest, PercentileLadderFindsFeasibleSize) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTargetGiB = 40;
    constexpr size_t kMaxOkGiB = 35;
    constexpr size_t kExpectGiB = 32;  // 80% of 40GiB after 100%/90% fail
    constexpr size_t kTarget = kTargetGiB * kGiB;
    mock_acl::set_malloc_physical_max_success(kMaxOkGiB * kGiB);

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTarget, "ascend", &actual);
    ASSERT_NE(ptr, nullptr);
    if (&adxl::AdxlEngine::MallocMem == nullptr) {
        EXPECT_EQ(actual, kExpectGiB * kGiB);
        EXPECT_GT(mock_acl::malloc_physical_call_count(), 1);
    } else {
        // AdxlEngine::MallocMem is linked in this CANN build, so the VMM
        // mock percentile ladder is unused. Still require a feasible step-down.
        EXPECT_LT(actual, kTarget);
        EXPECT_GE(actual, kTarget / 2);
    }

    ascend_free_memory("ascend", ptr);
    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

TEST(FabricMemBestEffortAllocTest, BelowFiftyPercentReturnsNull) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTargetGiB = 40;
    constexpr size_t kMaxOkGiB = 15;  // below 50% of 40GiB (=20GiB)
    mock_acl::set_malloc_physical_max_success(kMaxOkGiB * kGiB);

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTargetGiB * kGiB, "ascend",
                                                   &actual);
    EXPECT_EQ(ptr, nullptr);
    EXPECT_EQ(actual, 0);

    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

// 2.1 GiB target: 50% = 1.05 GiB. Align-down of lower percentiles yields 1 GiB
// (< 50%), which must be rejected even if physical alloc of 1 GiB would
// succeed.
TEST(FabricMemBestEffortAllocTest, AlignDownBelowMinPercentIsRejected) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTarget = (2 * kGiB) + (kGiB / 10);  // 2.1 GiB
    mock_acl::set_malloc_physical_max_success(kGiB);  // 1 GiB ok, 2 GiB fails

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTarget, "ascend", &actual);
    EXPECT_EQ(ptr, nullptr);
    EXPECT_EQ(actual, 0);

    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

TEST(FabricMemBestEffortAllocTest, FullTargetFirstSuccess) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTargetGiB = 40;
    constexpr size_t kTarget = kTargetGiB * kGiB;
    // Physical alloc is tried up to 3 attribute tiers per size.
    constexpr int kMaxPhysicalTiersPerSize = 3;
    mock_acl::set_malloc_physical_max_success(0);  // unlimited

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTarget, "ascend", &actual);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(actual, kTarget);  // 100% first
    EXPECT_LE(mock_acl::malloc_physical_call_count(), kMaxPhysicalTiersPerSize);

    ascend_free_memory("ascend", ptr);
    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

namespace {
int32_t CurrentAclDevice() {
    int32_t device_id = -1;
    EXPECT_EQ(aclrtGetDevice(&device_id), ACL_ERROR_NONE);
    return device_id;
}

int g_host_alloc_calls = 0;

void* CountingHostAlloc(size_t size, size_t alignment, bool defer) {
    (void)alignment;
    (void)defer;
    ++g_host_alloc_calls;
    void* ptr = nullptr;
    EXPECT_EQ(aclrtMallocHost(&ptr, size), ACL_ERROR_NONE);
    return ptr;
}

void* NullHostAlloc(size_t, size_t, bool) { return nullptr; }

struct AgentAllocEnv {
    explicit AgentAllocEnv(int device_count) {
        mock_acl::reset();
        g_host_alloc_calls = 0;
        globalConfig().ascend_agent_mode = true;
        globalConfig().ascend_use_fabric_mem = false;
        mock_acl::set_device_count(device_count);
        ContextManager::getInstance().finalize();
        EXPECT_TRUE(ContextManager::getInstance().initialize());
    }
    ~AgentAllocEnv() {
        ContextManager::getInstance().finalize();
        globalConfig().ascend_agent_mode = false;
        globalConfig().ascend_use_fabric_mem = false;
        mock_acl::reset();
    }
};
}  // namespace

TEST(AgentModeAllocTest, ConsecutiveStoreAllocsRotateDevices) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kAllocSize = 4096;
    AgentAllocEnv env(kDeviceCount);

    int first = -1;
    for (int i = 0; i < kDeviceCount; ++i) {
        size_t actual = 0;
        void* ptr =
            ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
        ASSERT_NE(ptr, nullptr);
        EXPECT_EQ(actual, kAllocSize);
        if (i == 0) {
            first = CurrentAclDevice();
            ASSERT_GE(first, 0);
            ASSERT_LT(first, kDeviceCount);
        } else {
            EXPECT_EQ(CurrentAclDevice(), (first + i) % kDeviceCount);
        }
        ascend_free_memory("ascend", ptr);
    }

    size_t actual = 0;
    void* wrap =
        ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
    ASSERT_NE(wrap, nullptr);
    EXPECT_EQ(CurrentAclDevice(), first);
    ascend_free_memory("ascend", wrap);
}

TEST(AgentModeAllocTest, HostAllocRotatesDevices) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kAllocSize = 4096;
    AgentAllocEnv env(kDeviceCount);

    int first = -1;
    for (int i = 0; i < kDeviceCount; ++i) {
        size_t actual = 0;
        void* ptr = ascend_allocate_memory_best_effort(
            kAllocSize, "ascend", &actual, CountingHostAlloc, kAllocSize,
            false);
        ASSERT_NE(ptr, nullptr);
        EXPECT_EQ(actual, kAllocSize);
        if (i == 0) {
            first = CurrentAclDevice();
            ASSERT_GE(first, 0);
            ASSERT_LT(first, kDeviceCount);
        } else {
            EXPECT_EQ(CurrentAclDevice(), (first + i) % kDeviceCount);
        }
        ascend_free_memory("ascend", ptr);
    }
    EXPECT_EQ(g_host_alloc_calls, kDeviceCount);
}

TEST(AgentModeAllocTest, FabricMemIgnoresHostAlloc) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);
    globalConfig().ascend_use_fabric_mem = true;
    mock_acl::set_malloc_physical_max_success(0);

    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(
        kGiB, "ascend", &actual, CountingHostAlloc, kGiB, false);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(g_host_alloc_calls, 0) << "fabric_mem must not call host_alloc";
    EXPECT_GT(actual, 0);
    ascend_free_memory("ascend", ptr);
}

TEST(AgentModeAllocTest, FailedHostAllocDoesNotConsumeSlot) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kAllocSize = 4096;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* marker =
        ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
    ASSERT_NE(marker, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", marker);

    actual = 0;
    void* failed = ascend_allocate_memory_best_effort(
        kAllocSize, "ascend", &actual, NullHostAlloc, kAllocSize, false);
    EXPECT_EQ(failed, nullptr);
    EXPECT_EQ(actual, 0);

    actual = 0;
    void* ok =
        ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
    ASSERT_NE(ok, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount);
    ascend_free_memory("ascend", ok);
}

TEST(AgentModeAllocTest, DirectVmmDoesNotRotateSequencer) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* first = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(first, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", first);

    void* vmm = ascend_allocate_vmm_memory_direct(kGiB);
    ASSERT_NE(vmm, nullptr);

    actual = 0;
    void* second = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount)
        << "direct VMM must not consume the agent alloc sequencer";

    ascend_free_memory("ascend", second);
    ascend_free_memory("ascend", vmm);
}

TEST(AgentModeAllocTest, FailedBestEffortProbesDoNotSkipDevice) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* marker = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(marker, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", marker);

    globalConfig().ascend_use_fabric_mem = true;
    mock_acl::set_malloc_physical_max_success(35 * kGiB);
    actual = 0;
    void* first =
        ascend_allocate_memory_best_effort(40 * kGiB, "ascend", &actual);
    ASSERT_NE(first, nullptr);
    EXPECT_GT(actual, 0);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount)
        << "failed 100%/90% probes must not consume a device slot";
    ascend_free_memory("ascend", first);

    actual = 0;
    void* second = ascend_allocate_memory_best_effort(kGiB, "ascend", &actual);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 2) % kDeviceCount);
    ascend_free_memory("ascend", second);
}

TEST(AgentModeAllocTest, EntireBestEffortFailureDoesNotConsumeSlot) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* marker = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(marker, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", marker);

    globalConfig().ascend_use_fabric_mem = true;
    mock_acl::set_malloc_physical_max_success(15 * kGiB);
    actual = 0;
    void* failed =
        ascend_allocate_memory_best_effort(40 * kGiB, "ascend", &actual);
    EXPECT_EQ(failed, nullptr);
    EXPECT_EQ(actual, 0);

    mock_acl::set_malloc_physical_max_success(0);
    actual = 0;
    void* ok = ascend_allocate_memory_best_effort(kGiB, "ascend", &actual);
    ASSERT_NE(ok, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount);
    ascend_free_memory("ascend", ok);
}

struct BoundRunnerGuard {
    const void* owner = nullptr;
    ~BoundRunnerGuard() {
        ClearPerDeviceBoundAffinityRunners(owner);
        ClearBoundAffinityRunner(owner);
    }
};

TEST(BoundAffinityRunnerTest, DeviceTaskRunsOnThatDevicePool) {
    auto pool0 = std::make_unique<AscendThreadPool>(1, "t0-");
    auto pool1 = std::make_unique<AscendThreadPool>(1, "t1-");
    BoundRunnerGuard guard{pool0.get()};
    int which = -1;
    std::vector<std::function<void(std::function<void()>)>> runners;
    runners.push_back([raw = pool0.get(), &which](std::function<void()> task) {
        raw->enqueue([&which, task = std::move(task)] {
            which = 0;
            task();
        });
    });
    runners.push_back([raw = pool1.get(), &which](std::function<void()> task) {
        raw->enqueue([&which, task = std::move(task)] {
            which = 1;
            task();
        });
    });
    SetPerDeviceBoundAffinityRunners(guard.owner, std::move(runners));

    which = -1;
    RunOnDeviceBoundAffinityThread(0, [] {});
    EXPECT_EQ(which, 0);
    which = -1;
    RunOnDeviceBoundAffinityThread(1, [] {});
    EXPECT_EQ(which, 1);

    ClearPerDeviceBoundAffinityRunners(guard.owner);
    which = -1;
    RunOnDeviceBoundAffinityThread(1, [&which] { which = 7; });
    EXPECT_EQ(which, 7);
}

TEST(BoundAffinityRunnerTest, MissingDeviceUsesSharedRunner) {
    auto shared = std::make_unique<AscendThreadPool>(1, "sh-");
    auto device = std::make_unique<AscendThreadPool>(1, "dv-");
    int which = -1;
    BoundRunnerGuard guard{shared.get()};
    SetBoundAffinityRunner(
        guard.owner, [raw = shared.get(), &which](std::function<void()> task) {
            raw->enqueue([&which, task = std::move(task)] {
                which = 0;
                task();
            });
        });
    std::vector<std::function<void(std::function<void()>)>> runners;
    runners.push_back([raw = device.get(), &which](std::function<void()> task) {
        raw->enqueue([&which, task = std::move(task)] {
            which = 1;
            task();
        });
    });
    SetPerDeviceBoundAffinityRunners(guard.owner, std::move(runners));

    which = -1;
    RunOnDeviceBoundAffinityThread(0, [] {});
    EXPECT_EQ(which, 1);
    which = -1;
    RunOnDeviceBoundAffinityThread(3, [] {});
    EXPECT_EQ(which, 0);
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_StringRoceDesc) {
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:device"})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_ArrayRoceDesc) {
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":["hccs:device","roce:host"]})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_RoceHostString) {
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:host"})"));
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{"protocol_desc":"roce:host"}})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_RoceDeviceIsNotHost) {
    EXPECT_FALSE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:device"})"));
    EXPECT_FALSE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":["hccs:device","roce:device"]})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_ArrayContainsRoceHost) {
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":["hccs:device","roce:host"]})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_NonRoceDesc) {
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"hccs:device"})"));
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.listen_port":26666})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_NestedRoceDesc) {
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{"protocol_desc":"roce:device"}})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_InvalidJson) {
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig("{not json"));
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        R"("comm_resource_config.protocol_desc":"roce:device")"));
}

TEST(RoceModeDetectionTest, IsRoceModeEnabled_FromGlobalResourceConfig) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config.protocol_desc":"roce:device"})", 1);
    EXPECT_TRUE(IsRoceModeEnabled());
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
}

TEST(RoceModeDetectionTest, IsRoceModeEnabled_FromHcclEnv) {
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    EXPECT_TRUE(IsRoceModeEnabled());
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
}

// -----------------------------------------------------------------------------
// Store vs P2P protocol split via a single ASCEND_GLOBAL_RESOURCE_CONFIG:
// top-level = default (P2P, e.g. HCCS), optional "store" sub-object overrides
// it for a Store-init TE (e.g. RoCE). Resolution is gated on
// ascend_store_te_init.
// -----------------------------------------------------------------------------

namespace {
// Top-level default = HCCS (P2P), "store" override = RoCE (Store).
constexpr const char* kDualProtocolConfig =
    R"({"comm_resource_config":{"protocol_desc":"hccs:device"},)"
    R"("store":{"comm_resource_config":{"protocol_desc":"roce:device"}}})";

struct StoreTeInitScope {
    explicit StoreTeInitScope(bool v) {
        globalConfig().ascend_store_te_init = v;
    }
    ~StoreTeInitScope() { globalConfig().ascend_store_te_init = false; }
};
}  // namespace

TEST(StoreResourceConfigSplitTest, NoStoreKey_PassthroughVerbatimBothRoles) {
    const char* cfg =
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"}})";
    {
        StoreTeInitScope store(true);
        EXPECT_EQ(ResolveAscendGlobalResourceConfig(cfg), std::string(cfg));
    }
    {
        StoreTeInitScope store(false);
        EXPECT_EQ(ResolveAscendGlobalResourceConfig(cfg), std::string(cfg));
    }
}

TEST(StoreResourceConfigSplitTest, EmptyOrNull_ReturnsEmpty) {
    StoreTeInitScope store(true);
    EXPECT_TRUE(ResolveAscendGlobalResourceConfig(nullptr).empty());
    EXPECT_TRUE(ResolveAscendGlobalResourceConfig("").empty());
}

TEST(StoreResourceConfigSplitTest, StoreRole_SelectsStoreSubtreeRoce) {
    StoreTeInitScope store(true);
    std::string resolved =
        ResolveAscendGlobalResourceConfig(kDualProtocolConfig);
    // Store TE gets the "store" subtree (RoCE), with the "store" key stripped.
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(resolved.c_str()));
    EXPECT_EQ(resolved.find("hccs"), std::string::npos);
    EXPECT_EQ(resolved.find("\"store\""), std::string::npos);
}

TEST(StoreResourceConfigSplitTest, DefaultRole_StripsStoreKeyHccs) {
    StoreTeInitScope store(false);
    std::string resolved =
        ResolveAscendGlobalResourceConfig(kDualProtocolConfig);
    // P2P/default TE gets the top-level (HCCS) with the "store" key removed.
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(resolved.c_str()));
    EXPECT_NE(resolved.find("hccs"), std::string::npos);
    EXPECT_EQ(resolved.find("roce"), std::string::npos);
    EXPECT_EQ(resolved.find("\"store\""), std::string::npos);
}

TEST(StoreResourceConfigSplitTest,
     StoreRoleMissingStoreKey_FallsBackToDefault) {
    const char* cfg =
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"}})";
    StoreTeInitScope store(true);
    // No "store" key -> store TE falls back to the (verbatim) default config.
    EXPECT_EQ(ResolveAscendGlobalResourceConfig(cfg), std::string(cfg));
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        ResolveAscendGlobalResourceConfig(cfg).c_str()));
}

TEST(StoreResourceConfigSplitTest, RoceHostInStoreSubtreeStillMatches) {
    // Host memory is allocated after ascend_store_te_init is cleared, so the
    // raw env has to match a roce:host entry in the store subtree.
    constexpr const char* cfg =
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"},)"
        R"("store":{"comm_resource_config":{"protocol_desc":"roce:host"}}})";
    StoreTeInitScope store(false);
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(cfg));
    const std::string resolved = ResolveAscendGlobalResourceConfig(cfg);
    EXPECT_FALSE(
        HasRoceHostProtocolDescInGlobalResourceConfig(resolved.c_str()));
}

// The headline case: one env var, Store TE -> RoCE, P2P TE -> HCCS.
TEST(StoreResourceConfigSplitTest, IsRoceModeEnabled_StoreRoceP2pHccs) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG", kDualProtocolConfig, 1);
    {
        StoreTeInitScope store(true);
        EXPECT_TRUE(IsRoceModeEnabled()) << "Store TE should resolve to RoCE";
    }
    {
        StoreTeInitScope store(false);
        EXPECT_FALSE(IsRoceModeEnabled()) << "P2P TE should resolve to HCCS";
    }
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
}

// -----------------------------------------------------------------------------
// Inject MC_CUSTOM_TOPO_JSON as comm_resource_config.nic_topo_path when the
// HIXL global resource config leaves nic_topo_path empty (Host RoCE endpoint
// auto-generation fallback).
// -----------------------------------------------------------------------------

namespace {
struct CustomTopoJsonScope {
    explicit CustomTopoJsonScope(const char* value) {
        if (value == nullptr) {
            unsetenv("MC_CUSTOM_TOPO_JSON");
        } else {
            setenv("MC_CUSTOM_TOPO_JSON", value, 1);
        }
    }
    ~CustomTopoJsonScope() { unsetenv("MC_CUSTOM_TOPO_JSON"); }
};
}  // namespace

TEST(InjectNicTopoPathTest, NoCustomTopoJson_ConfigUnchanged) {
    CustomTopoJsonScope env(nullptr);
    const std::string cfg =
        R"({"comm_resource_config":{"protocol_desc":"roce:host"}})";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

TEST(InjectNicTopoPathTest, EmptyConfig_CreatesConfigWithFlatKey) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe("");
    EXPECT_NE(out.find("comm_resource_config.nic_topo_path"),
              std::string::npos);
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
}

TEST(InjectNicTopoPathTest, EmptyNicTopoPath_IsInjected) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe(
        R"({"comm_resource_config.nic_topo_path":""})");
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
}

TEST(InjectNicTopoPathTest, FlatNicTopoPath_NotOverwritten) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string cfg =
        R"({"comm_resource_config.nic_topo_path":"/explicit.json"})";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

TEST(InjectNicTopoPathTest, NestedNicTopoPath_NotOverwritten) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string cfg =
        R"({"comm_resource_config":{"nic_topo_path":"/explicit.json"}})";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

TEST(InjectNicTopoPathTest, ProtocolDescPreservedWhenInjected) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe(
        R"({"comm_resource_config":{"protocol_desc":"roce:host"}})");
    EXPECT_NE(out.find("roce:host"), std::string::npos);
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
    // A nested comm_resource_config already exists: inject nested, not flat.
    EXPECT_EQ(out.find("comm_resource_config.nic_topo_path"),
              std::string::npos);
}

TEST(InjectNicTopoPathTest, NestedCommResourceConfigInjectsNestedDropsFlat) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe(
        R"({"comm_resource_config":{"protocol_desc":"roce:host"},)"
        R"("comm_resource_config.nic_topo_path":""})");
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
    EXPECT_EQ(out.find("comm_resource_config.nic_topo_path"), std::string::npos)
        << "the flat key must be dropped once the nested object is used";
}

TEST(InjectNicTopoPathTest, InvalidJson_Unchanged) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string cfg = "{not json";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

// End-to-end: MC_CUSTOM_TOPO_JSON is injected regardless of the transport
// scenario (HIXL decides whether to consume nic_topo_path).
TEST_F(AscendDirectTransportTest, GlobalResourceConfig_InjectsCustomTopoJson) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    setenv("MC_CUSTOM_TOPO_JSON", "/etc/mooncake/nic_topo.json", 1);
    mock_acl::set_device_count(1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    auto it = opts.find("GlobalResourceConfig");
    ASSERT_NE(it, opts.end());
    EXPECT_NE(it->second.find("/etc/mooncake/nic_topo.json"),
              std::string::npos);
    unsetenv("MC_CUSTOM_TOPO_JSON");
}

TEST_F(AscendDirectTransportTest,
       GlobalResourceConfig_NoInjectWithoutCustomTopoJson) {
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    unsetenv("MC_CUSTOM_TOPO_JSON");
    mock_acl::set_device_count(1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    EXPECT_EQ(opts.find("GlobalResourceConfig"), opts.end())
        << "GlobalResourceConfig must stay unset when nothing is configured";
}

// -----------------------------------------------------------------------------
// Client-Server mode requires an explicit ASCEND_LOCAL_COMM_RES version 1.3.
// A capability probe alone must not change the default transport mode.
// -----------------------------------------------------------------------------

class ClientServerModeTest : public AscendDirectTransportTest {
   protected:
    void SetUp() override {
        AscendDirectTransportTest::SetUp();
        unsetenv("ASCEND_LOCAL_COMM_RES");
        unsetenv("ASCEND_BUFFER_POOL");
        unsetenv("ASCEND_STORE_BUFFER_POOL");
    }
    void TearDown() override {
        unsetenv("ASCEND_LOCAL_COMM_RES");
        unsetenv("ASCEND_BUFFER_POOL");
        unsetenv("ASCEND_STORE_BUFFER_POOL");
        AscendDirectTransportTest::TearDown();
    }
};

TEST_F(ClientServerModeTest, SupportedCapabilityDoesNotEnableClientServer) {
    adxl_mock::set_capability_result(adxl::SUCCESS, 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    auto it = opts.find("adxl.LocalCommRes");
    EXPECT_EQ(it, opts.end());
}

TEST_F(ClientServerModeTest, LegacyDefaultSupportsRoleSpecificBufferPools) {
    adxl_mock::set_capability_result(adxl::SUCCESS, 1);
    setenv("ASCEND_BUFFER_POOL", "0:0", 1);
    setenv("ASCEND_STORE_BUFFER_POOL", "4:8", 1);

    {
        StoreTeInitScope scope(false);
        auto transport = createTransport();
        ASSERT_NE(transport, nullptr);
        const auto opts = adxl_mock::get_last_init_options();
        EXPECT_EQ(opts.find("adxl.LocalCommRes"), opts.end());
        EXPECT_EQ(opts.at("adxl.BufferPool"), "0:0");
    }
    {
        StoreTeInitScope scope(true);
        auto transport = createTransport();
        ASSERT_NE(transport, nullptr);
        const auto opts = adxl_mock::get_last_init_options();
        EXPECT_EQ(opts.find("adxl.LocalCommRes"), opts.end());
        EXPECT_EQ(opts.at("adxl.BufferPool"), "4:8");
    }
}

TEST_F(ClientServerModeTest, PreservesExplicitEmptyOption) {
    adxl_mock::set_capability_result(adxl::SUCCESS, 1);
    setenv("ASCEND_LOCAL_COMM_RES", "", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    EXPECT_TRUE(
        adxl_mock::get_last_init_options().at("adxl.LocalCommRes").empty());
}

TEST_F(ClientServerModeTest, NoInjectWhenNotSupported) {
    adxl_mock::set_capability_result(adxl::SUCCESS, 0);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    EXPECT_EQ(opts.find("adxl.LocalCommRes"), opts.end());
}

TEST_F(ClientServerModeTest, PreservesExplicitLegacyModeWithBufferPool) {
    adxl_mock::set_capability_result(adxl::SUCCESS, 1);
    setenv("ASCEND_LOCAL_COMM_RES", R"({"version":"1.2"})", 1);
    setenv("ASCEND_BUFFER_POOL", "4:8", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    auto it = opts.find("adxl.LocalCommRes");
    ASSERT_NE(it, opts.end());
    EXPECT_EQ(it->second, R"({"version":"1.2"})");
    EXPECT_EQ(opts.at("adxl.BufferPool"), "4:8");
}

TEST_F(ClientServerModeTest, RejectNonzeroBufferPoolInClientServerMode) {
    // HIXL CS mode only supports BufferPool=0:0; a nonzero ASCEND_BUFFER_POOL
    // must be rejected before initialization instead of failing inside HIXL.
    adxl_mock::set_capability_result(adxl::SUCCESS, 1);
    setenv("ASCEND_LOCAL_COMM_RES", R"({ "version" : "1.3" })", 1);
    setenv("ASCEND_BUFFER_POOL", "4:8", 1);
    auto transport = createTransport();
    EXPECT_EQ(transport, nullptr);
}

TEST_F(ClientServerModeTest, AcceptZeroBufferPoolInClientServerMode) {
    adxl_mock::set_capability_result(adxl::SUCCESS, 1);
    setenv("ASCEND_LOCAL_COMM_RES", R"({"version":"1.3"})", 1);
    setenv("ASCEND_BUFFER_POOL", "0:0", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    EXPECT_EQ(opts.at("adxl.LocalCommRes"), R"({"version":"1.3"})");
}

// Bind the real transport without a remote server; only device resolution
// fails.
namespace mooncake {
class AsyncTransferExecutorTestPeer {
   public:
    static void setActiveSlots(AsyncTransferExecutor& executor, size_t count) {
        std::lock_guard<std::mutex> lock(executor.async_task_mutex_);
        executor.active_async_tasks_ = count;
        executor.async_task_cv_.notify_all();
    }
    static size_t activeSlots(AsyncTransferExecutor& executor) {
        std::lock_guard<std::mutex> lock(executor.async_task_mutex_);
        return executor.active_async_tasks_;
    }
};

class MultiTransportTestPeer {
   public:
    static void bind(MultiTransport& multi,
                     std::shared_ptr<Transport> transport) {
        multi.transport_map_.emplace("ascend", std::move(transport));
    }
    static void expire(MultiTransport& multi) {
        std::lock_guard<std::mutex> lock(multi.deferred_cleanup_mutex_);
        for (auto& [id, entry] : multi.deferred_cleanup_batches_) {
            entry.enqueued_at = std::chrono::steady_clock::now() -
                                multi.deferred_cleanup_timeout_;
        }
        multi.deferred_cleanup_cv_.notify_one();
    }
};
class TransferEngineImplTestPeer {
   public:
    static void bindAscend(TransferEngine& engine,
                           std::shared_ptr<Transport> transport) {
        auto& impl = *engine.impl_;
        impl.multi_transports_->transport_map_.clear();
        impl.multi_transports_->transport_map_.emplace("ascend", transport);
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "resolve-test-remote";
        desc->protocol = "ascend";
        const auto name = desc->name;
        impl.getMetadata()->addLocalSegment(41, name, std::move(desc));
    }
};
}  // namespace mooncake

namespace {
struct ResolveFailureScope {
    ResolveFailureScope() { g_get_device_result = 1; }
    ~ResolveFailureScope() { g_get_device_result = ACL_ERROR_NONE; }
};

struct RestoreAgentMode {
    bool original = globalConfig().ascend_agent_mode;
    ~RestoreAgentMode() { globalConfig().ascend_agent_mode = original; }
};
}  // namespace

TEST_F(AscendDirectTransportTest,
       OperationCancelRejectsQueuedCurrentAndFollowingBatch) {
    auto bootstrap = createTransport();
    ASSERT_NE(bootstrap, nullptr);
    TransferExecutorBase::InitParams params;
    params.metadata = bootstrap->meta();
    params.local_engine_device_ids = {0};
    params.local_adxl_engine_names = {"sync-admission-local"};
    params.local_engine_contexts = {ContextForDevice(0)};
    SyncTransferExecutor executor(params);
    ASSERT_EQ(executor.initialize(), 0);
    auto owner = std::make_shared<Transport::BatchDesc>();
    auto cancellation = std::make_shared<TransferCancellation>();
    owner->cancellation = cancellation;
    Transport::TransferTask task{}, following_task{};
    task.slice_count = 1;
    following_task.slice_count = 1;
    Transport::Slice slice{};
    slice.task = &task;
    slice.source_addr = test_buffer_src_;
    slice.ascend_direct.dest_addr =
        reinterpret_cast<uint64_t>(test_buffer_dst_);
    slice.length = kTransferBufSize;
    slice.work_references = std::make_shared<std::atomic<uint32_t>>(1);
    slice.callback_batch_owner = owner;
    std::promise<void> entered, resume;
    auto entered_future = entered.get_future();
    auto resume_future = resume.get_future().share();
    adxl_mock::set_connect_hook([&] {
        entered.set_value();
        resume_future.wait();
    });
    auto result = std::async(std::launch::async, [&] {
        return executor.execute(0, "sync-admission-remote", adxl::WRITE,
                                {&slice});
    });
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    // Must return while Connect is still blocked; no vendor lock is held by
    // the operation gate. Closing it also covers batches created earlier.
    cancellation->cancel();
    resume.set_value();
    EXPECT_NE(result.get().ret, 0);
    EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
    adxl_mock::set_connect_hook({});
    auto following = std::make_shared<Transport::BatchDesc>();
    following->cancellation = cancellation;
    slice.callback_batch_owner = following;
    slice.task = &following_task;
    slice.status = Transport::Slice::PENDING;
    EXPECT_NE(
        executor.execute(0, "sync-admission-remote", adxl::WRITE, {&slice}).ret,
        0);
    EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       SyncAdmissionRejectsExpiredReadGrantDuringConnect) {
    auto bootstrap = createTransport();
    ASSERT_NE(bootstrap, nullptr);
    TransferExecutorBase::InitParams params;
    params.metadata = bootstrap->meta();
    params.local_engine_device_ids = {0};
    params.local_adxl_engine_names = {"leased-admission-local"};
    params.local_engine_contexts = {ContextForDevice(0)};
    SyncTransferExecutor executor(params);
    ASSERT_EQ(executor.initialize(), 0);
    auto owner = std::make_shared<Transport::BatchDesc>();
    owner->cancellation = std::make_shared<TransferCancellation>(
        TransferCancellation::Clock::now() + std::chrono::milliseconds(200));
    Transport::Slice slice{};
    slice.source_addr = test_buffer_src_;
    slice.ascend_direct.dest_addr =
        reinterpret_cast<uint64_t>(test_buffer_dst_);
    slice.length = kTransferBufSize;
    slice.work_references = std::make_shared<std::atomic<uint32_t>>(1);
    slice.callback_batch_owner = owner;
    bool connected = false;
    adxl_mock::set_connect_hook([&] {
        connected = true;
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    });
    const auto calls = adxl_mock::get_transfer_count();
    EXPECT_NE(
        executor.execute(0, "leased-admission-remote", adxl::READ, {&slice})
            .ret,
        0);
    EXPECT_TRUE(connected);
    EXPECT_EQ(adxl_mock::get_transfer_count(), calls);
}

TEST_F(AscendDirectTransportTest, SyncAdmissionRejectsRevocationDuringConnect) {
    auto bootstrap = createTransport();
    ASSERT_NE(bootstrap, nullptr);
    TransferExecutorBase::InitParams params;
    params.metadata = bootstrap->meta();
    params.local_engine_device_ids = {0};
    params.local_adxl_engine_names = {"sync-admission-local"};
    params.local_engine_contexts = {ContextForDevice(0)};
    SyncTransferExecutor executor(params);
    ASSERT_EQ(executor.initialize(), 0);
    auto owner = std::make_shared<Transport::BatchDesc>();
    Transport::Slice slice{};
    slice.source_addr = test_buffer_src_;
    slice.ascend_direct.dest_addr =
        reinterpret_cast<uint64_t>(test_buffer_dst_);
    slice.length = kTransferBufSize;
    slice.work_references = std::make_shared<std::atomic<uint32_t>>(1);
    slice.callback_batch_owner = owner;
    std::promise<void> entered, resume;
    auto entered_future = entered.get_future();
    auto resume_future = resume.get_future().share();
    adxl_mock::set_connect_hook([&] {
        entered.set_value();
        resume_future.wait();
    });
    auto result = std::async(std::launch::async, [&] {
        return executor.execute(0, "sync-admission-remote", adxl::WRITE,
                                {&slice});
    });
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    {
        std::unique_lock<std::shared_mutex> lock(owner->io_admission_mutex);
        owner->io_admission_closed = true;
        owner->cleanup_expired = true;
    }
    owner.reset();
    resume.set_value();
    EXPECT_NE(result.get().ret, 0);
    EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
    adxl_mock::set_connect_hook({});
}

TEST_F(AscendDirectTransportTest,
       AsyncSlotWaitRejectsRevocationWithoutLeakingCapacity) {
    auto bootstrap = createTransport();
    ASSERT_NE(bootstrap, nullptr);
    TransferExecutorBase::InitParams params;
    params.metadata = bootstrap->meta();
    params.local_engine_device_ids = {0};
    params.local_adxl_engine_names = {"async-admission-local"};
    params.local_engine_contexts = {ContextForDevice(0)};
    AsyncTransferExecutor executor(params);
    ASSERT_EQ(executor.initialize(), 0);
    AsyncTransferExecutorTestPeer::setActiveSlots(executor, 100);
    auto owner = std::make_shared<Transport::BatchDesc>();
    Transport::Slice slice{};
    slice.source_addr = test_buffer_src_;
    slice.ascend_direct.dest_addr =
        reinterpret_cast<uint64_t>(test_buffer_dst_);
    slice.length = kTransferBufSize;
    slice.work_references = std::make_shared<std::atomic<uint32_t>>(1);
    slice.callback_batch_owner = owner;
    std::promise<void> connected;
    auto connected_future = connected.get_future();
    adxl_mock::set_connect_hook([&] { connected.set_value(); });
    // If the old executor incorrectly calls ADXL, do not enqueue a query of
    // this test-owned slice; the call counter still detects the regression.
    adxl_mock::set_transfer_async_result(adxl::FAILED);
    auto result = std::async(std::launch::async, [&] {
        return executor.execute(0, "async-admission-remote", adxl::WRITE,
                                {&slice});
    });
    EXPECT_EQ(connected_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_EQ(result.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    {
        std::unique_lock<std::shared_mutex> lock(owner->io_admission_mutex);
        owner->io_admission_closed = true;
        owner->cleanup_expired = true;
    }
    owner.reset();
    AsyncTransferExecutorTestPeer::setActiveSlots(executor, 99);
    EXPECT_NE(result.get().ret, 0);
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), 0);
    EXPECT_EQ(AsyncTransferExecutorTestPeer::activeSlots(executor), 99);
    AsyncTransferExecutorTestPeer::setActiveSlots(executor, 0);
    adxl_mock::set_connect_hook({});
}

TEST_F(AscendDirectTransportTest, DeferredExpirySurvivesLateAsyncCompletion) {
    setenv("ASCEND_TRANSFER_TIMEOUT", "10000", 1);
    adxl_mock::set_transfer_async_result(adxl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(adxl::SUCCESS);
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::WAITING);
    std::shared_ptr<AscendDirectTransport> transport(createTransport(true));
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});
    std::string name = "deferred-async-expiry";
    MultiTransport multi(transport->meta(), name);
    MultiTransportTestPeer::bind(multi, transport);
    auto id = multi.allocateBatchID(1);
    std::weak_ptr<Transport::BatchDesc> owner =
        Transport::toBatchDesc(id).cleanup_owner;
    {
        std::vector<Transport::TransferRequest> entries(1);
        entries[0].opcode = Transport::TransferRequest::WRITE;
        entries[0].source = test_buffer_src_;
        entries[0].target_id = 1;
        entries[0].target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
        entries[0].length = kTransferBufSize;
        ASSERT_TRUE(multi.submitTransfer(id, entries).ok());
    }  // SDK owns the submitted request records after this scope.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (adxl_mock::get_transfer_async_count() == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GT(adxl_mock::get_transfer_async_count(), 0);
    ASSERT_TRUE(multi.freeBatchID(id).IsBatchCleanupDeferred());
    MultiTransportTestPeer::expire(multi);
    while (multi.getDeferredCleanupStats().pending_batches != 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(multi.getDeferredCleanupStats().pending_batches, 0);
    EXPECT_EQ(multi.getDeferredCleanupStats().forced_cleanup_batches, 1);
    EXPECT_TRUE(owner.expired());
    adxl_mock::set_transfer_status_enum(adxl::TransferStatus::COMPLETED);
    // Transport teardown drains the late query callback. Its slice work owner
    // survives descriptor deletion, and it must not dereference the dead task.
}

class AscendScatterResolveFailureTest
    : public AscendDirectTransportTest,
      public ::testing::WithParamInterface<size_t> {};

TEST_P(AscendScatterResolveFailureTest, RejectsEveryLegacyFragmentExactlyOnce) {
    RestoreAgentMode restore;
    globalConfig().ascend_agent_mode = true;
    auto installed = createTransport();
    ASSERT_NE(installed, nullptr);
    std::shared_ptr<AscendDirectTransport> transport(std::move(installed));
    ASSERT_FALSE(transport->supportsGroupedScatter());
    TransferEngine engine(false);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
    TransferEngineImplTestPeer::bindAscend(engine, transport);

    std::array<char, 128> local, remote;
    local.fill('L');
    remote.fill('R');
    const auto before_local = local;
    const auto before_remote = remote;
    const std::array<size_t, 3> offsets{8, 40, 96};
    const std::array<size_t, 3> lengths{8, 8, 8};
    std::vector<std::pair<size_t, bool>> callbacks;
    TransferEngine::ScatterTransferRange range{
        .opcode = TransferRequest::READ,
        .remote_segment = "resolve-test-remote",
        .remote_base_offset = reinterpret_cast<uint64_t>(remote.data()),
        .remote_size = remote.size(),
        .local_buffer = local.data(),
        .local_capacity = local.size(),
        .local_offsets = std::span(offsets).first(GetParam()),
        .remote_offsets = std::span(offsets).first(GetParam()),
        .lengths = std::span(lengths).first(GetParam()),
        .on_fragment_complete = [&callbacks](size_t index,
                                             const Status& status) {
            callbacks.emplace_back(index, status.ok());
        }};
    const auto device_calls = mock_acl::get_get_device_call_count();
    const auto sync_copies = adxl_mock::get_transfer_count();
    const auto async_copies = adxl_mock::get_transfer_async_count();
    ResolveFailureScope inject;
    auto operation = engine.submitScatter({range});
    EXPECT_FALSE(operation.wait().ok());
    std::vector<std::pair<size_t, bool>> expected;
    for (size_t i = 0; i < GetParam(); ++i) expected.emplace_back(i, false);
    EXPECT_EQ(callbacks, expected);
    EXPECT_GT(mock_acl::get_get_device_call_count(), device_calls);
    EXPECT_EQ(adxl_mock::get_transfer_count(), sync_copies);
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), async_copies);
    EXPECT_EQ(local, before_local);
    EXPECT_EQ(remote, before_remote);
    EXPECT_FALSE(operation.wait().ok());
    EXPECT_FALSE(operation.waitFor(std::chrono::milliseconds(0)).ok());
    EXPECT_EQ(callbacks, expected);
}

INSTANTIATE_TEST_SUITE_P(SingleAndMultipleLegacyTasks,
                         AscendScatterResolveFailureTest,
                         ::testing::Values(size_t{1}, size_t{3}));

// Verifies the ADXL listen-port window does not leak into the neighbouring
// device's window. The windows are inclusive: device N owns
// [base + N*kPortRange, base + (N+1)*kPortRange - 1]. If the upper bound is
// computed without the final "- 1", device N can return base +
// (N+1)*kPortRange, which is exactly the first port of device N+1 and races
// with it at bind time.
//
// The test occupies every port of device 0's window but leaves the first port
// of device 1's window free. A correct implementation exhausts its 500 probes
// inside the window and returns 0; a buggy one has a ~99.3% chance per run of
// picking the free neighbour port and succeeding.
TEST_F(AscendDirectTransportTest,
       AdxlPortWindowDoesNotLeakIntoNeighbourDevice) {
    // Use a base port outside both the production ADXL default (20000) and the
    // Linux ephemeral range (32768+), so holding these ports for the duration
    // of the test cannot collide with a parallel test or a live service.
    constexpr int32_t kBasePort = 30000;
    constexpr int32_t kWindowWidth = 100;  // must match kPortRange in utils.cpp
    const int window_first = kBasePort;
    const int window_last = kBasePort + kWindowWidth - 1;
    const int neighbour_port = kBasePort + kWindowWidth;

    auto bindAndListen = [](int port) -> int {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            return -1;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        // Bind INADDR_ANY to mirror FindAdxlListenPort's own bind, so the
        // occupied range conflicts for any address family choice it makes.
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
            listen(fd, 1) != 0) {
            close(fd);
            return -1;
        }
        return fd;
    };

    // Precondition: the whole window plus the neighbour port must be free,
    // otherwise the environment (not the code under test) decides the outcome.
    {
        int probe = bindAndListen(neighbour_port);
        if (probe < 0) {
            GTEST_SKIP() << "neighbour port " << neighbour_port
                         << " already in use in this environment";
        }
        close(probe);
    }

    std::vector<int> hog_fds;
    hog_fds.reserve(kWindowWidth);
    for (int port = window_first; port <= window_last; ++port) {
        int fd = bindAndListen(port);
        if (fd < 0) {
            for (int open_fd : hog_fds) {
                close(open_fd);
            }
            GTEST_SKIP() << "cannot occupy port " << port
                         << "; environment is not a clean port range";
        }
        hog_fds.push_back(fd);
    }

    const uint16_t picked = FindAdxlListenPort(kBasePort, /*device_id=*/0);

    for (int fd : hog_fds) {
        close(fd);
    }

    EXPECT_EQ(picked, 0)
        << "device 0 must not take a port outside its own window; got "
        << picked << ", neighbour window starts at " << neighbour_port;
}

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

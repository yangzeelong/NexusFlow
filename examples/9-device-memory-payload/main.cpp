// A payload that refers to device memory through a shared_ptr. Copying the
// payload copies the pointer, not the device allocation -- the case ADR 0009
// calls out: a Message copy must not be read as "the underlying resource was
// copied". CloneAble<DeviceTensor> performs a real device-side copy when an
// independent buffer is actually wanted.
//
// Run:   nexusflow_device_memory_payload

#include <nexusflow/Logging.hpp>
#include <nexusflow/Message.hpp>

#include "../common/ExampleRunner.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

using namespace nexusflow;

namespace {

std::uint64_t g_nextDeviceBufferId = 0;

// Stands in for a device allocation. The vector keeps the example runnable
// without a GPU; only its identity and lifetime matter here.
struct DeviceMemory {
    explicit DeviceMemory(std::size_t byteCount) : id(++g_nextDeviceBufferId), bytes(byteCount, 0) {
        LOG_INFO("DeviceMemory #{} allocated ({} bytes)", id, bytes.size());
    }

    ~DeviceMemory() { LOG_INFO("DeviceMemory #{} released", id); }

    std::uint64_t id = 0;
    std::vector<std::uint8_t> bytes;
};

// The payload owns a *handle* (shared_ptr). Copying this struct copies the
// handle; the device allocation stays shared.
struct DeviceTensor {
    std::shared_ptr<DeviceMemory> buffer;
    std::uint64_t frameId = 0;
};

} // namespace

namespace nexusflow {

// An explicit deep clone: allocate a second device buffer and copy its contents.
// A plain payload copy (see main) would copy the shared_ptr and keep sharing.
template <>
struct CloneAble<DeviceTensor> {
    static DeviceTensor Clone(const DeviceTensor& src) {
        DeviceTensor copy;
        copy.frameId = src.frameId;
        if (src.buffer) {
            copy.buffer = std::make_shared<DeviceMemory>(src.buffer->bytes.size());
            copy.buffer->bytes = src.buffer->bytes; // stands in for a device-to-device copy
        }
        LOG_INFO("CloneAble<DeviceTensor>::Clone: device buffer #{} -> #{}",
                 src.buffer ? src.buffer->id : 0, copy.buffer ? copy.buffer->id : 0);
        return copy;
    }
};

} // namespace nexusflow

int main() {
    example::InitLogging();

    std::weak_ptr<DeviceMemory> first_device_buffer;
    {
        LOG_INFO("--- a Message copy shares the holder and the device buffer ---");
        DeviceTensor tensor;
        tensor.buffer = std::make_shared<DeviceMemory>(1 << 20); // 1 MiB
        tensor.frameId = 7;
        Message original = MakeMessage(std::move(tensor));
        first_device_buffer = original.Borrow<DeviceTensor>().buffer;

        Message alias = original;
        LOG_INFO("original buffer #{}, alias buffer #{} (same device memory: {})",
                 original.Borrow<DeviceTensor>().buffer->id, alias.Borrow<DeviceTensor>().buffer->id,
                 original.Borrow<DeviceTensor>().buffer.get() == alias.Borrow<DeviceTensor>().buffer.get());

        alias.Mut<DeviceTensor>().frameId = 8;
        LOG_INFO("after alias.Mut: original frameId = {}", original.Borrow<DeviceTensor>().frameId);

        // Copying the payload is not a device copy: the shared_ptr is duplicated,
        // the allocation is not. Writing through it is visible to every alias.
        DeviceTensor payload_copy = original.Borrow<DeviceTensor>();
        LOG_INFO("payload copy keeps device buffer #{} (same allocation: {})", payload_copy.buffer->id,
                 payload_copy.buffer.get() == original.Borrow<DeviceTensor>().buffer.get());
        payload_copy.buffer->bytes[0] = 0x5A;
        LOG_INFO("write through the payload copy: original byte0 = {:#x}",
                 static_cast<int>(original.Borrow<DeviceTensor>().buffer->bytes[0]));

        LOG_INFO("--- Clone() performs the device copy ---");
        Message independent = original.Clone();
        LOG_INFO("original buffer #{}, clone buffer #{}", original.Borrow<DeviceTensor>().buffer->id,
                 independent.Borrow<DeviceTensor>().buffer->id);

        independent.Mut<DeviceTensor>().buffer->bytes[0] = 0xA5;
        LOG_INFO("after writing the clone: original byte0 = {:#x}, clone byte0 = {:#x}",
                 static_cast<int>(original.Borrow<DeviceTensor>().buffer->bytes[0]),
                 static_cast<int>(independent.Borrow<DeviceTensor>().buffer->bytes[0]));
    }

    LOG_INFO("all aliases destroyed; the original device buffer is released: {}",
             first_device_buffer.expired() ? "yes" : "no");
    return 0;
}

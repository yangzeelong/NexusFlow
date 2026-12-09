// A payload that owns a heap resource. Message stores it in the typed holder:
// copying a Message shares that holder, so no buffer is copied and every alias
// observes the same object. An independent buffer is produced only by Clone(),
// which asks the payload through CloneAble<T>.
//
// Run:   nexusflow_resource_payload

#include <nexusflow/Logging.hpp>
#include <nexusflow/Message.hpp>

#include "../common/ExampleRunner.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <utility>

using namespace nexusflow;

namespace {

std::uint64_t g_nextBufferId = 0;

// Move-only on purpose: duplicating the bytes is a real data copy, so the
// payload only does it when CloneAble<T>::Clone() is explicitly asked for it.
struct FrameBuffer {
    explicit FrameBuffer(std::size_t bytes) : id(++g_nextBufferId), data(new std::uint8_t[bytes]), size(bytes) {
        LOG_INFO("FrameBuffer #{} allocated ({} bytes)", id, size);
    }

    ~FrameBuffer() {
        if (data != nullptr) {
            LOG_INFO("FrameBuffer #{} released", id);
        }
    }

    FrameBuffer(const FrameBuffer&) = delete;
    FrameBuffer& operator=(const FrameBuffer&) = delete;

    FrameBuffer(FrameBuffer&& other) noexcept
        : id(other.id), data(std::move(other.data)), size(other.size) {
        other.id = 0;
    }

    FrameBuffer& operator=(FrameBuffer&& other) noexcept {
        if (this != &other) {
            id = other.id;
            data = std::move(other.data);
            size = other.size;
            other.id = 0;
        }
        return *this;
    }

    std::uint64_t id = 0;
    std::unique_ptr<std::uint8_t[]> data;
    std::size_t size = 0;
};

} // namespace

namespace nexusflow {

// Opt in to the clone protocol: a clone owns a separate buffer. The default
// policy would refuse (FrameBuffer is not copy-constructible), which is exactly
// what a move-only payload should do until its owner says how to copy it.
template <>
struct CloneAble<FrameBuffer> {
    static FrameBuffer Clone(const FrameBuffer& src) {
        FrameBuffer copy(src.size);
        std::copy(src.data.get(), src.data.get() + src.size, copy.data.get());
        LOG_INFO("CloneAble<FrameBuffer>::Clone: #{} -> #{}", src.id, copy.id);
        return copy;
    }
};

} // namespace nexusflow

int main() {
    example::InitLogging();

    LOG_INFO("--- a copy shares the payload holder ---");
    Message original = MakeMessage(FrameBuffer(1024));
    Message alias = original;

    const auto& original_buffer = original.Borrow<FrameBuffer>();
    const auto& alias_buffer = alias.Borrow<FrameBuffer>();
    LOG_INFO("original holds buffer #{}, alias holds buffer #{} (same object: {})", original_buffer.id,
             alias_buffer.id, original_buffer.id == alias_buffer.id);

    // Mut writes the shared payload; every alias sees the write.
    alias.Mut<FrameBuffer>().data[0] = 0x11;
    LOG_INFO("after alias.Mut: original byte0 = {:#x}",
             static_cast<int>(original.Borrow<FrameBuffer>().data[0]));
    LOG_INFO("FrameBuffer is cloneable: {}", original.IsCloneable() ? "yes" : "no");

    {
        LOG_INFO("--- an explicit Clone owns an independent buffer ---");
        Message clone = original.Clone();
        LOG_INFO("clone holds buffer #{}", clone.Borrow<FrameBuffer>().id);

        clone.Mut<FrameBuffer>().data[0] = 0x99;
        LOG_INFO("original byte0 = {:#x}, clone byte0 = {:#x}",
                 static_cast<int>(original.Borrow<FrameBuffer>().data[0]),
                 static_cast<int>(clone.Borrow<FrameBuffer>().data[0]));
    }
    LOG_INFO("clone destroyed; its buffer is gone, the original one is still alive");

    // A move-only payload without a policy is held and copied by Message but has
    // no Clone(): the framework reports that at run time instead of failing the
    // build when the payload is merely stored or shared.
    Message no_policy = MakeMessage(std::unique_ptr<int>(new int(7)));
    LOG_INFO("std::unique_ptr<int> is cloneable: {}", no_policy.IsCloneable() ? "yes" : "no");
    try {
        no_policy.Clone();
    } catch (const std::logic_error& error) {
        LOG_INFO("Clone() threw as expected: {}", error.what());
    }

    LOG_INFO("leaving main; the remaining buffers are released once, not once per alias");
    return 0;
}

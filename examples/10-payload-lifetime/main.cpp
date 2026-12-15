// A resource payload travelling through a real pipeline, not just inside one
// process call:
//
//   Source --+--> Annotator --> AnnotatedSink   (clones before writing)
//            |
//            +--> Inspector                     (reads the untouched original)
//
// Copying a Message between edges copies the payload holder, so every branch
// observes the same FrameBuffer and no byte is copied. Annotator asks for an
// independent buffer with Message::Clone(), which goes through
// CloneAble<FrameBuffer>; Inspector proves the write stayed in that clone.
// AnnotatedSink keeps the last messages alive past Process() and releases them
// until the application releases it, showing that a payload lives as long as any Message alias does
// and is released exactly once.
//
// Run:   nexusflow_payload_lifetime

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

using namespace nexusflow;

namespace {

std::atomic<std::uint64_t> g_nextId(0);
std::atomic<std::uint64_t> g_allocated(0);
std::atomic<std::uint64_t> g_released(0);
std::atomic<std::uint64_t> g_clones(0);
std::atomic<std::uint64_t> g_badReads(0);

// Move-only on purpose: duplicating the bytes is a real data copy, so the
// payload only does it when CloneAble<T>::Clone() is explicitly asked for it.
struct FrameBuffer {
    explicit FrameBuffer(std::size_t bytes)
        : id(++g_nextId), data(new std::uint8_t[bytes]), size(bytes) {
        ++g_allocated;
        LOG_INFO("buffer #{} allocated ({} bytes)", id, size);
    }

    ~FrameBuffer() { Release(); }

    FrameBuffer(const FrameBuffer&) = delete;
    FrameBuffer& operator=(const FrameBuffer&) = delete;

    FrameBuffer(FrameBuffer&& other) noexcept
        : id(other.id), data(std::move(other.data)), size(other.size) {
        other.id = 0;
    }

    FrameBuffer& operator=(FrameBuffer&& other) noexcept {
        if (this != &other) {
            Release();
            id = other.id;
            data = std::move(other.data);
            size = other.size;
            other.id = 0;
        }
        return *this;
    }

    std::uint8_t* Bytes() { return data.get(); }
    const std::uint8_t* Bytes() const { return data.get(); }

    void Release() {
        if (data) {
            ++g_released;
            LOG_INFO("buffer #{} released", id);
            data.reset();
        }
    }

    std::uint64_t id = 0;
    std::unique_ptr<std::uint8_t[]> data;
    std::size_t size = 0;
};

} // namespace

namespace nexusflow {

// Opt in to the clone protocol: a clone owns a separate buffer. The default
// policy would refuse (FrameBuffer is not copy-constructible). Declared before
// the modules below use Message::Clone(), so the specialization is visible at
// the first instantiation.
template <>
struct CloneAble<FrameBuffer> {
    static FrameBuffer Clone(const FrameBuffer& src) {
        FrameBuffer copy(src.size);
        std::copy(src.Bytes(), src.Bytes() + src.size, copy.Bytes());
        LOG_INFO("CloneAble<FrameBuffer>::Clone: #{} -> #{}", src.id, copy.id);
        return copy;
    }
};

} // namespace nexusflow

namespace {

// Produces a fixed number of frames. Each Process() invocation creates one new
// payload; the Message holds it until every alias is gone.
class FrameSourceModule : public Module {
public:
    explicit FrameSourceModule(const std::string& name, int frameCount)
        : Module(name), m_frameCount(frameCount) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            LOG_WARN("[{}] source received an unexpected input", GetModuleName());
            return;
        }
        if (m_sent >= m_frameCount) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

        FrameBuffer frame(256);
        frame.Bytes()[0] = 0x00;
        LOG_INFO("[{}] producing frame {} with buffer #{}", GetModuleName(), m_sent, frame.id);
        ++m_sent;
        Broadcast(MakeMessage(std::move(frame)));
    }

private:
    int m_frameCount;
    int m_sent = 0;
};

// Writes into its input. The fan-out handed this branch a Message sharing the
// source's payload holder, so it clones first; writing the shared payload would
// change what Inspector sees on the other branch.
class AnnotatorModule : public Module {
public:
    explicit AnnotatorModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        const auto* frame = inputMessage.BorrowPtr<FrameBuffer>();
        if (frame == nullptr) {
            return;
        }
        Message annotated = inputMessage.Clone();
        auto& copy = annotated.Mut<FrameBuffer>();
        copy.Bytes()[0] = 0xAA;
        ++g_clones;
        LOG_INFO("[{}] clone buffer #{} -> #{} (wrote 0xAA)", GetModuleName(), frame->id, copy.id);
        Broadcast(std::move(annotated));
    }
};

// Reads the other fan-out branch. It must still hold the source's buffer with
// byte 0 untouched, because Annotator wrote into its own clone.
class InspectorModule : public Module {
public:
    explicit InspectorModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        const auto* frame = inputMessage.BorrowPtr<FrameBuffer>();
        if (frame == nullptr) {
            return;
        }
        const bool untouched = frame->Bytes()[0] == 0x00;
        LOG_INFO("[{}] sees buffer #{} byte0={:#x} untouched={}", GetModuleName(), frame->id,
                 static_cast<int>(frame->Bytes()[0]), untouched);
        if (!untouched) {
            ++g_badReads;
            LOG_ERROR("[{}] the annotation leaked into the shared payload", GetModuleName());
        }
    }
};

// Keeps the last two annotated messages alive after Process() returns. The
// payload stays allocated for as long as at least one Message alias exists.
class AnnotatedSinkModule : public Module {
public:
    explicit AnnotatedSinkModule(const std::string& name) : Module(name) {}

    /// Releases the messages the module retained itself. Stop() does not call a
    /// module callback, so the owner decides when its held payloads go away.
    void ReleaseHeld() {
        LOG_INFO("[{}] releasing {} held message(s)", GetModuleName(), m_held.size());
        m_held.clear();
    }

protected:
    void Process(Message& inputMessage) override {
        const auto* frame = inputMessage.BorrowPtr<FrameBuffer>();
        if (frame == nullptr) {
            return;
        }
        LOG_INFO("[{}] consumed buffer #{} byte0={:#x}", GetModuleName(), frame->id,
                 static_cast<int>(frame->Bytes()[0]));
        // Holding the Message keeps the holder (and the clone's buffer) alive
        // past this invocation; only the last two are retained.
        m_held.push_back(inputMessage);
        if (m_held.size() > 2) {
            m_held.erase(m_held.begin());
        }
        LOG_INFO("[{}] holding {} message(s)", GetModuleName(), m_held.size());
    }

private:
    std::vector<Message> m_held;
};

} // namespace

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        {
            auto sink = std::make_shared<AnnotatedSinkModule>("AnnotatedSink");
            auto pipeline = PipelineBuilder()
                                .AddModule(std::make_shared<FrameSourceModule>("Source", 6))
                                .AddModule(std::make_shared<AnnotatorModule>("Annotator"))
                                .AddModule(std::make_shared<InspectorModule>("Inspector"))
                                .AddModule(sink)
                                .Connect("Source", "Annotator")
                                .Connect("Annotator", "AnnotatedSink")
                                .Connect("Source", "Inspector")
                                .Build(4);

            if (pipeline == nullptr) {
                throw std::runtime_error("Failed to build pipeline.");
            }

            example::InitOrThrow(*pipeline);
            example::StartOrThrow(*pipeline);
            example::RunFor(1);
            if (pipeline->Stop() != ErrorCode::SUCCESS) {
                throw std::runtime_error("Stop() failed");
            }
            LOG_INFO("Snapshot: {}", pipeline->GetSnapshot().ToString());
            sink->ReleaseHeld();
            if (pipeline->DeInit() != ErrorCode::SUCCESS) {
                throw std::runtime_error("DeInit() failed");
            }
        }

        LOG_INFO("pipeline destroyed; allocated={} released={} clones={}", g_allocated.load(),
                 g_released.load(), g_clones.load());

        if (g_clones.load() == 0) {
            LOG_ERROR("no clone happened; the branch never took an independent buffer");
            exitCode = 1;
        }
        if (g_badReads.load() != 0) {
            LOG_ERROR("the clone write was visible on the other branch");
            exitCode = 1;
        }
        if (g_allocated.load() != g_released.load()) {
            LOG_ERROR("buffer lifetime mismatch: allocated={} released={}", g_allocated.load(),
                      g_released.load());
            exitCode = 1;
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    if (exitCode == 0) {
        LOG_INFO("Every buffer was released exactly once.");
    }
    return exitCode;
}

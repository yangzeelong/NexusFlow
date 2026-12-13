// The unified lifecycle contract: Stop() is a graceful drain for every supported
// topology, and Abort() is the immediate stop. There is no opt-in strict mode.
//
// Three runs:
//   1. Stop() on a fan-out: every message the source emitted reaches both sinks.
//   2. Abort(): the backlog is discarded, not delivered.
//   3. Stop() interrupted by Abort(): the drain is abandoned and the run reports
//      kAborted.
//
// Run:   nexusflow_lifecycle_modes

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <thread>

using namespace nexusflow;

namespace {

constexpr int kEmitCount = 8;

// Emits a bounded burst and then goes quiet, so a Stop() either delivers the
// backlog or an Abort() discards it.
class BurstSource : public Module {
public:
    explicit BurstSource(const std::string& name) : Module(name) {}

    std::atomic<int> emitted{0};

protected:
    void Process(Message&) override {
        if (m_emitted < kEmitCount) {
            ++m_emitted;
            emitted.store(m_emitted, std::memory_order_relaxed);
            Broadcast(std::move(MakeMessage(m_emitted)));
        }
    }

private:
    int m_emitted = 0;
};

// Consumes slowly and counts what it saw.
class SlowSink : public Module {
public:
    explicit SlowSink(const std::string& name, std::chrono::milliseconds delay = std::chrono::milliseconds(1))
        : Module(name), m_delay(delay) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(m_delay);
    }

private:
    std::chrono::milliseconds m_delay;
};

bool WaitForEdgePushedTotal(Pipeline& pipeline, std::size_t edgeIndex, std::uint64_t target,
                            std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot snapshot = pipeline.GetSnapshot();
        if (snapshot.edges.size() > edgeIndex && snapshot.edges[edgeIndex].pushedTotal >= target) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

const char* ReasonName(StopReason reason) {
    switch (reason) {
    case StopReason::kNone:
        return "none";
    case StopReason::kNormal:
        return "normal";
    case StopReason::kAborted:
        return "aborted";
    case StopReason::kFailed:
        return "failed";
    }
    return "unknown";
}

// Run 1: a fan-out drains on Stop(). Strict mode used to refuse this topology;
// the unified contract drains it.
bool RunFanOutDrain() {
    auto source = std::make_shared<BurstSource>("Source");
    auto left = std::make_shared<SlowSink>("Left");
    auto right = std::make_shared<SlowSink>("Right");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(left)
                        .AddModule(right)
                        .Connect("Source", "Left")
                        .Connect("Source", "Right")
                        .Build(16);
    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to build the fan-out pipeline.");
    }
    example::InitOrThrow(*pipeline);
    example::StartOrThrow(*pipeline);

    if (!WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                std::chrono::milliseconds(2000))) {
        LOG_ERROR("the source never emitted its burst");
        return false;
    }
    pipeline->Stop();
    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    LOG_INFO("fan-out Stop: reason={} left={} right={}", ReasonName(snapshot.reason),
             left->received.load(), right->received.load());
    const bool ok = snapshot.reason == StopReason::kNormal && left->received.load() == kEmitCount &&
                    right->received.load() == kEmitCount;
    pipeline->DeInit();
    return ok;
}

// Run 2: Abort() discards the backlog instead of delivering it.
bool RunAbortDiscards() {
    auto source = std::make_shared<BurstSource>("Source");
    auto sink = std::make_shared<SlowSink>("Sink", std::chrono::milliseconds(20));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("Source", "Sink")
                        .Build(16);
    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to build the abort pipeline.");
    }
    example::InitOrThrow(*pipeline);
    example::StartOrThrow(*pipeline);

    if (!WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                std::chrono::milliseconds(2000))) {
        LOG_ERROR("the source never emitted its burst");
        return false;
    }
    pipeline->Abort();
    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    LOG_INFO("Abort: reason={} delivered={} discarded={}", ReasonName(snapshot.reason),
             sink->received.load(), snapshot.edges[0].discardedTotal);
    const bool ok = snapshot.reason == StopReason::kAborted && snapshot.edges[0].discardedTotal > 0;
    pipeline->DeInit();
    return ok;
}

// Run 3: an Abort issued while a Stop is draining interrupts the drain.
bool RunStopThenAbortEscalates() {
    auto source = std::make_shared<BurstSource>("Source");
    auto sink = std::make_shared<SlowSink>("Sink", std::chrono::milliseconds(50));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("Source", "Sink")
                        .Build(16);
    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to build the escalation pipeline.");
    }
    example::InitOrThrow(*pipeline);
    example::StartOrThrow(*pipeline);

    if (!WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                std::chrono::milliseconds(2000))) {
        LOG_ERROR("the source never emitted its burst");
        return false;
    }

    std::thread stopper([&pipeline] { pipeline->Stop(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    pipeline->Abort();
    stopper.join();

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    LOG_INFO("Stop->Abort: reason={} drainComplete={}", ReasonName(snapshot.reason), snapshot.drainComplete);
    const bool ok = snapshot.reason == StopReason::kAborted && !snapshot.drainComplete;
    pipeline->DeInit();
    return ok;
}

} // namespace

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        if (!RunFanOutDrain()) {
            LOG_ERROR("fan-out Stop did not drain every message");
            exitCode = 1;
        }
        if (!RunAbortDiscards()) {
            LOG_ERROR("Abort did not discard the backlog");
            exitCode = 1;
        }
        if (!RunStopThenAbortEscalates()) {
            LOG_ERROR("Abort did not interrupt the drain");
            exitCode = 1;
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    if (exitCode == 0) {
        LOG_INFO("Unified lifecycle verified: Stop drains every topology, Abort discards, Stop->Abort escalates.");
    }
    return exitCode;
}

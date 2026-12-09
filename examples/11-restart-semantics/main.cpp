// Restarting the same pipeline: Start -> Stop -> Start.
//
// Three facts are visible only across a restart:
//   - the stop report is scoped to one run: run 1 fails, run 2 is clean, and the
//     snapshot taken right after the second Start() reports reason == kNone;
//   - the `*Total` counters keep growing: a restart does not reset them;
//   - Pipeline::ResetMetrics() clears only the maxSize water marks.
//
// Run:   nexusflow_restart_semantics

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

using namespace nexusflow;

namespace {

const char* ReasonName(StopReason reason) {
    switch (reason) {
    case StopReason::kNone:
        return "none";
    case StopReason::kNormal:
        return "normal";
    case StopReason::kCancelled:
        return "cancelled";
    case StopReason::kFailed:
        return "failed";
    }
    return "unknown";
}

// Active source: one message every 2 ms, with no input edge of its own.
class PulseSourceModule : public Module {
public:
    explicit PulseSourceModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            LOG_WARN("[{}] source received an unexpected input", GetModuleName());
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        Broadcast(MakeMessage(m_sequence++));
    }

private:
    int m_sequence = 0;
};

// Throws on its very first invocation only, so run 1 ends in kFailed and every
// later run is clean. The 10 ms work is what lets the edge back up.
class WorkerModule : public Module {
public:
    explicit WorkerModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        const int value = inputMessage.Borrow<int>();
        if (!m_failedOnce) {
            m_failedOnce = true;
            throw std::runtime_error("WorkerModule: simulated first-run failure");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        Broadcast(MakeMessage(value));
    }

    void OnError(const ModuleError& error) override {
        LOG_WARN("[{}] OnError: code={}, message={}", GetModuleName(), error.code, error.message);
    }

private:
    bool m_failedOnce = false;
};

// Slow consumer: 20 ms per message, so the queues reach their capacity while
// the source keeps producing.
class SlowSinkModule : public Module {
public:
    explicit SlowSinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        ++m_count;
    }

private:
    int m_count = 0;
};

std::uint64_t FailedTotal(const PipelineSnapshot& snapshot) {
    for (const auto& module : snapshot.modules) {
        if (module.name == "Worker") {
            return module.failedTotal;
        }
    }
    return 0;
}

void LogRun(const char* label, const PipelineSnapshot& snapshot) {
    LOG_INFO("[{}] reason={} drainComplete={} executionSucceeded={} stopPipelineMs={}", label,
             ReasonName(snapshot.reason), snapshot.drainComplete, snapshot.executionSucceeded,
             snapshot.stopPipelineMs);
    if (!snapshot.edges.empty()) {
        const EdgeSnapshot& edge = snapshot.edges.front();
        LOG_INFO("[{}] edge {}: maxSize={} pushedTotal={} poppedTotal={} discardedTotal={}", label, edge.Name(),
                 edge.maxSize, edge.pushedTotal, edge.poppedTotal, edge.discardedTotal);
    }
    LOG_INFO("[{}] Worker.failedTotal={}", label, FailedTotal(snapshot));
}

} // namespace

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        auto pipeline = PipelineBuilder()
                            .AddModule(std::make_shared<PulseSourceModule>("Source"))
                            .AddModule(std::make_shared<WorkerModule>("Worker"))
                            .AddModule(std::make_shared<SlowSinkModule>("Sink"))
                            .Connect("Source", "Worker")
                            .Connect("Worker", "Sink")
                            .Build(4);

        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);

        LOG_INFO("--- run 1: Worker throws once ---");
        example::StartOrThrow(*pipeline);
        example::RunFor(1);
        pipeline->Stop();
        const PipelineSnapshot first = pipeline->GetSnapshot();
        LogRun("run 1", first);

        if (first.reason != StopReason::kFailed || first.executionSucceeded) {
            LOG_ERROR("run 1 should report reason=failed and executionSucceeded=false");
            exitCode = 1;
        }
        if (first.edges.empty() || first.edges.front().maxSize == 0) {
            LOG_ERROR("run 1 should leave a non-zero maxSize water mark");
            exitCode = 1;
        }
        const std::uint64_t pushedAfterFirst = first.edges.empty() ? 0 : first.edges.front().pushedTotal;

        // ResetMetrics() restarts the water marks only: the totals must survive.
        pipeline->ResetMetrics();
        const PipelineSnapshot afterReset = pipeline->GetSnapshot();
        LOG_INFO("after ResetMetrics: maxSize={} pushedTotal={}", afterReset.edges.front().maxSize,
                 afterReset.edges.front().pushedTotal);
        if (afterReset.edges.front().maxSize != 0) {
            LOG_ERROR("ResetMetrics() did not clear maxSize");
            exitCode = 1;
        }
        if (afterReset.edges.front().pushedTotal != pushedAfterFirst) {
            LOG_ERROR("ResetMetrics() changed pushedTotal; totals must be cumulative");
            exitCode = 1;
        }

        LOG_INFO("--- run 2: same pipeline, no failure ---");
        example::StartOrThrow(*pipeline);

        // Start() reset the stop report: while this run is going, the snapshot
        // must not describe how the previous one ended.
        const PipelineSnapshot running = pipeline->GetSnapshot();
        LogRun("run 2 (running)", running);
        if (running.reason != StopReason::kNone || running.drainComplete || running.executionSucceeded ||
            running.stopPipelineMs != 0) {
            LOG_ERROR("Start() did not reset the previous stop report");
            exitCode = 1;
        }

        example::RunFor(1);
        pipeline->Stop();
        const PipelineSnapshot second = pipeline->GetSnapshot();
        LogRun("run 2", second);

        if (second.reason != StopReason::kNormal || !second.executionSucceeded || !second.drainComplete) {
            LOG_ERROR("run 2 should be clean: reason=normal, executionSucceeded=true, drainComplete=true");
            exitCode = 1;
        }
        if (second.edges.front().pushedTotal <= pushedAfterFirst) {
            LOG_ERROR("pushedTotal went backwards across a restart");
            exitCode = 1;
        }

        pipeline->DeInit();

        if (exitCode == 0) {
            LOG_INFO("Restart semantics verified.");
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    return exitCode;
}

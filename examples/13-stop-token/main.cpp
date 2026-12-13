// A long-running module cooperating with the unified stop mode:
//   GetStopMode() == kNone      - keep working
//   GetStopMode() == kGraceful  - Stop(): stop producing, finish what was delivered
//   GetStopMode() == kAbort     - Abort(): abort now
//
// Run 1 calls Stop(): the source sees kGraceful and sends one tail message that
// the sink still drains. Run 2 calls Abort(): the source sees kAbort and returns
// without producing.
//
// Run:   nexusflow_stop_token

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <thread>

using namespace nexusflow;

namespace {

const char* ModeName(StopMode mode) {
    switch (mode) {
    case StopMode::kNone:
        return "kNone";
    case StopMode::kGraceful:
        return "kGraceful";
    case StopMode::kAbort:
        return "kAbort";
    }
    return "unknown";
}

// One Process() call is a long job split into 5 ms chunks. It polls the stop mode
// between chunks, which is how a module notices a stop from inside a call the
// framework is waiting on.
class CooperativeSourceModule : public Module {
public:
    explicit CooperativeSourceModule(const std::string& name) : Module(name) {}

    ErrorCode Init() override {
        m_context = GetContext();
        return ErrorCode::SUCCESS;
    }

protected:
    void Process(Message& inputMessage) override {
        if (!m_context || m_finished) {
            return;
        }
        if (inputMessage.HasData()) {
            LOG_WARN("[{}] source received an unexpected input", GetModuleName());
            return;
        }

        for (int chunk = 0; chunk < 200; ++chunk) {
            const StopMode mode = m_context->GetStopMode();
            if (mode == StopMode::kAbort) {
                LOG_WARN("[{}] abort: stopMode={}", GetModuleName(), ModeName(mode));
                m_finished = true;
                return;
            }
            if (mode == StopMode::kGraceful) {
                LOG_INFO("[{}] drain: stopMode={}; sending one tail message", GetModuleName(), ModeName(mode));
                m_finished = true;
                Broadcast(MakeMessage(m_sequence++));
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        Broadcast(MakeMessage(m_sequence++));
    }

private:
    std::shared_ptr<PipelineContext> m_context;
    int m_sequence = 0;
    bool m_finished = false;
};

class CountingSinkModule : public Module {
public:
    explicit CountingSinkModule(const std::string& name) : Module(name) {}

    bool HasStopWork() const override { return true; }

    /// Read after Stop()/Abort() returns, when the worker threads are joined.
    int Count() const { return m_count; }

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        ++m_count;
        LOG_INFO("[{}] consumed {} (total {})", GetModuleName(), inputMessage.Borrow<int>(), m_count);
    }

    void OnStop(StopMode mode) override {
        LOG_INFO("[{}] OnStop({}): consumed {} message(s)", GetModuleName(), ModeName(mode), m_count);
    }

private:
    int m_count = 0;
};

bool RunOnce(bool abort) {
    auto sink = std::make_shared<CountingSinkModule>("Sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(std::make_shared<CooperativeSourceModule>("Source"))
                        .AddModule(sink)
                        .Connect("Source", "Sink")
                        .Build(4);

    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to build pipeline.");
    }

    example::InitOrThrow(*pipeline);
    example::StartOrThrow(*pipeline);

    // Let the source enter its long Process() call before stopping it.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    if (abort) {
        LOG_INFO("--- Abort(): expect GetStopMode()==kAbort ---");
        pipeline->Abort();
    } else {
        LOG_INFO("--- Stop(): expect GetStopMode()==kGraceful ---");
        pipeline->Stop();
    }

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    LOG_INFO("Snapshot: {}", snapshot.ToString());

    // Deterministic result of the run: a normal Stop delivers the one tail
    // message, Abort delivers nothing.
    const int expectedTail = abort ? 0 : 1;
    const StopReason expectedReason = abort ? StopReason::kAborted : StopReason::kNormal;
    const bool tailOk = sink->Count() == expectedTail;
    const bool reasonOk = snapshot.reason == expectedReason;
    LOG_INFO("assertion: tail messages={} (expected {}), reason match={}", sink->Count(), expectedTail,
             reasonOk);
    if (!tailOk || !reasonOk) {
        LOG_ERROR("stop-token run did not match the expected outcome");
    }

    pipeline->DeInit();
    return tailOk && reasonOk;
}

} // namespace

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        if (!RunOnce(false)) {
            exitCode = 1;
        }
        if (!RunOnce(true)) {
            exitCode = 1;
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    if (exitCode == 0) {
        LOG_INFO("Stop delivered the tail message; Abort did not.");
    }
    return exitCode;
}

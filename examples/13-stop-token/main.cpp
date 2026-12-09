// A long-running module cooperating with the two stop tokens:
//   StopRequested()      set by both Stop() and Cancel(); "stop working"
//   InputStopRequested() set only by a normal Stop(); "stop producing, finish
//                        what the framework already delivered"
//   CancelRequested()    set only by Cancel(); "abort now"
//
// Run 1 calls Stop(): the source sees InputStopRequested and sends one tail
// message that the sink still drains. Run 2 calls Cancel(): the source sees
// CancelRequested and returns without producing.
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

// One Process() call is a long job split into 5 ms chunks. It polls the stop
// tokens between chunks, which is how a module notices a stop from inside a
// call the framework is waiting on.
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
            if (m_context->CancelRequested()) {
                LOG_WARN("[{}] abort: stop={} inputStop={} cancel={}", GetModuleName(),
                         m_context->StopRequested(), m_context->InputStopRequested(),
                         m_context->CancelRequested());
                m_finished = true;
                return;
            }
            if (m_context->InputStopRequested()) {
                LOG_INFO("[{}] drain: stop={} inputStop={} cancel={}; sending one tail message", GetModuleName(),
                         m_context->StopRequested(), m_context->InputStopRequested(),
                         m_context->CancelRequested());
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

    /// Read after Stop()/Cancel() returns, when the worker threads are joined.
    int Count() const { return m_count; }

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        ++m_count;
        LOG_INFO("[{}] consumed {} (total {})", GetModuleName(), inputMessage.Borrow<int>(), m_count);
    }

    void OnStop(ModuleStopKind kind) override {
        LOG_INFO("[{}] OnStop({}): consumed {} message(s)", GetModuleName(),
                 kind == ModuleStopKind::kNormal ? "kNormal" : "kCancelled", m_count);
    }

private:
    int m_count = 0;
};

bool RunOnce(bool cancel) {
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

    if (cancel) {
        LOG_INFO("--- Cancel(): expect CancelRequested=true, InputStopRequested=false ---");
        pipeline->Cancel();
    } else {
        LOG_INFO("--- Stop(): expect InputStopRequested=true ---");
        pipeline->Stop();
    }

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    LOG_INFO("Snapshot: {}", snapshot.ToString());

    // Deterministic result of the run: a normal Stop delivers the one tail
    // message, Cancel delivers nothing.
    const int expectedTail = cancel ? 0 : 1;
    const StopReason expectedReason = cancel ? StopReason::kCancelled : StopReason::kNormal;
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
        LOG_INFO("Stop delivered the tail message; Cancel did not.");
    }
    return exitCode;
}

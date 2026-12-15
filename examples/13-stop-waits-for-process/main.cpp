// Pipeline::Stop() is the single synchronous stop operation.
//
// Stop() does not jump into a running Module::Process() and has no stop-token
// polling API: an already-entered Process() call is allowed to return and Stop()
// waits for it. A worker that is between calls stops taking new work, every edge
// is shut down to wake blocked Push/Pull calls, and the remaining backlog is
// discarded and accounted on the edge.
//
// Run:   nexusflow_stop_waits_for_process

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

// A source whose single Process() call takes 200 ms. The framework never kills
// this call: Stop() waits for it to return, then the worker exits.
class SlowCallSourceModule : public Module {
public:
    explicit SlowCallSourceModule(const std::string& name) : Module(name) {}

    std::atomic<bool> insideProcess{false};
    std::atomic<int> calls{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            return;
        }
        insideProcess.store(true, std::memory_order_release);
        calls.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        insideProcess.store(false, std::memory_order_release);
        Broadcast(MakeMessage(m_calls++));
    }

private:
    int m_calls = 0;
};

class CountingSinkModule : public Module {
public:
    explicit CountingSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

bool WaitInsideProcess(const SlowCallSourceModule& source, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (source.insideProcess.load(std::memory_order_acquire)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

} // namespace

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        auto source = std::make_shared<SlowCallSourceModule>("Source");
        auto sink = std::make_shared<CountingSinkModule>("Sink");
        auto pipeline = PipelineBuilder()
                            .AddModule(source)
                            .AddModule(sink)
                            .Connect("Source", "Sink")
                            .Build(4);
        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);
        example::StartOrThrow(*pipeline);
        if (!WaitInsideProcess(*source, 3000)) {
            LOG_ERROR("Source never entered its slow Process() call");
            return 1;
        }

        const auto stopStart = std::chrono::steady_clock::now();
        const ErrorCode stopCode = pipeline->Stop();
        const auto stopMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stopStart).count();

        LOG_INFO("Stop() returned code={} after {} ms; Source.calls={}, Sink.received={}",
                 static_cast<int>(stopCode), stopMs, source->calls.load(), sink->received.load());
        const PipelineSnapshot snapshot = pipeline->GetSnapshot();
        LOG_INFO("Snapshot: {}", snapshot.ToString());

        if (stopCode != ErrorCode::SUCCESS) {
            LOG_ERROR("Stop() must complete successfully");
            exitCode = 1;
        }
        if (stopMs < 100) {
            LOG_ERROR("Stop() returned before the entered Process() call could finish");
            exitCode = 1;
        }
        if (source->insideProcess.load()) {
            LOG_ERROR("Stop() returned while Process() was still running");
            exitCode = 1;
        }
        if (snapshot.code != ErrorCode::SUCCESS || !snapshot.msg.empty()) {
            LOG_ERROR("Stopping is not an execution error");
            exitCode = 1;
        }

        // Stop() leaves the pipeline reusable: a later Start() runs it again and
        // there is no stop token that has to be cleared by module code.
        if (pipeline->Start() != ErrorCode::SUCCESS) {
            LOG_ERROR("the pipeline could not start again after Stop()");
            exitCode = 1;
        }
        if (!WaitInsideProcess(*source, 3000)) {
            LOG_ERROR("Source did not run again after restart");
            exitCode = 1;
        }
        pipeline->Stop();
        pipeline->DeInit();

        if (exitCode == 0) {
            LOG_INFO("Stop waited for the entered Process() and the pipeline restarted cleanly.");
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    return exitCode;
}

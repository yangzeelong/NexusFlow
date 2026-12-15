// Injecting work from the application thread through a passive source:
//   TryPush() never waits -- a full output edge returns kQueueFull;
//   Push()    blocks until the edge has room, so backpressure reaches the caller.
//
// A slow worker (20 ms/message) and an edge capacity of 2 keep the queue full
// most of the time, which makes the difference measurable.
//
// Run:   nexusflow_try_push

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <thread>

using namespace nexusflow;

namespace {

// A passive source has no input edge and never produces on its own; only
// Pipeline::Push()/TryPush() write to its output edge.
class PassiveSourceModule : public Module {
public:
    explicit PassiveSourceModule(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

class SlowWorkerModule : public Module {
public:
    explicit SlowWorkerModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        Broadcast(MakeMessage(inputMessage.Borrow<int>()));
    }
};

class CountingSinkModule : public Module {
public:
    explicit CountingSinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            ++m_count;
        }
    }

private:
    int m_count = 0;
};

const char* ResultName(PushResult result) {
    switch (result) {
    case PushResult::kOk:
        return "kOk";
    case PushResult::kNotRunning:
        return "kNotRunning";
    case PushResult::kUnknownModule:
        return "kUnknownModule";
    case PushResult::kNotSource:
        return "kNotSource";
    case PushResult::kNotPassiveSource:
        return "kNotPassiveSource";
    case PushResult::kQueueFull:
        return "kQueueFull";
    case PushResult::kClosed:
        return "kClosed";
    }
    return "unknown";
}

} // namespace

int main() {
    example::InitLogging();

    try {
        auto pipeline = PipelineBuilder()
                            .AddModule(std::make_shared<PassiveSourceModule>("Source"))
                            .AddModule(std::make_shared<SlowWorkerModule>("Worker"))
                            .AddModule(std::make_shared<CountingSinkModule>("Sink"))
                            .Connect("Source", "Worker")
                            .Connect("Worker", "Sink")
                            .Build(2);

        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);
        example::StartOrThrow(*pipeline);

        // TryPush: retry a refused value, count how often the edge was full.
        int accepted = 0;
        int attempts = 0;
        int full = 0;
        while (accepted < 30 && attempts < 10000) {
            ++attempts;
            const PushResult result = pipeline->TryPush("Source", MakeMessage(accepted));
            if (result == PushResult::kOk) {
                ++accepted;
            } else if (result == PushResult::kQueueFull) {
                ++full;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            } else {
                LOG_ERROR("TryPush failed with {}", ResultName(result));
                return 1;
            }
        }
        LOG_INFO("TryPush: accepted={} full={} attempts={}", accepted, full, attempts);

        // Wrong targets are rejected without touching a queue.
        LOG_INFO("TryPush(\"Worker\") -> {}", ResultName(pipeline->TryPush("Worker", MakeMessage(0))));
        LOG_INFO("TryPush(\"Nope\")  -> {}", ResultName(pipeline->TryPush("Nope", MakeMessage(0))));

        // Fill the edge completely, then time one blocking Push().
        while (pipeline->TryPush("Source", MakeMessage(-1)) == PushResult::kOk) {
        }
        const auto start = std::chrono::steady_clock::now();
        const PushResult blocked = pipeline->Push("Source", MakeMessage(-2));
        const double waitedMs =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
        LOG_INFO("Push() while full: {} after {:.1f} ms", ResultName(blocked), waitedMs);

        if (pipeline->Stop() != ErrorCode::SUCCESS) {
            LOG_ERROR("Stop() failed");
            return 1;
        }
        LOG_INFO("Snapshot: {}", pipeline->GetSnapshot().ToString());

        // A Stop() racing a full-queue TryPush is timing-dependent, so pin the
        // deterministic part of the contract instead: once Stop() returns,
        // injection is refused with kNotRunning, not kQueueFull.
        const PushResult afterStopTry = pipeline->TryPush("Source", MakeMessage(0));
        LOG_INFO("TryPush() after Stop: {}", ResultName(afterStopTry));
        if (afterStopTry != PushResult::kNotRunning) {
            LOG_ERROR("expected kNotRunning after Stop()");
            return 1;
        }

        LOG_INFO("Push() after Stop: {}", ResultName(pipeline->Push("Source", MakeMessage(0))));
        if (pipeline->DeInit() != ErrorCode::SUCCESS) {
            LOG_ERROR("DeInit() failed");
            return 1;
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

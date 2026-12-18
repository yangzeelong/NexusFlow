// Demonstrates the opt-in thread pool: instead of one thread per module, a
// fixed number of threads drives several modules.
//
// Run 1 uses the default (one thread per module); run 2 shares two threads
// between the four stages with kContiguous mapping. The pool counters are read
// while the pipeline runs; Stop() also retains the run's final counters until
// the next Start() clears them.

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>
#include <nexusflow/ThreadPoolMapping.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

using namespace nexusflow;

namespace {

// One linear stage: 1 ms of work per message. Stage0 has no input edge, so it
// produces; the other stages forward what they receive.
class StageModule : public Module {
public:
    explicit StageModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (!inputMessage.HasData()) {
            Broadcast(MakeMessage(m_next++));
            return;
        }
        Broadcast(MakeMessage(inputMessage.Borrow<int>()));
    }

private:
    int m_next = 0;
};

std::unique_ptr<Pipeline> BuildLinearPipeline() {
    return PipelineBuilder()
        .AddModule(std::make_shared<StageModule>("Stage0"))
        .AddModule(std::make_shared<StageModule>("Stage1"))
        .AddModule(std::make_shared<StageModule>("Stage2"))
        .AddModule(std::make_shared<StageModule>("Stage3"))
        .Connect("Stage0", "Stage1")
        .Connect("Stage1", "Stage2")
        .Connect("Stage2", "Stage3")
        .Build(8);
}

void PrintPoolStats(const char* label, Pipeline& pipeline) {
    const ThreadPoolSnapshot stats = pipeline.GetThreadPoolStats();
    LOG_INFO("[{}] pool rounds={} turns={} blocked={} idle={}", label, stats.roundsTotal,
             stats.turnsTotal, stats.blockedRoundsTotal, stats.idleRoundsTotal);
}

} // namespace

int main() {
    example::InitLogging();

    try {
        auto pipeline = BuildLinearPipeline();
        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);
        auto context = pipeline->GetContext();

        // Run 1: the default model, one thread per module.
        LOG_INFO("--- Run 1: one thread per module (default) ---");
        example::StartOrThrow(*pipeline);
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        PrintPoolStats("default", *pipeline);
        pipeline->Stop();

        // Run 2: two threads shared by the four stages, consecutive stages on the
        // same thread (kContiguous). Must be set before Start().
        LOG_INFO("--- Run 2: 2 shared threads, kContiguous ---");
        context->WithThreadPoolSize(2).WithThreadPoolMapping(ThreadPoolMapping::kContiguous);
        example::StartOrThrow(*pipeline);
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        PrintPoolStats("pool=2", *pipeline);
        pipeline->Stop();

        LOG_INFO("Snapshot: {}", pipeline->GetSnapshot().ToString());
        pipeline->DeInit();
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

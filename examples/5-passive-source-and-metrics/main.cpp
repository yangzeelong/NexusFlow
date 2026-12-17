// Demonstrates:
//   - a passive source fed from the application thread with Pipeline::Push()
//   - custom per-module metrics through PipelineContext::Intern()/Record()
//   - per-message timings (EnableMessageProfiler, off by default)
//   - the run-time snapshot (Pipeline::GetSnapshot)

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

using namespace nexusflow;

namespace {

// A passive source: it has no input edge and never produces on its own. The
// application feeds it through Pipeline::Push().
class PassiveSourceModule : public Module {
public:
    explicit PassiveSourceModule(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {
        // Nothing to do: the worker idles until Pipeline::Push() writes an edge.
    }
};

// Records a per-message latency metric into the pipeline context.
class WorkerModule : public Module {
public:
    explicit WorkerModule(const std::string& name) : Module(name) {}

    ErrorCode Init() override {
        m_context = GetContext();
        if (m_context) {
            // Intern once: the hot path then records under a handle, not a string.
            m_latency = m_context->Intern(GetModuleName() + ".latencyMs");
        }
        return ErrorCode::SUCCESS;
    }

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        const int value = inputMessage.Borrow<int>();
        const auto start = std::chrono::steady_clock::now();
        // A 2 ms sleep is rounded up to the ~15 ms system tick on Windows, so the
        // measured value is the real elapsed time, not the requested sleep.
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        const double elapsedMs =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
        if (m_context) {
            m_context->Record(m_latency, elapsedMs);
        }
        Broadcast(MakeMessage(value));
    }

private:
    std::shared_ptr<PipelineContext> m_context;
    PipelineContext::MetricHandle m_latency = 0;
};

// Consumes messages and shows the per-hop timings the pipeline collected.
class SinkModule : public Module {
public:
    explicit SinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        ++m_count;
        const auto& timings = inputMessage.GetMetaData().GetMessageTimings();
        LOG_EVERY_N(INFO, 10, "[{}] received {}; upstream stages timed={}", GetModuleName(),
                    inputMessage.Borrow<int>(), timings.size());
    }

private:
    int m_count = 0;
};

} // namespace

int main() {
    example::InitLogging();

    try {
        auto pipeline = PipelineBuilder()
                            .AddModule(std::make_shared<PassiveSourceModule>("Source"))
                            .AddModule(std::make_shared<WorkerModule>("Worker"))
                            .AddModule(std::make_shared<SinkModule>("Sink"))
                            .Connect("Source", "Worker")
                            .Connect("Worker", "Sink")
                            .Build(8);

        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);

        auto context = pipeline->GetContext();
        // Per-hop timings are off by default because the chain deep-copies a map
        // on every hop; this example turns them on to show the data.
        context->EnableMessageProfiler();

        example::StartOrThrow(*pipeline);

        // Feed the passive source from the application thread. Push() blocks
        // while an output edge is full, which is how backpressure reaches us.
        for (int i = 0; i < 50; ++i) {
            const PushResult result = pipeline->Push("Source", MakeMessage(i));
            if (result != PushResult::kOk) {
                LOG_WARN("Push({}) returned {}", i, static_cast<int>(result));
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }

        if (pipeline->Stop() != ErrorCode::SUCCESS) {
            throw std::runtime_error("Stop() failed");
        }
        LOG_INFO("Snapshot: {}", pipeline->GetSnapshot().ToString());
        if (pipeline->DeInit() != ErrorCode::SUCCESS) {
            throw std::runtime_error("DeInit() failed");
        }
        for (const auto& metric : context->GetReportedMetrics()) {
            LOG_INFO("metric {}: samples={} avg={:.3f} ms", metric.name, metric.samples, metric.Average());
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

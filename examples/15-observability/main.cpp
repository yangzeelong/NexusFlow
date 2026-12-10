// Two per-pipeline observability hooks:
//   PipelineContext::SetSink()  installs a log sink for this pipeline's worker
//                               threads only (the application thread keeps the
//                               process-wide sink);
//   PipelineContext::Profiler() is an isolated MetricsCollector whose timers
//                               report avg/min/max and p95/p99 over a bounded
//                               window of the most recent items.
//
// Run:   nexusflow_observability

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace nexusflow;

namespace {

// A sink that counts the records produced on the pipeline's worker threads and
// keeps the last message. Write() may be called from several workers at once,
// so the counters are atomic and the sample is mutex-protected.
class CountingSink : public log::LogSink {
public:
    void Write(const log::LogRecord& record) override {
        m_total.fetch_add(1, std::memory_order_relaxed);
        if (record.level == log::Level::INFO) {
            m_info.fetch_add(1, std::memory_order_relaxed);
        }
        std::lock_guard<std::mutex> lock(m_mutex);
        m_last = record.message;
    }

    std::uint64_t Total() const { return m_total.load(); }
    std::uint64_t Info() const { return m_info.load(); }
    std::string Last() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_last;
    }

private:
    std::atomic<std::uint64_t> m_total{0};
    std::atomic<std::uint64_t> m_info{0};
    mutable std::mutex m_mutex;
    std::string m_last;
};

// Active source: one message every 5 ms.
class TickerModule : public Module {
public:
    explicit TickerModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            LOG_WARN("[{}] source received an unexpected input", GetModuleName());
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        Broadcast(MakeMessage(m_sequence++));
    }

private:
    int m_sequence = 0;
};

// Times its own work into the pipeline-isolated profiler and logs one record
// per message, which is what the custom sink will count.
class TimedModule : public Module {
public:
    explicit TimedModule(const std::string& name) : Module(name) {}

    ErrorCode Init() override {
        auto context = GetContext();
        if (context) {
            m_profiler = &context->Profiler();
            m_timer = m_profiler->Intern(GetModuleName() + ".processMs");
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
        // A 2 ms sleep is rounded up to the ~15 ms system tick on Windows, so
        // the recorded value is the real elapsed time, not the requested sleep.
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        const double elapsedMs =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
        if (m_profiler != nullptr) {
            m_profiler->AddItems(m_timer, elapsedMs);
        }
        LOG_INFO("[{}] handled {}", GetModuleName(), value);
        Broadcast(MakeMessage(value));
    }

private:
    profiling::MetricsCollector* m_profiler = nullptr;
    profiling::MetricsCollector::TimerHandle m_timer = 0;
};

class SinkModule : public Module {
public:
    explicit SinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            ++m_count;
        }
    }

private:
    int m_count = 0;
};

} // namespace

int main() {
    example::InitLogging();

    try {
        auto pipeline = PipelineBuilder()
                            .AddModule(std::make_shared<TickerModule>("Source"))
                            .AddModule(std::make_shared<TimedModule>("Timed"))
                            .AddModule(std::make_shared<SinkModule>("Sink"))
                            .Connect("Source", "Timed")
                            .Connect("Timed", "Sink")
                            .Build(8);

        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);

        auto context = pipeline->GetContext();
        auto sink = std::make_shared<CountingSink>();
        // Only this pipeline's worker threads are redirected; the lines below,
        // logged from main, still go to the process-wide console sink.
        context->SetSink(sink);

        example::StartOrThrow(*pipeline);
        example::RunFor(1);
        example::StopAndDeInit(*pipeline);

        LOG_INFO("custom sink: records={} info={} last=\"{}\"", sink->Total(), sink->Info(), sink->Last());

        const std::vector<profiling::MetricSamples> stats = context->Profiler().Snapshot();
        if (stats.empty()) {
            LOG_ERROR("the pipeline profiler recorded no timers");
            return 1;
        }
        for (const auto& sample : stats) {
            LOG_INFO("timer {}: items={} avg={:.3f} ms p95={:.3f} ms p99={:.3f} ms window={} items / {:.1f} ms",
                     sample.name, sample.items, sample.AvgItemMs(), sample.p95Ms, sample.p99Ms,
                     sample.windowItems, sample.windowSpanMs);
        }

        // The Timed module logs once per handled message, all through the sink.
        if (sink->Info() == 0 || stats.front().items == 0) {
            LOG_ERROR("expected at least one sink record and one timer sample");
            return 1;
        }
        LOG_INFO("Per-pipeline log sink and profiler verified.");
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

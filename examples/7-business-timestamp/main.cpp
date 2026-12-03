// Timestamps belong to the application, not to MessageMeta. This example keeps
// the event time in the payload (TimedData) and shows that it survives forwarding
// through several modules unchanged. Elapsed time is measured with a monotonic
// clock, not by subtracting wall-clock values.
//
// Run:   nexusflow_business_timestamp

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

struct TimedData {
    uint64_t timestamp = 0;   // Event time: Unix Epoch ms from system_clock
    uint64_t monotonicMs = 0; // Process-local steady_clock ms, for elapsed time only
    int value = 0;
};

// Wall clock: an externally meaningful event time. It can jump when the system
// time is adjusted, so it must not be used to measure elapsed durations.
uint64_t GetCurrentTimestampMs() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

// Monotonic clock: only for measuring how long a frame took inside this process.
uint64_t GetMonotonicMs() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count());
}

// Stamps every frame with the wall clock before handing it to the DAG.
class SourceModule : public Module {
public:
    explicit SourceModule(const std::string& name, int intervalMs)
        : Module(name), m_intervalMs(intervalMs) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            LOG_WARN("[{}] source received an unexpected input", GetModuleName());
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(m_intervalMs));

        TimedData data;
        data.timestamp = GetCurrentTimestampMs();
        data.monotonicMs = GetMonotonicMs();
        data.value = m_next++;
        LOG_INFO("[{}] produced value={} timestamp={}", GetModuleName(), data.value, data.timestamp);
        Broadcast(MakeMessage(data));
    }

private:
    int m_intervalMs;
    int m_next = 0;
};

// Reads the business data and forwards the original Message, so both the
// payload timestamp and framework metadata (for example messageId) are kept.
class ForwardModule : public Module {
public:
    explicit ForwardModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasType<TimedData>()) {
            return;
        }
        const TimedData& data = inputMessage.Borrow<TimedData>();
        LOG_INFO("[{}] forwarding value={} timestamp={}", GetModuleName(), data.value, data.timestamp);
        Broadcast(inputMessage);
    }
};

// The last stage reads both fields and computes how long the frame has travelled.
class SinkModule : public Module {
public:
    explicit SinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasType<TimedData>()) {
            return;
        }
        const TimedData& data = inputMessage.Borrow<TimedData>();
        // Elapsed time uses the monotonic clock; the wall-clock timestamp is
        // reported for its external meaning, never subtracted.
        const uint64_t now = GetMonotonicMs();
        const uint64_t ageMs = now >= data.monotonicMs ? now - data.monotonicMs : 0;
        LOG_INFO("[{}] received value={} timestamp={} age={} ms", GetModuleName(), data.value,
                 data.timestamp, ageMs);
    }
};

} // namespace

int main() {
    example::InitLogging();

    try {
        auto source = std::make_shared<SourceModule>("Source", 100);
        auto forward1 = std::make_shared<ForwardModule>("Forward1");
        auto forward2 = std::make_shared<ForwardModule>("Forward2");
        auto sink = std::make_shared<SinkModule>("Sink");

        auto pipeline = PipelineBuilder()
                            .AddModule(source)
                            .AddModule(forward1)
                            .AddModule(forward2)
                            .AddModule(sink)
                            .Connect("Source", "Forward1")
                            .Connect("Forward1", "Forward2")
                            .Connect("Forward2", "Sink")
                            .Build(8);
        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::RunPipeline(*pipeline, 3);
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

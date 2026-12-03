// Timestamps belong to the application, not to MessageMeta. This example keeps
// the creation time in the payload (TimedData) and shows that it survives copies
// and forwarding through several modules unchanged.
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
    uint64_t timestamp = 0; // Unix Epoch milliseconds, written by the producer
    int value = 0;
};

uint64_t GetCurrentTimestampMs() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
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
        data.value = m_next++;
        LOG_INFO("[{}] produced value={} timestamp={}", GetModuleName(), data.value, data.timestamp);
        Broadcast(MakeMessage(data));
    }

private:
    int m_intervalMs;
    int m_next = 0;
};

// Reads the business data and forwards it; the timestamp is part of the payload,
// so it is copied with it and never rewritten by the framework.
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
        Broadcast(MakeMessage(data));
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
        const uint64_t now = GetCurrentTimestampMs();
        const uint64_t ageMs = now >= data.timestamp ? now - data.timestamp : 0;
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

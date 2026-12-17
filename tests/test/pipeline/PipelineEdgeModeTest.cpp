#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/Stats.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace nexusflow;

constexpr int kMessages = 40;

/// A boundary source fed only by Pipeline::Push(), so the produced sequence is
/// exactly known and can be checked as a set.
class PassiveSequenceSource : public Module {
public:
    explicit PassiveSequenceSource(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message& inputMessage) override { (void)inputMessage; }
};

/// Records every payload it sees, in arrival order.
class SequenceSink : public Module {
public:
    explicit SequenceSink(const std::string& name, std::chrono::milliseconds delay = std::chrono::milliseconds(1))
        : Module(name), m_delay(delay) {}

    std::vector<int> Received() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_received;
    }

protected:
    void Process(Message& inputMessage) override {
        const int* value = inputMessage.BorrowPtr<int>();
        if (value != nullptr) {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_received.push_back(*value);
        }
        std::this_thread::sleep_for(m_delay);
    }

private:
    mutable std::mutex m_mutex;
    std::vector<int> m_received;
    std::chrono::milliseconds m_delay;
};

/// Parks inside its first Process() call until released, so a one-slot edge fills
/// and keeps being replaced deterministically.
class GatedSink : public Module {
public:
    explicit GatedSink(const std::string& name) : Module(name) {}

    void Release() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_open = true;
        m_cv.notify_all();
    }

    std::vector<int> Received() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_received;
    }

protected:
    void Process(Message& inputMessage) override {
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            m_cv.wait(lock, [this] { return m_open; });
        }
        const int* value = inputMessage.BorrowPtr<int>();
        if (value != nullptr) {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_received.push_back(*value);
        }
    }

private:
    mutable std::mutex m_mutex;
    std::condition_variable m_cv;
    bool m_open = false;
    std::vector<int> m_received;
};

/// Emits a fixed number of messages per invocation; used to exceed an output cap.
class OverEmitterSink : public Module {
public:
    explicit OverEmitterSink(const std::string& name, int perInput) : Module(name), m_perInput(perInput) {}

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        for (int i = 0; i < m_perInput; ++i) {
            Broadcast(MakeMessage(i));
        }
    }

private:
    int m_perInput;
};

/// Emits one Broadcast plus one SendTo in the same invocation: a contract error.
class BroadcastThenSendModule : public Module {
public:
    explicit BroadcastThenSendModule(const std::string& name, const std::string& target)
        : Module(name), m_target(target) {}

protected:
    void Process(Message&) override {
        Broadcast(MakeMessage(1));
        SendTo(m_target, MakeMessage(2));
    }

private:
    std::string m_target;
};

/// Emits once and then throws: the staged output must not be delivered.
class BroadcastThenThrowModule : public Module {
public:
    explicit BroadcastThenThrowModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {
        Broadcast(MakeMessage(1));
        throw std::runtime_error("deliberate failure after the output was staged");
    }
};

/// Sends twice but catches the contract error, then returns normally. The first
/// output must still be discarded and the invocation reported as failed.
class CaughtViolationModule : public Module {
public:
    explicit CaughtViolationModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {
        Broadcast(MakeMessage(1));
        try {
            Broadcast(MakeMessage(2));
        } catch (const std::logic_error&) {
            // Swallowing the contract error must not turn the call successful.
        }
    }
};

/// Waits until the named module records a failed invocation.
bool WaitForFailure(Pipeline& pipeline, const std::string& moduleName, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot live = pipeline.GetSnapshot();
        for (const ModuleSnapshot& candidate : live.modules) {
            if (candidate.name == moduleName && candidate.failedTotal > 0) {
                return true;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

// Modules created by the factory for the YAML path, which needs class names.
class YamlEchoSource : public Module {
public:
    explicit YamlEchoSource(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override { Broadcast(MakeMessage(1)); }
};

class YamlCountingSink : public Module {
public:
    explicit YamlCountingSink(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {}
};

/// Writes a temporary YAML config and removes it again, so the YAML parity test
/// needs no fixtures directory.
class TempYamlFile {
public:
    explicit TempYamlFile(const std::string& content) {
        static int counter = 0;
        m_path = "nexusflow_edge_mode_test_" + std::to_string(counter++) + ".yaml";
        std::ofstream out(m_path);
        out << content;
    }

    ~TempYamlFile() { std::remove(m_path.c_str()); }

    const std::string& Path() const { return m_path; }

private:
    std::string m_path;
};

} // namespace

NEXUSFLOW_REGISTER_MODULE(YamlEchoSource);
NEXUSFLOW_REGISTER_MODULE(YamlCountingSink);

// The two delivery contracts are parameter combinations, not a mode enum:
//   reliable = bounded capacity + kBlock
//   latest   = capacity 1 + kDropOldest
// This test pins the reliable combination: a bounded edge with backpressure
// delivers every pushed sequence number exactly once.
TEST(PipelineEdgeModeTest, ReliableParametersDeliverEverySequenceExactlyOnce) {
    for (int capacity : {1, 2, 8}) {
        auto source = std::make_shared<PassiveSequenceSource>("rel-source");
        auto sink = std::make_shared<SequenceSink>("rel-sink");
        auto pipeline = PipelineBuilder()
                            .AddModule(source)
                            .AddModule(sink)
                            .Connect("rel-source", "rel-sink")
                            .Build(capacity);
        ASSERT_NE(pipeline, nullptr) << "capacity " << capacity;
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

        for (int i = 0; i < kMessages; ++i) {
            ASSERT_EQ(pipeline->Push("rel-source", MakeMessage(i)), PushResult::kOk) << "capacity " << capacity;
        }
        // Stop() is immediate and does not drain; wait until the sink has consumed
        // every pushed message before stopping so this test checks reliable delivery.
        const auto drainDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < drainDeadline &&
               sink->Received().size() < static_cast<std::size_t>(kMessages)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(sink->Received().size(), static_cast<std::size_t>(kMessages)) << "capacity " << capacity;
        ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS) << "capacity " << capacity;

        std::vector<int> received = sink->Received();
        ASSERT_EQ(received.size(), static_cast<std::size_t>(kMessages)) << "capacity " << capacity;
        std::sort(received.begin(), received.end());
        for (int i = 0; i < kMessages; ++i) {
            EXPECT_EQ(received[static_cast<std::size_t>(i)], i) << "capacity " << capacity;
        }

        const PipelineSnapshot after = pipeline->GetSnapshot();
        EXPECT_EQ(after.code, ErrorCode::SUCCESS) << "capacity " << capacity;
        EXPECT_TRUE(after.msg.empty()) << "capacity " << capacity;
        ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    }
}

// The latest combination is two pipeline-level parameters: capacity 1 and
// kDropOldest. One message is processed per invocation, so while the consumer is
// parked the one-slot edge keeps replacing its value; the consumer must see the
// newest frame, and every eviction is charged to the edge.
TEST(PipelineEdgeModeTest, LatestParametersKeepOnlyTheNewestValue) {
    auto source = std::make_shared<PassiveSequenceSource>("latest-source");
    auto sink = std::make_shared<GatedSink>("latest-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("latest-source", "latest-sink")
                        .Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // The sink parks on its first message, so the one-slot edge keeps evicting.
    for (int i = 1; i <= 30; ++i) {
        ASSERT_EQ(pipeline->Push("latest-source", MakeMessage(i)), PushResult::kOk);
    }
    sink->Release();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool sawNewest = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const std::vector<int> seen = sink->Received();
        if (!seen.empty() && seen.back() == 30) {
            sawNewest = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(sawNewest) << "the latest parameter set must deliver the newest frame after a stall";

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const std::vector<int> received = sink->Received();
    for (std::size_t i = 1; i < received.size(); ++i) {
        EXPECT_LT(received[i - 1], received[i]) << "the consumer saw an older frame after a newer one";
    }
    EXPECT_EQ(received.back(), 30);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), 1u);
    EXPECT_EQ(after.edges[0].size, 0u);
    EXPECT_GT(after.edges[0].droppedTotal, 0u) << "evictions must be charged to the edge";
    EXPECT_EQ(after.edges[0].pushedTotal, after.edges[0].poppedTotal + after.edges[0].droppedTotal +
                                              after.edges[0].discardedTotal)
        << "pushed == popped + evicted + discarded must hold on a stopped pipeline";

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// One Broadcast to N downstream edges is one logical output, so fan-out is legal
// and must not trip the single-output check.
TEST(PipelineEdgeModeTest, OneBroadcastToTwoEdgesIsOneOutput) {
    auto source = std::make_shared<PassiveSequenceSource>("fan-source");
    auto emitter = std::make_shared<OverEmitterSink>("fan-emitter", 1);
    auto first = std::make_shared<SequenceSink>("fan-first");
    auto second = std::make_shared<SequenceSink>("fan-second");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(emitter)
                        .AddModule(first)
                        .AddModule(second)
                        .Connect("fan-source", "fan-emitter")
                        .Connect("fan-emitter", "fan-first")
                        .Connect("fan-emitter", "fan-second")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("fan-source", MakeMessage(1)), PushResult::kOk);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        if (!first->Received().empty() && !second->Received().empty()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(first->Received().size(), std::size_t(1));
    EXPECT_EQ(second->Received().size(), std::size_t(1));
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.code, ErrorCode::SUCCESS) << "one Broadcast is one output, even to two edges";
    EXPECT_TRUE(after.msg.empty());

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// Broadcast followed by SendTo is a second logical output: the invocation is
// invalid and neither edge may receive it.
TEST(PipelineEdgeModeTest, BroadcastThenSendToFailsTheInvocation) {
    auto source = std::make_shared<PassiveSequenceSource>("bs-source");
    auto emitter = std::make_shared<BroadcastThenSendModule>("bs-emitter", "bs-emitter -> bs-second");
    auto first = std::make_shared<SequenceSink>("bs-first");
    auto second = std::make_shared<SequenceSink>("bs-second");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(emitter)
                        .AddModule(first)
                        .AddModule(second)
                        .Connect("bs-source", "bs-emitter")
                        .Connect("bs-emitter", "bs-first")
                        .Connect("bs-emitter", "bs-second")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("bs-source", MakeMessage(1)), PushResult::kOk);
    EXPECT_TRUE(WaitForFailure(*pipeline, "bs-emitter", 5000));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_TRUE(first->Received().empty()) << "the first staged output must not be delivered";
    EXPECT_TRUE(second->Received().empty());
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.code, ErrorCode::FAILURE);
    EXPECT_NE(after.msg.find("bs-emitter"), std::string::npos) << after.msg;

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// A business catch around the contract error must not turn the invocation into a
// success: the staged first output is still discarded and the run is failed.
TEST(PipelineEdgeModeTest, CaughtSecondOutputStillFailsTheInvocation) {
    auto source = std::make_shared<PassiveSequenceSource>("catch-source");
    auto emitter = std::make_shared<CaughtViolationModule>("catch-emitter");
    auto first = std::make_shared<SequenceSink>("catch-first");
    auto second = std::make_shared<SequenceSink>("catch-second");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(emitter)
                        .AddModule(first)
                        .AddModule(second)
                        .Connect("catch-source", "catch-emitter")
                        .Connect("catch-emitter", "catch-first")
                        .Connect("catch-emitter", "catch-second")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("catch-source", MakeMessage(1)), PushResult::kOk);
    EXPECT_TRUE(WaitForFailure(*pipeline, "catch-emitter", 5000));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_TRUE(first->Received().empty());
    EXPECT_TRUE(second->Received().empty());
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.code, ErrorCode::FAILURE);
    EXPECT_NE(after.msg.find("catch-emitter"), std::string::npos) << after.msg;

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// A module that throws after staging its output must not leak that output.
TEST(PipelineEdgeModeTest, StagedOutputIsDroppedWhenProcessThrows) {
    auto source = std::make_shared<PassiveSequenceSource>("throw-source");
    auto emitter = std::make_shared<BroadcastThenThrowModule>("throw-emitter");
    auto sink = std::make_shared<SequenceSink>("throw-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(emitter)
                        .AddModule(sink)
                        .Connect("throw-source", "throw-emitter")
                        .Connect("throw-emitter", "throw-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("throw-source", MakeMessage(1)), PushResult::kOk);
    EXPECT_TRUE(WaitForFailure(*pipeline, "throw-emitter", 5000));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_TRUE(sink->Received().empty()) << "a throwing invocation must deliver nothing";
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.code, ErrorCode::FAILURE);
    EXPECT_NE(after.msg.find("throw-emitter"), std::string::npos) << after.msg;

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineEdgeModeTest, BuildRejectsANonPositiveCapacity) {    auto source = std::make_shared<PassiveSequenceSource>("bad-capacity-source");
    auto sink = std::make_shared<SequenceSink>("bad-capacity-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("bad-capacity-source", "bad-capacity-sink")
                        .Build(0);
    EXPECT_EQ(pipeline, nullptr) << "an edge capacity must be positive";
}

// One invocation may emit at most one logical output. A module that sends twice
// marks its invocation invalid: the first staged output is discarded, the
// invocation counts as failed, and the downstream receives nothing.
TEST(PipelineEdgeModeTest, SecondOutputFailsTheInvocationWithNoDelivery) {
    auto source = std::make_shared<PassiveSequenceSource>("limit-source");
    auto emitter = std::make_shared<OverEmitterSink>("limit-emitter", 2);
    auto sink = std::make_shared<SequenceSink>("limit-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(emitter)
                        .AddModule(sink)
                        .Connect("limit-source", "limit-emitter")
                        .Connect("limit-emitter", "limit-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("limit-source", MakeMessage(1)), PushResult::kOk);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot live = pipeline->GetSnapshot();
        const ModuleSnapshot* module = nullptr;
        for (const ModuleSnapshot& candidate : live.modules) {
            if (candidate.name == "limit-emitter") {
                module = &candidate;
            }
        }
        if (module != nullptr && module->failedTotal > 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.code, ErrorCode::FAILURE) << "a second output must fail the run";
    EXPECT_NE(after.msg.find("limit-emitter"), std::string::npos) << after.msg;
    EXPECT_TRUE(sink->Received().empty()) << "the invalid invocation must not deliver its first output";

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// A YAML pipeline states the same pipeline-level parameters, so the "latest"
// behaviour is a file configuration too: capacity 1 + dropOldest.
TEST(PipelineEdgeModeTest, YamlParametersConfigureTheLatestCombination) {
    TempYamlFile yaml(R"(graph:
  name: EdgeModeYamlGraph
  messageQueueCapacity: 1
  queueFullPolicy: dropOldest
  modules:
    - name: yaml-latest-source
      class: YamlEchoSource
    - name: yaml-latest-sink
      class: YamlCountingSink
  connections:
    - from: yaml-latest-source
      to: yaml-latest-sink
)");

    std::unique_ptr<Pipeline> pipeline = Pipeline::CreateFromYaml(yaml.Path());
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    ASSERT_EQ(snapshot.edges.size(), 1u);
    EXPECT_EQ(snapshot.edges[0].capacity, std::size_t(1));
    ASSERT_NE(pipeline->GetContext(), nullptr);
    EXPECT_EQ(pipeline->GetContext()->GetQueueFullPolicy(), QueueFullPolicy::kDropOldest);

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineEdgeModeTest, YamlRejectsAnUnknownQueuePolicy) {
    TempYamlFile yaml(R"(graph:
  name: EdgeModeBadYamlGraph
  messageQueueCapacity: 8
  queueFullPolicy: newest
  modules:
    - name: bad-policy-source
      class: YamlEchoSource
    - name: bad-policy-sink
      class: YamlCountingSink
  connections:
    - from: bad-policy-source
      to: bad-policy-sink
)");

    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

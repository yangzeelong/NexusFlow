#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

constexpr int kRunMs = 40;

class TimingSourceModule : public Module {
public:
    explicit TimingSourceModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        Broadcast(std::move(MakeMessage(1)));
    }
};

class TimingSinkModule : public Module {
public:
    explicit TimingSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> messagesWithSourceTiming{0};
    std::atomic<int> messagesReceived{0};

protected:
    void Process(Message& inputMessage) override {
        messagesReceived.fetch_add(1, std::memory_order_relaxed);
        // The dispatcher adds the producing module's elapsed time before the
        // message leaves the source stage, so it must be visible here when the
        // timing chain is enabled.
        if (inputMessage.GetMetaData().GetMessageTimings().count("source") > 0) {
            messagesWithSourceTiming.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

// A stage that emits before clearing the input Message. The timing state must
// keep the upstream map alive through the commit after Process() returns.
class ClearingTimingStage : public Module {
public:
    explicit ClearingTimingStage(const std::string& name) : Module(name) {}

    std::atomic<int> processed{0};

protected:
    void Process(Message& inputMessage) override {
        Broadcast(std::move(MakeMessage(1)));
        inputMessage = Message();
        processed.fetch_add(1, std::memory_order_relaxed);
    }
};

class TimingCollectorModule : public Module {
public:
    explicit TimingCollectorModule(const std::string& name) : Module(name) {}

    std::atomic<int> receivedWithBothTimings{0};

protected:
    void Process(Message& inputMessage) override {
        const auto& timings = inputMessage.GetMetaData().GetMessageTimings();
        if (timings.count("source") > 0 && timings.count("clearing") > 0) {
            receivedWithBothTimings.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

} // namespace

TEST(PipelineTimingTest, OutputMessagesCarryUpstreamModuleTimings) {
    auto source = std::make_shared<TimingSourceModule>("source");
    auto sink = std::make_shared<TimingSinkModule>("sink");

    // The chain is opt-in and off by default, because propagating the timings map
    // deep-copies it on every hop. A pipeline turns it on through its context.
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableMessageMetrics();
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_GT(sink->messagesReceived.load(std::memory_order_relaxed), 0);
    EXPECT_GT(sink->messagesWithSourceTiming.load(std::memory_order_relaxed), 0);
}

// Pins the shipped default. Propagating stage timings deep-copies a map on every
// hop, which measured roughly 2x the end-to-end throughput, so a pipeline that
// never calls PipelineContext::EnableMessageMetrics() must not pay it.
TEST(PipelineTimingTest, MessageProfilingIsOffByDefault) {
    auto source = std::make_shared<TimingSourceModule>("source");
    auto sink = std::make_shared<TimingSinkModule>("sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_GT(sink->messagesReceived.load(std::memory_order_relaxed), 0);
    EXPECT_EQ(sink->messagesWithSourceTiming.load(std::memory_order_relaxed), 0);
}

TEST(PipelineTimingTest, ClearingInputInProcessKeepsUpstreamTimingsAlive) {
    auto source = std::make_shared<TimingSourceModule>("source");
    auto clearing = std::make_shared<ClearingTimingStage>("clearing");
    auto collector = std::make_shared<TimingCollectorModule>("collector");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(clearing)
                        .AddModule(collector)
                        .Connect("source", "clearing")
                        .Connect("clearing", "collector")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableMessageMetrics();
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_GT(clearing->processed.load(std::memory_order_relaxed), 0);
    EXPECT_GT(collector->receivedWithBothTimings.load(std::memory_order_relaxed), 0)
        << "clearing the input Message in Process() must not invalidate upstream timing for the output";
}

#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/Stats.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

constexpr int kEmitCount = 8;

class BurstSource : public Module {
public:
    explicit BurstSource(const std::string& name) : Module(name) {}

    std::atomic<int> emitted{0};

protected:
    void Process(Message&) override {
        if (m_emitted < kEmitCount) {
            ++m_emitted;
            emitted.store(m_emitted, std::memory_order_relaxed);
            Broadcast(std::move(MakeMessage(m_emitted)));
        }
    }

private:
    int m_emitted = 0;
};

class SignallingSlowSink : public Module {
public:
    explicit SignallingSlowSink(const std::string& name, std::chrono::milliseconds delay)
        : Module(name), m_delay(delay) {}

    std::atomic<int> received{0};
    std::atomic<bool> insideProcess{false};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        insideProcess.store(true, std::memory_order_relaxed);
        std::this_thread::sleep_for(m_delay);
        insideProcess.store(false, std::memory_order_relaxed);
    }

private:
    std::chrono::milliseconds m_delay;
};

/// Fails its first invocation, then behaves normally. Used to prove the execution
/// result is scoped to one run instead of the lifetime counters.
class ThrowOnceSink : public Module {
public:
    explicit ThrowOnceSink(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        if (!m_threw) {
            m_threw = true;
            throw std::runtime_error("deliberate test failure");
        }
    }

private:
    bool m_threw = false;
};

bool WaitForEdgePushedTotal(Pipeline& pipeline, std::size_t edgeIndex, std::uint64_t target,
                            std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot snapshot = pipeline.GetSnapshot();
        if (snapshot.edges.size() > edgeIndex && snapshot.edges[edgeIndex].pushedTotal >= target) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

bool WaitForFlag(const std::atomic<bool>& flag, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (flag.load(std::memory_order_relaxed)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

const ModuleSnapshot* FindModule(const PipelineSnapshot& snapshot, const std::string& name) {
    for (const ModuleSnapshot& module : snapshot.modules) {
        if (module.name == name) {
            return &module;
        }
    }
    return nullptr;
}

} // namespace

// Stop() is synchronous and does not interrupt a running Process(): the stage
// that was inside a long Process() call is what stopPipelineMs/exitLoopMs show.
TEST(PipelineStopTimingTest, StopWaitsForSlowProcessAndReportsExitLoopTime) {
    auto source = std::make_shared<BurstSource>("timing-source");
    auto sink = std::make_shared<SignallingSlowSink>("timing-sink", std::chrono::milliseconds(100));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("timing-source", "timing-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    ASSERT_TRUE(WaitForFlag(sink->insideProcess, std::chrono::milliseconds(5000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    const ModuleSnapshot* sinkSnapshot = FindModule(snapshot, "timing-sink");
    const ModuleSnapshot* sourceSnapshot = FindModule(snapshot, "timing-source");
    ASSERT_NE(sinkSnapshot, nullptr);
    ASSERT_NE(sourceSnapshot, nullptr);
    EXPECT_GE(sinkSnapshot->exitLoopMs, 20u) << "the stop waited for the stage inside Process()";
    EXPECT_GE(snapshot.stopPipelineMs, sinkSnapshot->exitLoopMs) << "the join is part of the whole stop";
    ASSERT_EQ(snapshot.edges.size(), 1u);
    EXPECT_EQ(snapshot.edges[0].size, 0u) << "Stop() clears the edge backlog";
    EXPECT_GT(snapshot.edges[0].discardedTotal, 0u) << "Stop() discards backlog instead of draining";

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// The timing describes the stop that just happened. A snapshot taken during the
// next run must not report the previous run's numbers.
TEST(PipelineStopTimingTest, StartForgetsThePreviousStopTiming) {
    auto source = std::make_shared<BurstSource>("restart-timing-source");
    auto sink = std::make_shared<SignallingSlowSink>("restart-timing-sink", std::chrono::milliseconds(200));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("restart-timing-source", "restart-timing-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    ASSERT_TRUE(WaitForFlag(sink->insideProcess, std::chrono::milliseconds(5000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot afterStop = pipeline->GetSnapshot();
    const ModuleSnapshot* sinkAfterStop = FindModule(afterStop, "restart-timing-sink");
    ASSERT_NE(sinkAfterStop, nullptr);
    EXPECT_GT(sinkAfterStop->exitLoopMs, 0u) << "the stop should have been measured";
    EXPECT_GT(afterStop.stopPipelineMs, 0u);

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    const PipelineSnapshot afterStart = pipeline->GetSnapshot();
    EXPECT_EQ(afterStart.stopPipelineMs, 0u) << "a running pipeline reports no stop timing";
    for (const ModuleSnapshot& module : afterStart.modules) {
        EXPECT_EQ(module.exitLoopMs, 0u) << module.name << ": cleared by Start()";
    }

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// Before anything stopped, the numbers are zero rather than stale or garbage.
TEST(PipelineStopTimingTest, SnapshotReportsZeroTimingBeforeAnyStop) {
    auto source = std::make_shared<BurstSource>("fresh-timing-source");
    auto sink = std::make_shared<SignallingSlowSink>("fresh-timing-sink", std::chrono::milliseconds(1));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("fresh-timing-source", "fresh-timing-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    EXPECT_EQ(snapshot.stopPipelineMs, 0u);
    ASSERT_EQ(snapshot.modules.size(), 2u);
    for (const ModuleSnapshot& module : snapshot.modules) {
        EXPECT_EQ(module.exitLoopMs, 0u) << module.name;
    }

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// The execution result is separate from Stop()'s return code: Stop discarding
// backlog is expected and never marks the run failed; a Module execution error
// is not erased by Stop() succeeding, and the next run starts clean.
TEST(PipelineExecutionResultTest, CleanStopKeepsExecutionResultSuccess) {
    auto source = std::make_shared<BurstSource>("report-source");
    auto sink = std::make_shared<SignallingSlowSink>("report-sink", std::chrono::milliseconds(20));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("report-source", "report-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    const PipelineSnapshot during = pipeline->GetSnapshot();
    EXPECT_EQ(during.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(during.msg.empty());

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), 1u);
    EXPECT_GT(after.edges[0].discardedTotal, 0u);
    EXPECT_EQ(after.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(after.msg.empty());

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineExecutionResultTest, FailureIsScopedToTheRunThatFailed) {
    auto source = std::make_shared<BurstSource>("report-fail-source");
    auto sink = std::make_shared<ThrowOnceSink>("report-fail-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("report-fail-source", "report-fail-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(5000);
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot live = pipeline->GetSnapshot();
        const ModuleSnapshot* module = FindModule(live, "report-fail-sink");
        if (module != nullptr && module->failedTotal > 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS) << "Stop() itself completed even though the run failed";
    const PipelineSnapshot afterFail = pipeline->GetSnapshot();
    EXPECT_EQ(afterFail.code, ErrorCode::FAILURE) << "a throwing invocation marks this run failed";
    EXPECT_NE(afterFail.msg.find("report-fail-sink"), std::string::npos) << afterFail.msg;
    EXPECT_NE(afterFail.msg.find("deliberate test failure"), std::string::npos) << afterFail.msg;

    // The lifetime counter is monotonic; Start() resets the per-run result so the
    // second run is not condemned by the first one.
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    const PipelineSnapshot whileRunning = pipeline->GetSnapshot();
    EXPECT_EQ(whileRunning.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(whileRunning.msg.empty());
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const PipelineSnapshot afterRestart = pipeline->GetSnapshot();
    const ModuleSnapshot* module = FindModule(afterRestart, "report-fail-sink");
    ASSERT_NE(module, nullptr);
    EXPECT_GT(module->failedTotal, 0u) << "the cumulative counter keeps the history";
    EXPECT_EQ(afterRestart.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(afterRestart.msg.empty());

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

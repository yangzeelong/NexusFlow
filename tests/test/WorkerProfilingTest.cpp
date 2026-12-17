#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/MetricsCollector.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/common/ViewPtr.hpp>

#include "../../src/base/Define.hpp"
#include "../../src/module/ModuleRuntime.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

/// Emits one message per call, so a profiled source worker stays busy.
class ProfiledSourceModule : public Module {
public:
    explicit ProfiledSourceModule(const std::string& name) : Module(name) {}

    std::atomic<int> produced{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        produced.fetch_add(1, std::memory_order_relaxed);
        Broadcast(MakeMessage(1));
    }
};

/// Counts the messages a profiled batch worker hands to it.
class ProfiledSinkModule : public Module {
public:
    explicit ProfiledSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        received.fetch_add(1, std::memory_order_relaxed);
    }
};

/// Throws on its first invocation, then behaves like a normal source.
class ProfiledFailOnceModule : public Module {
public:
    explicit ProfiledFailOnceModule(const std::string& name) : Module(name) {}

    std::atomic<int> calls{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        if (calls.fetch_add(1, std::memory_order_relaxed) == 0) {
            throw std::runtime_error("expected profiling test failure");
        }
        Broadcast(MakeMessage(1));
    }
};

} // namespace

// Profiling is opt-in per module. These two tests cover both loop shapes: a
// source worker times Process only, a worker with input queues times both the
// wait and the batch it processes.
TEST(WorkerProfilingTest, ProfileTimersRecordTheSourceProcessTimer) {
    auto module = std::make_shared<ProfiledSourceModule>("profiled_source");
    Config config;
    config.Add<bool>("moduleProfiler", true);
    ModuleRuntime worker(module, config);

    ASSERT_EQ(worker.Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    worker.Stop();

    ASSERT_GT(module->produced.load(std::memory_order_relaxed), 0);

    auto& registry = profiling::MetricsCollector::Instance();
    profiling::MetricSamples stats;
    ASSERT_TRUE(registry.GetStats("PROFILED_SOURCE_PROCESS", stats));
    EXPECT_GT(stats.items, 0U);
    // A source never pulls from an input queue, so it has no wait timer.
    EXPECT_FALSE(registry.GetStats("PROFILED_SOURCE_WAIT", stats));
}

TEST(WorkerProfilingTest, ProfileTimersRecordWaitAndBatchProcessTimers) {
    auto module = std::make_shared<ProfiledSinkModule>("profiled_sink");
    Config config;
    config.Add<bool>("moduleProfiler", true);
    ModuleRuntime worker(module, config);

    MessageQueue queue(64);
    worker.AddInputQueue("in", ViewPtr<MessageQueue>{&queue});

    ASSERT_EQ(worker.Start(), ErrorCode::SUCCESS);
    for (int i = 0; i < 32; ++i) {
        queue.push(MakeMessage(i));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    worker.Stop();

    EXPECT_GT(module->received.load(std::memory_order_relaxed), 0);

    auto& registry = profiling::MetricsCollector::Instance();
    profiling::MetricSamples stats;
    ASSERT_TRUE(registry.GetStats("PROFILED_SINK_WAIT", stats));
    EXPECT_GT(stats.items, 0U);
    ASSERT_TRUE(registry.GetStats("PROFILED_SINK_PROCESS", stats));
    EXPECT_GT(stats.items, 0U);
    // The batch path declares one item per message, so the count follows the
    // messages rather than the iterations.
    EXPECT_GE(stats.items, 1U);
}

TEST(WorkerProfilingTest, ProfileProfilerRecordsDroppedAndFailedCounters) {
    auto sink = std::make_shared<ProfiledSinkModule>("profiled_dropped");
    Config config;
    config.Add<bool>("moduleProfiler", true);
    ModuleRuntime worker(sink, config);
    worker.RecordDropped(3);

    auto& registry = profiling::MetricsCollector::Instance();
    profiling::CounterSnapshot counter;
    ASSERT_TRUE(registry.GetCounter("PROFILED_DROPPED_DROPPED", counter));
    EXPECT_EQ(counter.total, 3U);

    auto failing = std::make_shared<ProfiledFailOnceModule>("profiled_fail_once");
    ModuleRuntime failingWorker(failing, config);
    ASSERT_EQ(failingWorker.Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    failingWorker.Stop();

    EXPECT_GT(failing->calls.load(std::memory_order_relaxed), 1);
    ASSERT_TRUE(registry.GetCounter("PROFILED_FAIL_ONCE_FAILED", counter));
    EXPECT_EQ(counter.total, 1U);
    EXPECT_EQ(failingWorker.FailedCount(), 1U);
}

// A profiler key has to be a plain ASCII identifier: the label is derived from a
// free-form module name, so punctuation, spaces and case are folded away.
TEST(WorkerProfilingTest, ProfilingLabelsAreNormalizedIntoIdentifiers) {
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel("detect"), "DETECT");
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel("CV.Detect-2"), "CV_DETECT_2");
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel(" cam_0 "), "_CAM_0_");
    // An identifier may not start with a digit.
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel("2cam"), "_2CAM");
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel(""), "");
    // A multibyte character is one character, so it yields exactly one '_'
    // (UTF-8 for a CJK character is three bytes; per-byte replacement gave three).
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel("\xE6\xA3\x80"), "_");
    EXPECT_EQ(ModuleRuntime::NormalizeProfilingLabel("detect.\xE6\xA3\x80"), "DETECT__");
    // Therefore a multibyte name no longer collides with a literal run of '_'.
    EXPECT_NE(ModuleRuntime::NormalizeProfilingLabel("\xE6\xA3\x80"),
              ModuleRuntime::NormalizeProfilingLabel("___"));
}

namespace {

/// Does nothing per invocation; the profiling tests only need a graph node.
class ProfiledIdleModule : public Module {
public:
    explicit ProfiledIdleModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override { (void)inputMessage; }
};

} // namespace

// Two profiled modules whose names normalize to the same label would write into
// one aggregate, so Init() refuses the pipeline instead of silently merging them.
TEST(WorkerProfilingTest, InitRejectsProfiledModulesWhoseLabelsCollide) {
    auto source = std::make_shared<ProfiledIdleModule>("detect.v1");
    auto sink = std::make_shared<ProfiledIdleModule>("detect_v1");
    Config profileConfig;
    profileConfig.Add<bool>("moduleProfiler", true);
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .SetModuleConfig(source->GetModuleName(), profileConfig)
                        .SetModuleConfig(sink->GetModuleName(), profileConfig)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Init(), ErrorCode::FAILURE);
}

// A module that did not opt in never interns a label, so a hostile name alone
// cannot make the pipeline fail.
TEST(WorkerProfilingTest, InitIgnoresModuleNamesWhenProfilingIsOff) {
    auto source = std::make_shared<ProfiledIdleModule>("detect.v2");
    auto sink = std::make_shared<ProfiledIdleModule>("detect_v2");
    Config profileConfig;
    profileConfig.Add<bool>("moduleProfiler", true);
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .SetModuleConfig(source->GetModuleName(), profileConfig)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// Regression: a multibyte character used to produce one underscore per byte, so
// the name below normalized to "___" and collided with the literal "___" module,
// making Init() reject an otherwise valid graph.
TEST(WorkerProfilingTest, InitAcceptsMultibyteModuleNamesThatDifferFromUnderscoreRuns) {
    auto source = std::make_shared<ProfiledIdleModule>("\xE6\xA3\x80");
    auto sink = std::make_shared<ProfiledIdleModule>("___");
    Config profileConfig;
    profileConfig.Add<bool>("moduleProfiler", true);
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .SetModuleConfig(source->GetModuleName(), profileConfig)
                        .SetModuleConfig(sink->GetModuleName(), profileConfig)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

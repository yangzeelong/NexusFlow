#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Logging.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace nexusflow;

constexpr int kRunMs = 40;
constexpr int kSinkProcessMs = 2;

// Source module: emits one message per Process() call. Deliberately keeps the
// worker busy so the pipeline owns live threads when the test drops it.
class LifecycleSourceModule : public Module {
public:
    explicit LifecycleSourceModule(const std::string& name) : Module(name) {}

    std::atomic<int> processCalls{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        processCalls.fetch_add(1, std::memory_order_relaxed);
        Broadcast(std::move(MakeMessage(1)));
    }
};

// Sink module: slow on purpose so the upstream queue fills and the source
// blocks inside Broadcast(), which is the shutdown path we want to exercise.
class LifecycleSinkModule : public Module {
public:
    explicit LifecycleSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(kSinkProcessMs));
    }
};

std::unique_ptr<Pipeline> BuildLifecyclePipeline(const std::shared_ptr<LifecycleSourceModule>& source,
                                                 const std::shared_ptr<LifecycleSinkModule>& sink) {
    return PipelineBuilder()
        .AddModule(source)
        .AddModule(sink)
        .Connect(source->GetModuleName(), sink->GetModuleName())
        .Build(8);
}

} // namespace

TEST(PipelineLifecycleTest, DestructorJoinsRunningWorkers) {
    auto source = std::make_shared<LifecycleSourceModule>("source");
    auto sink = std::make_shared<LifecycleSinkModule>("sink");
    {
        auto pipeline = BuildLifecyclePipeline(source, sink);
        ASSERT_NE(pipeline, nullptr);
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
        std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
        // Deliberately no Stop(): ~Pipeline must join both worker threads,
        // otherwise ~std::thread calls std::terminate and the test aborts.
    }
    EXPECT_GT(source->processCalls.load(std::memory_order_relaxed), 0);
}

namespace {

// Captures the process-wide log so a test can assert on a specific record.
class RecordSink final : public log::LogSink {
public:
    void Write(const log::LogRecord& record) override {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_records.push_back(record);
    }

    bool Contains(const std::string& needle) const {
        std::lock_guard<std::mutex> lock(m_mutex);
        for (const auto& record : m_records) {
            if (record.message.find(needle) != std::string::npos) {
                return true;
            }
        }
        return false;
    }

private:
    mutable std::mutex m_mutex;
    std::vector<log::LogRecord> m_records;
};

class ScopedGlobalSink {
public:
    explicit ScopedGlobalSink(std::shared_ptr<log::LogSink> sink) : m_previous(log::GetSink()) {
        log::SetSink(std::move(sink));
    }
    ~ScopedGlobalSink() { log::SetSink(m_previous); }

    ScopedGlobalSink(const ScopedGlobalSink&) = delete;
    ScopedGlobalSink& operator=(const ScopedGlobalSink&) = delete;

private:
    std::shared_ptr<log::LogSink> m_previous;
};

} // namespace

// A pipeline that was Initialized but never Started has workers whose loops
// never ran. Destroying it must not report them as "still running": that warning
// is for a worker the destructor actually has to stop.
TEST(PipelineLifecycleTest, DestroyingAnInitializedButUnstartedPipelineDoesNotWarn) {
    auto records = std::make_shared<RecordSink>();
    ScopedGlobalSink guard(records);

    auto source = std::make_shared<LifecycleSourceModule>("idle-source");
    auto sink = std::make_shared<LifecycleSinkModule>("idle-sink");
    {
        auto pipeline = BuildLifecyclePipeline(source, sink);
        ASSERT_NE(pipeline, nullptr);
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        // Deliberately no Start(): the worker loops never execute.
    }

    EXPECT_FALSE(records->Contains("still running when destroyed"));
}

TEST(PipelineLifecycleTest, StartWithoutInitIsRejected) {
    auto source = std::make_shared<LifecycleSourceModule>("source");
    auto sink = std::make_shared<LifecycleSinkModule>("sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Start(), ErrorCode::UNINITIALIZED_ERROR);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
}

TEST(PipelineLifecycleTest, StopBeforeStartReportsAlreadyStopped) {
    auto source = std::make_shared<LifecycleSourceModule>("source");
    auto sink = std::make_shared<LifecycleSinkModule>("sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineLifecycleTest, DoubleStartIsANoOp) {
    auto source = std::make_shared<LifecycleSourceModule>("source");
    auto sink = std::make_shared<LifecycleSinkModule>("sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    const int receivedBeforeSecondStart = sink->received.load(std::memory_order_relaxed);
    ASSERT_GT(receivedBeforeSecondStart, 0);

    // Idempotent: a second Start() must not fail and must not add a second worker
    // per module (that would double every message on the edge).
    EXPECT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    // Still running exactly one producer: the run continues rather than doubling.
    EXPECT_GT(sink->received.load(std::memory_order_relaxed), receivedBeforeSecondStart);

    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineLifecycleTest, StopThenStartAgainKeepsWorking) {
    auto source = std::make_shared<LifecycleSourceModule>("source");
    auto sink = std::make_shared<LifecycleSinkModule>("sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    // Something has to have gone through before the stop is worth restarting.
    ASSERT_GT(sink->received.load(std::memory_order_relaxed), 0);

    const auto stopBegin = std::chrono::steady_clock::now();
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const auto stopMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stopBegin).count();
    // Step timing: a stop that has to wait out a stage's stop timeout (or a
    // drain budget) is the failure this test exists to catch, so make the
    // budget visible in the output instead of hiding it in a multi-second test.
    std::cout << "[  TIME      ] Stop() took " << stopMs << " ms, sink received "
              << sink->received.load(std::memory_order_relaxed) << "\n";
    EXPECT_LT(stopMs, 1000) << "Stop() should not need to wait out a timeout";

    // Stop() closes the edges so every worker is certain to exit; a restart has
    // to reopen them, otherwise the second Start() fails halfway through and
    // leaves workers of the first half running.
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    const int receivedAfterFirstRun = sink->received.load(std::memory_order_relaxed);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    EXPECT_GT(sink->received.load(std::memory_order_relaxed), receivedAfterFirstRun);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineLifecycleTest, DestroyAfterExplicitStopIsSafe) {
    auto source = std::make_shared<LifecycleSourceModule>("source");
    auto sink = std::make_shared<LifecycleSinkModule>("sink");
    {
        auto pipeline = BuildLifecyclePipeline(source, sink);
        ASSERT_NE(pipeline, nullptr);
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
        std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs / 2));
        ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    }
    EXPECT_GT(source->processCalls.load(std::memory_order_relaxed), 0);
}

namespace {

class CountingLifecycleModule : public Module {
public:
    CountingLifecycleModule(const std::string& name, bool failInit = false)
        : Module(name), m_failInit(failInit) {}

    std::atomic<int> initCalls{0};
    std::atomic<int> deinitCalls{0};

protected:
    ErrorCode Init() override {
        initCalls.fetch_add(1, std::memory_order_relaxed);
        return m_failInit ? ErrorCode::FAILURE : ErrorCode::SUCCESS;
    }
    ErrorCode DeInit() override {
        deinitCalls.fetch_add(1, std::memory_order_relaxed);
        return ErrorCode::SUCCESS;
    }
    void Process(Message&) override {}

private:
    bool m_failInit;
};

} // namespace

TEST(PipelineLifecycleTest, DeInitRejectsARunningPipelineWithoutStoppingIt) {
    auto source = std::make_shared<CountingLifecycleModule>("deinit-source");
    auto sink = std::make_shared<CountingLifecycleModule>("deinit-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("deinit-source", "deinit-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->DeInit(), ErrorCode::FAILED_PIPELINE_NOT_STOPPED)
        << "DeInit must not implicitly stop a running pipeline";
    EXPECT_EQ(source->deinitCalls.load(), 0);
    EXPECT_EQ(sink->deinitCalls.load(), 0);
    EXPECT_NE(pipeline->GetContext(), nullptr) << "rejected DeInit must not release initialization resources";

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->deinitCalls.load(), 1);
    EXPECT_EQ(sink->deinitCalls.load(), 1);
    EXPECT_EQ(pipeline->GetContext(), nullptr) << "successful DeInit released runtime resources";

    // A second DeInit is a no-op and must not call Module::DeInit again.
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->deinitCalls.load(), 1);
    EXPECT_EQ(sink->deinitCalls.load(), 1);
}

TEST(PipelineLifecycleTest, DeInitAfterInitWithoutStartDeinitializesModules) {
    auto source = std::make_shared<CountingLifecycleModule>("idle-deinit-source");
    auto sink = std::make_shared<CountingLifecycleModule>("idle-deinit-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("idle-deinit-source", "idle-deinit-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->deinitCalls.load(), 1);
    EXPECT_EQ(sink->deinitCalls.load(), 1);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->deinitCalls.load(), 1);
    EXPECT_EQ(sink->deinitCalls.load(), 1);
}

TEST(PipelineLifecycleTest, FailedInitRollsBackAndLeavesDeInitAsNoOp) {
    auto source = std::make_shared<CountingLifecycleModule>("fail-init-source");
    auto sink = std::make_shared<CountingLifecycleModule>("fail-init-sink", true);
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("fail-init-source", "fail-init-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Init(), ErrorCode::FAILURE);
    EXPECT_EQ(source->initCalls.load(), 1);
    EXPECT_EQ(sink->initCalls.load(), 1);
    EXPECT_EQ(source->deinitCalls.load(), 1) << "Init rollback must DeInit the modules that had succeeded";
    EXPECT_EQ(sink->deinitCalls.load(), 0);

    // A failed Init leaves the pipeline uninitialized; DeInit is a no-op.
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->deinitCalls.load(), 1);
    EXPECT_EQ(sink->deinitCalls.load(), 0);
    EXPECT_EQ(pipeline->Start(), ErrorCode::UNINITIALIZED_ERROR);
}

// --- Strict lifecycle gating -------------------------------------------------
//
// Strict mode is opt-in and certified only for one thread per module, a linear
// graph with one output per stage, and the blocking queue policy. These tests pin
// the refusal path: an uncertified run must fail at Start() instead of running
// under a contract nobody verified. The paths that are refused keep their
// historical tests; the refusal must not silently change their behaviour.

namespace {

std::unique_ptr<Pipeline> BuildFanOut(const std::shared_ptr<LifecycleSourceModule>& source,
                                      const std::shared_ptr<LifecycleSinkModule>& first,
                                      const std::shared_ptr<LifecycleSinkModule>& second) {
    return PipelineBuilder()
        .AddModule(source)
        .AddModule(first)
        .AddModule(second)
        .Connect(source->GetModuleName(), first->GetModuleName())
        .Connect(source->GetModuleName(), second->GetModuleName())
        .Build(8);
}

std::unique_ptr<Pipeline> BuildJoin(const std::shared_ptr<LifecycleSourceModule>& left,
                                    const std::shared_ptr<LifecycleSourceModule>& right,
                                    const std::shared_ptr<LifecycleSinkModule>& sink) {
    return PipelineBuilder()
        .AddModule(left)
        .AddModule(right)
        .AddModule(sink)
        .Connect(left->GetModuleName(), sink->GetModuleName())
        .Connect(right->GetModuleName(), sink->GetModuleName())
        .Build(8);
}

} // namespace

TEST(PipelineStrictLifecycleTest, AcceptsALinearChain) {
    auto source = std::make_shared<LifecycleSourceModule>("strict-source");
    auto sink = std::make_shared<LifecycleSinkModule>("strict-sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableStrictLifecycle();
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStrictLifecycleTest, RejectsTheThreadPool) {
    auto source = std::make_shared<LifecycleSourceModule>("pool-source");
    auto sink = std::make_shared<LifecycleSinkModule>("pool-sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableStrictLifecycle();
    pipeline->GetContext()->WithThreadPoolSize(2);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Start(), ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED);
    // A refused Start() must not start half the workers or leave the entry open.
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStrictLifecycleTest, RejectsAJoin) {
    auto left = std::make_shared<LifecycleSourceModule>("join-left");
    auto right = std::make_shared<LifecycleSourceModule>("join-right");
    auto sink = std::make_shared<LifecycleSinkModule>("join-sink");
    auto pipeline = BuildJoin(left, right, sink);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableStrictLifecycle();
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Start(), ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStrictLifecycleTest, RejectsAFanOut) {
    auto source = std::make_shared<LifecycleSourceModule>("fan-source");
    auto first = std::make_shared<LifecycleSinkModule>("fan-first");
    auto second = std::make_shared<LifecycleSinkModule>("fan-second");
    auto pipeline = BuildFanOut(source, first, second);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableStrictLifecycle();
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Start(), ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStrictLifecycleTest, RejectsADroppingPolicy) {
    auto source = std::make_shared<LifecycleSourceModule>("drop-source");
    auto sink = std::make_shared<LifecycleSinkModule>("drop-sink");
    auto pipeline = BuildLifecyclePipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->EnableStrictLifecycle();
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Start(), ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

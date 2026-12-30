#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>

#include <gtest/gtest.h>

#include "base/Define.hpp"
#include "module/ModuleRuntime.hpp"
#include <nexusflow/Config.hpp>

#include <nexusflow/Config.hpp>
#include <nexusflow/Logging.hpp>

#include <atomic>
#include <chrono>
#include <mutex>
#include <vector>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

// Temporarily raises the log level so an expected error message is not printed
// into the test output. Restores the previous level when it goes out of scope.
class ScopedLogSilencer {
public:
    explicit ScopedLogSilencer(nexusflow::log::Level level) : m_previous(nexusflow::log::GetLogLevel()) {
        nexusflow::log::SetLogLevel(level);
    }
    ~ScopedLogSilencer() { nexusflow::log::SetLogLevel(m_previous); }

    ScopedLogSilencer(const ScopedLogSilencer&) = delete;
    ScopedLogSilencer& operator=(const ScopedLogSilencer&) = delete;

private:
    nexusflow::log::Level m_previous;
};

// Emits one message only when told to, so InvokeProcess can be checked for both
// outcomes without a pipeline.
// Throws on its first invocation and then behaves like a normal idle source.
class ThrowingSourceModule : public Module {
public:
    explicit ThrowingSourceModule(const std::string& name) : Module(name) {}

    std::atomic<int> processCalls{0};

protected:
    void Process(Message&) override {
        const int call = processCalls.fetch_add(1, std::memory_order_relaxed) + 1;
        if (call == 1) {
            throw std::runtime_error("intentional module failure");
        }
    }
};

// Never emits anything: exercises the source-module idle backoff.
class IdleSourceModule : public Module {
public:
    explicit IdleSourceModule(const std::string& name) : Module(name) {}

    std::atomic<int> processCalls{0};

protected:
    void Process(Message&) override { processCalls.fetch_add(1, std::memory_order_relaxed); }
};

class CountingSinkModule : public Module {
public:
    explicit CountingSinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {}
};

// A source that waits for its own work (a decoder blocking on the next frame):
// it holds each call for a while, then optionally reports that the wait is what
// paced it. `reportWait == false` makes the same module keep quiet, which leaves
// the worker's own sourceIdleMs as the only thing setting the pace.
class BlockingSourceModule : public Module {
public:
    BlockingSourceModule(const std::string& name, bool reportWait) : Module(name), m_reportWait(reportWait) {}

    std::atomic<int> processCalls{0};

protected:
    void Process(Message&) override {
        processCalls.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        if (m_reportWait) {
            ReportBlockedWaitEnded();
        }
    }

private:
    bool m_reportWait;
};

// Runs one source/sink pipeline until the source has been invoked `callLimit`
// times and reports how many milliseconds that cost. Returns -1 on setup failure.
long long RunBlockingSource(int callLimit, bool reportWait) {
    auto source = std::make_shared<BlockingSourceModule>("blocking_source", reportWait);
    auto sink = std::make_shared<CountingSinkModule>("blocking_sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    if (!pipeline || pipeline->Init() != ErrorCode::SUCCESS || pipeline->Start() != ErrorCode::SUCCESS) {
        return -1;
    }
    const auto started = std::chrono::steady_clock::now();
    const auto deadline = started + std::chrono::seconds(20);
    while (source->processCalls.load(std::memory_order_relaxed) < callLimit &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const long long elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();
    pipeline->Stop();
    return elapsed;
}

} // namespace

TEST(WorkerBehaviorTest, ThrowingModuleDoesNotKillTheWorker) {
    // The module failure below is expected, so keep the error-level log out of
    // the test output.
    const ScopedLogSilencer silenceExpectedError(nexusflow::log::Level::OFF);

    auto source = std::make_shared<ThrowingSourceModule>("throwing_source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    // Without the worker-level guard the first throw would have terminated the
    // process; reaching here with more than one call proves the loop survived.
    EXPECT_GT(source->processCalls.load(std::memory_order_relaxed), 1);
}

TEST(WorkerBehaviorTest, IdleSourceBacksOffInsteadOfSpinning) {
    auto source = std::make_shared<IdleSourceModule>("idle_source");
    auto sink = std::make_shared<CountingSinkModule>("idle_sink");
    nexusflow::Config idleConfig;
    idleConfig.Add<int>("sourceIdleMs", 5);
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .SetModuleConfig("idle_source", idleConfig)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const int calls = source->processCalls.load(std::memory_order_relaxed);
    EXPECT_GT(calls, 0);
    // A hot loop would make hundreds of thousands of calls in 50 ms; the 1 ms
    // default backoff keeps this in the tens. The bound is loose on purpose so
    // a slow CI machine does not make the test flaky.
    EXPECT_LT(calls, 5000);
}


namespace {

// Counts invocations, so a test can check how many single messages a turn moved.
class ProcessCountingModule : public Module {
public:
    explicit ProcessCountingModule(const std::string& name) : Module(name) {}

    std::atomic<int> processed{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        processed.fetch_add(1, std::memory_order_relaxed);
    }
};

} // namespace

// Module-owned config keys such as maxBatchSize/batchTimeoutMs/profileTimers/moduleProfiler
// are passed through to modules without blocking framework startup.
TEST(WorkerBehaviorTest, ModuleOwnedBatchAndLegacyKeysDoNotBlockStart) {
    for (const std::string key : {"maxBatchSize", "batchTimeoutMs", "profileTimers", "moduleProfiler"}) {
        SCOPED_TRACE(key);
        auto module = std::make_shared<ProcessCountingModule>("module_key_passthrough");
        Config config;
        config.Add<int>(key, 2);

        ModuleRuntime worker(module, config);
        EXPECT_EQ(worker.Start(), ErrorCode::SUCCESS);
        EXPECT_EQ(worker.Stop(), ErrorCode::SUCCESS);
    }
}

TEST(WorkerBehaviorTest, PullRotatesAcrossInputsSoAColdInputIsNotStarved) {
    auto module = std::make_shared<ProcessCountingModule>("rotation_recorder");
    Config config;

    MessageQueue hot(128);
    MessageQueue cold(16);
    ModuleRuntime worker(module, config);
    worker.AddInputQueue("hot", makeViewPtr(&hot));
    worker.AddInputQueue("cold", makeViewPtr(&cold));
    worker.PrepareForStart();

    // One RunStep runs up to kStepTurns (16) single-message turns. The hot input
    // holds far more than that budget, so a fixed start at hot would never reach
    // cold within a single step; the rotating cursor must serve cold.
    for (int i = 0; i < 100; ++i) {
        hot.push(MakeMessage(i));
    }
    cold.push(MakeMessage(99));

    EXPECT_TRUE(worker.RunStep().didWork);

    EXPECT_EQ(cold.getSize(), std::size_t(0)) << "rotation must reach the cold input within one step";
    EXPECT_LT(hot.getSize(), std::size_t(100)) << "the hot input was consumed too";

    worker.Stop();
}

// The pool uses the return value to decide whether to keep spending turns on a
// module: didWork means this step advanced work, blocked means output room ran out.
TEST(WorkerBehaviorTest, RunStepReportsAWorkSignalOnlyWhenItAdvances) {
    auto module = std::make_shared<ProcessCountingModule>("run_step_recorder");
    Config config;
    MessageQueue input(8);
    ModuleRuntime worker(module, config);
    worker.AddInputQueue("in", makeViewPtr(&input));
    worker.PrepareForStart();

    EXPECT_FALSE(worker.RunStep().didWork) << "an empty input must report no work";
    EXPECT_EQ(module->processed.load(std::memory_order_relaxed), 0);

    ASSERT_TRUE(input.push(MakeMessage(1)));
    EXPECT_TRUE(worker.RunStep().didWork) << "a pulled message is work";

    worker.Stop();
}

// A join module waits for a whole group on its own thread, so a shared slot must
// never step it.
TEST(WorkerBehaviorTest, RunStepRefusesJoinModules) {
    auto module = std::make_shared<ProcessCountingModule>("join_run_step");
    Config config;
    config.Add<bool>("syncInputs", true);
    MessageQueue left(8);
    MessageQueue right(8);
    ModuleRuntime worker(module, config);
    worker.AddInputQueue("left", makeViewPtr(&left));
    worker.AddInputQueue("right", makeViewPtr(&right));
    worker.PrepareForStart();

    EXPECT_FALSE(worker.RunStep().didWork);
    EXPECT_EQ(module->processed.load(std::memory_order_relaxed), 0);

    worker.Stop();
}

TEST(WorkerBehaviorTest, SourceThatBlocksDoesNotGetASecondWait) {
    // Both runs make the same number of calls; the only difference is whether
    // the module reports that it already waited for its own work. The run that
    // reports it must not be slowed down again by the worker's backoff.
    const long long blocked = RunBlockingSource(10, true);
    ASSERT_GE(blocked, 0);
    const long long silent = RunBlockingSource(10, false);
    ASSERT_GE(silent, 0);
    EXPECT_LT(blocked, silent);
}

namespace {

// The loop thread owns these counters, but RecordDropped() exists so a second
// thread can report too. That has to be both accurate and detectable: the
// counters used to be plain integers incremented behind a fence pair, so a second
// writer raced the loop and lost updates, and the "a second writer appeared" flag
// could not flip at all.
TEST(WorkerBehaviorTest, ConcurrentDropReportsAreCountedAndTheSecondWriterIsDetected) {
    Config config;
    auto module = std::make_shared<IdleSourceModule>("counter-module");
    ModuleRuntime worker(module, config);

    ASSERT_TRUE(worker.CountersAreSingleWriter()) << "the flag must start out claiming a single writer";
    ASSERT_EQ(worker.DroppedCount(), std::uint64_t(0));

    constexpr int kThreads = 4;
    constexpr int kPerThread = 2000;
    std::vector<std::thread> writers;
    writers.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        writers.emplace_back([&]() {
            for (int j = 0; j < kPerThread; ++j) {
                worker.RecordDropped(1);
            }
        });
    }
    for (auto& writer : writers) {
        writer.join();
    }

    EXPECT_EQ(worker.DroppedCount(), std::uint64_t(kThreads * kPerThread))
        << "a short total means the adds were not atomic";
    EXPECT_FALSE(worker.CountersAreSingleWriter())
        << "a second writer must be reported, not silently tolerated";
}

// A source turn that produced nothing is still one Process() call, so the total
// tracks invocations rather than emitted messages.
TEST(WorkerBehaviorTest, ProcessTotalCountsSourceTurnsThatProduceNothing) {
    Config config;
    auto module = std::make_shared<ProcessCountingModule>("empty_source_calls");
    ModuleRuntime worker(module, config);
    worker.PrepareForStart();

    // No input queue and no output: the source is invoked once and emits nothing.
    EXPECT_FALSE(worker.RunStep().didWork) << "an empty source turn is not work";
    EXPECT_EQ(worker.ProcessTotalCount(), std::uint64_t(1));
    EXPECT_EQ(worker.FailedCount(), std::uint64_t(0));
    EXPECT_EQ(module->processed.load(std::memory_order_relaxed), 1);

    worker.Stop();
}

// A successful ordinary Stage invocation is one call and no failure: the normal
// non-Source path the renamed counter has to cover.
TEST(WorkerBehaviorTest, SuccessfulStageInvocationCountsOneCallAndNoFailure) {
    Config config;
    auto module = std::make_shared<ProcessCountingModule>("stage_calls");
    MessageQueue input(8);
    ModuleRuntime worker(module, config);
    worker.AddInputQueue("in", makeViewPtr(&input));
    worker.PrepareForStart();
    ASSERT_TRUE(input.push(MakeMessage(1)));

    EXPECT_TRUE(worker.RunStep().didWork);
    EXPECT_EQ(worker.ProcessTotalCount(), std::uint64_t(1));
    EXPECT_EQ(worker.FailedCount(), std::uint64_t(0));
    EXPECT_EQ(worker.ProcessTotalCount() - worker.FailedCount(), std::uint64_t(1))
        << "a successful stage call is one call and zero failures";

    worker.Stop();
}

// A call that throws completed its invocation, so it advances both totals and the
// success count stays at zero.
TEST(WorkerBehaviorTest, ThrowingProcessAdvancesProcessTotalAndFailedTotal) {
    const ScopedLogSilencer silenceExpectedError(nexusflow::log::Level::OFF);

    Config config;
    auto module = std::make_shared<ThrowingSourceModule>("throwing_calls");
    ModuleRuntime worker(module, config);
    worker.PrepareForStart();

    EXPECT_FALSE(worker.RunStep().didWork) << "a throwing turn advanced no work";
    EXPECT_EQ(worker.ProcessTotalCount(), std::uint64_t(1));
    EXPECT_EQ(worker.FailedCount(), std::uint64_t(1));
    EXPECT_EQ(worker.ProcessTotalCount() - worker.FailedCount(), std::uint64_t(0));

    worker.Stop();
}

// A join keeps its own execution path, but its Process() calls are counted the
// same way: one call per group, and a throw advances both totals.
TEST(WorkerBehaviorTest, JoinProcessFailuresCountInBothTotals) {
    const ScopedLogSilencer silenceExpectedError(nexusflow::log::Level::OFF);

    Config config;
    config.Add<bool>("syncInputs", true);
    auto module = std::make_shared<ThrowingSourceModule>("throwing_join");
    MessageQueue left(8);
    MessageQueue right(8);
    ModuleRuntime worker(module, config);
    worker.AddInputQueue("left", makeViewPtr(&left));
    worker.AddInputQueue("right", makeViewPtr(&right));

    // One message id on both inputs: RunJoin assembles one group and calls
    // Process() once, which throws.
    const Message group = MakeMessage(7);
    ASSERT_TRUE(left.push(group));
    ASSERT_TRUE(right.push(group));

    worker.PrepareForStart();
    std::thread loop([&]() { worker.RunLoop(); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (worker.FailedCount() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    // Closing the inputs is the exit condition available without Start(); a bare
    // Stop() would only flip a flag the loop is not observing.
    left.shutdown();
    right.shutdown();
    worker.WaitUntilExited();
    loop.join();

    EXPECT_GE(worker.FailedCount(), std::uint64_t(1));
    EXPECT_EQ(worker.ProcessTotalCount(), worker.FailedCount())
        << "the group was attempted once and every attempt threw";
}


// QueueClosed is an explicit exit condition for a Worker even without a stop
// flag: the loop leaves, publishes its exit, and does not spin or take new work.
TEST(WorkerBehaviorTest, ClosedInputQueueExitsWorkerWithoutStopFlag) {
    auto module = std::make_shared<ProcessCountingModule>("closed_input_recorder");
    Config config;
    MessageQueue input(8);
    ModuleRuntime worker(module, config);
    worker.AddInputQueue("in", makeViewPtr(&input));
    worker.PrepareForStart();
    ASSERT_TRUE(input.push(MakeMessage(1)));

    std::thread loop([&]() { worker.RunLoop(); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (module->processed.load(std::memory_order_relaxed) < 1 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GE(module->processed.load(std::memory_order_relaxed), 1);

    // Shut the input queue down without calling Stop(): the loop must observe
    // QueueClosed, exit and publish the exit state.
    input.shutdown();
    worker.WaitUntilExited();
    loop.join();
    EXPECT_FALSE(worker.IsWorkerRunning());

    const int callsAfterExit = module->processed.load(std::memory_order_relaxed);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_EQ(module->processed.load(std::memory_order_relaxed), callsAfterExit)
        << "no Process() may run after the closed-queue exit";
}

// Passive source for the join-drain test: Pipeline::Push() is its only input.
class JoinDrainPassiveSource : public Module {
public:
    explicit JoinDrainPassiveSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

// Join sink that records each group the drain hands it. One group is one Message,
// so every Process() call is one group.
class JoinDrainSink : public Module {
public:
    explicit JoinDrainSink(const std::string& name) : Module(name) {}

    std::atomic<int> incompleteGroups{0};

protected:
    void Process(Message&) override { incompleteGroups.fetch_add(1, std::memory_order_relaxed); }
};

}    // namespace

// Stop() does not drain or flush incomplete join groups: the owner worker clears
// its private cache before exiting and charges every cached message to its own
// droppedTotal, NOT to joinExpiredTotal.
TEST(WorkerBehaviorTest, JoinStopDropsCachedMessagesWithoutExpiringThem) {
    auto srcA = std::make_shared<JoinDrainPassiveSource>("join_src_a");
    auto srcB = std::make_shared<JoinDrainPassiveSource>("join_src_b");
    auto sink = std::make_shared<JoinDrainSink>("join_sink");

    Config sinkConfig;
    sinkConfig.Add<bool>("syncInputs", true);
    // Long timeout so the incomplete group is flushed by the drain, not a timeout.
    sinkConfig.Add<int>("joinTimeoutMs", 60000);

    auto pipeline = PipelineBuilder()
                        .AddModule(srcA)
                        .AddModule(srcB)
                        .AddModule(sink)
                        .Connect("join_src_a", "join_sink")
                        .Connect("join_src_b", "join_sink")
                        .SetModuleConfig("join_sink", sinkConfig)
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    Message msg = MakeMessage(1);
    msg.MetaData().messageId = 42;
    ASSERT_EQ(pipeline->Push("join_src_a", msg), PushResult::kOk);

    // Wait until the join has popped the message into its cache, so the drain
    // flushes a cached incomplete group rather than an empty cache.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool cached = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto snap = pipeline->GetSnapshot();
        for (const auto& edge : snap.edges) {
            if (edge.from == "join_src_a" && edge.to == "join_sink" && edge.poppedTotal >= 1) {
                cached = true;
                break;
            }
        }
        if (cached) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cached) << "join never cached the single input message";

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const auto snap = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnap = nullptr;
    for (const auto& m : snap.modules) {
        if (m.name == "join_sink") {
            joinSnap = &m;
            break;
        }
    }
    ASSERT_NE(joinSnap, nullptr);
    ASSERT_EQ(sink->incompleteGroups.load(std::memory_order_relaxed), 0)
        << "Stop() must not flush an incomplete join group into Process()";
    EXPECT_EQ(joinSnap->joinExpiredTotal, std::uint64_t(0))
        << "Stop cleanup of cached join data is not a join timeout";
    EXPECT_EQ(joinSnap->droppedTotal, std::uint64_t(1))
        << "the cached message must be charged to this worker's droppedTotal";

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// F09: removing the per-timeout WARN must not change the accounting. A join group
// that times out while running is still counted once as dropped and join-expired.
TEST(WorkerBehaviorTest, JoinTimeoutStillCountsThePartialGroup) {
    auto srcA = std::make_shared<JoinDrainPassiveSource>("join_to_a");
    auto srcB = std::make_shared<JoinDrainPassiveSource>("join_to_b");
    auto sink = std::make_shared<JoinDrainSink>("join_to_sink");

    Config sinkConfig;
    sinkConfig.Add<bool>("syncInputs", true);
    sinkConfig.Add<int>("joinTimeoutMs", 50);

    auto pipeline = PipelineBuilder()
                        .AddModule(srcA)
                        .AddModule(srcB)
                        .AddModule(sink)
                        .Connect("join_to_a", "join_to_sink")
                        .Connect("join_to_b", "join_to_sink")
                        .SetModuleConfig("join_to_sink", sinkConfig)
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    Message msg = MakeMessage(1);
    msg.MetaData().messageId = 43;
    ASSERT_EQ(pipeline->Push("join_to_a", msg), PushResult::kOk);

    // The single input never gets its partner, so the group times out while running.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool expired = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto snap = pipeline->GetSnapshot();
        for (const auto& m : snap.modules) {
            if (m.name == "join_to_sink" && m.joinExpiredTotal >= 1) {
                expired = true;
                break;
            }
        }
        if (expired) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(expired) << "the incomplete group never timed out";

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const auto snap = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnap = nullptr;
    for (const auto& m : snap.modules) {
        if (m.name == "join_to_sink") {
            joinSnap = &m;
            break;
        }
    }
    ASSERT_NE(joinSnap, nullptr);
    EXPECT_EQ(joinSnap->joinExpiredTotal, std::uint64_t(1));
    EXPECT_EQ(joinSnap->droppedTotal, std::uint64_t(1));

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

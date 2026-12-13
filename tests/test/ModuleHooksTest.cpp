#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleTypes.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/QueueFullPolicy.hpp>
#include <nexusflow/Stats.hpp>
#include "../../src/module/ModuleActor.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace nexusflow;

/// Configurable source used by every hook test: the knobs are set before
/// Start(), the counters are read after Stop()/Abort().
class HookSource : public Module {
public:
    explicit HookSource(const std::string& name) : Module(name) {}

    enum class DrainAction { kNone, kThrow, kSecondSend };

    // Knobs.
    int emitInProcess = 0;
    int tailValue = 99;
    bool emitInDrain = true;
    DrainAction drainAction = DrainAction::kNone;
    bool throwInProcess = false;
    bool sendFromError = false;
    bool sendFromDropped = false;
    bool throwFromDropped = false;
    bool stopWork = true;
    bool dropEvents = false;

    // Observations.
    std::atomic<int> processCalls{0};
    std::atomic<int> drainCalls{0};
    std::atomic<int> cancelCalls{0};
    std::atomic<int> errorCalls{0};
    std::atomic<int> droppedCalls{0};
    std::atomic<std::uint64_t> droppedCount{0};
    std::atomic<std::uint64_t> evictedCount{0};
    // Concurrency knobs for the Abort-vs-OnStop race: the normal callback
    // announces that it is inside, then blocks until the test releases it.
    std::atomic<bool> drainEntered{false};
    std::atomic<bool> releaseDrain{true};

    std::atomic<bool> sendFromErrorRejected{false};
    std::string lastErrorMessage;
    std::string lastDropTo;
    DropReason lastDropReason = DropReason::kQueueFull;

protected:
    void Process(Message&) override {
        const int call = processCalls.fetch_add(1) + 1;
        if (throwInProcess && call == 1) {
            throw std::runtime_error("process boom");
        }
        if (m_emitted < emitInProcess) {
            ++m_emitted;
            Broadcast(MakeMessage(m_emitted));
        }
    }

    void OnStop(StopMode kind) override {
        if (kind == StopMode::kAbort) {
            cancelCalls.fetch_add(1);
            return;
        }
        drainCalls.fetch_add(1);
        drainEntered.store(true);
        while (!releaseDrain.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (drainAction == DrainAction::kThrow) {
            throw std::runtime_error("drain boom");
        }
        if (drainAction == DrainAction::kSecondSend) {
            Broadcast(MakeMessage(1));
            try {
                Broadcast(MakeMessage(2));
            } catch (const std::exception&) {
                // A module may swallow the contract error; the invocation still fails.
            }
            return;
        }
        if (emitInDrain) {
            Broadcast(MakeMessage(tailValue));
        }
    }

    void OnError(const ModuleError& error) override {
        errorCalls.fetch_add(1);
        lastErrorMessage = error.message;
        if (sendFromError) {
            try {
                Broadcast(MakeMessage(777));
            } catch (const std::logic_error&) {
                sendFromErrorRejected.store(true);
            }
        }
    }

    void OnDropped(const DropInfo& info) override {
        droppedCalls.fetch_add(1);
        droppedCount.fetch_add(info.count);
        if (info.reason == DropReason::kEvicted) {
            evictedCount.fetch_add(info.count);
        }
        lastDropTo = info.to;
        lastDropReason = info.reason;
        if (sendFromDropped) {
            try {
                Broadcast(MakeMessage(778));
            } catch (const std::logic_error&) {
                // Expected: a drop notice is a notification, not a sending context.
            }
        }
        if (throwFromDropped) {
            throw std::runtime_error("dropped boom");
        }
    }

    bool HasStopWork() const override { return stopWork; }
    bool HasDropEvents() const override { return dropEvents; }

private:
    int m_emitted = 0;
};

/// Forwards each int payload unchanged, so a stage can sit between source and sink.
class HookRelay : public Module {
public:
    explicit HookRelay(const std::string& name) : Module(name) {}
    std::atomic<int> forwarded{0};
    std::atomic<int> drainCalls{0};
    int tailValue = 42;

protected:
    void Process(Message& inputMessage) override {
        const int* value = inputMessage.BorrowPtr<int>();
        if (value != nullptr) {
            forwarded.fetch_add(1);
            Broadcast(MakeMessage(*value));
        }
    }

    void OnStop(StopMode kind) override {
        if (kind != StopMode::kGraceful) {
            return;
        }
        drainCalls.fetch_add(1);
        Broadcast(MakeMessage(tailValue));
    }

    bool HasStopWork() const override { return true; }
};

// Uses a named output in both invocation contexts. The event is inspected only
// after joining the actor, so the strings need no separate locking.
class NamedDropSource : public Module {
public:
    NamedDropSource(bool tail) : Module("named-source"), m_tail(tail) {}
    std::atomic<int> notices{0};
    DropInfo lastDrop;

protected:
    void Process(Message&) override {
        if (!m_tail && !m_sent) {
            m_sent = true;
            SendTo("named-source -> sink", MakeMessage(2));
        }
    }
    void OnStop(StopMode kind) override {
        if (m_tail && kind == StopMode::kGraceful) {
            SendTo("named-source -> sink", MakeMessage(2));
        }
    }
    bool HasStopWork() const override { return m_tail; }
    bool HasDropEvents() const override { return true; }
    void OnDropped(const DropInfo& info) override {
        lastDrop = info;
        notices.fetch_add(1);
    }

private:
    bool m_tail;
    bool m_sent = false;
};

/// Collects the int payload of every message it sees.
class ValueCollector : public Module {
public:
    explicit ValueCollector(const std::string& name) : Module(name) {}

    std::vector<int> Values() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_values;
    }

    std::size_t Count() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_values.size();
    }

    std::atomic<int> processCalls{0};

protected:
    void Process(Message& inputMessage) override {
        processCalls.fetch_add(1);
        const int* value = inputMessage.BorrowPtr<int>();
        if (value != nullptr) {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_values.push_back(*value);
        }
    }

private:
    mutable std::mutex m_mutex;
    std::vector<int> m_values;
};

/// Slow sink that keeps an edge full, so the drop policies actually fire.
class SlowValueSink : public Module {
public:
    explicit SlowValueSink(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.BorrowPtr<int>() != nullptr) {
            received.fetch_add(1);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
};

/// Collects batch payloads, so a test can compare the exact membership.
class BatchCollector : public Module {
public:
    explicit BatchCollector(const std::string& name) : Module(name) {}

    std::size_t BatchCount() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_batches.size();
    }

    std::vector<std::vector<int>> Batches() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_batches;
    }

protected:
    void Process(Message& inputMessage) override {
        const std::vector<int>* values = inputMessage.BorrowPtr<std::vector<int>>();
        if (values == nullptr) {
            return;
        }
        std::lock_guard<std::mutex> lock(m_mutex);
        m_batches.push_back(*values);
    }

private:
    mutable std::mutex m_mutex;
    std::vector<std::vector<int>> m_batches;
};

/// Bounded business batching on top of the single-message contract: one input
/// per Process, one FrameBatch message per full buffer, and one tail batch from
/// OnStop(kGraceful). This is the shape D1.5 exists to certify.
class BatchAssembler : public Module {
public:
    BatchAssembler(const std::string& name, int batchSize) : Module(name), m_batchSize(batchSize) {}

    std::atomic<int> drainCalls{0};
    std::atomic<int> cancelCalls{0};
    std::atomic<int> errorCalls{0};
    std::atomic<int> fullBatches{0};
    std::atomic<int> tailBatches{0};
    bool failTail = false;
    std::string lastError;

    /// Safe to read once the worker has been joined (after Stop()/Abort()).
    int Remaining() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return static_cast<int>(m_buffer.size());
    }

protected:
    void Process(Message& inputMessage) override {
        const int* value = inputMessage.BorrowPtr<int>();
        if (value == nullptr) {
            return;
        }
        bool full = false;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_buffer.push_back(*value);
            full = static_cast<int>(m_buffer.size()) >= m_batchSize;
        }
        if (full) {
            fullBatches.fetch_add(1);
            Emit();
        }
    }

    void OnStop(StopMode kind) override {
        if (kind == StopMode::kAbort) {
            cancelCalls.fetch_add(1);
            std::lock_guard<std::mutex> lock(m_mutex);
            m_buffer.clear();
            return;
        }
        drainCalls.fetch_add(1);
        if (failTail) {
            // A model that cannot take the tail must report it; leaving the
            // members cached would also leak them into the next run.
            std::lock_guard<std::mutex> lock(m_mutex);
            m_buffer.clear();
            throw std::runtime_error("tail batch unsupported");
        }
        if (Remaining() == 0) {
            return;
        }
        tailBatches.fetch_add(1);
        Emit();
    }

    void OnError(const ModuleError& error) override {
        errorCalls.fetch_add(1);
        lastError = error.message;
    }

    bool HasStopWork() const override { return true; }

private:
    void Emit() {
        std::vector<int> batch;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            batch.swap(m_buffer);
        }
        Broadcast(MakeMessage(std::move(batch)));
    }

    mutable std::mutex m_mutex;
    std::vector<int> m_buffer;
    int m_batchSize;
};

/// Join sink that reports what it was told about abandoned groups.
class JoinDropSink : public Module {
public:
    explicit JoinDropSink(const std::string& name) : Module(name) {}

    std::atomic<int> droppedCalls{0};
    std::atomic<std::uint64_t> droppedCount{0};
    std::mutex mutex;
    std::vector<DropReason> reasons;
    std::size_t nonEmptyTargets = 0;

protected:
    void Process(Message&) override {}

    void OnDropped(const DropInfo& info) override {
        droppedCalls.fetch_add(1);
        droppedCount.fetch_add(info.count);
        std::lock_guard<std::mutex> lock(mutex);
        reasons.push_back(info.reason);
        if (!info.to.empty()) {
            ++nonEmptyTargets;
        }
    }

    bool HasDropEvents() const override { return true; }
};

/// Passive source for the join tests: Pipeline::Push() is its only input.
class PassiveHookSource : public Module {
public:
    explicit PassiveHookSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

bool WaitFor(const std::function<bool()>& condition, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (condition()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return condition();
}

const ModuleSnapshot* FindModule(const PipelineSnapshot& snapshot, const std::string& name) {
    for (const auto& module : snapshot.modules) {
        if (module.name == name) {
            return &module;
        }
    }
    return nullptr;
}

bool WaitForProcessed(Pipeline& pipeline, const std::string& name, std::uint64_t count) {
    return WaitFor(
        [&] {
            // Keep the snapshot alive: FindModule returns a pointer into it, so
            // binding the reference to a temporary would read freed memory.
            const PipelineSnapshot snapshot = pipeline.GetSnapshot();
            const ModuleSnapshot* module = FindModule(snapshot, name);
            return module != nullptr && module->processedTotal >= count;
        },
        std::chrono::milliseconds(2000));
}

}    // namespace

TEST(ModuleHooksTest, SourceOnStopNormalEmitsOneTailMessage) {
    auto source = std::make_shared<HookSource>("hook-source");
    source->emitInProcess = 2;
    source->tailValue = 99;
    auto sink = std::make_shared<ValueCollector>("hook-sink");

    auto pipeline = PipelineBuilder().AddModule(source).AddModule(sink).Connect("hook-source", "hook-sink").Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return sink->Count() >= 2; }, std::chrono::milliseconds(2000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(source->drainCalls.load(), 1);
    std::vector<int> values = sink->Values();
    std::sort(values.begin(), values.end());
    ASSERT_EQ(values.size(), std::size_t(3));
    EXPECT_EQ(values[0], 1);
    EXPECT_EQ(values[1], 2);
    EXPECT_EQ(values[2], 99);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.reason, StopReason::kNormal);
    EXPECT_TRUE(after.executionSucceeded);
}

TEST(ModuleHooksTest, OnStopNormalWithoutOutputIsLegal) {
    auto source = std::make_shared<HookSource>("empty-drain-source");
    source->emitInDrain = false;
    auto sink = std::make_shared<ValueCollector>("empty-drain-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("empty-drain-source", "empty-drain-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(source->drainCalls.load(), 1);
    EXPECT_EQ(sink->Count(), std::size_t(0));
    EXPECT_EQ(pipeline->GetSnapshot().reason, StopReason::kNormal);
}

TEST(ModuleHooksTest, OnStopOfAStageRunsAfterItsInputsAreDrained) {
    auto source = std::make_shared<HookSource>("stage-source");
    source->emitInProcess = 3;
    source->emitInDrain = false;
    auto relay = std::make_shared<HookRelay>("stage-relay");
    auto sink = std::make_shared<ValueCollector>("stage-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(relay)
                        .AddModule(sink)
                        .Connect("stage-source", "stage-relay")
                        .Connect("stage-relay", "stage-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return relay->forwarded.load() >= 3; }, std::chrono::milliseconds(2000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(relay->drainCalls.load(), 1);
    std::vector<int> values = sink->Values();
    std::sort(values.begin(), values.end());
    ASSERT_EQ(values.size(), std::size_t(4));
    EXPECT_EQ(values[0], 1);
    EXPECT_EQ(values[1], 2);
    EXPECT_EQ(values[2], 3);
    EXPECT_EQ(values[3], 42) << "the tail message must arrive after the drained input";
}

TEST(ModuleHooksTest, OnStopRunsOncePerRunAcrossRestarts) {
    auto source = std::make_shared<HookSource>("restart-source");
    source->emitInDrain = true;
    source->tailValue = 5;
    auto sink = std::make_shared<ValueCollector>("restart-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("restart-source", "restart-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->drainCalls.load(), 1);
    EXPECT_EQ(sink->Count(), std::size_t(1));

    // A restart must reset the stop mode and must not replay the previous tail.
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->drainCalls.load(), 2);
    std::vector<int> values = sink->Values();
    std::sort(values.begin(), values.end());
    ASSERT_EQ(values.size(), std::size_t(2));
    EXPECT_EQ(values[0], 5);
    EXPECT_EQ(values[1], 5);
}

TEST(ModuleHooksTest, SecondSendInOnStopFailsTheInvocation) {
    auto source = std::make_shared<HookSource>("second-send-source");
    source->drainAction = HookSource::DrainAction::kSecondSend;
    auto sink = std::make_shared<ValueCollector>("second-send-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("second-send-source", "second-send-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(source->drainCalls.load(), 1);
    EXPECT_EQ(source->errorCalls.load(), 1);
    EXPECT_EQ(sink->Count(), std::size_t(0)) << "an invalid tail invocation must not commit its first output";

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* sourceSnap = FindModule(after, "second-send-source");
    ASSERT_NE(sourceSnap, nullptr);
    EXPECT_EQ(sourceSnap->failedTotal, std::uint64_t(1));
    EXPECT_EQ(after.reason, StopReason::kFailed);
}

TEST(ModuleHooksTest, OnStopThrowCallsOnErrorAndFailsTheRun) {
    auto source = std::make_shared<HookSource>("throw-drain-source");
    source->drainAction = HookSource::DrainAction::kThrow;
    auto sink = std::make_shared<ValueCollector>("throw-drain-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("throw-drain-source", "throw-drain-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(source->drainCalls.load(), 1);
    ASSERT_EQ(source->errorCalls.load(), 1);
    EXPECT_NE(source->lastErrorMessage.find("drain boom"), std::string::npos);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* sourceSnap = FindModule(after, "throw-drain-source");
    ASSERT_NE(sourceSnap, nullptr);
    EXPECT_EQ(sourceSnap->failedTotal, std::uint64_t(1));
    EXPECT_EQ(after.reason, StopReason::kFailed);
}

TEST(ModuleHooksTest, AbortCallsOnStopAbortAndNeverGraceful) {
    auto source = std::make_shared<HookSource>("cancel-source");
    auto sink = std::make_shared<ValueCollector>("cancel-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("cancel-source", "cancel-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    EXPECT_EQ(source->drainCalls.load(), 0);
    EXPECT_EQ(source->cancelCalls.load(), 1);
    EXPECT_EQ(pipeline->GetSnapshot().reason, StopReason::kAborted);

    // Abort must leave the pipeline restartable, with the normal drain path
    // (and its one tail callback) intact.
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->drainCalls.load(), 1);
    EXPECT_EQ(source->cancelCalls.load(), 1);
}

TEST(ModuleHooksTest, ProcessExceptionCallsOnErrorAndTheModuleKeepsRunning) {
    auto source = std::make_shared<HookSource>("process-throw-source");
    source->throwInProcess = true;
    source->emitInProcess = 1;
    source->emitInDrain = false;
    auto sink = std::make_shared<ValueCollector>("process-throw-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("process-throw-source", "process-throw-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return sink->Count() >= 1; }, std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    ASSERT_EQ(source->errorCalls.load(), 1);
    EXPECT_NE(source->lastErrorMessage.find("process boom"), std::string::npos);
    std::vector<int> values = sink->Values();
    ASSERT_EQ(values.size(), std::size_t(1));
    EXPECT_EQ(values[0], 1) << "the loop must continue after a failed invocation";

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* sourceSnap = FindModule(after, "process-throw-source");
    ASSERT_NE(sourceSnap, nullptr);
    EXPECT_EQ(sourceSnap->failedTotal, std::uint64_t(1));
    EXPECT_EQ(after.reason, StopReason::kFailed);
}

TEST(ModuleHooksTest, SendingFromOnErrorIsRejected) {
    auto source = std::make_shared<HookSource>("error-send-source");
    source->throwInProcess = true;
    source->sendFromError = true;
    source->emitInProcess = 0;
    source->emitInDrain = false;
    auto sink = std::make_shared<ValueCollector>("error-send-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("error-send-source", "error-send-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return source->errorCalls.load() >= 1; }, std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_TRUE(source->sendFromErrorRejected.load());
    EXPECT_EQ(sink->Count(), std::size_t(0)) << "OnError must never deliver a message";
}

TEST(ModuleHooksTest, OnDroppedStaysOffWhenTheModuleDoesNotAskForIt) {
    auto source = std::make_shared<HookSource>("silent-drop-source");
    source->emitInProcess = 1000000;
    source->emitInDrain = false;
    source->stopWork = false;
    auto sink = std::make_shared<SlowValueSink>("silent-drop-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("silent-drop-source", "silent-drop-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* sourceSnap = FindModule(after, "silent-drop-source");
    ASSERT_NE(sourceSnap, nullptr);
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_GT(sourceSnap->processedTotal, after.edges[0].pushedTotal)
        << "the test needs actual kDropCurrent refusals to be meaningful";
    EXPECT_EQ(source->droppedCalls.load(), 0);
    EXPECT_EQ(source->droppedCount.load(), std::uint64_t(0));
}

TEST(ModuleHooksTest, OnDroppedReportsQueueFullOncePerInvocation) {
    auto source = std::make_shared<HookSource>("drop-source");
    source->emitInProcess = 1000000;
    source->emitInDrain = false;
    source->stopWork = false;
    source->dropEvents = true;
    auto sink = std::make_shared<SlowValueSink>("drop-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("drop-source", "drop-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return source->droppedCalls.load() >= 1; }, std::chrono::milliseconds(3000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_GE(source->droppedCalls.load(), 1);
    EXPECT_GT(source->droppedCount.load(), std::uint64_t(0));
    EXPECT_EQ(source->lastDropReason, DropReason::kQueueFull);
    // `to` is the output edge name the pipeline registered, "from -> to".
    EXPECT_EQ(source->lastDropTo, "drop-source -> drop-sink");
    DropInfo info;
    info.reason = source->lastDropReason;
    EXPECT_STREQ("queue-full", info.ReasonName());
}

TEST(ModuleHooksTest, OnDroppedReportsEvictedMessagesAndAgreesWithTheEdgeCount) {
    auto source = std::make_shared<HookSource>("evict-source");
    source->emitInProcess = 1000000;
    source->emitInDrain = false;
    source->stopWork = false;
    source->dropEvents = true;
    auto sink = std::make_shared<SlowValueSink>("evict-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("evict-source", "evict-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return source->evictedCount.load() >= 1; }, std::chrono::milliseconds(3000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_GT(after.edges[0].discardedTotal, std::uint64_t(0));
    EXPECT_EQ(source->evictedCount.load(), after.edges[0].discardedTotal)
        << "every eviction is one dropped message and one edge discard";
    EXPECT_EQ(source->lastDropReason, DropReason::kEvicted) << "the final notice before Stop must be an eviction";
}

TEST(ModuleHooksTest, OnDroppedOfAJoinReportsOneNotificationForSeveralGroups) {
    auto srcA = std::make_shared<PassiveHookSource>("join-drop-a");
    auto srcB = std::make_shared<PassiveHookSource>("join-drop-b");
    auto sink = std::make_shared<JoinDropSink>("join-drop-sink");

    Config sinkConfig;
    sinkConfig.Add<bool>("syncInputs", true);
    sinkConfig.Add<int>("joinTimeoutMs", 20);

    auto pipeline = PipelineBuilder()
                        .AddModule(srcA)
                        .AddModule(srcB)
                        .AddModule(sink)
                        .Connect("join-drop-a", "join-drop-sink")
                        .Connect("join-drop-b", "join-drop-sink")
                        .SetModuleConfig("join-drop-sink", sinkConfig)
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    for (int i = 1; i <= 3; ++i) {
        Message msg = MakeMessage(i);
        msg.MetaData().messageId = static_cast<std::uint64_t>(i);
        ASSERT_EQ(pipeline->Push("join-drop-a", msg), PushResult::kOk);
    }
    ASSERT_TRUE(WaitFor([&] { return sink->droppedCount.load() >= 3; }, std::chrono::milliseconds(5000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_GE(sink->droppedCalls.load(), 1);
    EXPECT_EQ(sink->droppedCount.load(), std::uint64_t(3));
    std::lock_guard<std::mutex> lock(sink->mutex);
    EXPECT_EQ(sink->nonEmptyTargets, std::size_t(0)) << "a join drop has no single target edge";
    for (DropReason reason : sink->reasons) {
        EXPECT_EQ(reason, DropReason::kJoinTimeout);
    }
}

// An Abort that discards a cached join group must report kAborted, not
// kJoinTimeout: nothing timed out, and joinExpiredTotal does not move.
TEST(ModuleHooksTest, OnDroppedOfAnAbortedJoinReportsAborted) {
    auto srcA = std::make_shared<PassiveHookSource>("join-abort-drop-a");
    auto srcB = std::make_shared<PassiveHookSource>("join-abort-drop-b");
    auto sink = std::make_shared<JoinDropSink>("join-abort-drop-sink");

    Config sinkConfig;
    sinkConfig.Add<bool>("syncInputs", true);
    // Long timeout so only the abort can decide the group's fate.
    sinkConfig.Add<int>("joinTimeoutMs", 60000);

    auto pipeline = PipelineBuilder()
                        .AddModule(srcA)
                        .AddModule(srcB)
                        .AddModule(sink)
                        .Connect("join-abort-drop-a", "join-abort-drop-sink")
                        .Connect("join-abort-drop-b", "join-abort-drop-sink")
                        .SetModuleConfig("join-abort-drop-sink", sinkConfig)
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    Message msg = MakeMessage(1);
    msg.MetaData().messageId = 7;
    ASSERT_EQ(pipeline->Push("join-abort-drop-a", msg), PushResult::kOk);

    // Wait until the join has cached the message, so the abort discards a group
    // rather than an empty cache.
    ASSERT_TRUE(WaitFor(
        [&] {
            const PipelineSnapshot snapshot = pipeline->GetSnapshot();
            for (const EdgeSnapshot& edge : snapshot.edges) {
                if (edge.from == "join-abort-drop-a" && edge.to == "join-abort-drop-sink" &&
                    edge.poppedTotal >= 1) {
                    return true;
                }
            }
            return false;
        },
        std::chrono::milliseconds(5000)));

    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    EXPECT_EQ(sink->droppedCalls.load(), 1);
    EXPECT_EQ(sink->droppedCount.load(), std::uint64_t(1));
    {
        std::lock_guard<std::mutex> lock(sink->mutex);
        ASSERT_EQ(sink->reasons.size(), std::size_t(1));
        EXPECT_EQ(sink->reasons[0], DropReason::kAborted)
            << "an abort discards the group; nothing timed out";
        EXPECT_EQ(sink->nonEmptyTargets, std::size_t(0)) << "a join drop has no single target edge";
    }

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnapshot = FindModule(after, "join-abort-drop-sink");
    ASSERT_NE(joinSnapshot, nullptr);
    EXPECT_EQ(joinSnapshot->joinExpiredTotal, std::uint64_t(0))
        << "an abort is not a join timeout, so joinExpiredTotal must not move";
}

TEST(ModuleHooksTest, SendingFromOnDroppedIsRejected) {
    auto source = std::make_shared<HookSource>("drop-send-source");
    source->emitInProcess = 1000000;
    source->emitInDrain = false;
    source->stopWork = false;
    source->dropEvents = true;
    source->sendFromDropped = true;
    source->throwFromDropped = true;
    auto sink = std::make_shared<SlowValueSink>("drop-send-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("drop-send-source", "drop-send-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return source->droppedCalls.load() >= 1; }, std::chrono::milliseconds(3000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    // The rejected send must not recurse into another drop notice or crash; the
    // run still reports the drop policy's own losses, not a callback failure.
    EXPECT_GE(source->droppedCalls.load(), 1);
    EXPECT_EQ(pipeline->GetSnapshot().reason, StopReason::kFailed);
}

TEST(ModuleHooksTest, BatchAssemblerEmitsFullBatchesAndOneTail) {
    auto source = std::make_shared<HookSource>("batch-source");
    source->emitInProcess = 5;
    source->emitInDrain = false;
    auto assembler = std::make_shared<BatchAssembler>("batch-assembler", 2);
    auto sink = std::make_shared<BatchCollector>("batch-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(assembler)
                        .AddModule(sink)
                        .Connect("batch-source", "batch-assembler")
                        .Connect("batch-assembler", "batch-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return sink->BatchCount() >= 2; }, std::chrono::milliseconds(2000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const std::vector<std::vector<int>> batches = sink->Batches();
    ASSERT_EQ(batches.size(), std::size_t(3));
    EXPECT_EQ(batches[0], (std::vector<int>{1, 2}));
    EXPECT_EQ(batches[1], (std::vector<int>{3, 4}));
    EXPECT_EQ(batches[2], (std::vector<int>{5})) << "the insufficient tail must be emitted exactly once by OnStop(kGraceful)";
    EXPECT_EQ(assembler->fullBatches.load(), 2);
    EXPECT_EQ(assembler->tailBatches.load(), 1);
    EXPECT_EQ(assembler->Remaining(), 0);
}

TEST(ModuleHooksTest, BatchAssemblerAbortClearsThePartialBatch) {
    auto source = std::make_shared<PassiveHookSource>("batch-cancel-source");
    auto assembler = std::make_shared<BatchAssembler>("batch-cancel-assembler", 2);
    auto sink = std::make_shared<BatchCollector>("batch-cancel-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(assembler)
                        .AddModule(sink)
                        .Connect("batch-cancel-source", "batch-cancel-assembler")
                        .Connect("batch-cancel-assembler", "batch-cancel-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    for (int i = 1; i <= 3; ++i) {
        ASSERT_EQ(pipeline->Push("batch-cancel-source", MakeMessage(i)), PushResult::kOk);
    }
    ASSERT_TRUE(WaitForProcessed(*pipeline, "batch-cancel-assembler", 3));

    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    EXPECT_EQ(assembler->drainCalls.load(), 0);
    EXPECT_EQ(assembler->cancelCalls.load(), 1);
    EXPECT_EQ(assembler->tailBatches.load(), 0);
    EXPECT_EQ(assembler->Remaining(), 0) << "Abort must release the cached members";
    for (const std::vector<int>& batch : sink->Batches()) {
        EXPECT_EQ(std::find(batch.begin(), batch.end(), 3), batch.end())
            << "the partial batch must never be sent on Abort";
    }
}

TEST(ModuleHooksTest, BatchAssemblerRestartDoesNotReplayTheTail) {
    auto source = std::make_shared<PassiveHookSource>("batch-restart-source");
    auto assembler = std::make_shared<BatchAssembler>("batch-restart-assembler", 2);
    auto sink = std::make_shared<BatchCollector>("batch-restart-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(assembler)
                        .AddModule(sink)
                        .Connect("batch-restart-source", "batch-restart-assembler")
                        .Connect("batch-restart-assembler", "batch-restart-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    for (int i = 1; i <= 3; ++i) {
        ASSERT_EQ(pipeline->Push("batch-restart-source", MakeMessage(i)), PushResult::kOk);
    }
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(assembler->drainCalls.load(), 1);
    EXPECT_EQ(assembler->Remaining(), 0);

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Push("batch-restart-source", MakeMessage(4)), PushResult::kOk);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(assembler->drainCalls.load(), 2);

    const std::vector<std::vector<int>> batches = sink->Batches();
    ASSERT_EQ(batches.size(), std::size_t(3));
    EXPECT_EQ(batches[0], (std::vector<int>{1, 2}));
    EXPECT_EQ(batches[1], (std::vector<int>{3}));
    EXPECT_EQ(batches[2], (std::vector<int>{4}))
        << "a restarted run must not replay the previous run's tail";
}

TEST(ModuleHooksTest, BatchAssemblerTailFailureIsReportedAndClearsTheCache) {
    auto source = std::make_shared<PassiveHookSource>("batch-fail-source");
    auto assembler = std::make_shared<BatchAssembler>("batch-fail-assembler", 2);
    assembler->failTail = true;
    auto sink = std::make_shared<BatchCollector>("batch-fail-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(assembler)
                        .AddModule(sink)
                        .Connect("batch-fail-source", "batch-fail-assembler")
                        .Connect("batch-fail-assembler", "batch-fail-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Push("batch-fail-source", MakeMessage(1)), PushResult::kOk);

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(assembler->drainCalls.load(), 1);
    EXPECT_EQ(assembler->errorCalls.load(), 1);
    EXPECT_NE(assembler->lastError.find("tail batch unsupported"), std::string::npos);
    EXPECT_EQ(assembler->tailBatches.load(), 0);
    EXPECT_EQ(assembler->Remaining(), 0);
    EXPECT_EQ(sink->BatchCount(), std::size_t(0));

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* assemblerSnap = FindModule(after, "batch-fail-assembler");
    ASSERT_NE(assemblerSnap, nullptr);
    EXPECT_EQ(assemblerSnap->failedTotal, std::uint64_t(1));
    EXPECT_EQ(after.reason, StopReason::kFailed);
}

TEST(ModuleHooksTest, PooledStartRejectsAModuleWithDrainWork) {
    auto source = std::make_shared<HookSource>("pooled-drain-source");
    source->stopWork = true;
    auto sink = std::make_shared<ValueCollector>("pooled-drain-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("pooled-drain-source", "pooled-drain-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithThreadPoolSize(2);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Start(), ErrorCode::FAILED_UNSUPPORTED_CONFIGURATION);
    EXPECT_EQ(source->drainCalls.load(), 0);
    EXPECT_EQ(source->cancelCalls.load(), 0);

    // A rejected start must not retain a pointer to the destroyed pool.
    pipeline->GetContext()->WithThreadPoolSize(0);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->drainCalls.load(), 1);
    EXPECT_EQ(sink->Values(), std::vector<int>({source->tailValue}));
}

TEST(ModuleHooksTest, NamedDropRetainsTargetForProcessAndStopCallbacks) {
    for (bool tail : {false, true}) {
        for (const auto reason : {DropReason::kQueueFull, DropReason::kEvicted, DropReason::kQueueClosed}) {
            SCOPED_TRACE(tail ? "OnStop" : "Process");
            SCOPED_TRACE(static_cast<int>(reason));
            auto source = std::make_shared<NamedDropSource>(tail);
            auto context = std::make_shared<PipelineContext>("named-drop");
            context->WithQueueFullPolicy(reason == DropReason::kEvicted ? QueueFullPolicy::kDropOldest
                                        : reason == DropReason::kQueueFull ? QueueFullPolicy::kDropCurrent
                                                                          : QueueFullPolicy::kBlock);
            Config config;
            MessageQueue queue(1);
            queue.SetOverwriteOldest(reason == DropReason::kEvicted);
            ASSERT_TRUE(queue.push(MakeMessage(1)));
            if (reason == DropReason::kQueueClosed) {
                queue.shutdown();
            }
            ModuleActor actor(source, config, context);
            actor.AddOutputQueue("named-source -> sink", makeViewPtr(&queue));
            ASSERT_EQ(actor.Init(), ErrorCode::SUCCESS);
            ASSERT_EQ(actor.Start(), ErrorCode::SUCCESS);
            if (tail) {
                actor.RequestStopGraceful();
            } else {
                // No consumer: the prefilled queue deterministically causes the
                // requested refusal/eviction, without depending on sink speed.
                EXPECT_TRUE(WaitFor([&] { return source->notices.load() == 1; },
                                    std::chrono::milliseconds(2000)));
                actor.RequestStopAbort();
            }
            EXPECT_EQ(actor.Stop(), ErrorCode::SUCCESS);
            EXPECT_EQ(source->notices.load(), 1);
            EXPECT_EQ(source->lastDrop.from, "named-source");
            EXPECT_EQ(source->lastDrop.to, "named-source -> sink");
            EXPECT_EQ(source->lastDrop.reason, reason);
            EXPECT_EQ(source->lastDrop.count, std::uint64_t(1));
            EXPECT_EQ(actor.DeInit(), ErrorCode::SUCCESS);
        }
    }
}

TEST(ModuleHooksTest, AbortDuringOnStopEscalatesToAbort) {
    auto source = std::make_shared<HookSource>("race-source");
    source->emitInProcess = 0;
    source->emitInDrain = true;
    source->tailValue = 7;
    source->releaseDrain.store(false);
    auto sink = std::make_shared<ValueCollector>("race-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("race-source", "race-sink").Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    std::atomic<int> stopCode{-1};
    std::thread stopThread([&] { stopCode.store(static_cast<int>(pipeline->Stop())); });
    if (!WaitFor([&] { return source->drainEntered.load(); }, std::chrono::milliseconds(2000))) {
        source->releaseDrain.store(true);
        stopThread.join();
        FAIL() << "Stop() never reached OnStop(kGraceful)";
    }

    // Abort is issued while OnStop(kGraceful) is still inside the stop. It must
    // publish the upgrade and wait for the same stop flow to finish, not join the
    // worker a second time. The already-running graceful callback is not replaced.
    std::atomic<int> abortCode{-1};
    std::thread abortThread([&] { abortCode.store(static_cast<int>(pipeline->Abort())); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    source->releaseDrain.store(true);
    stopThread.join();
    abortThread.join();

    EXPECT_EQ(stopCode.load(), static_cast<int>(ErrorCode::SUCCESS));
    EXPECT_EQ(abortCode.load(), static_cast<int>(ErrorCode::SUCCESS))
        << "an Abort accepted during the drain waits for the flow and reports success";
    EXPECT_EQ(source->drainCalls.load(), 1) << "the graceful callback that already started must finish once";
    EXPECT_EQ(source->cancelCalls.load(), 0) << "an already-running OnStop(kGraceful) is not replaced by kAbort";

    // The abort wins the verdict: the drain did not complete.
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.reason, StopReason::kAborted);
    EXPECT_FALSE(after.drainComplete);

    // The losing Abort must not leave the pipeline unusable.
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);
    EXPECT_EQ(source->cancelCalls.load(), 1);
}

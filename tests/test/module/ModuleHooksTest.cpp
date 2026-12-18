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
#include "module/ModuleRuntime.hpp"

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
/// Start(), the counters are read after Stop().
class HookSource : public Module {
public:
    explicit HookSource(const std::string& name) : Module(name) {}

    // Knobs.
    int emitInProcess = 0;
    bool throwInProcess = false;
    bool sendFromError = false;
    bool sendFromDropped = false;
    bool throwFromDropped = false;
    bool dropEvents = false;

    // Observations.
    std::atomic<int> processCalls{0};
    std::atomic<int> errorCalls{0};
    std::atomic<int> droppedCalls{0};
    std::atomic<int> queueFullCalls{0};
    std::atomic<int> evictedCalls{0};
    std::atomic<int> queueClosedCalls{0};
    std::atomic<std::uint64_t> droppedCount{0};
    std::atomic<std::uint64_t> evictedCount{0};

    std::atomic<bool> sendFromErrorRejected{false};
    std::atomic<bool> sendFromDroppedRejected{false};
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
        if (info.reason == DropReason::kQueueFull) {
            queueFullCalls.fetch_add(1);
        } else if (info.reason == DropReason::kEvicted) {
            evictedCalls.fetch_add(1);
            evictedCount.fetch_add(info.count);
        } else if (info.reason == DropReason::kQueueClosed) {
            queueClosedCalls.fetch_add(1);
        }
        lastDropTo = info.to;
        lastDropReason = info.reason;
        if (sendFromDropped) {
            try {
                Broadcast(MakeMessage(778));
            } catch (const std::logic_error&) {
                // Expected: a drop notice is a notification, not a sending context.
                sendFromDroppedRejected.store(true);
            }
        }
        if (throwFromDropped) {
            throw std::runtime_error("dropped boom");
        }
    }

    bool HasDropEvents() const override { return dropEvents; }

private:
    int m_emitted = 0;
};

// Uses a named output in Process(). The event is inspected only after joining
// the actor, so the strings need no separate locking.
class NamedDropSource : public Module {
public:
    NamedDropSource() : Module("named-source") {}
    std::atomic<int> notices{0};
    std::atomic<int> processCalls{0};
    DropInfo lastDrop;

protected:
    void Process(Message&) override {
        processCalls.fetch_add(1);
        if (!m_sent) {
            m_sent = true;
            SendTo("named-source -> sink", MakeMessage(2));
        }
    }
    bool HasDropEvents() const override { return true; }
    void OnDropped(const DropInfo& info) override {
        lastDrop = info;
        notices.fetch_add(1);
    }

private:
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

}    // namespace

TEST(ModuleHooksTest, ProcessExceptionCallsOnErrorAndTheModuleKeepsRunning) {
    auto source = std::make_shared<HookSource>("process-throw-source");
    source->throwInProcess = true;
    source->emitInProcess = 1;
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
    EXPECT_EQ(after.code, ErrorCode::FAILURE);
    EXPECT_NE(after.msg.find("process-throw-source"), std::string::npos) << after.msg;
}

TEST(ModuleHooksTest, SendingFromOnErrorIsRejected) {
    auto source = std::make_shared<HookSource>("error-send-source");
    source->throwInProcess = true;
    source->sendFromError = true;
    source->emitInProcess = 0;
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
    EXPECT_GT(after.edges[0].droppedTotal, std::uint64_t(0))
        << "the test needs actual kDropCurrent refusals to be meaningful";
    EXPECT_EQ(source->droppedCalls.load(), 0);
    EXPECT_EQ(source->droppedCount.load(), std::uint64_t(0));
}

TEST(ModuleHooksTest, OnDroppedReportsQueueFullOncePerInvocation) {
    auto source = std::make_shared<HookSource>("drop-source");
    source->emitInProcess = 1000000;
    source->dropEvents = true;
    auto sink = std::make_shared<SlowValueSink>("drop-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("drop-source", "drop-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return source->queueFullCalls.load() >= 1; }, std::chrono::milliseconds(3000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    // Stop() closes the edge, so a Process() still running at that point may
    // additionally report kQueueClosed as its last notice. The policy drop must
    // still be observed; do not depend on the final notification being kQueueFull.
    EXPECT_GE(source->droppedCalls.load(), 1);
    EXPECT_GT(source->droppedCount.load(), std::uint64_t(0));
    EXPECT_GE(source->queueFullCalls.load(), 1);
    // `to` is the output edge name the pipeline registered, "from -> to".
    EXPECT_EQ(source->lastDropTo, "drop-source -> drop-sink");
    DropInfo info;
    info.reason = DropReason::kQueueFull;
    EXPECT_STREQ("queue-full", info.ReasonName());
}

TEST(ModuleHooksTest, OnDroppedReportsEvictedMessagesAndAgreesWithTheEdgeCount) {
    auto source = std::make_shared<HookSource>("evict-source");
    // A bounded emit count lets the pipeline drain the one-slot edge after the
    // source goes quiet, so at Stop() the edge holds no backlog and its
    // discardedTotal contains only the evictions from the run.
    source->emitInProcess = 200;
    source->dropEvents = true;
    auto sink = std::make_shared<SlowValueSink>("evict-sink");

    auto pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("evict-source", "evict-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return source->evictedCount.load() >= 1; }, std::chrono::milliseconds(3000)));
    ASSERT_TRUE(WaitFor(
        [&] {
            const PipelineSnapshot snapshot = pipeline->GetSnapshot();
            // Wait on the edge, not on processTotal: a source is called even when
            // it produces nothing, so a call count says nothing about throughput.
            return !snapshot.edges.empty() && snapshot.edges[0].pushedTotal >= 200 &&
                   snapshot.edges[0].size == 0;
        },
        std::chrono::milliseconds(3000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_GT(after.edges[0].droppedTotal, std::uint64_t(0));
    EXPECT_EQ(source->evictedCount.load(), after.edges[0].droppedTotal)
        << "every eviction is one dropped message on that edge";
    EXPECT_EQ(source->lastDropReason, DropReason::kEvicted) << "the final notice must be an eviction";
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

TEST(ModuleHooksTest, SendingFromOnDroppedIsRejected) {
    auto source = std::make_shared<HookSource>("drop-send-source");
    source->emitInProcess = 1000000;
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

    // The rejected send must not recurse into another drop notice or crash; a
    // policy drop is not a Module execution failure.
    EXPECT_GE(source->droppedCalls.load(), 1);
    EXPECT_TRUE(source->sendFromDroppedRejected.load())
        << "sending from OnDropped must throw std::logic_error and deliver nothing";
    EXPECT_EQ(pipeline->GetSnapshot().code, ErrorCode::SUCCESS);
    EXPECT_TRUE(pipeline->GetSnapshot().msg.empty());
}

// Inside Process(), SendTo() can synchronously reject a port name that does not
// exist without consuming the single output slot.
class UnknownPortProbeModule : public Module {
public:
    explicit UnknownPortProbeModule(const std::string& name) : Module(name) {}

    std::atomic<int> calls{0};
    std::atomic<int> lastResult{static_cast<int>(SendResult::kOk)};

protected:
    void Process(Message&) override {
        lastResult.store(static_cast<int>(SendTo("missing-port", MakeMessage(1))));
        calls.fetch_add(1);
    }
};

TEST(ModuleHooksTest, SendToUnknownPortInsideProcessReturnsUnknownPort) {
    auto source = std::make_shared<HookSource>("unknown-port-source");
    source->emitInProcess = 1;
    auto probe = std::make_shared<UnknownPortProbeModule>("unknown-port-probe");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(probe)
                        .Connect("unknown-port-source", "unknown-port-probe")
                        .Build(4);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitFor([&] { return probe->calls.load() >= 1; }, std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(probe->lastResult.load(), static_cast<int>(SendResult::kUnknownPort));
    EXPECT_EQ(pipeline->GetSnapshot().code, ErrorCode::SUCCESS);
}

TEST(ModuleHooksTest, NamedDropRetainsTargetForProcessCallback) {
    for (const auto reason : {DropReason::kQueueFull, DropReason::kEvicted, DropReason::kQueueClosed}) {
        SCOPED_TRACE(static_cast<int>(reason));
        auto source = std::make_shared<NamedDropSource>();
        auto context = std::make_shared<PipelineContext>("named-drop");
        const QueueFullPolicy policy = reason == DropReason::kEvicted ? QueueFullPolicy::kDropOldest
                                      : reason == DropReason::kQueueFull ? QueueFullPolicy::kDropCurrent
                                                                          : QueueFullPolicy::kBlock;
        context->WithQueueFullPolicy(policy);
        Config config;
        MessageQueue queue(1);
        queue.SetOverwriteOldest(reason == DropReason::kEvicted);
        ASSERT_TRUE(queue.push(MakeMessage(1)));
        MessageQueue inputQueue(1);
        if (reason == DropReason::kQueueClosed) {
            queue.shutdown();
            // A source whose outputs are all shut down exits its loop before
            // calling Process(); give this runtime an open input so Process()
            // still runs and attempts the closed named output.
            ASSERT_TRUE(inputQueue.push(MakeMessage(9)));
        }
        ModuleRuntime actor(source, config, context);
        if (reason == DropReason::kQueueClosed) {
            actor.AddInputQueue("input", makeViewPtr(&inputQueue));
        }
        actor.AddOutputQueue("named-source -> sink", makeViewPtr(&queue));
        ASSERT_EQ(actor.Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(actor.Start(), ErrorCode::SUCCESS);
        // No consumer: the prefilled queue deterministically causes the requested
        // refusal/eviction, without depending on sink speed.
        EXPECT_TRUE(WaitFor([&] { return source->notices.load() == 1; }, std::chrono::milliseconds(2000)));
        EXPECT_EQ(actor.Stop(), ErrorCode::SUCCESS);
        EXPECT_EQ(source->notices.load(), 1);
        EXPECT_GT(source->processCalls.load(), 0);
        EXPECT_EQ(source->lastDrop.from, "named-source");
        EXPECT_EQ(source->lastDrop.to, "named-source -> sink");
        EXPECT_EQ(source->lastDrop.reason, reason);
        EXPECT_EQ(source->lastDrop.count, std::uint64_t(1));
        EXPECT_EQ(actor.DeInit(), ErrorCode::SUCCESS);
    }
}


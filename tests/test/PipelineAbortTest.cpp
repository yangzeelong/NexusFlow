#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Logging.hpp>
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
#include <mutex>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

constexpr int kEmitCount = 8;

/// Emits a fixed number of messages and then goes quiet, so a Abort() either
/// delivers the bounded backlog this creates or destroys it.
class BurstSource : public Module {
public:
    explicit BurstSource(const std::string& name) : Module(name) {}

    std::atomic<int> emitted{0};

    /// Arms the module for another run. Only safe once every worker is joined,
    /// which Abort() and Stop() both guarantee when they return.
    void Rearm() { m_emitted = 0; }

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

/// Consumes slowly and counts what it saw.
class SlowSink : public Module {
public:
    explicit SlowSink(const std::string& name, std::chrono::milliseconds delay = std::chrono::milliseconds(1))
        : Module(name), m_delay(delay) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(m_delay);
    }

private:
    std::chrono::milliseconds m_delay;
};

/// Forwards what it is given, slowly, so a two-hop chain has a backlog on both
/// edges when Abort() is called.
class SlowRelay : public Module {
public:
    explicit SlowRelay(const std::string& name, std::chrono::milliseconds delay = std::chrono::milliseconds(1))
        : Module(name), m_delay(delay) {}

    std::atomic<int> forwarded{0};

protected:
    void Process(Message& inputMessage) override {
        std::this_thread::sleep_for(m_delay);
        if (inputMessage.HasData()) {
            forwarded.fetch_add(1, std::memory_order_relaxed);
            Message copy = inputMessage;
            Broadcast(std::move(copy));
        }
    }

private:
    std::chrono::milliseconds m_delay;
};

/// Passive source for the join tests: Pipeline::Push() is its only input.
class PassiveSource : public Module {
public:
    explicit PassiveSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

/// Join sink that counts the groups it is handed. One group is one Message, so
/// every Process() call is one group.
class JoinSink : public Module {
public:
    explicit JoinSink(const std::string& name) : Module(name) {}

    std::atomic<int> groups{0};

protected:
    void Process(Message&) override { groups.fetch_add(1, std::memory_order_relaxed); }
};

/// Waits until the given edge has accepted `target` messages, so the test never
/// races the producer. Totals are cumulative, so `target` counts everything since
/// the pipeline was built.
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

const ModuleSnapshot* FindModule(const PipelineSnapshot& snapshot, const std::string& name) {
    for (const ModuleSnapshot& module : snapshot.modules) {
        if (module.name == name) {
            return &module;
        }
    }
    return nullptr;
}

/// pushed == popped + size + discarded, described once so every test checks the
/// same thing (see EdgeSnapshot).
void ExpectEdgeIdentity(const EdgeSnapshot& edge) {
    EXPECT_EQ(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.discardedTotal)
        << edge.Name() << ": pushedTotal must always equal poppedTotal + size + discardedTotal";
}

TEST(PipelineAbortTest, AbortDestroysTheBacklogInsteadOfDeliveringIt) {
    auto source = std::make_shared<BurstSource>("cancel-source");
    auto sink = std::make_shared<SlowSink>("cancel-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("cancel-source", "cancel-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    // The 1 ms sink cannot have taken all eight messages yet, so there is a
    // backlog for Abort() to destroy. Without one the test proves nothing.
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount)
        << "the test needs a backlog, so the sink must still be behind";

    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    const EdgeSnapshot& edge = after.edges[0];

    // The whole point of Abort() as opposed to Stop(): the messages that were
    // still in the edge are gone, not delivered.
    EXPECT_GT(edge.discardedTotal, static_cast<std::uint64_t>(0)) << "Abort() delivered the backlog instead of discarding it";
    EXPECT_EQ(edge.size, std::size_t(0)) << "Abort() left messages behind in the edge";
    const ModuleSnapshot* sinkSnapshot = FindModule(after, "cancel-sink");
    ASSERT_NE(sinkSnapshot, nullptr);
    // Every message the sink popped was either processed or dropped (the one it
    // had already pulled when the abort arrived).
    EXPECT_EQ(static_cast<std::uint64_t>(sink->received.load(std::memory_order_relaxed)) + sinkSnapshot->droppedTotal,
              edge.poppedTotal)
        << "every message the sink took has to be counted by it";
    // The edge identity: a message was either popped or discarded, nothing else.
    EXPECT_EQ(edge.poppedTotal + edge.discardedTotal, edge.pushedTotal)
        << "a message either reached the sink or was discarded; nothing may go missing";
    ExpectEdgeIdentity(edge);
}

TEST(PipelineAbortTest, DiscardedMessagesAreChargedToTheEdgeNotToAModule) {
    auto source = std::make_shared<BurstSource>("charge-source");
    auto sink = std::make_shared<SlowSink>("charge-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("charge-source", "charge-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount);

    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    ASSERT_EQ(after.modules.size(), std::size_t(2));

    // A discard is a property of the edge: no module produced these messages and
    // no module failed to process them, so charging them to droppedTotal would
    // blame a module for a decision the pipeline made. The one exception is a
    // message a worker had already pulled when the abort arrived: it was taken
    // from the edge but not processed, so it is charged to that module's
    // droppedTotal (at most one per worker).
    const ModuleSnapshot* sourceSnapshot = FindModule(after, "charge-source");
    const ModuleSnapshot* sinkSnapshot = FindModule(after, "charge-sink");
    ASSERT_NE(sourceSnapshot, nullptr);
    ASSERT_NE(sinkSnapshot, nullptr);
    EXPECT_EQ(sourceSnapshot->droppedTotal, static_cast<std::uint64_t>(0)) << "the source never pulls";
    EXPECT_LE(sinkSnapshot->droppedTotal, static_cast<std::uint64_t>(1))
        << "at most the one message the sink had already pulled when the abort arrived";
    EXPECT_EQ(sourceSnapshot->failedTotal, static_cast<std::uint64_t>(0));
    EXPECT_EQ(sinkSnapshot->failedTotal, static_cast<std::uint64_t>(0));
    // The source emitted everything; the backlog was the edge's, not the source's.
    EXPECT_GE(sourceSnapshot->processedTotal, static_cast<std::uint64_t>(kEmitCount));
    EXPECT_EQ(source->emitted.load(std::memory_order_relaxed), kEmitCount);
    // Every message the sink popped was either processed or dropped.
    EXPECT_EQ(sinkSnapshot->processedTotal + sinkSnapshot->droppedTotal, after.edges[0].poppedTotal);
    ExpectEdgeIdentity(after.edges[0]);
}

TEST(PipelineAbortTest, AbortDiscardsThroughAnIntermediateStage) {
    auto source = std::make_shared<BurstSource>("cc-source");
    auto relay = std::make_shared<SlowRelay>("cc-relay");
    auto sink = std::make_shared<SlowSink>("cc-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(relay)
                        .AddModule(sink)
                        .Connect("cc-source", "cc-relay")
                        .Connect("cc-relay", "cc-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount);

    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    // Abort() is not a drain: both edges drop what they hold, and the identity
    // has to hold on each of them independently.
    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(2));
    for (const EdgeSnapshot& edge : after.edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name() << ": Abort() left messages behind";
        ExpectEdgeIdentity(edge);
    }
    std::uint64_t discarded = 0;
    for (const EdgeSnapshot& edge : after.edges) {
        discarded += edge.discardedTotal;
    }
    EXPECT_GT(discarded, static_cast<std::uint64_t>(0)) << "the chain had a backlog on at least one edge";

    const ModuleSnapshot* relaySnapshot = FindModule(after, "cc-relay");
    const ModuleSnapshot* sinkSnapshot = FindModule(after, "cc-sink");
    ASSERT_NE(relaySnapshot, nullptr);
    ASSERT_NE(sinkSnapshot, nullptr);

    // The relay was still working when Abort() closed the edge in front of it, so
    // a message it had already forwarded can fail to reach the edge, and a message
    // it had already pulled can be dropped unprocessed. Both are the module's
    // droppedTotal; a discard is never one of the possibilities here.
    EXPECT_EQ(static_cast<std::uint64_t>(relay->forwarded.load(std::memory_order_relaxed)),
              relaySnapshot->processedTotal);
    // Every message the relay popped from edge 0 either landed on edge 1 or is in
    // its droppedTotal.
    EXPECT_EQ(after.edges[0].poppedTotal, after.edges[1].pushedTotal + relaySnapshot->droppedTotal);
    EXPECT_EQ(static_cast<std::uint64_t>(sink->received.load(std::memory_order_relaxed)),
              sinkSnapshot->processedTotal);
    // Every message the sink popped from edge 1 was either processed or dropped.
    EXPECT_EQ(sinkSnapshot->processedTotal + sinkSnapshot->droppedTotal, after.edges[1].poppedTotal);
}

TEST(PipelineAbortTest, AbortThenStartRunsAgain) {
    auto source = std::make_shared<BurstSource>("restart-source");
    auto sink = std::make_shared<SlowSink>("restart-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("restart-source", "restart-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    const int receivedAfterAbort = sink->received.load(std::memory_order_relaxed);
    const std::uint64_t discardedAfterAbort = pipeline->GetSnapshot().edges[0].discardedTotal;
    ASSERT_LT(receivedAfterAbort, kEmitCount);

    // Abort() has to leave the pipeline reusable: every queue is reopened by
    // Start() and the worker threads may be spawned again.
    source->Rearm();
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(2 * kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), receivedAfterAbort + kEmitCount)
        << "the second run delivered a full batch on top of what the first one took";
    EXPECT_EQ(after.edges[0].discardedTotal, discardedAfterAbort) << "a Stop() drain must not discard anything";
    EXPECT_EQ(after.edges[0].size, std::size_t(0));
    ExpectEdgeIdentity(after.edges[0]);

    // Totals are cumulative for the life of the pipeline: two runs of kEmitCount
    // each, and the counter never went back to zero in between.
    EXPECT_EQ(after.edges[0].pushedTotal, static_cast<std::uint64_t>(2 * kEmitCount));
}

TEST(PipelineAbortTest, AbortBeforeStartIsRejected) {
    auto source = std::make_shared<BurstSource>("nostart-source");
    auto sink = std::make_shared<SlowSink>("nostart-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("nostart-source", "nostart-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Abort(), ErrorCode::FAILED_ALREADY_STOP);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineAbortTest, AbortTwiceIsRejected) {
    auto source = std::make_shared<BurstSource>("twice-source");
    auto sink = std::make_shared<SlowSink>("twice-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("twice-source", "twice-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->Abort(), ErrorCode::FAILED_ALREADY_STOP) << "Abort() on a stopped pipeline is a no-op, not a second teardown";
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP) << "Stop() after Abort() has nothing left to stop";
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineAbortTest, StopThenAbortIsRejected) {
    auto source = std::make_shared<BurstSource>("stopcancel-source");
    auto sink = std::make_shared<SlowSink>("stopcancel-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("stopcancel-source", "stopcancel-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    // A Stop() drains, so by the time it returns there is nothing left to discard.
    EXPECT_EQ(pipeline->GetSnapshot().edges[0].discardedTotal, static_cast<std::uint64_t>(0))
        << "Stop() must leave discardedTotal untouched";
    EXPECT_EQ(pipeline->Abort(), ErrorCode::FAILED_ALREADY_STOP);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// Stop -> Abort upgrade: an Abort issued while a graceful Stop is draining must
// interrupt the drain and finish as an abort, and the Abort caller must wait for
// the same stop flow to complete before returning.
TEST(PipelineAbortTest, AbortDuringStopInterruptsTheDrain) {
    auto source = std::make_shared<BurstSource>("escalate-source");
    auto sink = std::make_shared<SlowSink>("escalate-sink", std::chrono::milliseconds(50));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("escalate-source", "escalate-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount)
        << "the test needs a backlog for the drain to be in progress";

    // Start a graceful Stop; it blocks draining the slow sink's backlog.
    std::atomic<int> stopCode{-1};
    std::thread stopThread([&] { stopCode.store(static_cast<int>(pipeline->Stop())); });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    // Abort while the drain is running: it must interrupt the drain and finish as
    // an abort, and the Abort caller must wait for the flow to complete.
    std::atomic<int> abortCode{-1};
    std::thread abortThread([&] { abortCode.store(static_cast<int>(pipeline->Abort())); });
    stopThread.join();
    abortThread.join();

    EXPECT_EQ(stopCode.load(), static_cast<int>(ErrorCode::SUCCESS));
    EXPECT_EQ(abortCode.load(), static_cast<int>(ErrorCode::SUCCESS));
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.reason, StopReason::kAborted) << "the abort must win the verdict";
    EXPECT_FALSE(after.drainComplete);
    EXPECT_EQ(after.edges[0].size, std::size_t(0)) << "the abort must discard the backlog";
    EXPECT_GT(after.edges[0].discardedTotal, static_cast<std::uint64_t>(0));
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// Several Aborts racing one run must not join or clean up twice: one becomes the
// finisher, the others wait for it, and every caller returns a terminal result.
TEST(PipelineAbortTest, ConcurrentAbortsDoNotDuplicateTeardown) {
    auto source = std::make_shared<BurstSource>("concurrent-source");
    auto sink = std::make_shared<SlowSink>("concurrent-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("concurrent-source", "concurrent-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    std::atomic<int> code1{-1};
    std::atomic<int> code2{-1};
    std::thread first([&] { code1.store(static_cast<int>(pipeline->Abort())); });
    std::thread second([&] { code2.store(static_cast<int>(pipeline->Abort())); });
    first.join();
    second.join();

    const int c1 = code1.load();
    const int c2 = code2.load();
    EXPECT_TRUE(c1 == static_cast<int>(ErrorCode::SUCCESS) || c1 == static_cast<int>(ErrorCode::FAILED_ALREADY_STOP));
    EXPECT_TRUE(c2 == static_cast<int>(ErrorCode::SUCCESS) || c2 == static_cast<int>(ErrorCode::FAILED_ALREADY_STOP));
    EXPECT_TRUE(c1 == static_cast<int>(ErrorCode::SUCCESS) || c2 == static_cast<int>(ErrorCode::SUCCESS))
        << "at least one Abort must own the teardown";
    EXPECT_EQ(pipeline->GetSnapshot().reason, StopReason::kAborted);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// An Abort that interrupts a Stop() after an upstream stage already finished its
// drain must not leave that stage's drain time in the aborted snapshot: an abort
// never drains, so every ModuleSnapshot::drainInputsMs has to be zero.
TEST(PipelineAbortTest, AbortDuringStopReportsNoDrainTime) {
    auto source = std::make_shared<BurstSource>("drain-source");
    auto relay = std::make_shared<SlowRelay>("drain-relay", std::chrono::milliseconds(5));
    auto sink = std::make_shared<SlowSink>("drain-sink", std::chrono::milliseconds(100));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(relay)
                        .AddModule(sink)
                        .Connect("drain-source", "drain-relay")
                        .Connect("drain-relay", "drain-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // Stop() as soon as the source has handed everything over, so the relay still
    // has a backlog to drain and its drain takes measurable time.
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));

    std::atomic<int> stopCode{-1};
    std::thread stopThread([&] { stopCode.store(static_cast<int>(pipeline->Stop())); });
    // Long enough for the 5 ms relay to finish its drain, far too short for the
    // 100 ms sink to finish its own.
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    std::atomic<int> abortCode{-1};
    std::thread abortThread([&] { abortCode.store(static_cast<int>(pipeline->Abort())); });
    stopThread.join();
    abortThread.join();

    EXPECT_EQ(stopCode.load(), static_cast<int>(ErrorCode::SUCCESS));
    EXPECT_EQ(abortCode.load(), static_cast<int>(ErrorCode::SUCCESS));
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.reason, StopReason::kAborted);
    for (const ModuleSnapshot& module : after.modules) {
        EXPECT_EQ(module.drainInputsMs, std::uint64_t(0))
            << module.name << ": an aborted snapshot must not report a drain time";
    }
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// A join group cached when Abort() arrives must be discarded, not forwarded: an
// abort does not call Process() on a partial join. The messages it held are still
// charged to the module, because they were popped from an edge.
TEST(PipelineAbortTest, AbortDiscardsACachedJoinGroupWithoutProcessingIt) {
    auto srcA = std::make_shared<PassiveSource>("join-abort-a");
    auto srcB = std::make_shared<PassiveSource>("join-abort-b");
    auto sink = std::make_shared<JoinSink>("join-abort-sink");

    Config sinkConfig;
    sinkConfig.Add<bool>("syncInputs", true);
    // Long timeout so only the abort can decide the group's fate.
    sinkConfig.Add<int>("joinTimeoutMs", 60000);

    auto pipeline = PipelineBuilder()
                        .AddModule(srcA)
                        .AddModule(srcB)
                        .AddModule(sink)
                        .Connect("join-abort-a", "join-abort-sink")
                        .Connect("join-abort-b", "join-abort-sink")
                        .SetModuleConfig("join-abort-sink", sinkConfig)
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    Message msg = MakeMessage(1);
    msg.MetaData().messageId = 42;
    ASSERT_EQ(pipeline->Push("join-abort-a", msg), PushResult::kOk);

    // Wait until the join has popped the message into its cache, so the abort
    // discards a cached group rather than an empty cache.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool cached = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot snapshot = pipeline->GetSnapshot();
        for (const EdgeSnapshot& edge : snapshot.edges) {
            if (edge.from == "join-abort-a" && edge.to == "join-abort-sink" && edge.poppedTotal >= 1) {
                cached = true;
                break;
            }
        }
        if (cached) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cached) << "the join never cached the single input message";

    ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnapshot = FindModule(after, "join-abort-sink");
    ASSERT_NE(joinSnapshot, nullptr);
    EXPECT_EQ(sink->groups.load(std::memory_order_relaxed), 0)
        << "Abort() must not call Process() on a partial join group";
    EXPECT_EQ(joinSnapshot->processedTotal, std::uint64_t(0));
    EXPECT_EQ(joinSnapshot->joinExpiredTotal, std::uint64_t(0))
        << "nothing expired: the abort discarded the group";
    EXPECT_EQ(joinSnapshot->droppedTotal, std::uint64_t(1))
        << "the message the group held was popped from an edge, so it has to be charged";
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

/// Payload with a live-instance counter, so a lifecycle loop can prove it does
/// not leak messages across runs.
struct TrackedPayload {
    static std::atomic<int> live;

    explicit TrackedPayload(int v = 0) : value(v) { live.fetch_add(1, std::memory_order_relaxed); }
    TrackedPayload(const TrackedPayload& other) : value(other.value) { live.fetch_add(1, std::memory_order_relaxed); }
    TrackedPayload(TrackedPayload&& other) noexcept : value(other.value) {
        live.fetch_add(1, std::memory_order_relaxed);
    }
    TrackedPayload& operator=(const TrackedPayload&) = default;
    TrackedPayload& operator=(TrackedPayload&&) = default;
    ~TrackedPayload() { live.fetch_sub(1, std::memory_order_relaxed); }

    int value;
};

std::atomic<int> TrackedPayload::live{0};

/// Emits a bounded burst of TrackedPayload messages per run; Rearm() prepares it
/// for the next Start().
class TrackedSource : public Module {
public:
    explicit TrackedSource(const std::string& name) : Module(name) {}

    void Rearm() { m_emitted = 0; }

protected:
    void Process(Message&) override {
        if (m_emitted >= kEmitCount) {
            return;
        }
        ++m_emitted;
        Broadcast(std::move(MakeMessage(TrackedPayload(m_emitted))));
    }

private:
    int m_emitted = 0;
};

/// Consumes slowly, so the edge keeps a water mark to clear.
class TrackedSink : public Module {
public:
    explicit TrackedSink(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasType<TrackedPayload>()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
};

/// Counts WARN-or-worse records, so a lifecycle loop can assert it stays quiet.
class WarnCaptureSink final : public log::LogSink {
public:
    void Write(const log::LogRecord& record) override {
        if (record.level < log::Level::WARN) {
            return;
        }
        std::lock_guard<std::mutex> lock(m_mutex);
        ++m_warnings;
        m_last = record.message;
    }

    int Warnings() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_warnings;
    }

    std::string Last() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_last;
    }

private:
    mutable std::mutex m_mutex;
    int m_warnings = 0;
    std::string m_last;
};

/// Installs a process-wide sink for the duration of a test and restores the
/// previous one, so the capture does not leak into other tests.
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

// E3: a long Start/Stop/Abort loop must keep the cumulative totals monotonic,
// clear only the water marks on ResetMetrics(), release every payload, and stay
// free of WARN logs.
TEST(PipelineAbortTest, RepeatedStartStopAbortKeepsTotalsMonotonicAndLeakFree) {
    auto source = std::make_shared<TrackedSource>("loop-source");
    auto sink = std::make_shared<TrackedSink>("loop-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("loop-source", "loop-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    auto warnSink = std::make_shared<WarnCaptureSink>();
    ScopedGlobalSink capture(warnSink);

    constexpr int kRuns = 20;
    std::uint64_t previousPushed = 0;
    for (int run = 0; run < kRuns; ++run) {
        SCOPED_TRACE(run);
        source->Rearm();
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
        ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, previousPushed + static_cast<std::uint64_t>(kEmitCount),
                                           std::chrono::milliseconds(3000)));
        if ((run % 2) == 0) {
            ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
        } else {
            ASSERT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);
        }

        const PipelineSnapshot after = pipeline->GetSnapshot();
        ASSERT_EQ(after.edges.size(), std::size_t(1));
        EXPECT_GE(after.edges[0].pushedTotal, previousPushed) << "*Total must never go back";
        EXPECT_GT(after.edges[0].maxSize, std::size_t(0)) << "the run must leave a water mark to clear";
        EXPECT_EQ(TrackedPayload::live.load(std::memory_order_relaxed), 0) << "a run leaked a payload";

        pipeline->ResetMetrics();
        const PipelineSnapshot reset = pipeline->GetSnapshot();
        EXPECT_EQ(reset.edges[0].maxSize, std::size_t(0)) << "ResetMetrics() must clear the water mark";
        EXPECT_EQ(reset.edges[0].pushedTotal, after.edges[0].pushedTotal) << "ResetMetrics() must not touch *Total";
        previousPushed = after.edges[0].pushedTotal;
    }

    EXPECT_EQ(warnSink->Warnings(), 0) << "a lifecycle loop must not log WARN: " << warnSink->Last();
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

}    // namespace

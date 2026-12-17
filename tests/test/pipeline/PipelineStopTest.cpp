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
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

constexpr int kEmitCount = 8;

/// Emits a fixed number of messages and then goes quiet, so a Stop() either
/// delivers the bounded backlog this creates or destroys it.
class BurstSource : public Module {
public:
    explicit BurstSource(const std::string& name) : Module(name) {}

    std::atomic<int> emitted{0};

    /// Arms the module for another run. Only safe once every worker is joined,
    /// which Stop() guarantees when it returns.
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
/// edges when Stop() is called.
class SlowRelay : public Module {
public:
    explicit SlowRelay(const std::string& name) : Module(name) {}

    std::atomic<int> forwarded{0};

protected:
    void Process(Message& inputMessage) override {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (inputMessage.HasData()) {
            forwarded.fetch_add(1, std::memory_order_relaxed);
            Message copy = inputMessage;
            Broadcast(std::move(copy));
        }
    }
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

/// Every pushed message ends up popped, still queued, or destroyed at shutdown.
/// A push the closed queue refused never entered pushedTotal, so discardedTotal
/// (which counts those refusals too) can make the total larger: the ledger is a
/// two-sided bound, not an equality (see EdgeSnapshot).
void ExpectEdgeIdentity(const EdgeSnapshot& edge) {
    const std::uint64_t accounted = edge.poppedTotal + static_cast<std::uint64_t>(edge.size);
    EXPECT_GE(edge.pushedTotal, accounted)
        << edge.Name() << ": popped + size cannot exceed pushedTotal";
    EXPECT_LE(edge.pushedTotal, accounted + edge.droppedTotal + edge.discardedTotal)
        << edge.Name() << ": a pushed message must be popped, queued, dropped or discarded";
}

TEST(PipelineStopTest, StopDestroysTheBacklogInsteadOfDeliveringIt) {
    auto source = std::make_shared<BurstSource>("stop-source");
    auto sink = std::make_shared<SlowSink>("stop-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("stop-source", "stop-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(2000)));
    // The 1 ms sink cannot have taken all eight messages yet, so there is a
    // backlog for Stop() to destroy. Without one the test proves nothing.
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount)
        << "the test needs a backlog, so the sink must still be behind";

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    const EdgeSnapshot& edge = after.edges[0];

    const ModuleSnapshot* sinkSnapshot = FindModule(after, "stop-sink");
    ASSERT_NE(sinkSnapshot, nullptr);
    const std::uint64_t sinkReceived = static_cast<std::uint64_t>(sink->received.load(std::memory_order_relaxed));
    const std::uint64_t sinkDropped = sinkSnapshot->droppedTotal;

    // Stop() immediately stops the pipeline: the messages that were still in
    // the edge are discarded, not delivered. A message pulled right before the
    // shutdown may be dropped before Process() and is charged to the sink's
    // droppedTotal (AGENTS.md section 5), so account for it here.
    EXPECT_GT(edge.discardedTotal, static_cast<std::uint64_t>(0)) << "Stop() delivered the backlog instead of discarding it";
    EXPECT_EQ(edge.size, std::size_t(0)) << "Stop() left messages behind in the edge";
    EXPECT_EQ(sinkReceived + sinkDropped, edge.poppedTotal)
        << "every popped message was processed by the sink or dropped on Stop";
    EXPECT_GE(sinkReceived + sinkDropped + edge.discardedTotal, edge.pushedTotal)
        << "a message either reached the sink, was dropped after Pull, or was destroyed by Stop(); the "
           "excess is a push the closed queue refused, which never counted as pushed";
    ExpectEdgeIdentity(edge);
}

TEST(PipelineStopTest, DiscardedMessagesAreChargedToTheEdgeNotToAModule) {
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

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    ASSERT_EQ(after.modules.size(), std::size_t(2));

    const ModuleSnapshot* sourceSnapshot = FindModule(after, "charge-source");
    const ModuleSnapshot* sinkSnapshot = FindModule(after, "charge-sink");
    ASSERT_NE(sourceSnapshot, nullptr);
    ASSERT_NE(sinkSnapshot, nullptr);

    // A discard is a property of the edge: no module produced these messages
    // and no consumer popped them. Only a message pulled right before Stop()
    // may be charged to the sink's droppedTotal (AGENTS.md section 5).
    for (const ModuleSnapshot& module : after.modules) {
        EXPECT_EQ(module.failedTotal, static_cast<std::uint64_t>(0)) << module.name;
    }
    EXPECT_GT(after.edges[0].discardedTotal, static_cast<std::uint64_t>(0));
    EXPECT_EQ(sourceSnapshot->droppedTotal, static_cast<std::uint64_t>(0))
        << "source completed its burst; an edge discard must not be charged to it";
    EXPECT_LE(sinkSnapshot->droppedTotal, static_cast<std::uint64_t>(1))
        << "only a message pulled right before Stop() may be dropped by the sink";
    EXPECT_EQ(sinkSnapshot->processTotal + sinkSnapshot->droppedTotal, after.edges[0].poppedTotal)
        << "the sink accounts for every popped message; edge discards are not module drops";
    // The source emitted everything; the backlog was the edge's, not the source's.
    EXPECT_GE(sourceSnapshot->processTotal, static_cast<std::uint64_t>(kEmitCount));
    EXPECT_EQ(source->emitted.load(std::memory_order_relaxed), kEmitCount);
    ExpectEdgeIdentity(after.edges[0]);
}

TEST(PipelineStopTest, StopDiscardsThroughAnIntermediateStage) {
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

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    // Stop() is not a drain: both edges drop what they hold, and the identity
    // has to hold on each of them independently.
    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(2));
    for (const EdgeSnapshot& edge : after.edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name() << ": Stop() left messages behind";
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

    // The relay was still working when Stop() closed the edge in front of it, so
    // a message it had already forwarded can fail to reach the edge, and a
    // message pulled from edge 0 just before shutdown may be dropped before
    // Process(). Both are in the relay's droppedTotal (AGENTS.md section 5).
    const std::uint64_t relayForwarded =
        static_cast<std::uint64_t>(relay->forwarded.load(std::memory_order_relaxed));
    EXPECT_EQ(relayForwarded, relaySnapshot->processTotal - relaySnapshot->failedTotal);
    EXPECT_LE(relaySnapshot->processTotal, after.edges[0].poppedTotal)
        << "the relay cannot invoke Process() more times than it popped";
    EXPECT_GE(relaySnapshot->processTotal + relaySnapshot->droppedTotal, after.edges[0].poppedTotal)
        << "the relay's droppedTotal covers input and output drops, so it must cover every popped message";
    EXPECT_LE(after.edges[1].pushedTotal, relayForwarded);
    // A forwarded message that never landed on edge 1 was refused by that edge
    // (closed at shutdown, or refused by the policy): both are the edge's counts.
    EXPECT_LE(relayForwarded - after.edges[1].pushedTotal,
              after.edges[1].droppedTotal + after.edges[1].discardedTotal)
        << "every forwarded message either landed on edge 1 or is counted on that edge";
    const std::uint64_t sinkReceived =
        static_cast<std::uint64_t>(sink->received.load(std::memory_order_relaxed));
    EXPECT_EQ(sinkReceived, sinkSnapshot->processTotal - sinkSnapshot->failedTotal);
    EXPECT_EQ(sinkSnapshot->processTotal + sinkSnapshot->droppedTotal, after.edges[1].poppedTotal)
        << "the sink accounts for every popped message, including one dropped right before Stop()";
}

TEST(PipelineStopTest, StopThenStartRunsAgain) {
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
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const int receivedAfterStop = sink->received.load(std::memory_order_relaxed);
    const std::uint64_t discardedAfterStop = pipeline->GetSnapshot().edges[0].discardedTotal;
    ASSERT_LT(receivedAfterStop, kEmitCount);

    // Stop() has to leave the pipeline reusable: every queue is reopened by
    // Start() and the worker threads may be spawned again.
    source->Rearm();
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(2 * kEmitCount),
                                       std::chrono::milliseconds(2000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* sinkSnapshot = FindModule(after, "restart-sink");
    ASSERT_NE(sinkSnapshot, nullptr);
    const std::uint64_t receivedTotal = static_cast<std::uint64_t>(sink->received.load(std::memory_order_relaxed));
    const std::uint64_t sinkDropped = sinkSnapshot->droppedTotal;
    EXPECT_GE(after.edges[0].discardedTotal, discardedAfterStop)
        << "a second Stop() must not lower the cumulative discardedTotal";
    EXPECT_EQ(receivedTotal + sinkDropped + after.edges[0].discardedTotal,
              static_cast<std::uint64_t>(2 * kEmitCount))
        << "every pushed message was processed, dropped after Pull, or discarded by Stop()";
    EXPECT_EQ(after.edges[0].size, std::size_t(0));
    ExpectEdgeIdentity(after.edges[0]);

    // Totals are cumulative for the life of the pipeline: two runs of kEmitCount
    // each, and the counter never went back to zero in between.
    EXPECT_EQ(after.edges[0].pushedTotal, static_cast<std::uint64_t>(2 * kEmitCount));
}

TEST(PipelineStopTest, StopBeforeStartIsRejected) {
    auto source = std::make_shared<BurstSource>("nostart-source");
    auto sink = std::make_shared<SlowSink>("nostart-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("nostart-source", "nostart-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, StopTwiceIsRejected) {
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

    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP) << "Stop() on a stopped pipeline is a no-op, not a second teardown";
    EXPECT_EQ(pipeline->Stop(), ErrorCode::FAILED_ALREADY_STOP) << "a repeated Stop() has nothing left to stop";
    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_EQ(after.edges[0].size, std::size_t(0));
    EXPECT_LT(after.stopPipelineMs, static_cast<std::uint64_t>(5000));
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

}    // namespace

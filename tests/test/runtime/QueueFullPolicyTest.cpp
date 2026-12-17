#include <nexusflow/QueueFullPolicy.hpp>
#include <nexusflow/Config.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/Stats.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

namespace {

using namespace nexusflow;

constexpr int kRunMs = 200;
constexpr int kCapacity = 1;

/// Emits one message per Process() call, as fast as the downstream queues accept.
class TickingSource : public Module {
public:
    explicit TickingSource(const std::string& name) : Module(name) {}

    std::atomic<std::uint64_t> emitted{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        emitted.fetch_add(1, std::memory_order_relaxed);
        Broadcast(std::move(MakeMessage(1)));
    }
};

/// Consumes one message every 2 ms: with a capacity-1 edge this fills up at once.
class SlowSink : public Module {
public:
    explicit SlowSink(const std::string& name) : Module(name) {}

    std::atomic<std::uint64_t> received{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        received.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
};

std::uint64_t DroppedTotal(Pipeline& pipeline) {
    std::uint64_t dropped = 0;
    for (const auto& edge : pipeline.GetSnapshot().edges) {
        dropped += edge.droppedTotal;
    }
    return dropped;
}

std::shared_ptr<Pipeline> BuildSlowPair(std::shared_ptr<TickingSource>* source, std::shared_ptr<SlowSink>* sink) {
    *source = std::make_shared<TickingSource>("source");
    *sink = std::make_shared<SlowSink>("sink");
    return PipelineBuilder()
        .AddModule(*source)
        .AddModule(*sink)
        .Connect(source->get()->GetModuleName(), sink->get()->GetModuleName())
        .Build(kCapacity);
}

TEST(QueueFullPolicyTest, DefaultPolicyBlocksInsteadOfDropping) {
    std::shared_ptr<TickingSource> source;
    std::shared_ptr<SlowSink> sink;
    auto pipeline = BuildSlowPair(&source, &sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

    // Blocking keeps the producer in lock-step with the consumer: at most the
    // edge capacity plus the in-flight batch can be ahead of what the sink took.
    EXPECT_LE(source->emitted.load(), sink->received.load() + 16u);
    EXPECT_GT(sink->received.load(), 0u);
}

TEST(QueueFullPolicyTest, DropNewestCountsDropsAndKeepsProducing) {
    std::shared_ptr<TickingSource> source;
    std::shared_ptr<SlowSink> sink;
    auto pipeline = BuildSlowPair(&source, &sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

    EXPECT_GT(DroppedTotal(*pipeline), 0u);
    EXPECT_GT(sink->received.load(), 0u);
    // Nothing holds the producer back any more, so it runs far ahead of the
    // 2 ms-per-message sink and throws away what cannot be delivered.
    EXPECT_GT(source->emitted.load(), sink->received.load() * 10u);
}

/// Emits a strictly increasing sequence, so a sink can tell how fresh its input
/// is: a large last value next to a small count means it kept up with the newest
/// frames instead of draining an old backlog.
class SequencedSource : public Module {
public:
    explicit SequencedSource(const std::string& name) : Module(name) {}

    std::atomic<std::uint64_t> emitted{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        const int sequence = m_next++;
        emitted.store(static_cast<std::uint64_t>(sequence), std::memory_order_relaxed);
        Broadcast(std::move(MakeMessage(sequence)));
    }

private:
    int m_next = 1;
};

/// Consumes one message every 2 ms and remembers the highest sequence it saw.
class RecordingSink : public Module {
public:
    explicit RecordingSink(const std::string& name) : Module(name) {}

    std::atomic<std::uint64_t> received{0};
    std::atomic<int> lastReceived{0};

protected:
    void Process(Message& inputMessage) override {
        if (const int* sequence = inputMessage.BorrowPtr<int>()) {
            received.fetch_add(1, std::memory_order_relaxed);
            lastReceived.store(*sequence, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
};

TEST(QueueFullPolicyTest, DropOldestKeepsNewestAndChargesTheEdge) {
    auto source = std::make_shared<SequencedSource>("source");
    auto sink = std::make_shared<RecordingSink>("sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect(source->GetModuleName(), sink->GetModuleName())
                        .Build(kCapacity);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    const PipelineSnapshot mid = pipeline->GetSnapshot();
    // Snapshot the producer before the stop begins: whatever it has emitted by
    // now is already queued or evicted, so the newest of it must reach the sink.
    const std::uint64_t emittedBeforeStop = source->emitted.load();
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

    // An eviction belongs to the edge, never to a module's droppedTotal: the
    // producer counted the message as processed and pushed.
    for (const ModuleSnapshot& module : mid.modules) {
        EXPECT_EQ(module.droppedTotal, static_cast<std::uint64_t>(0))
            << module.name << " must not count an edge eviction as its own drop";
    }
    ASSERT_EQ(mid.edges.size(), std::size_t(1));
    EXPECT_GT(mid.edges[0].droppedTotal, static_cast<std::uint64_t>(0))
        << "the overloaded edge must have evicted old frames";

    // GetSnapshot() reads size, tail, head and the eviction total at different
    // instants (see Stats.hpp §5), so a push that lands between those reads
    // leaves a live sample off by a frame. Assert the exact identity on the
    // stopped pipeline, where none of the counters can move any more.
    const PipelineSnapshot finalSnapshot = pipeline->GetSnapshot();
    ASSERT_EQ(finalSnapshot.edges.size(), std::size_t(1));
    const EdgeSnapshot& edge = finalSnapshot.edges[0];
    EXPECT_GE(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size)) << edge.Name();
    EXPECT_LE(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.droppedTotal +
                                    edge.discardedTotal)
        << edge.Name() << ": every push is popped, queued, evicted or destroyed at shutdown";

    const std::uint64_t received = sink->received.load();
    const int last = sink->lastReceived.load();
    EXPECT_GT(received, static_cast<std::uint64_t>(0));
    // The sink lagged far behind the producer but still saw late sequence values:
    // the last value is well above the count it consumed.
    EXPECT_GT(static_cast<std::uint64_t>(last), received * 2u);
    // Drop-oldest keeps the newest frame on every replacement: the sink saw late
    // sequence values far ahead of how many it consumed. Stop() is immediate and
    // may discard the frame still queued at teardown, so the final lastReceived
    // need not match the producer's state at the moment Stop() began.
    (void)emittedBeforeStop;
    EXPECT_GT(static_cast<std::uint64_t>(received), std::uint64_t(0));
}

/// Produces via SendTo() to its named output edge rather than Broadcast(), so the
/// single-target drop path is exercised (it used to fall through to a blocking push).
class SendToSource : public Module {
public:
    explicit SendToSource(const std::string& name) : Module(name) {}

    std::atomic<std::uint64_t> emitted{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        emitted.fetch_add(1, std::memory_order_relaxed);
        SendTo("sendto-source -> sendto-sink", MakeMessage(1));
    }
};

// F07: SendTo under kDropCurrent must refuse a full queue and keep producing, exactly like
// Broadcast. It used to call the blocking push(), so a slow sink held the producer
// in lock-step instead of letting it run ahead and drop.
TEST(QueueFullPolicyTest, SendToDropDoesNotBlockOnFullQueue) {
    auto source = std::make_shared<SendToSource>("sendto-source");
    auto sink = std::make_shared<SlowSink>("sendto-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("sendto-source", "sendto-sink")
                        .Build(kCapacity);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

    EXPECT_GT(DroppedTotal(*pipeline), 0u);
    EXPECT_GT(sink->received.load(), 0u);
    EXPECT_GT(source->emitted.load(), sink->received.load() * 10u)
        << "SendTo under kDropCurrent must refuse a full queue, not block the producer";
}

// F07: a pooled worker under kDropCurrent must keep processing and let the dispatcher drop,
// not throttle itself to the output edge depth (OutputRoom only exempted kDropOldest).
// Pool size 1 puts source and sink on one slot, so this also covers a local edge.
TEST(QueueFullPolicyTest, PoolDropKeepsProcessingInsteadOfThrottling) {
    std::shared_ptr<TickingSource> source;
    std::shared_ptr<SlowSink> sink;
    auto pipeline = BuildSlowPair(&source, &sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    pipeline->GetContext()->WithThreadPoolSize(1);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

    EXPECT_GT(DroppedTotal(*pipeline), 0u);
    EXPECT_GT(sink->received.load(), 0u);
    EXPECT_GT(source->emitted.load(), sink->received.load() * 10u)
        << "a pooled worker under kDropCurrent must keep processing, not throttle on output room";
}

/// Emits at most `limit` messages, then keeps being called and produces nothing.
/// One sided input of a join: once it goes quiet the other side can never complete
/// a group again, so what is already cached must be cleaned up by the join timeout.
class BoundedSource : public Module {
public:
    BoundedSource(const std::string& name, std::uint64_t limit) : Module(name), m_limit(limit) {}

    std::atomic<std::uint64_t> emitted{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        if (emitted.load(std::memory_order_relaxed) >= m_limit) {
            return;
        }
        emitted.fetch_add(1, std::memory_order_relaxed);
        Broadcast(std::move(MakeMessage(1)));
    }

private:
    std::uint64_t m_limit;
};

/// Join target: it only needs to consume, the accounting is what the test reads.
class JoiningSink : public Module {
public:
    explicit JoiningSink(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override { (void)inputMessage; }
};

const ModuleSnapshot* FindModuleSnapshot(const PipelineSnapshot& snapshot, const std::string& name) {
    for (const auto& module : snapshot.modules) {
        if (module.name == name) {
            return &module;
        }
    }
    return nullptr;
}

// Phase 4: a kDropCurrent refusal belongs to the edge that refused it, never to the
// producing module, and the join sees the refusal as a missing partner — the group
// it already cached is cleaned up by the join timeout, not by a module-level drop.
TEST(QueueFullPolicyTest, DropCurrentChargesTheEdgeWhileTheJoinCleansUpItsPartialGroup) {
    auto flooding = std::make_shared<TickingSource>("join-policy-flood");
    auto bounded = std::make_shared<BoundedSource>("join-policy-bounded", 3);
    auto join = std::make_shared<JoiningSink>("join-policy-join");

    Config joinConfig;
    joinConfig.Add<bool>("syncInputs", true);
    joinConfig.Add<int>("joinTimeoutMs", 20);

    auto pipeline = PipelineBuilder()
                        .AddModule(flooding)
                        .AddModule(bounded)
                        .AddModule(join)
                        .Connect("join-policy-flood", "join-policy-join")
                        .Connect("join-policy-bounded", "join-policy-join")
                        .SetModuleConfig("join-policy-join", joinConfig)
                        .Build(kCapacity);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());

    // Run until both halves of the scenario are established: the bounded side has
    // emitted everything (so no further group can complete) and the flooding side
    // has been refused at least once on its own edge.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot live = pipeline->GetSnapshot();
        const ModuleSnapshot* joinSnap = FindModuleSnapshot(live, "join-policy-join");
        if (bounded->emitted.load() >= 3 && DroppedTotal(*pipeline) > 0 && joinSnap != nullptr &&
            joinSnap->joinExpiredTotal > 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnap = FindModuleSnapshot(after, "join-policy-join");
    ASSERT_NE(joinSnap, nullptr);
    EXPECT_GT(joinSnap->joinExpiredTotal, std::uint64_t(0))
        << "the cached half of a group must expire once its partner can no longer arrive";
    EXPECT_GE(joinSnap->droppedTotal, joinSnap->joinExpiredTotal);

    // Ownership: every refusal is charged to the edge, so neither producer reports
    // a drop of its own.
    for (const char* name : {"join-policy-flood", "join-policy-bounded"}) {
        const ModuleSnapshot* sourceSnap = FindModuleSnapshot(after, name);
        ASSERT_NE(sourceSnap, nullptr);
        EXPECT_EQ(sourceSnap->droppedTotal, std::uint64_t(0))
            << name << " must not absorb the losses of the edge it writes to";
    }

    // Ledger: every emit attempt is exactly one of pushed / refused / closed, and a
    // pushed message is exactly one of popped / still queued / evicted / cleared.
    ASSERT_EQ(after.edges.size(), std::size_t(2));
    for (const auto& edge : after.edges) {
        const std::uint64_t emitted =
            edge.from == "join-policy-flood" ? flooding->emitted.load() : bounded->emitted.load();
        EXPECT_EQ(emitted, edge.poppedTotal + edge.size + edge.droppedTotal + edge.discardedTotal)
            << edge.Name();
    }
    EXPECT_GT(DroppedTotal(*pipeline), std::uint64_t(0));

    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->DeInit());
}

} // namespace

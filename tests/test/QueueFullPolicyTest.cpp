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
#include <string>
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
    for (const auto& module : pipeline.GetSnapshot().modules) {
        dropped += module.droppedTotal;
    }
    return dropped;
}

const ModuleSnapshot* FindModule(const PipelineSnapshot& snapshot, const std::string& name) {
    for (const ModuleSnapshot& module : snapshot.modules) {
        if (module.name == name) {
            return &module;
        }
    }
    return nullptr;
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
    EXPECT_GT(mid.edges[0].discardedTotal, static_cast<std::uint64_t>(0))
        << "the overloaded edge must have evicted old frames";

    // GetSnapshot() reads size, tail, head and the eviction total at different
    // instants (see Stats.hpp §5), so a push that lands between those reads
    // leaves a live sample off by a frame. Assert the exact identity on the
    // stopped pipeline, where none of the counters can move any more.
    const PipelineSnapshot finalSnapshot = pipeline->GetSnapshot();
    ASSERT_EQ(finalSnapshot.edges.size(), std::size_t(1));
    const EdgeSnapshot& edge = finalSnapshot.edges[0];
    EXPECT_EQ(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.discardedTotal)
        << edge.Name() << ": pushedTotal must equal poppedTotal + size + discardedTotal once stopped";

    const std::uint64_t received = sink->received.load();
    const int last = sink->lastReceived.load();
    EXPECT_GT(received, static_cast<std::uint64_t>(0));
    // The sink lagged far behind the producer but still saw late sequence values:
    // the last value is well above the count it consumed.
    EXPECT_GT(static_cast<std::uint64_t>(last), received * 2u);
    // Drop-oldest keeps the newest frame, so the sink ends up holding a sequence
    // at least as new as the producer's state when the stop began. (The producer
    // may keep emitting during teardown; those extra frames only push `last` up.)
    EXPECT_GE(static_cast<std::uint64_t>(last) + 8u, emittedBeforeStop)
        << "drop-oldest must leave the sink holding the newest frame";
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

// E1: the same topology under all three policies must keep both conservation
// identities. The edge one is exact once the pipeline is stopped; the module one
// says a stage with inputs accounts for every message it popped (processed or
// dropped), and a source accounts for every Process() call (pushed or dropped).
TEST(QueueFullPolicyTest, AllPoliciesKeepTheEdgeAndModuleIdentities) {
    struct PolicyCase {
        QueueFullPolicy policy;
        const char* name;
    };
    const PolicyCase cases[] = {{QueueFullPolicy::kBlock, "block"},
                                {QueueFullPolicy::kDropCurrent, "drop-current"},
                                {QueueFullPolicy::kDropOldest, "drop-oldest"}};
    for (const PolicyCase& testCase : cases) {
        SCOPED_TRACE(testCase.name);
        std::shared_ptr<TickingSource> source;
        std::shared_ptr<SlowSink> sink;
        auto pipeline = BuildSlowPair(&source, &sink);
        ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
        pipeline->GetContext()->WithQueueFullPolicy(testCase.policy);
        ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());
        std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
        ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Stop());

        const PipelineSnapshot after = pipeline->GetSnapshot();
        ASSERT_EQ(after.edges.size(), std::size_t(1));
        const EdgeSnapshot& edge = after.edges[0];
        const ModuleSnapshot* sourceSnapshot = FindModule(after, "source");
        const ModuleSnapshot* sinkSnapshot = FindModule(after, "sink");
        ASSERT_NE(sourceSnapshot, nullptr);
        ASSERT_NE(sinkSnapshot, nullptr);

        // Every push is popped, still queued, or discarded by the edge.
        EXPECT_EQ(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.discardedTotal)
            << "edge identity broke under " << testCase.name;
        // The sink has no output, so it never drops: processed == popped.
        EXPECT_EQ(sinkSnapshot->processedTotal + sinkSnapshot->droppedTotal, edge.poppedTotal);
        EXPECT_EQ(sinkSnapshot->droppedTotal, std::uint64_t(0));
        // The source's Process() calls are what it pushed plus what the policy
        // refused before the edge.
        EXPECT_EQ(sourceSnapshot->processedTotal, edge.pushedTotal + sourceSnapshot->droppedTotal);

        if (testCase.policy == QueueFullPolicy::kBlock) {
            EXPECT_EQ(edge.discardedTotal, std::uint64_t(0));
            EXPECT_EQ(sourceSnapshot->droppedTotal, std::uint64_t(0));
        } else if (testCase.policy == QueueFullPolicy::kDropCurrent) {
            EXPECT_GT(sourceSnapshot->droppedTotal, std::uint64_t(0));
            EXPECT_EQ(edge.discardedTotal, std::uint64_t(0));
        } else {
            EXPECT_GT(edge.discardedTotal, std::uint64_t(0));
            EXPECT_EQ(sourceSnapshot->droppedTotal, std::uint64_t(0));
        }
    }
}

/// Join sink slow enough for its input edges to overflow, so drop-oldest really
/// evicts from them.
class SlowJoinSink : public Module {
public:
    explicit SlowJoinSink(const std::string& name) : Module(name) {}

    std::atomic<std::uint64_t> groups{0};

protected:
    void Process(Message&) override {
        groups.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
};

/// Passive source for the join test: Pipeline::Push() is its only input.
class JoinPassiveSource : public Module {
public:
    explicit JoinPassiveSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

// E1: kDropOldest on a join's input edges evicts from the edge, never from the
// join. The join only ever drops what it popped (an abandoned group), so the
// conservation identity 2 * processed + dropped == popped catches a double count:
// an eviction charged to the join would make the right side larger.
TEST(QueueFullPolicyTest, DropOldestOnAJoinInputChargesTheEdgeNotTheJoin) {
    auto sourceA = std::make_shared<JoinPassiveSource>("join-evict-a");
    auto sourceB = std::make_shared<JoinPassiveSource>("join-evict-b");
    auto join = std::make_shared<SlowJoinSink>("join-evict-sink");

    Config joinConfig;
    joinConfig.Add<bool>("syncInputs", true);
    joinConfig.Add<int>("joinTimeoutMs", 20);

    auto pipeline = PipelineBuilder()
                        .AddModule(sourceA)
                        .AddModule(sourceB)
                        .AddModule(join)
                        .Connect("join-evict-a", "join-evict-sink")
                        .Connect("join-evict-b", "join-evict-sink")
                        .SetModuleConfig("join-evict-sink", joinConfig)
                        .Build(kCapacity);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Init());
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Start());

    constexpr int kPairs = 60;
    for (int i = 1; i <= kPairs; ++i) {
        Message a = MakeMessage(i);
        a.MetaData().messageId = static_cast<std::uint64_t>(i);
        ASSERT_EQ(pipeline->Push("join-evict-a", a), PushResult::kOk);
        Message b = MakeMessage(i);
        b.MetaData().messageId = static_cast<std::uint64_t>(i);
        ASSERT_EQ(pipeline->Push("join-evict-b", b), PushResult::kOk);
    }
    // Let the join pop and process at least one group, so the identity below is
    // about real traffic rather than an empty cache.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(3000);
    while (join->groups.load(std::memory_order_relaxed) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GT(join->groups.load(std::memory_order_relaxed), std::uint64_t(0));

    // Abort, not Stop: a drain forwards partial groups (one processed group plus
    // the missing side counted as dropped), which breaks the exact identity. An
    // abort discards the cache, so every popped message is either processed or
    // dropped.
    ASSERT_EQ(ErrorCode::SUCCESS, pipeline->Abort());

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnapshot = FindModule(after, "join-evict-sink");
    ASSERT_NE(joinSnapshot, nullptr);

    std::uint64_t popped = 0;
    std::uint64_t discarded = 0;
    for (const EdgeSnapshot& edge : after.edges) {
        EXPECT_EQ(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.discardedTotal)
            << edge.Name();
        popped += edge.poppedTotal;
        discarded += edge.discardedTotal;
    }
    EXPECT_GT(discarded, std::uint64_t(0)) << "the slow join must have let its input edges overflow";
    // A join counts groups, not messages: two popped messages make one processed
    // group, and an abandoned group charges its members to droppedTotal.
    EXPECT_EQ(2 * joinSnapshot->processedTotal + joinSnapshot->droppedTotal, popped)
        << "an eviction must not be charged to the join's droppedTotal";
    EXPECT_LE(joinSnapshot->joinExpiredTotal, joinSnapshot->droppedTotal)
        << "join-expired is a subset of the join's drops";
}

} // namespace

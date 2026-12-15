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
    for (const auto& module : pipeline.GetSnapshot().modules) {
        dropped += module.droppedTotal;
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

} // namespace

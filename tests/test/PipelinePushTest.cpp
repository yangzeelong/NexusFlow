#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/QueueFullPolicy.hpp>
#include <nexusflow/Stats.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

// A boundary source that never produces on its own: Pipeline::Push() is its only
// input. The worker still runs (a source always gets a loop) but idles.
class PassiveSourceModule : public Module {
public:
    explicit PassiveSourceModule(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message& inputMessage) override { (void)inputMessage; }
};

// A regular source: it produces on its own, so Push() must refuse it.
class ActiveSourceModule : public Module {
public:
    explicit ActiveSourceModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        Broadcast(MakeMessage(1));
    }
};

class CountingSinkModule : public Module {
public:
    explicit CountingSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

// Sink that parks inside its first Process() call until the test opens the gate,
// so the upstream edge can fill deterministically.
class GateSinkModule : public Module {
public:
    explicit GateSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

    void Release() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_open = true;
        m_cv.notify_all();
    }

protected:
    void Process(Message& inputMessage) override {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv.wait(lock, [this] { return m_open; });
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
    }

private:
    std::mutex m_mutex;
    std::condition_variable m_cv;
    bool m_open = false;
};

std::unique_ptr<Pipeline> BuildTwoStagePipeline(const std::shared_ptr<Module>& source,
                                                const std::shared_ptr<Module>& sink, int capacity) {
    return PipelineBuilder()
        .AddModule(source)
        .AddModule(sink)
        .Connect(source->GetModuleName(), sink->GetModuleName())
        .Build(capacity);
}

bool WaitForReceived(const CountingSinkModule& sink, int expected, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (sink.received.load(std::memory_order_relaxed) >= expected) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return sink.received.load(std::memory_order_relaxed) >= expected;
}

// A stage that hands every message on unchanged.
class PassThroughStage : public Module {
public:
    explicit PassThroughStage(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            Broadcast(std::move(inputMessage));
        }
    }
};

TEST(PipelinePushTest, PushBeforeStartIsRejected) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kNotRunning);
    EXPECT_EQ(pipeline->TryPush("source", MakeMessage(1)), PushResult::kNotRunning);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelinePushTest, PushDeliversEveryMessageToTheSink) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    constexpr int kMessages = 200;
    for (int i = 0; i < kMessages; ++i) {
        ASSERT_EQ(pipeline->Push("source", MakeMessage(i)), PushResult::kOk);
    }
    EXPECT_TRUE(WaitForReceived(*sink, kMessages, 2000));
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), kMessages);
}

TEST(PipelinePushTest, SinkReleasesInputPayloadWhileIdle) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    struct MarkerPayload {
        std::shared_ptr<int> marker;
        int value = 0;
    };

    std::shared_ptr<int> marker = std::make_shared<int>(7);
    std::weak_ptr<int> observed = marker;
    ASSERT_EQ(pipeline->Push("source", MakeMessage(MarkerPayload{marker, 1})), PushResult::kOk);
    marker.reset();
    ASSERT_TRUE(WaitForReceived(*sink, 1, 2000));

    // The stage must drop its reusable input after processing. If it kept the
    // scratch message, the payload would stay alive until the next message or
    // pipeline stop.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(2000);
    while (!observed.expired() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    EXPECT_TRUE(observed.expired());
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

TEST(PipelinePushTest, PushRejectsUnknownAndNonSourceTargets) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Push("does-not-exist", MakeMessage(1)), PushResult::kUnknownModule);
    // The sink has an input edge: it is not a boundary source.
    EXPECT_EQ(pipeline->Push("sink", MakeMessage(1)), PushResult::kNotSource);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

TEST(PipelinePushTest, PushRejectsAnActiveSource) {
    auto source = std::make_shared<ActiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kNotPassiveSource);
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

TEST(PipelinePushTest, TryPushReportsFullQueue) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<GateSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // The gate sink takes at most one message out of the queue and then parks, so
    // one message waits in the queue. Keep offering messages until the queue
    // reports full; the loop also tolerates the sink not having woken up yet.
    bool sawFull = false;
    for (int i = 0; i < 100 && !sawFull; ++i) {
        const PushResult result = pipeline->TryPush("source", MakeMessage(i));
        if (result == PushResult::kQueueFull) {
            sawFull = true;
        } else {
            EXPECT_EQ(result, PushResult::kOk);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(sawFull);

    sink->Release();
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_GE(sink->received.load(std::memory_order_relaxed), 1);
}

TEST(PipelinePushTest, TryPushMultiOutputIsAllOrNothingWhenOneEdgeIsFull) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto fast = std::make_shared<CountingSinkModule>("fast");
    auto gate = std::make_shared<GateSinkModule>("gate");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(fast)
                        .AddModule(gate)
                        .Connect("source", "fast")
                        .Connect("source", "gate")
                        .Build(1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // Keep pushing until the gated edge reports full. Every accepted push must
    // land on both outputs; the refused one must land on neither.
    int accepted = 0;
    bool sawFull = false;
    for (int i = 0; i < 200 && !sawFull; ++i) {
        const PushResult result = pipeline->TryPush("source", MakeMessage(i));
        if (result == PushResult::kQueueFull) {
            sawFull = true;
        } else {
            ASSERT_EQ(result, PushResult::kOk);
            ++accepted;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(sawFull) << "gated edge never reported full";
    EXPECT_GT(accepted, 0);

    gate->Release();
    ASSERT_TRUE(WaitForReceived(*fast, accepted, 1000));
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    // The refused message must not have been delivered to the other edge.
    EXPECT_EQ(fast->received.load(std::memory_order_relaxed), accepted);
}

TEST(PipelinePushTest, PushAfterStopIsRejected) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kNotRunning);
    EXPECT_EQ(pipeline->TryPush("source", MakeMessage(2)), PushResult::kNotRunning);
}} // namespace

// A passive source is fed by Pipeline::Push(), not by its worker. When the
// pool packs that source and its consumer onto one thread the edge must still
// block: a thread-local edge refuses instead of waiting, which would turn a
// blocking Push() into a spurious kQueueFull.
TEST(PipelinePushTest, PooledPassiveSourceEdgeKeepsBlocking) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto first = std::make_shared<PassThroughStage>("first");
    auto second = std::make_shared<PassThroughStage>("second");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(first)
                        .AddModule(second)
                        .AddModule(sink)
                        .Connect("source", "first")
                        .Connect("first", "second")
                        .Connect("second", "sink")
                        .Build(1);
    ASSERT_NE(pipeline, nullptr);
    // Two threads over four modules: source and "first" share a slot.
    pipeline->GetContext()->WithThreadPoolSize(2);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    constexpr int kMessages = 500;
    for (int i = 0; i < kMessages; ++i) {
        ASSERT_EQ(pipeline->Push("source", MakeMessage(i)), PushResult::kOk);
    }
    EXPECT_TRUE(WaitForReceived(*sink, kMessages, 5000));
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

namespace {

// Parks inside Process until the pipeline asks to stop, never consuming the buffered
// backlog. The upstream edge therefore stays FULL deterministically, and Abort can
// still join this sink because it exits on the stop mode (no gate release needed).
class StopAwareSink : public Module {
public:
    explicit StopAwareSink(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        for (;;) {
            const std::shared_ptr<PipelineContext> ctx = GetContext();
            if (ctx != nullptr && ctx->GetStopMode() != StopMode::kNone) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
};

// Waits until the gate sink has pulled the first message out of the edge (and parked
// on the gate), so the next Push finds the edge empty and the one after finds it full.
bool WaitForFirstPopped(Pipeline& pipeline, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        const auto snap = pipeline.GetSnapshot();
        if (!snap.edges.empty() && snap.edges[0].poppedTotal >= 1) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

}    // namespace

// R3a admission gate: a Push that registered before Stop closed the entry must be
// waited for and complete (kOk), not refused. Stop drains it by keeping the downstream
// alive until the gate opens; the old path shut the source output first and lost it.
TEST(PipelinePushTest, StopWaitsForAnInFlightPushAndDeliversIt) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<GateSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk);
    ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
    ASSERT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kOk);

    // msg3 blocks on the full capacity-1 edge; it is registered in the admission gate.
    std::atomic<bool> pusherStarted{false};
    std::atomic<int> result3{static_cast<int>(PushResult::kNotRunning)};
    std::thread pusher([&]() {
        pusherStarted.store(true, std::memory_order_release);
        result3.store(static_cast<int>(pipeline->Push("source", MakeMessage(3))), std::memory_order_release);
    });
    while (!pusherStarted.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));    // let it register and block

    std::thread stopper([&pipeline]() { pipeline->Stop(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    sink->Release();    // the drain progresses only once the sink consumes
    stopper.join();
    pusher.join();

    EXPECT_EQ(result3.load(std::memory_order_acquire), static_cast<int>(PushResult::kOk))
        << "an in-flight Push admitted before Stop must complete, not be refused";
    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), 3);
}

// R3a admission gate: Abort shuts the queues down to wake a blocked Push, then waits
// for the registered count. Waiting before shutting down would deadlock on a Push that
// can never get room; this must return promptly with the Push refused as kClosed.
TEST(PipelinePushTest, AbortWakesABlockedPushWithoutDeadlock) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<StopAwareSink>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk);
    ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
    ASSERT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kOk);

    // msg3 blocks on the full edge (the sink never consumes); Abort must wake it.
    std::atomic<int> result3{static_cast<int>(PushResult::kNotRunning)};
    std::thread pusher([&]() {
        result3.store(static_cast<int>(pipeline->Push("source", MakeMessage(3))), std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));    // let it register and block

    EXPECT_EQ(pipeline->Abort(), ErrorCode::SUCCESS);
    pusher.join();    // returns only if Abort woke the blocked Push (no deadlock)

    // The blocked Push must reach a definite terminal result: refused (kClosed) if
    // shutdown wins the race, or delivered (kOk) if the sink freed the edge first.
    // Either way it completes -- the guarantee under test is that Abort does not
    // deadlock waiting for a Push that can never get room.
    const int r3 = result3.load(std::memory_order_acquire);
    EXPECT_TRUE(r3 == static_cast<int>(PushResult::kClosed) || r3 == static_cast<int>(PushResult::kOk))
        << "Abort must wake the blocked Push to a terminal result, not deadlock (got " << r3 << ")";
}



// Contract §5 (docs/design/api-contract.md): under kDropCurrent a full output
// edge makes BOTH Push() and TryPush() return kQueueFull from the preflight.
// Nothing is counted as dropped, because nothing was dropped -- the message never
// left the caller and is theirs to retry.
TEST(PipelinePushTest, DropCurrentReportsQueueFullFromBothPushAndTryPush) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<GateSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk);
    ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
    // The sink is parked inside Process(), so the edge is empty again: this push
    // is the one that fills it.
    ASSERT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kOk);
    ASSERT_EQ(pipeline->GetSnapshot().edges[0].size, std::size_t(1));

    EXPECT_EQ(pipeline->TryPush("source", MakeMessage(3)), PushResult::kQueueFull);
    EXPECT_EQ(pipeline->Push("source", MakeMessage(4)), PushResult::kQueueFull)
        << "kDropCurrent must refuse a full edge in the preflight instead of blocking";

    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.edges[0].pushedTotal, std::uint64_t(2)) << "a refused push is not counted";
    EXPECT_EQ(after.edges[0].discardedTotal, std::uint64_t(0)) << "nothing was dropped: it was never delivered";
    EXPECT_EQ(after.edges[0].size, std::size_t(1));
    for (const ModuleSnapshot& module : after.modules) {
        EXPECT_EQ(module.droppedTotal, std::uint64_t(0))
            << module.name << " must not be charged for a preflight refusal";
    }

    sink->Release();
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

// Contract §5: under kDropOldest the preflight is skipped, so Push() always
// accepts; the eviction is charged to the edge, never to a module.
TEST(PipelinePushTest, DropOldestPushIntoAFullEdgeEvictsAndStaysOk) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<GateSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk);
    ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
    ASSERT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kOk);
    ASSERT_EQ(pipeline->GetSnapshot().edges[0].size, std::size_t(1));

    EXPECT_EQ(pipeline->Push("source", MakeMessage(3)), PushResult::kOk)
        << "kDropOldest drops the oldest frame instead of refusing the new one";

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_EQ(after.edges[0].size, std::size_t(1)) << "one in, one out: the depth stays at capacity";
    EXPECT_EQ(after.edges[0].pushedTotal, std::uint64_t(3));
    EXPECT_EQ(after.edges[0].discardedTotal, std::uint64_t(1));
    EXPECT_EQ(after.edges[0].pushedTotal,
              after.edges[0].poppedTotal + static_cast<std::uint64_t>(after.edges[0].size) +
                  after.edges[0].discardedTotal);
    for (const ModuleSnapshot& module : after.modules) {
        EXPECT_EQ(module.droppedTotal, std::uint64_t(0)) << module.name << " must not count an edge eviction";
    }

    sink->Release();
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

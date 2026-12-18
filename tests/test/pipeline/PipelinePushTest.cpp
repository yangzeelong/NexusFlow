#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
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

// Starts active; the test flips it to passive at runtime. Start() must have
// frozen the decision as false, so Push() still rejects it.
class MutablePassiveSourceModule : public Module {
public:
    explicit MutablePassiveSourceModule(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return m_passive.load(std::memory_order_acquire); }
    void SetPassive(bool passive) { m_passive.store(passive, std::memory_order_release); }

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        Broadcast(MakeMessage(1));
    }

private:
    std::atomic<bool> m_passive{false};
};

// Answers IsPassiveSource() from a member that only Init() writes, so the two
// possible freeze points are distinguishable: the constructor value is false and
// the post-Init() value is true. A decision cached at build time would leave the
// source unpushable; a decision cached in Start() (after every Module::Init())
// makes it pushable, and the flips afterwards must have no effect.
class InitDecidesPassiveSourceModule : public Module {
public:
    explicit InitDecidesPassiveSourceModule(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return m_passive.load(std::memory_order_acquire); }

    void SetPassive(bool passive) { m_passive.store(passive, std::memory_order_release); }

    bool InitRan() const { return m_initRan; }

protected:
    ErrorCode Init() override {
        m_initRan = true;
        m_passive.store(true, std::memory_order_release);
        return ErrorCode::SUCCESS;
    }

    void Process(Message& inputMessage) override { (void)inputMessage; }

private:
    std::atomic<bool> m_passive{false};
    bool m_initRan = false;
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

// The passive-source decision is taken once, in Start(), after every
// Module::Init() has run (ADR-011). Both halves of that are checked: a source
// whose answer only becomes true inside Init() is still pushable, so the
// decision is not frozen at construction time; and flipping the answer while
// the pipeline runs changes nothing, so it is not re-read per message.
TEST(PipelinePushTest, PassiveSourceDecisionIsFrozenAfterInitAndNotReevaluated) {
    auto source = std::make_shared<InitDecidesPassiveSourceModule>("source");
    EXPECT_FALSE(source->IsPassiveSource()) << "the member starts false; only Init() writes it";

    auto sink     = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_TRUE(source->InitRan());
    ASSERT_TRUE(source->IsPassiveSource()) << "Init() is what flips the answer";
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk)
        << "the decision was cached before Init() ran";
    EXPECT_TRUE(WaitForReceived(*sink, 1, 2000));

    // Frozen at Start(): a module that flips its own answer at run time must not
    // change the admission result any more.
    source->SetPassive(false);
    EXPECT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kOk)
        << "the decision is frozen in Start() and must not be re-read per message";
    EXPECT_TRUE(WaitForReceived(*sink, 2, 2000));

    source->SetPassive(true);
    EXPECT_EQ(pipeline->Push("source", MakeMessage(3)), PushResult::kOk);
    EXPECT_TRUE(WaitForReceived(*sink, 3, 2000));

    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
}

TEST(PipelinePushTest, ActiveSourceFlippedToPassiveAtRuntimeIsStillRejected) {
    auto source = std::make_shared<MutablePassiveSourceModule>("source");
    auto sink = std::make_shared<CountingSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_FALSE(source->IsPassiveSource());

    source->SetPassive(true);
    EXPECT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kNotPassiveSource)
        << "Start() froze the source as active; a runtime flip must not admit Push()";
    EXPECT_EQ(pipeline->TryPush("source", MakeMessage(2)), PushResult::kNotPassiveSource);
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

// Stop() closes the Push gate and shuts the edges down, which wakes an admitted
// Push that is blocked on a full edge with a terminal failure; Stop() waits for
// that Push call to leave the entry before completing.
TEST(PipelinePushTest, StopWakesBlockedPushAndWaitsForItToExit) {
    auto source = std::make_shared<PassiveSourceModule>("source");
    auto sink = std::make_shared<GateSinkModule>("sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("source", MakeMessage(1)), PushResult::kOk);
    ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
    ASSERT_EQ(pipeline->Push("source", MakeMessage(2)), PushResult::kOk);

    // msg3 blocks on the full capacity-1 edge while registered in the Push gate.
    std::atomic<bool> pusherStarted{false};
    std::atomic<bool> pusherDone{false};
    std::atomic<int> result3{static_cast<int>(PushResult::kNotRunning)};
    std::thread pusher([&]() {
        pusherStarted.store(true, std::memory_order_release);
        result3.store(static_cast<int>(pipeline->Push("source", MakeMessage(3))), std::memory_order_release);
        pusherDone.store(true, std::memory_order_release);
    });
    while (!pusherStarted.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    std::atomic<int> stopCode{-1};
    std::thread stopper([&]() {
        stopCode.store(static_cast<int>(pipeline->Stop()), std::memory_order_release);
    });

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    bool gateClosed = false;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pipeline->TryPush("source", MakeMessage(4)) == PushResult::kClosed) {
            gateClosed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(gateClosed);
    const auto pusherDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!pusherDone.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < pusherDeadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(pusherDone.load(std::memory_order_acquire))
        << "Stop() must wake the blocked Push through queue shutdown before the sink is released";

    sink->Release();
    pusher.join();
    stopper.join();

    EXPECT_EQ(stopCode.load(std::memory_order_acquire), static_cast<int>(ErrorCode::SUCCESS));
    const int r3 = result3.load(std::memory_order_acquire);
    EXPECT_EQ(r3, static_cast<int>(PushResult::kClosed))
        << "a blocked Push woken by Stop() must report kClosed, got " << r3;
    EXPECT_EQ(pipeline->Push("source", MakeMessage(5)), PushResult::kNotRunning);
    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_EQ(after.edges[0].size, std::size_t(0));
    // Every push is popped, still queued, or destroyed at shutdown. A push the
    // closed queue refused is counted in discardedTotal without entering
    // pushedTotal, so the ledger is a bound rather than an equality.
    EXPECT_GE(after.edges[0].pushedTotal, after.edges[0].poppedTotal);
    EXPECT_LE(after.edges[0].pushedTotal,
              after.edges[0].poppedTotal + after.edges[0].size + after.edges[0].droppedTotal +
                  after.edges[0].discardedTotal);
}

// External injection under kDropCurrent must account for refused messages in
// EdgeSnapshot::droppedTotal just like a module's Dispatcher does. Conversely,
// TryPush() under kBlock refuses because the caller asked not to wait, not
// because of a drop policy, so it must not increment droppedTotal.
TEST(PipelinePushTest, DropCurrentInjectionCountsRefusalsInEdgeDroppedTotal) {
    {
        auto source = std::make_shared<PassiveSourceModule>("drop-src");
        auto sink = std::make_shared<GateSinkModule>("drop-sink");
        auto pipeline = BuildTwoStagePipeline(source, sink, 1);
        ASSERT_NE(pipeline, nullptr);
        pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

        ASSERT_EQ(pipeline->Push("drop-src", MakeMessage(1)), PushResult::kOk);
        ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
        ASSERT_EQ(pipeline->Push("drop-src", MakeMessage(2)), PushResult::kOk);

        // Edge is now full (capacity 1): both TryPush and Push must refuse and
        // charge the refusal to EdgeSnapshot::droppedTotal.
        EXPECT_EQ(pipeline->TryPush("drop-src", MakeMessage(3)), PushResult::kQueueFull);
        EXPECT_EQ(pipeline->Push("drop-src", MakeMessage(4)), PushResult::kQueueFull);

        const PipelineSnapshot mid = pipeline->GetSnapshot();
        ASSERT_EQ(mid.edges.size(), std::size_t(1));
        EXPECT_EQ(mid.edges[0].droppedTotal, static_cast<std::uint64_t>(2));

        sink->Release();
        EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
        EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    }

    {
        auto source = std::make_shared<PassiveSourceModule>("block-src");
        auto sink = std::make_shared<GateSinkModule>("block-sink");
        auto pipeline = BuildTwoStagePipeline(source, sink, 1);
        ASSERT_NE(pipeline, nullptr);
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

        ASSERT_EQ(pipeline->Push("block-src", MakeMessage(1)), PushResult::kOk);
        ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
        ASSERT_EQ(pipeline->Push("block-src", MakeMessage(2)), PushResult::kOk);
        EXPECT_EQ(pipeline->TryPush("block-src", MakeMessage(3)), PushResult::kQueueFull);

        const PipelineSnapshot mid = pipeline->GetSnapshot();
        ASSERT_EQ(mid.edges.size(), std::size_t(1));
        EXPECT_EQ(mid.edges[0].droppedTotal, static_cast<std::uint64_t>(0))
            << "TryPush() under kBlock is a caller back-off, not a policy drop";

        sink->Release();
        EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
        EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    }
}

namespace {

// Mutates the context's queue-full policy inside IsPassiveSource(), which
// Pipeline::Start() evaluates right after reading the run's queuePolicy and
// configuring edge queues, and right before starting each ModuleRuntime.
// If ModuleRuntime::Start() re-reads the context instead of using the policy
// frozen by Pipeline::Start(), its Dispatcher will disagree with the edge queue.
class PolicyMutatingSourceModule : public Module {
public:
    explicit PolicyMutatingSourceModule(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override {
        if (auto ctx = GetContext()) {
            ctx->WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);
        }
        return false;
    }

    // Starts with one message so the sink deterministically pops and parks on
    // it before the test releases the rest of the burst.
    void AllowEmissions(int count) { m_emitLimit.store(count, std::memory_order_release); }

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        // A finite burst keeps Stop() deterministic: once the three messages
        // have been offered, the source stays idle and cannot race a closed
        // queue during shutdown.
        if (m_emitted < m_emitLimit.load(std::memory_order_acquire)) {
            ++m_emitted;
            Broadcast(MakeMessage(m_emitted));
        }
    }

private:
    std::atomic<int> m_emitLimit{1};
    int m_emitted = 0;
};

} // namespace

TEST(PipelinePushTest, QueueFullPolicyFrozenOnceAcrossPipelineAndActorsInStart) {
    auto source = std::make_shared<PolicyMutatingSourceModule>("mutating-src");
    auto sink = std::make_shared<GateSinkModule>("mutating-sink");
    auto pipeline = BuildTwoStagePipeline(source, sink, 1);
    ASSERT_NE(pipeline, nullptr);
    struct SinkGuard {
        std::shared_ptr<GateSinkModule> target;
        ~SinkGuard() {
            if (target) {
                target->Release();
            }
        }
    } releaseGuard{sink};

    pipeline->GetContext()->WithQueueFullPolicy(QueueFullPolicy::kDropOldest);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForFirstPopped(*pipeline, 2000));
    source->AllowEmissions(3);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(2000);
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot snap = pipeline->GetSnapshot();
        if (!snap.edges.empty() && snap.edges[0].droppedTotal >= 1) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    sink->Release();
    // Let the sink consume the message left in the edge before Stop() so the
    // final ledger is not affected by shutdown backlog clearing.
    while (sink->received.load(std::memory_order_relaxed) < 2 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GE(sink->received.load(std::memory_order_relaxed), 2);
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const PipelineSnapshot final = pipeline->GetSnapshot();
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    ASSERT_EQ(final.edges.size(), std::size_t(1));
    ASSERT_GE(final.edges[0].droppedTotal, static_cast<std::uint64_t>(1)) << final.ToString();
    // Under kDropOldest every drop is an eviction whose replacement entered
    // pushedTotal, so pushed == popped + discarded + dropped. Under kDropCurrent
    // refusals never enter pushedTotal, so pushed < popped + discarded + dropped.
    EXPECT_EQ(final.edges[0].pushedTotal,
              final.edges[0].poppedTotal + final.edges[0].discardedTotal + final.edges[0].droppedTotal)
        << "ModuleRuntime::Start() must use the QueueFullPolicy frozen by Pipeline::Start(), "
           "not re-read a mid-Start() context mutation; snap="
        << final.ToString();
}

#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/Stats.hpp>

#include "../../src/base/Define.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace nexusflow;

constexpr int kEmitCount = 8;

/// Emits a fixed number of messages and then goes quiet, so a Stop() either
/// delivers the bounded backlog this creates or throws it away.
class BurstSource : public Module {
public:
    explicit BurstSource(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {
        if (m_emitted < kEmitCount) {
            ++m_emitted;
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

/// Waits until the edge between the first two stages has accepted everything the
/// source will ever emit, so the test never races the producer.
bool WaitForSourceToFinish(Pipeline& pipeline, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot snapshot = pipeline.GetSnapshot();
        if (!snapshot.edges.empty() && snapshot.edges[0].pushedTotal >= static_cast<std::uint64_t>(kEmitCount)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

TEST(PipelineDrainTest, StopDeliversWhateverTheSinkHasNotTakenYet) {
    auto source = std::make_shared<BurstSource>("drain-source");
    auto sink = std::make_shared<SlowSink>("drain-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("drain-source", "drain-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForSourceToFinish(*pipeline, std::chrono::milliseconds(2000)));
    // The source is done but the 1 ms sink cannot possibly have taken all eight
    // messages in the same breath, so there is a backlog for Stop() to deliver.
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount)
        << "the test needs a backlog, so the sink must still be behind";

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_EQ(after.edges[0].size, std::size_t(0)) << "Stop() left messages behind in the edge";
    EXPECT_EQ(after.edges[0].poppedTotal, after.edges[0].pushedTotal);
    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), kEmitCount)
        << "Stop() dropped messages it was supposed to deliver";
}

TEST(PipelineDrainTest, StopDrainsThroughAnIntermediateStage) {
    auto source = std::make_shared<BurstSource>("chain-source");
    auto relay = std::make_shared<SlowRelay>("chain-relay");
    auto sink = std::make_shared<SlowSink>("chain-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(relay)
                        .AddModule(sink)
                        .Connect("chain-source", "chain-relay")
                        .Connect("chain-relay", "chain-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(WaitForSourceToFinish(*pipeline, std::chrono::milliseconds(2000)));
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount);

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    // This only holds if the teardown is driven producer-first: the relay can
    // only stop once its own input is closed and empty, and the sink can only
    // finish once the relay has handed everything over. Stopping both at once
    // leaves the relay's backlog with nobody to take it.
    EXPECT_EQ(relay->forwarded.load(std::memory_order_relaxed), kEmitCount);
    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), kEmitCount);
    for (const EdgeSnapshot& edge : pipeline->GetSnapshot().edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name();
        EXPECT_EQ(edge.poppedTotal, edge.pushedTotal) << edge.Name();
    }
}

// F01 / R3a: a capacity-1 downstream edge with a slow sink stays full while the
// intermediate stage drains its backlog. The drain must keep backpressure and
// deliver everything; the old tryPush-on-drain refused the push and dropped it.
TEST(PipelineDrainTest, StopDoesNotRefuseAFullDownstreamEdgeDuringDrain) {
    auto source = std::make_shared<BurstSource>("full-source");
    auto relay = std::make_shared<SlowRelay>("full-relay");
    auto sink = std::make_shared<SlowSink>("full-sink", std::chrono::milliseconds(50));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(relay)
                        .AddModule(sink)
                        .Connect("full-source", "full-relay")
                        .Connect("full-relay", "full-sink")
                        .Build(1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // Let the source emit everything first, so "no loss" is about accepted messages.
    ASSERT_TRUE(WaitForSourceToFinish(*pipeline, std::chrono::milliseconds(5000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    EXPECT_EQ(relay->forwarded.load(std::memory_order_relaxed), kEmitCount);
    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), kEmitCount)
        << "the drain refused a full downstream edge instead of delivering";
    for (const EdgeSnapshot& edge : pipeline->GetSnapshot().edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name();
        EXPECT_EQ(edge.poppedTotal, edge.pushedTotal) << edge.Name();
    }
}

// Broadcasts one message and then parks INSIDE the same Process() call, so the output
// is staged but not yet dispatched when Stop() arrives. Releasing the barrier lets the
// call return; the source must dispatch that output to a still-open edge (join before
// ShutdownOutputs), not lose it to an edge closed ahead of the join.
class BarrierSource : public Module {
public:
    explicit BarrierSource(const std::string& name) : Module(name) {}

    std::atomic<bool> emitted{false};

    void Release() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_open = true;
        m_cv.notify_all();
    }

protected:
    void Process(Message&) override {
        Broadcast(MakeMessage(1));
        emitted.store(true, std::memory_order_release);
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv.wait(lock, [this] { return m_open; });
    }

private:
    std::mutex m_mutex;
    std::condition_variable m_cv;
    bool m_open = false;
};

class CountingSink : public Module {
public:
    explicit CountingSink(const std::string& name) : Module(name) {}
    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

// R3a.2: a source's current call output must survive Stop(). The source is joined
// before its outputs are closed, so the staged message is dispatched, not refused.
TEST(PipelineDrainTest, StopDeliversTheOutputOfASourcesCurrentCall) {
    auto source = std::make_shared<BarrierSource>("barrier-source");
    auto sink = std::make_shared<CountingSink>("barrier-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("barrier-source", "barrier-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // Wait until the source has staged its output and is parked inside Process().
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!source->emitted.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(source->emitted.load(std::memory_order_acquire));

    std::thread stopper([&pipeline]() { pipeline->Stop(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    source->Release();    // let the current call return and dispatch its output
    stopper.join();

    EXPECT_EQ(sink->received.load(std::memory_order_relaxed), 1)
        << "Stop closed the source output before its current call dispatched it";
}

/// Emits one message with `runId` during the run and one with `tailId` from
/// OnStop(kGraceful), so a join can be handed the second half of a group while
/// the pipeline is already draining.
class TailJoinSource : public Module {
public:
    TailJoinSource(const std::string& name, std::uint64_t runId, std::uint64_t tailId)
        : Module(name), m_runId(runId), m_tailId(tailId) {}

protected:
    void Process(Message&) override {
        if (m_emitted) {
            return;
        }
        m_emitted = true;
        Message message = MakeMessage(1);
        message.MetaData().messageId = m_runId;
        Broadcast(std::move(message));
    }

    void OnStop(StopMode kind) override {
        if (kind != StopMode::kGraceful) {
            return;
        }
        Message message = MakeMessage(2);
        message.MetaData().messageId = m_tailId;
        Broadcast(std::move(message));
    }

    bool HasStopWork() const override { return true; }

private:
    std::uint64_t m_runId;
    std::uint64_t m_tailId;
    bool m_emitted = false;
};

/// Join sink that parks inside its first Process() call until the test releases
/// it, so the drain's tail messages are already queued when the join next pops.
class BlockingJoinSink : public Module {
public:
    explicit BlockingJoinSink(const std::string& name) : Module(name) {}

    std::atomic<int> groups{0};
    std::atomic<bool> entered{false};

    void Release() { m_open.store(true, std::memory_order_release); }

protected:
    void Process(Message&) override {
        const int call = groups.fetch_add(1, std::memory_order_relaxed) + 1;
        if (call != 1) {
            return;
        }
        entered.store(true, std::memory_order_release);
        while (!m_open.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

private:
    std::atomic<bool> m_open{false};
};

// E2: a join group whose second half arrives during the drain must still be
// paired and processed, not split into two abandoned partials. The join is held
// inside Process() for the first group, so both tail messages are queued before
// its next pop pass; that removes the pop-loop/cache-check race and makes the
// outcome deterministic.
TEST(PipelineDrainTest, StopPairsAJoinGroupWhoseSecondHalfArrivesDuringTheDrain) {
    auto sourceA = std::make_shared<TailJoinSource>("join-tail-a", 1, 2);
    auto sourceB = std::make_shared<TailJoinSource>("join-tail-b", 1, 2);
    auto join = std::make_shared<BlockingJoinSink>("join-tail-sink");

    Config joinConfig;
    joinConfig.Add<bool>("syncInputs", true);
    // Long timeout: only the drain can decide the group's fate.
    joinConfig.Add<int>("joinTimeoutMs", 60000);

    auto pipeline = PipelineBuilder()
                        .AddModule(sourceA)
                        .AddModule(sourceB)
                        .AddModule(join)
                        .Connect("join-tail-a", "join-tail-sink")
                        .Connect("join-tail-b", "join-tail-sink")
                        .SetModuleConfig("join-tail-sink", joinConfig)
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // Wait until the join is inside Process() for the first (complete) group.
    const auto enteredDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(3000);
    while (!join->entered.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < enteredDeadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(join->entered.load(std::memory_order_acquire));

    std::thread stopper([&pipeline]() { pipeline->Stop(); });
    // Both sources push their tail (id 2) before their outputs close, so wait for
    // two messages on each of the two input edges.
    const auto pushedDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(3000);
    bool tailsQueued = false;
    while (std::chrono::steady_clock::now() < pushedDeadline) {
        const PipelineSnapshot snapshot = pipeline->GetSnapshot();
        std::uint64_t pushed = 0;
        for (const EdgeSnapshot& edge : snapshot.edges) {
            pushed += edge.pushedTotal;
        }
        if (pushed >= 4) {
            tailsQueued = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(tailsQueued) << "the drain never queued both tail messages";
    join->Release();
    stopper.join();

    const PipelineSnapshot after = pipeline->GetSnapshot();
    const ModuleSnapshot* joinSnapshot = nullptr;
    for (const ModuleSnapshot& module : after.modules) {
        if (module.name == "join-tail-sink") {
            joinSnapshot = &module;
        }
    }
    ASSERT_NE(joinSnapshot, nullptr);
    EXPECT_EQ(joinSnapshot->processedTotal, std::uint64_t(2)) << "both groups must be processed";
    EXPECT_EQ(joinSnapshot->droppedTotal, std::uint64_t(0)) << "a complete group must not be abandoned";
    EXPECT_EQ(joinSnapshot->joinExpiredTotal, std::uint64_t(0));
    EXPECT_EQ(after.reason, StopReason::kNormal);
    EXPECT_TRUE(after.drainComplete);
    for (const EdgeSnapshot& edge : after.edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name();
        EXPECT_EQ(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.discardedTotal)
            << edge.Name();
    }
}

}    // namespace

namespace {

using namespace nexusflow;

// A small-capacity, multi-stage chain with a slow sink must deliver every pushed
// sequence number exactly once. Counting alone would hide a duplicate that
// compensated a loss, so the test compares the received multiset with what was
// pushed.

/// A boundary source: Pipeline::Push() is its only input, and the histogram of
/// the sequence is therefore known exactly.
class OrderedPassiveSource : public Module {
public:
    explicit OrderedPassiveSource(const std::string& name) : Module(name) {}

    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message& inputMessage) override { (void)inputMessage; }
};

/// Forwards a message's int payload, slowly, so a small edge keeps a backlog.
class SlowValueRelay : public Module {
public:
    explicit SlowValueRelay(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        const int* value = inputMessage.BorrowPtr<int>();
        if (value == nullptr) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        Broadcast(MakeMessage(*value));
    }
};

/// Records every payload exactly as it arrived, including duplicates.
class SequenceCollector : public Module {
public:
    explicit SequenceCollector(const std::string& name) : Module(name) {}

    std::vector<int> Received() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_received;
    }

protected:
    void Process(Message& inputMessage) override {
        const int* value = inputMessage.BorrowPtr<int>();
        if (value != nullptr) {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_received.push_back(*value);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

private:
    mutable std::mutex m_mutex;
    std::vector<int> m_received;
};

} // namespace

TEST(PipelineDrainTest, DrainDeliversEverySequenceExactlyOnce) {
    auto source = std::make_shared<OrderedPassiveSource>("seq-source");
    auto relay = std::make_shared<SlowValueRelay>("seq-relay");
    auto sink = std::make_shared<SequenceCollector>("seq-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(relay)
                        .AddModule(sink)
                        .Connect("seq-source", "seq-relay")
                        .Connect("seq-relay", "seq-sink")
                        .Build(2);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    constexpr int kMessages = 40;
    for (int i = 0; i < kMessages; ++i) {
        ASSERT_EQ(pipeline->Push("seq-source", MakeMessage(i)), PushResult::kOk);
    }
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    // Sorted, the received multiset must be exactly 0..N-1: one gap means a loss,
    // one repeat means a duplicate. This is stronger than a received count.
    std::vector<int> received = sink->Received();
    ASSERT_EQ(received.size(), static_cast<std::size_t>(kMessages));
    std::sort(received.begin(), received.end());
    for (int i = 0; i < kMessages; ++i) {
        EXPECT_EQ(received[static_cast<std::size_t>(i)], i)
            << "the strict drain lost or duplicated a sequence number";
    }

    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_TRUE(after.drainComplete) << "a strict Stop() must complete the specified drain";
    EXPECT_TRUE(after.executionSucceeded);
    EXPECT_EQ(after.reason, StopReason::kNormal);

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

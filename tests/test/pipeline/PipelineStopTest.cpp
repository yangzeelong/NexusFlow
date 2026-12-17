#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/Stats.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// Everything that exercises the single synchronous Stop(): edge accounting,
// push admission, aggregation timing and the per-run execution result. The
// helpers below are shared by all four groups; each group of TESTs is separated
// by a section comment instead of living in its own file.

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

/// Slow sink that also publishes when it is inside Process(), so a timing test
/// can Stop() while an invocation is provably running.
class SignallingSlowSink : public Module {
public:
    explicit SignallingSlowSink(const std::string& name, std::chrono::milliseconds delay)
        : Module(name), m_delay(delay) {}

    std::atomic<int> received{0};
    std::atomic<bool> insideProcess{false};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        insideProcess.store(true, std::memory_order_relaxed);
        std::this_thread::sleep_for(m_delay);
        insideProcess.store(false, std::memory_order_relaxed);
    }

private:
    std::chrono::milliseconds m_delay;
};

/// Fails its first invocation, then behaves normally. Used to prove the execution
/// result is scoped to one run instead of the lifetime counters.
class ThrowOnceSink : public Module {
public:
    explicit ThrowOnceSink(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        if (!m_threw) {
            m_threw = true;
            throw std::runtime_error("deliberate test failure");
        }
    }

private:
    bool m_threw = false;
};

class PassiveSource : public Module {
public:
    explicit PassiveSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

// Parks inside Process() until Release(), so a Stop() must wait for the already
// entered invocation to return instead of killing it.
class BarrierSink : public Module {
public:
    explicit BarrierSink(const std::string& name) : Module(name) {}

    std::atomic<bool> entered{false};
    std::atomic<int> processCalls{0};
    std::atomic<int> received{0};

    void Release() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_open = true;
        m_cv.notify_all();
    }

protected:
    void Process(Message& inputMessage) override {
        processCalls.fetch_add(1, std::memory_order_relaxed);
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        entered.store(true, std::memory_order_release);
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv.wait(lock, [this] { return m_open; });
    }

private:
    std::mutex m_mutex;
    std::condition_variable m_cv;
    bool m_open = false;
};

class GateSink : public Module {
public:
    explicit GateSink(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

    void Release() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_open = true;
        m_cv.notify_all();
    }

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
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

/// A passive source fed from Pipeline::Push(): known pushed sequence, checked as
/// a set once every pushed message has been processed before Stop().
class OrderedPassiveSource : public Module {
public:
    explicit OrderedPassiveSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }

protected:
    void Process(Message&) override {}
};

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

bool WaitForFlag(const std::atomic<bool>& flag, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (flag.load(std::memory_order_acquire)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return flag.load(std::memory_order_acquire);
}

const ModuleSnapshot* FindModule(const PipelineSnapshot& snapshot, const std::string& name) {
    for (const ModuleSnapshot& module : snapshot.modules) {
        if (module.name == name) {
            return &module;
        }
    }
    return nullptr;
}

/// Shared body of the two thread-mode variants: Stop() must wait for a Process()
/// that already started.
void RunStopWaitsForProcess(bool pooled) {
    auto source = std::make_shared<PassiveSource>("barrier-source");
    auto sink = std::make_shared<BarrierSink>("barrier-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("barrier-source", "barrier-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    if (pooled) {
        pipeline->GetContext()->WithThreadPoolSize(2);
    }
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Push("barrier-source", MakeMessage(1)), PushResult::kOk);
    ASSERT_TRUE(WaitForFlag(sink->entered, std::chrono::milliseconds(3000)));

    std::atomic<bool> stopReturned{false};
    std::atomic<int> stopCode{-1};
    std::thread stopper([&]() {
        stopCode.store(static_cast<int>(pipeline->Stop()), std::memory_order_release);
        stopReturned.store(true, std::memory_order_release);
    });

    // Stop has closed the external entry once this call returns kClosed (or
    // kNotRunning after Stop completed). While the sink is parked in Process(),
    // Stop must not return.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    bool gateClosed = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const PushResult result = pipeline->TryPush("barrier-source", MakeMessage(2));
        if (result == PushResult::kClosed || result == PushResult::kNotRunning) {
            gateClosed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(gateClosed);
    EXPECT_FALSE(stopReturned.load(std::memory_order_acquire))
        << "Stop() returned while Process() was still running";

    sink->Release();
    stopper.join();
    EXPECT_EQ(stopCode.load(std::memory_order_acquire), static_cast<int>(ErrorCode::SUCCESS));
    EXPECT_TRUE(stopReturned.load(std::memory_order_acquire));

    const int callsAtStopReturn = sink->processCalls.load(std::memory_order_relaxed);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_EQ(sink->processCalls.load(std::memory_order_relaxed), callsAtStopReturn)
        << "no Process() may enter after Stop() returns";
    EXPECT_GE(callsAtStopReturn, 1);
    EXPECT_GE(sink->received.load(std::memory_order_relaxed), 1);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

} // namespace

// --- Immediate stop: edge accounting and lifecycle guards ---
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
    EXPECT_EQ(after.code, ErrorCode::SUCCESS);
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

// --- Stop admission: a running Process() is waited for, Push is closed ---
TEST(PipelineStopTest, StopDiscardsBacklogInsteadOfDraining) {
    auto source = std::make_shared<BurstSource>("stop-source");
    auto sink = std::make_shared<SlowSink>("stop-sink", std::chrono::milliseconds(2));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("stop-source", "stop-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, static_cast<std::uint64_t>(kEmitCount),
                                       std::chrono::milliseconds(3000)));
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount);

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    const EdgeSnapshot& edge = after.edges[0];
    std::uint64_t sinkDropped = 0;
    bool foundSink = false;
    for (const ModuleSnapshot& module : after.modules) {
        if (module.name == "stop-sink") {
            sinkDropped = module.droppedTotal;
            foundSink = true;
        }
    }
    ASSERT_TRUE(foundSink);
    const std::uint64_t sinkReceived = static_cast<std::uint64_t>(sink->received.load(std::memory_order_relaxed));
    EXPECT_GT(edge.discardedTotal, static_cast<std::uint64_t>(0));
    EXPECT_EQ(edge.size, std::size_t(0));
    EXPECT_EQ(sinkReceived + sinkDropped, edge.poppedTotal);
    EXPECT_GE(sinkReceived + sinkDropped + edge.discardedTotal, edge.pushedTotal)
        << "the excess is a push the closed queue refused, which never counted as pushed";
    ExpectEdgeIdentity(edge);
    EXPECT_EQ(after.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(after.msg.empty());
}

TEST(PipelineStopTest, WaitForEnteredProcessInIndependentThreadMode) {
    RunStopWaitsForProcess(false);
}

TEST(PipelineStopTest, WaitForEnteredProcessInThreadPoolMode) {
    RunStopWaitsForProcess(true);
}

TEST(PipelineStopTest, StopRejectsNewPushAndWakesBlockedPush) {
    auto source = std::make_shared<PassiveSource>("push-source");
    auto sink = std::make_shared<GateSink>("push-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("push-source", "push-sink")
                        .Build(1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // The first message is held inside Process(); the second fills the one-slot
    // edge; the third Push blocks on the full edge inside the gate.
    ASSERT_EQ(pipeline->Push("push-source", MakeMessage(1)), PushResult::kOk);
    const auto poppedDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < poppedDeadline) {
        const PipelineSnapshot snap = pipeline->GetSnapshot();
        if (!snap.edges.empty() && snap.edges[0].poppedTotal >= 1) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(pipeline->Push("push-source", MakeMessage(2)), PushResult::kOk);

    std::atomic<bool> pusherStarted{false};
    std::atomic<int> blockedResult{static_cast<int>(PushResult::kNotRunning)};
    std::thread pusher([&]() {
        pusherStarted.store(true, std::memory_order_release);
        blockedResult.store(static_cast<int>(pipeline->Push("push-source", MakeMessage(3))),
                            std::memory_order_release);
    });
    ASSERT_TRUE(WaitForFlag(pusherStarted, std::chrono::seconds(3)));

    std::atomic<int> stopCode{-1};
    std::thread stopper([&]() {
        stopCode.store(static_cast<int>(pipeline->Stop()), std::memory_order_release);
    });

    // Wait until the gate is observed closed, proving Stop() is in progress.
    const auto gateDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    bool gateClosed = false;
    while (std::chrono::steady_clock::now() < gateDeadline) {
        if (pipeline->TryPush("push-source", MakeMessage(4)) == PushResult::kClosed) {
            gateClosed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(gateClosed);

    sink->Release();
    pusher.join();
    stopper.join();

    EXPECT_EQ(stopCode.load(std::memory_order_acquire), static_cast<int>(ErrorCode::SUCCESS));
    const int result = blockedResult.load(std::memory_order_acquire);
    EXPECT_TRUE(result == static_cast<int>(PushResult::kClosed) || result == static_cast<int>(PushResult::kOk))
        << "a blocked Push must be woken to a terminal result, got " << result;
    EXPECT_EQ(pipeline->Push("push-source", MakeMessage(5)), PushResult::kNotRunning);
    EXPECT_EQ(pipeline->TryPush("push-source", MakeMessage(5)), PushResult::kNotRunning);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(1));
    EXPECT_EQ(after.edges[0].size, std::size_t(0));
    ExpectEdgeIdentity(after.edges[0]);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, ConcurrentStopCallsAreSerialised) {
    auto source = std::make_shared<BurstSource>("serial-source");
    auto sink = std::make_shared<SlowSink>("serial-sink", std::chrono::milliseconds(2));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("serial-source", "serial-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    std::atomic<int> successCount{0};
    std::atomic<int> alreadyStopCount{0};
    std::thread first([&]() {
        const ErrorCode code = pipeline->Stop();
        if (code == ErrorCode::SUCCESS) {
            successCount.fetch_add(1);
        } else if (code == ErrorCode::FAILED_ALREADY_STOP) {
            alreadyStopCount.fetch_add(1);
        }
    });
    std::thread second([&]() {
        const ErrorCode code = pipeline->Stop();
        if (code == ErrorCode::SUCCESS) {
            successCount.fetch_add(1);
        } else if (code == ErrorCode::FAILED_ALREADY_STOP) {
            alreadyStopCount.fetch_add(1);
        }
    });
    first.join();
    second.join();

    EXPECT_EQ(successCount.load(), 1) << "exactly one Stop() completes the teardown";
    EXPECT_EQ(alreadyStopCount.load(), 1) << "the other Stop() waited on controlMutex and saw stopped state";
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, StrictModePreflightAndCleanRun) {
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
    pipeline->GetContext()->EnableStrictLifecycle();
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    constexpr int kMessages = 40;
    for (int i = 0; i < kMessages; ++i) {
        ASSERT_EQ(pipeline->Push("seq-source", MakeMessage(i)), PushResult::kOk);
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline && sink->Received().size() < static_cast<std::size_t>(kMessages)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(sink->Received().size(), static_cast<std::size_t>(kMessages));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    std::vector<int> received = sink->Received();
    std::sort(received.begin(), received.end());
    for (int i = 0; i < kMessages; ++i) {
        EXPECT_EQ(received[static_cast<std::size_t>(i)], i);
    }
    const PipelineSnapshot after = pipeline->GetSnapshot();
    EXPECT_EQ(after.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(after.msg.empty());
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, FanOutPushAndStopConcurrencyKeepsAccountingExact) {
    auto source = std::make_shared<PassiveSource>("fan-source");
    auto fast = std::make_shared<CountingSink>("fan-fast");
    auto slow = std::make_shared<SlowSink>("fan-slow", std::chrono::milliseconds(5));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(fast)
                        .AddModule(slow)
                        .Connect("fan-source", "fan-fast")
                        .Connect("fan-source", "fan-slow")
                        .Build(2);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    std::atomic<bool> stop{false};
    std::atomic<int> okCount{0};
    std::atomic<int> failedCount{0};
    std::thread pusher([&]() {
        for (int i = 0; i < 2000 && !stop.load(std::memory_order_acquire); ++i) {
            const PushResult result = pipeline->TryPush("fan-source", MakeMessage(i));
            if (result == PushResult::kOk) {
                okCount.fetch_add(1, std::memory_order_relaxed);
            } else {
                failedCount.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    // Let the pusher run for a short while, then stop concurrently.
    const auto startDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < startDeadline && okCount.load() < 20) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    stop.store(true, std::memory_order_release);
    pusher.join();

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(2));
    for (const EdgeSnapshot& edge : after.edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name();
        ExpectEdgeIdentity(edge);
    }
    EXPECT_GT(okCount.load(), 0) << "the fan-out pusher must have delivered frames before Stop";
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// --- Aggregated stop timing ---
TEST(PipelineStopTest, StopWaitsForSlowProcessAndReportsExitLoopTime) {
    auto source = std::make_shared<BurstSource>("timing-source");
    auto sink = std::make_shared<SignallingSlowSink>("timing-sink", std::chrono::milliseconds(100));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("timing-source", "timing-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    ASSERT_TRUE(WaitForFlag(sink->insideProcess, std::chrono::milliseconds(5000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    const ModuleSnapshot* sinkSnapshot = FindModule(snapshot, "timing-sink");
    const ModuleSnapshot* sourceSnapshot = FindModule(snapshot, "timing-source");
    ASSERT_NE(sinkSnapshot, nullptr);
    ASSERT_NE(sourceSnapshot, nullptr);
    EXPECT_GE(sinkSnapshot->exitLoopMs, 20u) << "the stop waited for the stage inside Process()";
    EXPECT_GE(snapshot.stopPipelineMs, sinkSnapshot->exitLoopMs) << "the join is part of the whole stop";
    ASSERT_EQ(snapshot.edges.size(), 1u);
    EXPECT_EQ(snapshot.edges[0].size, 0u) << "Stop() clears the edge backlog";
    EXPECT_GT(snapshot.edges[0].discardedTotal, 0u) << "Stop() discards backlog instead of draining";

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, StartForgetsThePreviousStopTiming) {
    auto source = std::make_shared<BurstSource>("restart-timing-source");
    auto sink = std::make_shared<SignallingSlowSink>("restart-timing-sink", std::chrono::milliseconds(200));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("restart-timing-source", "restart-timing-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    ASSERT_TRUE(WaitForFlag(sink->insideProcess, std::chrono::milliseconds(5000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot afterStop = pipeline->GetSnapshot();
    const ModuleSnapshot* sinkAfterStop = FindModule(afterStop, "restart-timing-sink");
    ASSERT_NE(sinkAfterStop, nullptr);
    EXPECT_GT(sinkAfterStop->exitLoopMs, 0u) << "the stop should have been measured";
    EXPECT_GT(afterStop.stopPipelineMs, 0u);

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    const PipelineSnapshot afterStart = pipeline->GetSnapshot();
    EXPECT_EQ(afterStart.stopPipelineMs, 0u) << "a running pipeline reports no stop timing";
    for (const ModuleSnapshot& module : afterStart.modules) {
        EXPECT_EQ(module.exitLoopMs, 0u) << module.name << ": cleared by Start()";
    }

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, SnapshotReportsZeroTimingBeforeAnyStop) {
    auto source = std::make_shared<BurstSource>("fresh-timing-source");
    auto sink = std::make_shared<SignallingSlowSink>("fresh-timing-sink", std::chrono::milliseconds(1));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("fresh-timing-source", "fresh-timing-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    EXPECT_EQ(snapshot.stopPipelineMs, 0u);
    ASSERT_EQ(snapshot.modules.size(), 2u);
    for (const ModuleSnapshot& module : snapshot.modules) {
        EXPECT_EQ(module.exitLoopMs, 0u) << module.name;
    }

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// --- Per-run execution result ---
TEST(PipelineStopTest, CleanStopKeepsExecutionResultSuccess) {
    auto source = std::make_shared<BurstSource>("report-source");
    auto sink = std::make_shared<SignallingSlowSink>("report-sink", std::chrono::milliseconds(20));
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("report-source", "report-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    const PipelineSnapshot during = pipeline->GetSnapshot();
    EXPECT_EQ(during.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(during.msg.empty());

    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), 1u);
    EXPECT_GT(after.edges[0].discardedTotal, 0u);
    EXPECT_EQ(after.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(after.msg.empty());

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStopTest, FailureIsScopedToTheRunThatFailed) {
    auto source = std::make_shared<BurstSource>("report-fail-source");
    auto sink = std::make_shared<ThrowOnceSink>("report-fail-sink");
    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("report-fail-source", "report-fail-sink")
                        .Build(16);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    ASSERT_TRUE(WaitForEdgePushedTotal(*pipeline, 0, kEmitCount, std::chrono::milliseconds(5000)));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(5000);
    while (std::chrono::steady_clock::now() < deadline) {
        const PipelineSnapshot live = pipeline->GetSnapshot();
        const ModuleSnapshot* module = FindModule(live, "report-fail-sink");
        if (module != nullptr && module->failedTotal > 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS) << "Stop() itself completed even though the run failed";
    const PipelineSnapshot afterFail = pipeline->GetSnapshot();
    EXPECT_EQ(afterFail.code, ErrorCode::FAILURE) << "a throwing invocation marks this run failed";
    EXPECT_NE(afterFail.msg.find("report-fail-sink"), std::string::npos) << afterFail.msg;
    EXPECT_NE(afterFail.msg.find("deliberate test failure"), std::string::npos) << afterFail.msg;

    // The lifetime counter is monotonic; Start() resets the per-run result so the
    // second run is not condemned by the first one.
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    const PipelineSnapshot whileRunning = pipeline->GetSnapshot();
    EXPECT_EQ(whileRunning.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(whileRunning.msg.empty());
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const PipelineSnapshot afterRestart = pipeline->GetSnapshot();
    const ModuleSnapshot* module = FindModule(afterRestart, "report-fail-sink");
    ASSERT_NE(module, nullptr);
    EXPECT_GT(module->failedTotal, 0u) << "the cumulative counter keeps the history";
    EXPECT_EQ(afterRestart.code, ErrorCode::SUCCESS);
    EXPECT_TRUE(afterRestart.msg.empty());

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}


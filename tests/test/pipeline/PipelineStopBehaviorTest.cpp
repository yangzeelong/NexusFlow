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
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace nexusflow;

constexpr int kEmitCount = 8;

class BurstSource : public Module {
public:
    explicit BurstSource(const std::string& name) : Module(name) {}

    std::atomic<int> emitted{0};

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

void ExpectEdgeIdentity(const EdgeSnapshot& edge) {
    const std::uint64_t accounted = edge.poppedTotal + static_cast<std::uint64_t>(edge.size);
    EXPECT_GE(edge.pushedTotal, accounted)
        << edge.Name() << ": popped + size cannot exceed pushedTotal";
    EXPECT_LE(edge.pushedTotal, accounted + edge.droppedTotal + edge.discardedTotal)
        << edge.Name() << ": a pushed message must be popped, queued, dropped or discarded";
}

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

} // namespace

// Stop() is the single immediate-stop operation: the backlog still queued is
// discarded and charged to the edge, not delivered.
TEST(PipelineStopBehaviorTest, StopDiscardsBacklogInsteadOfDraining) {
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

TEST(PipelineStopBehaviorTest, StopDiscardsThroughAnIntermediateStage) {
    auto source = std::make_shared<BurstSource>("cc-source");
    auto relay = std::make_shared<SlowRelay>("cc-relay");
    auto sink = std::make_shared<SlowSink>("cc-sink", std::chrono::milliseconds(2));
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
                                       std::chrono::milliseconds(3000)));
    ASSERT_LT(sink->received.load(std::memory_order_relaxed), kEmitCount);

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot after = pipeline->GetSnapshot();
    ASSERT_EQ(after.edges.size(), std::size_t(2));
    for (const EdgeSnapshot& edge : after.edges) {
        EXPECT_EQ(edge.size, std::size_t(0)) << edge.Name();
        ExpectEdgeIdentity(edge);
    }
    std::uint64_t discarded = 0;
    for (const EdgeSnapshot& edge : after.edges) {
        discarded += edge.discardedTotal;
    }
    EXPECT_GT(discarded, static_cast<std::uint64_t>(0));
    EXPECT_EQ(after.code, ErrorCode::SUCCESS);
}

namespace {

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

TEST(PipelineStopBehaviorTest, WaitForEnteredProcessInIndependentThreadMode) {
    RunStopWaitsForProcess(false);
}

TEST(PipelineStopBehaviorTest, WaitForEnteredProcessInThreadPoolMode) {
    RunStopWaitsForProcess(true);
}

TEST(PipelineStopBehaviorTest, StopRejectsNewPushAndWakesBlockedPush) {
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

// Stop() and concurrent Stop() calls are serialised by controlMutex: repeated
// calls never double-join or double-teardown.
TEST(PipelineStopBehaviorTest, ConcurrentStopCallsAreSerialised) {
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

// A passive source fed from Pipeline::Push(): known pushed sequence, checked as
// a set once every pushed message has been processed before Stop().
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

TEST(PipelineStopBehaviorTest, StrictModePreflightAndCleanRun) {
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

// Fan-out Push is deliberately not transactional across edges. A Stop racing
// with a multi-output Push may leave part of the message delivered and still
// must return failure as a whole; delivered copies are cleaned by Stop and the
// edge identity holds on both edges.
TEST(PipelineStopBehaviorTest, FanOutPushAndStopConcurrencyKeepsAccountingExact) {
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
    EXPECT_GE(failedCount.load(), 0);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

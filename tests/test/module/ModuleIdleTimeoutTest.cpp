#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleTypes.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/Stats.hpp>
#include <nexusflow/common/ConcurrentQueue.hpp>
#include <nexusflow/common/SpscQueue.hpp>

#include <gtest/gtest.h>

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

namespace {

using namespace nexusflow;

class PassiveTestSource : public Module {
public:
    explicit PassiveTestSource(const std::string& name) : Module(name) {}
    bool IsPassiveSource() const override { return true; }
    void Process(Message&) override {}
};

class DefaultPassThrough : public Module {
public:
    explicit DefaultPassThrough(const std::string& name) : Module(name) {}
    void Process(Message& msg) override {
        processCalls.fetch_add(1);
        Broadcast(msg);
    }

    std::atomic<int> processCalls{0};
};

class BatchCollectorSink : public Module {
public:
    explicit BatchCollectorSink(const std::string& name) : Module(name) {}

    void Process(Message& msg) override {
        const auto* batch = msg.BorrowPtr<std::vector<int>>();
        ASSERT_NE(batch, nullptr);
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_batches.push_back(*batch);
            m_receiveTimes.push_back(std::chrono::steady_clock::now());
        }
        m_cv.notify_all();
    }

    bool WaitForBatches(std::size_t expected, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(m_mutex);
        return m_cv.wait_for(lock, timeout, [this, expected] { return m_batches.size() >= expected; });
    }

    std::vector<std::vector<int>> Batches() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_batches;
    }

    std::vector<std::chrono::steady_clock::time_point> ReceiveTimes() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_receiveTimes;
    }

private:
    mutable std::mutex m_mutex;
    std::condition_variable m_cv;
    std::vector<std::vector<int>> m_batches;
    std::vector<std::chrono::steady_clock::time_point> m_receiveTimes;
};

class IntCollectorSink : public Module {
public:
    explicit IntCollectorSink(const std::string& name) : Module(name) {}

    void Process(Message& msg) override {
        const auto* val = msg.BorrowPtr<int>();
        ASSERT_NE(val, nullptr);
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_values.push_back(*val);
        }
        m_cv.notify_all();
    }

    bool WaitForCount(std::size_t expected, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(m_mutex);
        return m_cv.wait_for(lock, timeout, [this, expected] { return m_values.size() >= expected; });
    }

    std::vector<int> Values() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_values;
    }

private:
    mutable std::mutex m_mutex;
    std::condition_variable m_cv;
    std::vector<int> m_values;
};

/// Batching module driven by GetNextIdleDeadline() / OnIdleTimeout().
class TimeoutBatcher : public Module {
public:
    TimeoutBatcher(const std::string& name, std::size_t maxBatch, std::chrono::milliseconds maxWait)
        : Module(name), m_maxBatch(maxBatch), m_maxWait(maxWait) {}

    void Process(Message& msg) override {
        const auto* val = msg.BorrowPtr<int>();
        ASSERT_NE(val, nullptr);
        {
            std::lock_guard<std::mutex> lock(m_threadMutex);
            m_processThreadId = std::this_thread::get_id();
        }
        processCalls.fetch_add(1);
        if (m_buffer.empty()) {
            m_deadline = std::chrono::steady_clock::now() + m_maxWait;
        }
        m_buffer.push_back(*val);
        if (m_buffer.size() >= m_maxBatch) {
            std::vector<int> out;
            out.swap(m_buffer);
            Broadcast(MakeMessage(std::move(out)));
        }
    }

    bool GetNextIdleDeadline(std::chrono::steady_clock::time_point& outDeadline) const override {
        if (m_buffer.empty()) {
            return false;
        }
        outDeadline = m_deadline;
        return true;
    }

    void OnIdleTimeout() override {
        {
            std::lock_guard<std::mutex> lock(m_threadMutex);
            m_timeoutThreadId = std::this_thread::get_id();
        }
        idleTimeoutCalls.fetch_add(1);
        if (!m_buffer.empty()) {
            std::vector<int> out;
            out.swap(m_buffer);
            Broadcast(MakeMessage(std::move(out)));
        }
    }

    bool SameWorkerThread() const {
        std::lock_guard<std::mutex> lock(m_threadMutex);
        return m_processThreadId != std::thread::id() && m_processThreadId == m_timeoutThreadId;
    }

    std::atomic<int> processCalls{0};
    std::atomic<int> idleTimeoutCalls{0};

private:
    std::size_t m_maxBatch;
    std::chrono::milliseconds m_maxWait;
    std::vector<int> m_buffer;
    std::chrono::steady_clock::time_point m_deadline;
    mutable std::mutex m_threadMutex;
    std::thread::id m_processThreadId;
    std::thread::id m_timeoutThreadId;
};

/// Module with a very long idle deadline to test immediate Stop() wake-up.
class LongDeadlineModule : public Module {
public:
    LongDeadlineModule(const std::string& name, std::chrono::milliseconds waitDuration)
        : Module(name), m_waitDuration(waitDuration) {}

    void Process(Message& msg) override {
        (void)msg;
        processCalls.fetch_add(1);
    }

    bool GetNextIdleDeadline(std::chrono::steady_clock::time_point& outDeadline) const override {
        if (deadlineQueries.fetch_add(1) == 0) {
            std::lock_guard<std::mutex> lock(m_cvMutex);
            m_enteredWait = true;
            m_cv.notify_all();
        }
        outDeadline = std::chrono::steady_clock::now() + m_waitDuration;
        return true;
    }

    void OnIdleTimeout() override { idleTimeoutCalls.fetch_add(1); }

    bool WaitUntilArmed(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(m_cvMutex);
        return m_cv.wait_for(lock, timeout, [this] { return m_enteredWait; });
    }

    mutable std::atomic<int> deadlineQueries{0};
    std::atomic<int> processCalls{0};
    std::atomic<int> idleTimeoutCalls{0};

private:
    std::chrono::milliseconds m_waitDuration;
    mutable std::mutex m_cvMutex;
    mutable std::condition_variable m_cv;
    mutable bool m_enteredWait = false;
};

/// Module that violates ADR-0004 or throws inside OnIdleTimeout() / GetNextIdleDeadline().
class FaultyIdleModule : public Module {
public:
    enum class Mode { kDoubleBroadcast, kThrowAfterBroadcast, kThrowInGetNextIdleDeadline };

    FaultyIdleModule(const std::string& name, Mode mode, std::chrono::milliseconds delay)
        : Module(name), m_mode(mode), m_delay(delay) {}

    void Process(Message&) override {}

    bool GetNextIdleDeadline(std::chrono::steady_clock::time_point& outDeadline) const override {
        if (m_mode == Mode::kThrowInGetNextIdleDeadline) {
            if (!m_fired.exchange(true, std::memory_order_acq_rel)) {
                throw std::runtime_error("deadline boom");
            }
            return false;
        }
        if (m_fired.load(std::memory_order_acquire)) {
            return false;
        }
        if (!m_armed) {
            m_deadline = std::chrono::steady_clock::now() + m_delay;
            m_armed = true;
        }
        outDeadline = m_deadline;
        return true;
    }

    void OnIdleTimeout() override {
        m_fired.store(true, std::memory_order_release);
        if (m_mode == Mode::kDoubleBroadcast) {
            Broadcast(MakeMessage(1));
            Broadcast(MakeMessage(2));
        } else {
            Broadcast(MakeMessage(1));
            throw std::runtime_error("idle boom");
        }
    }

    void OnError(const ModuleError& error) override {
        {
            std::lock_guard<std::mutex> lock(m_errorMutex);
            m_lastError = error.message;
        }
        errorCalls.fetch_add(1);
        m_errorCv.notify_all();
    }

    bool WaitForError(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(m_errorMutex);
        return m_errorCv.wait_for(lock, timeout, [this] { return errorCalls.load() > 0; });
    }

    std::string LastError() const {
        std::lock_guard<std::mutex> lock(m_errorMutex);
        return m_lastError;
    }

    std::atomic<int> errorCalls{0};

private:
    Mode m_mode;
    std::chrono::milliseconds m_delay;
    mutable bool m_armed = false;
    mutable std::chrono::steady_clock::time_point m_deadline;
    mutable std::atomic<bool> m_fired{false};
    mutable std::mutex m_errorMutex;
    std::condition_variable m_errorCv;
    std::string m_lastError;
};

} // namespace

// ---------------------------------------------------------------------------
// 1. Default module (no hook overrides) has zero behavior change
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, DefaultModuleDoesNotEnableIdleDeadline) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto pass = std::make_shared<DefaultPassThrough>("pass");
    auto sink = std::make_shared<IntCollectorSink>("sink");

    std::chrono::steady_clock::time_point deadline;
    EXPECT_FALSE(pass->GetNextIdleDeadline(deadline));

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(pass).AddModule(sink);
    builder.Connect("src", "pass").Connect("pass", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("src", MakeMessage(10)), PushResult::kOk);
    ASSERT_EQ(pipeline->Push("src", MakeMessage(20)), PushResult::kOk);
    ASSERT_TRUE(sink->WaitForCount(2, std::chrono::milliseconds(1000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    EXPECT_EQ(pass->processCalls.load(), 2);
    EXPECT_EQ(sink->Values(), (std::vector<int>{10, 20}));
}

// ---------------------------------------------------------------------------
// 2. Idle timeout fires near deadline on worker thread and broadcasts output
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, FiresNearDeadlineAndBroadcastsPartialBatch) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto batcher = std::make_shared<TimeoutBatcher>("batcher", 4, std::chrono::milliseconds(40));
    auto sink = std::make_shared<BatchCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(batcher).AddModule(sink);
    builder.Connect("src", "batcher").Connect("batcher", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    const auto pushTime = std::chrono::steady_clock::now();
    ASSERT_EQ(pipeline->Push("src", MakeMessage(42)), PushResult::kOk);

    ASSERT_TRUE(sink->WaitForBatches(1, std::chrono::milliseconds(1000)));
    const auto recvTimes = sink->ReceiveTimes();
    ASSERT_EQ(recvTimes.size(), 1u);
    const auto elapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(recvTimes[0] - pushTime).count();

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    const auto batches = sink->Batches();
    ASSERT_EQ(batches.size(), 1u);
    EXPECT_EQ(batches[0], (std::vector<int>{42}));
    EXPECT_EQ(batcher->processCalls.load(), 1);
    EXPECT_EQ(batcher->idleTimeoutCalls.load(), 1);
    EXPECT_TRUE(batcher->SameWorkerThread());
    // Should fire at or after ~40ms deadline (allow slight timer granularity tolerance)
    // and well before 500ms.
    EXPECT_GE(elapsedMs, 25);
    EXPECT_LT(elapsedMs, 500);
}

// ---------------------------------------------------------------------------
// 3. New input arriving before deadline prevents spurious OnIdleTimeout()
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, NewInputBeforeDeadlineDoesNotTriggerIdleTimeout) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto batcher = std::make_shared<TimeoutBatcher>("batcher", 2, std::chrono::milliseconds(150));
    auto sink = std::make_shared<BatchCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(batcher).AddModule(sink);
    builder.Connect("src", "batcher").Connect("batcher", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("src", MakeMessage(1)), PushResult::kOk);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_EQ(pipeline->Push("src", MakeMessage(2)), PushResult::kOk);

    ASSERT_TRUE(sink->WaitForBatches(1, std::chrono::milliseconds(1000)));
    // Wait past the original 150ms deadline to ensure no stale timeout fires.
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    const auto batches = sink->Batches();
    ASSERT_EQ(batches.size(), 1u);
    EXPECT_EQ(batches[0], (std::vector<int>{1, 2}));
    EXPECT_EQ(batcher->processCalls.load(), 2);
    EXPECT_EQ(batcher->idleTimeoutCalls.load(), 0);
}

// ---------------------------------------------------------------------------
// 4. Pipeline::Stop() wakes up immediately (< 50ms) despite a 10s deadline
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, StopInterruptsLongDeadlineImmediately) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto sleeper = std::make_shared<LongDeadlineModule>("sleeper", std::chrono::seconds(10));

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(sleeper);
    builder.Connect("src", "sleeper");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(sleeper->WaitUntilArmed(std::chrono::milliseconds(1000)));
    // Give the worker a brief moment to enter PopUntil(now + 10s).
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    const auto stopStart = std::chrono::steady_clock::now();
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const auto stopElapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stopStart).count();

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    EXPECT_LT(stopElapsedMs, 50) << "Pipeline::Stop() took " << stopElapsedMs << " ms";
    EXPECT_EQ(sleeper->idleTimeoutCalls.load(), 0);
}

// ---------------------------------------------------------------------------
// 5. Multi-input non-join module respects deadline and immediate Stop()
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, MultiInputModuleTriggersTimeoutAndStopsImmediately) {
    auto srcA = std::make_shared<PassiveTestSource>("srcA");
    auto srcB = std::make_shared<PassiveTestSource>("srcB");
    auto batcher = std::make_shared<TimeoutBatcher>("batcher", 4, std::chrono::milliseconds(40));
    auto sink = std::make_shared<BatchCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(srcA).AddModule(srcB).AddModule(batcher).AddModule(sink);
    builder.Connect("srcA", "batcher").Connect("srcB", "batcher").Connect("batcher", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("srcA", MakeMessage(7)), PushResult::kOk);
    ASSERT_TRUE(sink->WaitForBatches(1, std::chrono::milliseconds(1000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    const auto batches = sink->Batches();
    ASSERT_EQ(batches.size(), 1u);
    EXPECT_EQ(batches[0], (std::vector<int>{7}));
    EXPECT_EQ(batcher->idleTimeoutCalls.load(), 1);
}

TEST(ModuleIdleTimeoutTest, MultiInputModuleStopInterruptsLongDeadlineImmediately) {
    auto srcA = std::make_shared<PassiveTestSource>("srcA");
    auto srcB = std::make_shared<PassiveTestSource>("srcB");
    auto sleeper = std::make_shared<LongDeadlineModule>("sleeper", std::chrono::seconds(10));

    PipelineBuilder builder;
    builder.AddModule(srcA).AddModule(srcB).AddModule(sleeper);
    builder.Connect("srcA", "sleeper").Connect("srcB", "sleeper");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(sleeper->WaitUntilArmed(std::chrono::milliseconds(1000)));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    const auto stopStart = std::chrono::steady_clock::now();
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    const auto stopElapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stopStart).count();

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    EXPECT_LT(stopElapsedMs, 50) << "Multi-input Stop() took " << stopElapsedMs << " ms";
    EXPECT_EQ(sleeper->idleTimeoutCalls.load(), 0);
}

// ---------------------------------------------------------------------------
// 6. ADR-0004 single-output & exception semantics inside OnIdleTimeout()
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, DoubleBroadcastInOnIdleTimeoutViolatesContract) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto faulty = std::make_shared<FaultyIdleModule>(
        "faulty", FaultyIdleModule::Mode::kDoubleBroadcast, std::chrono::milliseconds(20));
    auto sink = std::make_shared<IntCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(faulty).AddModule(sink);
    builder.Connect("src", "faulty").Connect("faulty", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(faulty->WaitForError(std::chrono::milliseconds(1000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snap = pipeline->GetSnapshot();
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    EXPECT_EQ(faulty->errorCalls.load(), 1);
    EXPECT_TRUE(sink->Values().empty());
    EXPECT_EQ(snap.code, ErrorCode::FAILURE);
    EXPECT_NE(snap.msg.find("faulty"), std::string::npos);
}

TEST(ModuleIdleTimeoutTest, ExceptionInOnIdleTimeoutDiscardsStagedOutput) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto faulty = std::make_shared<FaultyIdleModule>(
        "faulty", FaultyIdleModule::Mode::kThrowAfterBroadcast, std::chrono::milliseconds(20));
    auto sink = std::make_shared<IntCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(faulty).AddModule(sink);
    builder.Connect("src", "faulty").Connect("faulty", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(faulty->WaitForError(std::chrono::milliseconds(1000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snap = pipeline->GetSnapshot();
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    EXPECT_EQ(faulty->errorCalls.load(), 1);
    EXPECT_NE(faulty->LastError().find("idle boom"), std::string::npos);
    EXPECT_TRUE(sink->Values().empty());
    EXPECT_EQ(snap.code, ErrorCode::FAILURE);
}

TEST(ModuleIdleTimeoutTest, ExceptionInGetNextIdleDeadlineIsIsolatedAndReported) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto faulty = std::make_shared<FaultyIdleModule>(
        "faulty", FaultyIdleModule::Mode::kThrowInGetNextIdleDeadline, std::chrono::milliseconds(20));
    auto sink = std::make_shared<IntCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(faulty).AddModule(sink);
    builder.Connect("src", "faulty").Connect("faulty", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_TRUE(faulty->WaitForError(std::chrono::milliseconds(1000)));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snap = pipeline->GetSnapshot();
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    EXPECT_EQ(faulty->errorCalls.load(), 1);
    EXPECT_NE(faulty->LastError().find("deadline boom"), std::string::npos);
    EXPECT_TRUE(sink->Values().empty());
    EXPECT_EQ(snap.code, ErrorCode::FAILURE);
    for (const auto& m : snap.modules) {
        if (m.name == "faulty") {
            EXPECT_GE(m.processTotal, m.failedTotal);
            EXPECT_EQ(m.failedTotal, 1u);
            EXPECT_EQ(m.SucceededTotal(), m.processTotal - m.failedTotal);
        }
    }
}

// ---------------------------------------------------------------------------
// 7. ThreadPool mode also invokes OnIdleTimeout() when deadline expires
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, ThreadPoolModeTriggersOnIdleTimeout) {
    auto src = std::make_shared<PassiveTestSource>("src");
    auto batcher = std::make_shared<TimeoutBatcher>("batcher", 4, std::chrono::milliseconds(40));
    auto sink = std::make_shared<BatchCollectorSink>("sink");

    PipelineBuilder builder;
    builder.AddModule(src).AddModule(batcher).AddModule(sink);
    builder.Connect("src", "batcher").Connect("batcher", "sink");
    auto pipeline = builder.Build(8);
    ASSERT_NE(pipeline, nullptr);
    pipeline->GetContext()->WithThreadPoolSize(1);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("src", MakeMessage(99)), PushResult::kOk);
    ASSERT_TRUE(sink->WaitForBatches(1, std::chrono::milliseconds(1000)));

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    const auto batches = sink->Batches();
    ASSERT_EQ(batches.size(), 1u);
    EXPECT_EQ(batches[0], (std::vector<int>{99}));
    EXPECT_EQ(batcher->idleTimeoutCalls.load(), 1);
}

// ---------------------------------------------------------------------------
// 8. Direct queue PopUntil() contract (SpscQueue bounded & unbounded fallback)
// ---------------------------------------------------------------------------
TEST(ModuleIdleTimeoutTest, SpscQueuePopUntilTimeoutAndShutdown) {
    SpscQueue<int> queue(4);

    // Pop from empty queue with expired deadline returns false promptly.
    int out = 0;
    EXPECT_FALSE(queue.PopUntil(out, std::chrono::steady_clock::now() - std::chrono::milliseconds(1)));

    // Pop when item already available succeeds even if deadline is in the past.
    ASSERT_TRUE(queue.push(123));
    EXPECT_TRUE(queue.PopUntil(out, std::chrono::steady_clock::now() - std::chrono::milliseconds(1)));
    EXPECT_EQ(out, 123);

    // Waiting with a 10s deadline is woken immediately by shutdown().
    std::atomic<bool> popped{true};
    std::atomic<bool> started{false};
    std::thread consumer([&] {
        int value = 0;
        started.store(true, std::memory_order_release);
        popped.store(queue.PopUntil(value, std::chrono::steady_clock::now() + std::chrono::seconds(10)),
                     std::memory_order_release);
    });
    while (!started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    const auto shutdownStart = std::chrono::steady_clock::now();
    queue.shutdown();
    consumer.join();
    const auto elapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - shutdownStart)
            .count();

    EXPECT_FALSE(popped.load(std::memory_order_acquire));
    EXPECT_LT(elapsedMs, 50);
}

TEST(ModuleIdleTimeoutTest, ConcurrentQueuePopUntilTimeoutAndShutdown) {
    ConcurrentQueue<int> queue(-1);

    int out = 0;
    EXPECT_FALSE(queue.PopUntil(out, std::chrono::steady_clock::now() + std::chrono::milliseconds(10)));

    ASSERT_TRUE(queue.push(456));
    EXPECT_TRUE(queue.PopUntil(out, std::chrono::steady_clock::now() - std::chrono::milliseconds(1)));
    EXPECT_EQ(out, 456);

    std::atomic<bool> popped{true};
    std::atomic<bool> started{false};
    std::thread consumer([&] {
        int value = 0;
        started.store(true, std::memory_order_release);
        popped.store(queue.PopUntil(value, std::chrono::steady_clock::now() + std::chrono::seconds(10)),
                     std::memory_order_release);
    });
    while (!started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    const auto shutdownStart = std::chrono::steady_clock::now();
    queue.shutdown();
    consumer.join();
    const auto elapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - shutdownStart)
            .count();

    EXPECT_FALSE(popped.load(std::memory_order_acquire));
    EXPECT_LT(elapsedMs, 50);
}

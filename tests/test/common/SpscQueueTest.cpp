#include "base/Define.hpp"

#include <nexusflow/common/ConcurrentQueue.hpp>
#include <nexusflow/common/SpscQueue.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <utility>

namespace {

using namespace nexusflow;

TEST(SpscQueueTest, FifoOrderIsPreserved) {
    SpscQueue<int> queue(4);
    ASSERT_TRUE(queue.push(1));
    ASSERT_TRUE(queue.push(2));
    ASSERT_TRUE(queue.push(3));
    EXPECT_EQ(queue.getSize(), 3u);
    int value = 0;
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(value, 1);
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(value, 2);
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(value, 3);
    EXPECT_TRUE(queue.isEmpty());
}

TEST(SpscQueueTest, BoundedQueueBlocksProducerUntilSpaceFrees) {
    SpscQueue<int> queue(1);
    ASSERT_TRUE(queue.push(1));

    std::atomic<bool> secondPushDone{false};
    std::thread producer([&queue, &secondPushDone]() {
        queue.push(2);
        secondPushDone.store(true, std::memory_order_relaxed);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    EXPECT_FALSE(secondPushDone.load(std::memory_order_relaxed));

    int value = 0;
    ASSERT_TRUE(queue.waitAndPop(value));
    EXPECT_EQ(value, 1);

    producer.join();
    EXPECT_TRUE(secondPushDone.load(std::memory_order_relaxed));
    ASSERT_TRUE(queue.waitAndPop(value));
    EXPECT_EQ(value, 2);
}

TEST(SpscQueueTest, TryPushRejectsFullQueue) {
    SpscQueue<int> queue(2);
    EXPECT_TRUE(queue.tryPush(1));
    EXPECT_TRUE(queue.tryPush(2));
    EXPECT_FALSE(queue.tryPush(3));
}

TEST(SpscQueueTest, TryPopOnEmptyReturnsEmptyOptional) {
    SpscQueue<int> queue(2);
    Optional<int> item = queue.tryPop();
    EXPECT_FALSE(item.hasValue());
}

TEST(SpscQueueTest, PushForTimesOutWhenQueueStaysFull) {
    SpscQueue<int> queue(1);
    ASSERT_TRUE(queue.push(1));
    EXPECT_FALSE(queue.pushFor(2, std::chrono::milliseconds(20)));
}

TEST(SpscQueueTest, ShutdownWakesBlockedConsumer) {
    SpscQueue<int> queue(2);
    std::atomic<bool> popped{true};
    std::thread consumer([&queue, &popped]() {
        int value = 0;
        popped.store(queue.waitAndPop(value), std::memory_order_relaxed);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    queue.shutdown();
    consumer.join();
    EXPECT_FALSE(popped.load(std::memory_order_relaxed));
}

TEST(SpscQueueTest, ShutdownWakesBlockedProducer) {
    SpscQueue<int> queue(1);
    ASSERT_TRUE(queue.push(1));

    std::atomic<bool> pushed{true};
    std::thread producer([&queue, &pushed]() { pushed.store(queue.push(2), std::memory_order_relaxed); });

    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    queue.shutdown();
    producer.join();
    EXPECT_FALSE(pushed.load(std::memory_order_relaxed));

    // Shutdown rejects new consumption; the backlog stays until clear().
    int value = 0;
    EXPECT_FALSE(queue.tryPop(value));
    const auto optionalItem = queue.tryPop();
    EXPECT_FALSE(optionalItem.hasValue());
    EXPECT_FALSE(queue.waitAndPop(value));
    EXPECT_FALSE(queue.waitAndPopFor(value, std::chrono::milliseconds(5)));
    EXPECT_EQ(queue.getSize(), std::size_t(1));
    EXPECT_EQ(queue.GetStats().clearedTotal, std::uint64_t(0));

    queue.clear();
    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.size, std::size_t(0));
    EXPECT_EQ(counters.pushedTotal, std::uint64_t(1));
    EXPECT_EQ(counters.poppedTotal, std::uint64_t(0));
    EXPECT_EQ(counters.clearedTotal, std::uint64_t(1));
    EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);
}

TEST(SpscQueueTest, StatsTrackCountersAndCapacity) {
    SpscQueue<int> queue(3);
    ASSERT_TRUE(queue.push(1));
    ASSERT_TRUE(queue.push(2));
    ASSERT_TRUE(queue.push(3));
    int value = 0;
    ASSERT_TRUE(queue.tryPop(value));

    const SpscQueue<int>::QueueStats stats = queue.GetStats();
    EXPECT_EQ(stats.size, 2u);
    EXPECT_EQ(stats.capacity, 3u);
    EXPECT_EQ(stats.maxSize, 3u);
    EXPECT_EQ(stats.pushedTotal, 3u);
    EXPECT_EQ(stats.poppedTotal, 1u);
}

TEST(SpscQueueTest, HighWaterMarkDoesNotWrapWhenConsumerImmediatelyPops) {
    SpscQueue<int> queue(1);
    for (int i = 0; i < 256; ++i) {
        // Reset only while the queue is idle, then race the next push against
        // a consumer already waiting to pop the newly published item.
        queue.resetHighWaterMark();
        std::atomic<bool> start{false};
        std::thread consumer([&queue, &start]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            int value = 0;
            while (!queue.tryPop(value)) {
                std::this_thread::yield();
            }
        });

        start.store(true, std::memory_order_release);
        EXPECT_TRUE(queue.push(i));
        consumer.join();
        EXPECT_EQ(queue.GetStats().maxSize, 1u) << "iteration " << i;
    }
}

TEST(SpscQueueTest, UnboundedCapacityFallsBackToTheLockedQueue) {
    SpscQueue<int> queue(-1);
    EXPECT_FALSE(queue.hasLockFreeStorage());
    for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE(queue.push(i));
    }
    for (int i = 0; i < 100; ++i) {
        int value = 0;
        ASSERT_TRUE(queue.tryPop(value));
        EXPECT_EQ(value, i);
    }
    const SpscQueue<int>::QueueStats stats = queue.GetStats();
    EXPECT_EQ(stats.capacity, 0u);
    EXPECT_EQ(stats.size, 0u);
}

namespace {
struct MoveOnly {
    explicit MoveOnly(int initial) : value(initial) {}
    MoveOnly(MoveOnly&&)                 = default;
    MoveOnly& operator=(MoveOnly&&)      = default;
    MoveOnly(const MoveOnly&)            = delete;
    MoveOnly& operator=(const MoveOnly&) = delete;
    int value                            = 0;
};
}    // namespace

TEST(SpscQueueTest, MoveOnlyPayloadWorks) {
    SpscQueue<MoveOnly> queue(2);
    ASSERT_TRUE(queue.push(MoveOnly(7)));
    MoveOnly out(0);
    ASSERT_TRUE(queue.tryPop(out));
    EXPECT_EQ(out.value, 7);
}

TEST(SpscQueueTest, MessageQueueUsesTheLockFreeStorage) {
    static_assert(std::is_same<MessageQueue, SpscQueue<Message>>::value, "graph edges should use the SPSC queue");
    MessageQueue queue(5);
    EXPECT_TRUE(queue.hasLockFreeStorage());
    EXPECT_EQ(queue.capacity(), 5);
}

namespace {
/// Counts live instances so a test can tell a destroyed payload from a leaked one.
struct LifetimeTracked {
    explicit LifetimeTracked(int initial = 0) : value(initial) { ++live; }
    LifetimeTracked(const LifetimeTracked& other) : value(other.value) { ++live; }
    LifetimeTracked(LifetimeTracked&& other) : value(other.value) { ++live; }
    LifetimeTracked& operator=(const LifetimeTracked&) = default;
    LifetimeTracked& operator=(LifetimeTracked&&)      = default;
    ~LifetimeTracked() { --live; }
    int value = 0;
    static std::atomic<int> live;
};
std::atomic<int> LifetimeTracked::live{0};
}    // namespace

// restart() rewinds the two indices, so it has to destroy what they were spanning
// first: a message left in a slot would keep its payload alive forever and the
// next push would placement-new straight over a live object.
TEST(SpscQueueTest, RestartDestroysLeftoversAndKeepsTotals) {
    LifetimeTracked::live.store(0);
    {
        SpscQueue<LifetimeTracked> queue(4);
        ASSERT_TRUE(queue.push(LifetimeTracked(1)));
        ASSERT_TRUE(queue.push(LifetimeTracked(2)));
        ASSERT_EQ(LifetimeTracked::live.load(), 2);

        // shutdown() keeps the buffered items; restart() is what the pipeline
        // calls on Start(), and it is the call that discards them.
        queue.shutdown();
        queue.restart();
        EXPECT_EQ(LifetimeTracked::live.load(), 0) << "restart() leaked the messages it discarded";

        // pushed/popped are derived from the indices, so a rewind must not take
        // *Total back to zero: Stats.hpp promises a cumulative counter.
        const auto afterRestart = queue.GetStats();
        EXPECT_EQ(afterRestart.pushedTotal, std::size_t(2)) << "*Total must not go backwards across a restart";
        EXPECT_EQ(afterRestart.poppedTotal, std::size_t(0));

        ASSERT_TRUE(queue.push(LifetimeTracked(3)));
        EXPECT_EQ(queue.GetStats().pushedTotal, std::size_t(3)) << "*Total must keep counting after a restart";
    }
    EXPECT_EQ(LifetimeTracked::live.load(), 0);
}

// A producer parked in waitForRoom() is released by the consumer's wake-up path.
// That only works because the producer registers itself before it waits;
// WakeProducer() does nothing while the flag is clear.
TEST(SpscQueueTest, WaitForRoomWakesWhenConsumerFreesSpace) {
    SpscQueue<int> queue(1);
    ASSERT_TRUE(queue.push(1));

    std::atomic<bool> popped{false};
    std::thread consumer([&queue, &popped]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        int value = 0;
        queue.tryPop(value);
        popped.store(true);
    });

    const auto started = std::chrono::steady_clock::now();
    const bool hasRoom = queue.waitForRoom(std::chrono::milliseconds(5000));
    const auto waited =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
    consumer.join();

    EXPECT_TRUE(hasRoom);
    EXPECT_TRUE(popped.load());
    // Generous bound: the point is that the wait ends long before the 5000 ms
    // deadline, not that it is fast to the millisecond.
    EXPECT_LT(waited.count(), 4000) << "waitForRoom() was not woken by the consumer freeing space";
}

// clear() is the queue-side half of Pipeline::Stop(): the buffered messages stop
// existing without a module having counted them, so they are charged to
// clearedTotal and to neither index. That is what keeps the cumulative identity
// pushed == popped + size + evicted + cleared true.
TEST(SpscQueueTest, ClearDiscardsBufferedMessagesAndKeepsTheIdentity) {
    LifetimeTracked::live.store(0);
    {
        SpscQueue<LifetimeTracked> queue(4);
        ASSERT_TRUE(queue.push(LifetimeTracked(1)));
        ASSERT_TRUE(queue.push(LifetimeTracked(2)));
        ASSERT_TRUE(queue.push(LifetimeTracked(3)));

        LifetimeTracked taken(0);
        ASSERT_TRUE(queue.tryPop(taken));
        ASSERT_EQ(LifetimeTracked::live.load(), 3) << "two buffered messages plus the popped one";

        queue.clear();
        EXPECT_EQ(LifetimeTracked::live.load(), 1) << "clear() leaked the messages it discarded";

        const auto counters = queue.GetStats();
        EXPECT_EQ(counters.size, std::size_t(0));
        EXPECT_EQ(counters.clearedTotal, static_cast<std::uint64_t>(2));
        // A *Total never moves backwards: the two discarded pushes stay counted.
        EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(3));
        EXPECT_EQ(counters.poppedTotal, static_cast<std::uint64_t>(1));
        EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);
    }
    EXPECT_EQ(LifetimeTracked::live.load(), 0);
}

// clear() must not reopen the queue: Stop() closes every edge first and only then
// destroys what is left, and reopening is restart()'s job.
TEST(SpscQueueTest, ClearKeepsTheQueueClosed) {
    SpscQueue<int> queue(4);
    ASSERT_TRUE(queue.push(1));
    queue.shutdown();

    queue.clear();
    EXPECT_EQ(queue.getSize(), std::size_t(0));
    EXPECT_TRUE(queue.isShutdown()) << "clear() reopened the queue; restart() is the call that does that";
    EXPECT_FALSE(queue.push(2)) << "a cleared but still closed queue must keep rejecting pushes";

    queue.restart();
    EXPECT_FALSE(queue.isShutdown());
    EXPECT_TRUE(queue.push(3));
}

// Stop() may run many times over one pipeline's life, and the identity has to
// survive every one of them.
TEST(SpscQueueTest, RepeatedClearsAccumulateInsteadOfRewindingTotals) {
    SpscQueue<int> queue(4);
    ASSERT_TRUE(queue.push(1));
    ASSERT_TRUE(queue.push(2));
    queue.clear();

    ASSERT_TRUE(queue.push(3));
    queue.clear();

    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.size, std::size_t(0));
    EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(3));
    EXPECT_EQ(counters.poppedTotal, static_cast<std::uint64_t>(0));
    EXPECT_EQ(counters.clearedTotal, static_cast<std::uint64_t>(3));
    EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);
}

// Same split as the locked queue: a full ring is a policy refusal, a shut-down
// ring is a rejected push. A push that never entered the ring cannot be buffered,
// so clearedTotal stays out of both.
TEST(SpscQueueTest, ClosedPushIsCountedSeparatelyFromAFullRefusal) {
    SpscQueue<int> queue(2);
    ASSERT_TRUE(queue.push(1));
    ASSERT_TRUE(queue.push(2));

    EXPECT_FALSE(queue.tryPush(3)) << "a full ring refuses without blocking";
    auto stats = queue.GetStats();
    EXPECT_EQ(stats.closedPushRejectedTotal, std::uint64_t(0));
    EXPECT_EQ(stats.evictedTotal, std::uint64_t(0));

    queue.shutdown();
    EXPECT_FALSE(queue.push(4));
    EXPECT_FALSE(queue.tryPush(5));
    stats = queue.GetStats();
    EXPECT_EQ(stats.closedPushRejectedTotal, std::uint64_t(2)) << "each closed refusal is counted once";
    EXPECT_EQ(stats.evictedTotal, std::uint64_t(0));
    EXPECT_EQ(stats.clearedTotal, std::uint64_t(0));
}

// Overwrite-oldest: a push on a full ring sacrifices the oldest buffered item
// and keeps the newest. The eviction is charged to evictedTotal (the item was
// pushed, no consumer popped it) and never to poppedTotal, so the cumulative
// identity still holds.
TEST(SpscQueueTest, OverwriteOldestKeepsNewestItemsAndCountsTheEviction) {
    SpscQueue<int> queue(2);
    queue.SetOverwriteOldest(true);
    ASSERT_TRUE(queue.push(1));
    ASSERT_TRUE(queue.push(2));
    ASSERT_TRUE(queue.pushEvictOldest(3)) << "the oldest item (1) should be evicted, the new one queued";

    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.size, std::size_t(2));
    EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(3));
    EXPECT_EQ(counters.poppedTotal, static_cast<std::uint64_t>(0)) << "an eviction is not a delivery";
    EXPECT_EQ(counters.evictedTotal, static_cast<std::uint64_t>(1));
    EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);

    int value = 0;
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(value, 2);
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(value, 3);
    EXPECT_FALSE(queue.tryPop(value));
}

// The producer may overwrite the very slot the consumer is copying, so this is
// the tearing check for the per-slot claim: every popped value must be a real,
// strictly increasing item, and the identity must survive a run that certainly
// evicted. The consumer starts a little late so the producer is guaranteed to
// overflow the ring while the consumer is reading.
TEST(SpscQueueTest, OverwriteOldestIsSafeUnderConcurrentPop) {
    SpscQueue<int> queue(4);
    queue.SetOverwriteOldest(true);

    constexpr int kItems = 100000;
    std::atomic<bool> producerDone{false};
    std::thread producer([&queue, &producerDone]() {
        for (int i = 1; i <= 100000; ++i) {
            while (!queue.pushEvictOldest(i)) {
                std::this_thread::yield();
            }
        }
        producerDone.store(true, std::memory_order_relaxed);
    });

    // The consumer must not race the producer's first burst, or the ring never
    // fills and no eviction is exercised.
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    bool ordered = true;
    int last = 0;
    int popped = 0;
    int value = 0;
    while (!producerDone.load(std::memory_order_relaxed) || queue.getSize() > 0) {
        if (!queue.tryPop(value)) {
            continue;
        }
        if (value <= last) {
            ordered = false;
        }
        last = value;
        ++popped;
    }
    producer.join();

    EXPECT_TRUE(ordered) << "a consumer saw an out-of-order or torn item while the producer was overwriting";
    EXPECT_GT(popped, 0);
    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(kItems));
    EXPECT_GT(counters.evictedTotal, static_cast<std::uint64_t>(0)) << "the run must have exercised eviction";
    EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);
    EXPECT_EQ(static_cast<std::uint64_t>(popped), counters.poppedTotal);
}

// A spinning producer no longer re-reads the consumer's head on every retry
// (PutIfSpace(item, refresh) now skips it except every kSpinRefreshMask+1
// attempts). This test keeps a one-slot ring full so the producer spends most
// of its life on that path, then checks that a stale cached head never drops,
// duplicates or reorders an item.
TEST(SpscQueueTest, SpinWithStaleCachedHeadStillDeliversEveryItemInOrder) {
    constexpr int kItems = 2000;
    SpscQueue<int> queue(1);
    std::atomic<bool> producerDone{false};
    std::atomic<bool> pushFailed{false};

    std::thread producer([&queue, &producerDone, &pushFailed, kItems]() {
        for (int i = 0; i < kItems; ++i) {
            if (!queue.push(i)) {
                pushFailed.store(true, std::memory_order_relaxed);
                return;
            }
        }
        producerDone.store(true, std::memory_order_release);
    });

    // Let the producer fill the single slot and enter the spin path first.
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    int expected = 0;
    int value = 0;
    while (expected < kItems) {
        if (!queue.tryPop(value)) {
            std::this_thread::yield();
            continue;
        }
        // EXPECT, not ASSERT: the producer thread is still running, and a fatal
        // assertion here would unwind past its join() and terminate the process.
        EXPECT_EQ(value, expected);
        ++expected;
        // Periodically leave the ring full again so most pushes go through the
        // spin path rather than the immediate PutIfSpace success.
        if ((expected % 61) == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(300));
        }
    }
    producer.join();

    EXPECT_FALSE(pushFailed.load());
    EXPECT_TRUE(producerDone.load(std::memory_order_acquire));
    EXPECT_TRUE(queue.isEmpty());
    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(kItems));
    EXPECT_EQ(counters.poppedTotal, static_cast<std::uint64_t>(kItems));
    EXPECT_EQ(counters.clearedTotal, static_cast<std::uint64_t>(0));
}

TEST(SpscQueueTest, RestartClearsLocalMode) {
    SpscQueue<int> queue(1);
    queue.SetLocalMode(true);
    ASSERT_TRUE(queue.push(1));
    queue.restart();

    ASSERT_TRUE(queue.push(1));
    std::atomic<bool> entered{false};
    std::atomic<bool> pushed{false};
    std::thread producer([&queue, &entered, &pushed]() {
        entered.store(true, std::memory_order_release);
        pushed.store(queue.push(2), std::memory_order_release);
    });
    while (!entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int value = 0;
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(value, 1);
    producer.join();
    // A stale local bit would make the full-queue push refuse instead of park.
    EXPECT_TRUE(pushed.load(std::memory_order_acquire)) << "restart() must clear a stale local mode";
}

// A shutdown observed by a pop or by a "wait for room" helper is not a rejected
// push: nothing was enqueued on that call, so closedPushRejectedTotal stays at
// zero. Only an actual push attempt may charge it.
TEST(SpscQueueTest, ShutdownOfAConsumerOrRoomWaitIsNotARejectedPush) {
    {
        SpscQueue<int> queue(2);
        std::atomic<bool> popped{true};
        std::thread consumer([&queue, &popped]() {
            int value = 0;
            popped.store(queue.waitAndPop(value));
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        queue.shutdown();
        consumer.join();

        EXPECT_FALSE(popped.load()) << "shutdown must reject new consumption";
        EXPECT_EQ(queue.GetStats().closedPushRejectedTotal, std::uint64_t(0))
            << "waitAndPop() enqueues nothing, so it cannot reject a push";
    }
    {
        SpscQueue<int> queue(1);
        ASSERT_TRUE(queue.push(1));
        std::atomic<bool> hasRoom{true};
        std::thread waiter([&queue, &hasRoom]() { hasRoom.store(queue.waitForRoom(std::chrono::milliseconds(50))); });
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        queue.shutdown();
        waiter.join();

        EXPECT_FALSE(hasRoom.load());
        EXPECT_EQ(queue.GetStats().closedPushRejectedTotal, std::uint64_t(0))
            << "waitForRoom() only waits, it never pushes";
    }
}

// pushFor() is a real push attempt like push() and tryPush(), so a timed push to
// an already closed ring is charged once and buffers nothing.
TEST(SpscQueueTest, TimedPushToAClosedQueueIsCountedOnce) {
    SpscQueue<int> queue(1);
    ASSERT_TRUE(queue.push(1));
    queue.shutdown();

    EXPECT_FALSE(queue.pushFor(2, std::chrono::milliseconds(1)));
    const auto stats = queue.GetStats();
    EXPECT_EQ(stats.closedPushRejectedTotal, std::uint64_t(1));
    EXPECT_EQ(stats.pushedTotal, std::uint64_t(1)) << "a refused push never enters the ring";
}

// Capacity 1 is the case the slot generation tag was rewritten for. The old
// scheme tagged a consumed slot with head + capacity, which at capacity 1 is
// exactly the live tag head + 1, so a producer holding a stale head could evict
// (and destroy) the slot the consumer had just freed and then wedge the ring.
// A push-evict-pop cycle over the single slot must keep every value intact, must
// report the eviction, and must keep the cumulative identity closed.
TEST(SpscQueueTest, CapacityOneOverwriteOldestReusesTheSlotAfterEviction) {
    SpscQueue<int> queue(1);
    queue.SetOverwriteOldest(true);

    constexpr int kRounds = 2000;
    int next = 1;
    for (int round = 0; round < kRounds; ++round) {
        ASSERT_TRUE(queue.pushEvictOldest(next++)) << "round " << round;
        bool evicted = false;
        ASSERT_TRUE(queue.pushEvictOldest(next++, &evicted)) << "round " << round;
        EXPECT_TRUE(evicted) << "a full capacity-1 ring must evict, round " << round;

        int value = 0;
        ASSERT_TRUE(queue.tryPop(value)) << "the slot stayed unreadable after the eviction, round " << round;
        EXPECT_EQ(value, next - 1) << "round " << round;
        EXPECT_FALSE(queue.tryPop(value)) << "round " << round;
        EXPECT_TRUE(queue.isEmpty()) << "round " << round;
    }

    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.size, std::size_t(0));
    EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(2 * kRounds));
    EXPECT_EQ(counters.poppedTotal, static_cast<std::uint64_t>(kRounds));
    EXPECT_EQ(counters.evictedTotal, static_cast<std::uint64_t>(kRounds));
    EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);
}

// Same ring, under the shape that actually hits the stale-head eviction: the
// producer keeps pushing past the capacity while the consumer pops only
// intermittently. The old bug left the producer spinning inside the eviction
// loop forever, so a watchdog bounds the test and reports it rather than
// hanging the suite.
TEST(SpscQueueTest, CapacityOneOverwriteOldestDoesNotWedgeUnderConcurrentPop) {
    SpscQueue<int> queue(1);
    queue.SetOverwriteOldest(true);

    constexpr int kItems = 200000;
    std::atomic<bool> producerDone{false};
    std::atomic<bool> pushFailed{false};

    std::thread producer([&queue, &producerDone, &pushFailed, kItems]() {
        for (int i = 1; i <= kItems; ++i) {
            if (!queue.pushEvictOldest(i)) {
                pushFailed.store(true, std::memory_order_relaxed);
                break;
            }
        }
        producerDone.store(true, std::memory_order_release);
    });

    std::atomic<bool> wedged{false};
    std::thread watchdog([&queue, &producerDone, &wedged]() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (!producerDone.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        if (!producerDone.load(std::memory_order_acquire)) {
            wedged.store(true, std::memory_order_release);
            // Release a producer parked inside the eviction loop, so the join
            // below cannot hang the whole binary.
            queue.shutdown();
        }
    });

    bool ordered = true;
    int last     = 0;
    int popped   = 0;
    int value    = 0;
    while (!producerDone.load(std::memory_order_acquire) || queue.getSize() > 0) {
        if (!queue.tryPop(value)) {
            if (queue.isShutdown()) {
                break;
            }
            std::this_thread::yield();
            continue;
        }
        if (value <= last) {
            ordered = false;
        }
        last = value;
        ++popped;
        // Intermittent consumer: leaving the producer alone for a moment keeps
        // the ring full, so most pushes have to evict the head slot.
        if ((popped % 256) == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
        }
    }

    producer.join();
    watchdog.join();

    EXPECT_FALSE(wedged.load(std::memory_order_acquire)) << "capacity-1 overwrite-oldest wedged the producer";
    EXPECT_FALSE(pushFailed.load(std::memory_order_relaxed));
    EXPECT_TRUE(ordered) << "the consumer saw a torn or reordered item";
    EXPECT_GT(popped, 0);
    const auto counters = queue.GetStats();
    EXPECT_EQ(counters.pushedTotal, static_cast<std::uint64_t>(kItems));
    EXPECT_GT(counters.evictedTotal, static_cast<std::uint64_t>(0)) << "the run must have exercised eviction";
    EXPECT_EQ(counters.pushedTotal, counters.poppedTotal + counters.size + counters.evictedTotal + counters.clearedTotal);
    EXPECT_EQ(static_cast<std::uint64_t>(popped), counters.poppedTotal);
}

namespace {

/// Over-aligned payload: alignof(T) is wider than the queue's 64-byte line, so
/// PayloadAlignment() has to widen the cell to alignof(T) instead of keeping the
/// line. If it did not, every other cell would start 64 bytes into a 128-byte
/// boundary and the placement-new would land on a misaligned address. Each
/// constructor records its own `this`, which is the cell address for the copy
/// that the queue constructs in place, so a misaligned cell is observable even
/// though the queue exposes no element accessor.
struct alignas(128) WidePayload {
    enum : std::uint32_t { kHeadCanary = 0xA5A5A5A5u, kTailCanary = 0x5A5A5A5Au };
    enum : int { kBodySize = 112, kBodyByte = 0x3C, kMaxRecorded = 8192 };

    WidePayload() { ResetValue(0); }
    explicit WidePayload(int initial) { ResetValue(initial); }
    WidePayload(const WidePayload& other) { ResetValue(other.value); }
    WidePayload(WidePayload&& other) { ResetValue(other.value); }
    WidePayload& operator=(const WidePayload& other) {
        ResetValue(other.value);
        return *this;
    }
    WidePayload& operator=(WidePayload&& other) {
        ResetValue(other.value);
        return *this;
    }

    bool Intact() const {
        if (head != kHeadCanary || tail != kTailCanary) {
            return false;
        }
        for (int i = 0; i < kBodySize; ++i) {
            if (body[i] != static_cast<char>(kBodyByte)) {
                return false;
            }
        }
        return true;
    }

    static void ResetRecords() { recorded.store(0, std::memory_order_relaxed); }
    static int RecordCount() { return recorded.load(std::memory_order_relaxed); }

    static std::atomic<int> recorded;
    static std::uintptr_t addresses[kMaxRecorded];

    std::uint32_t head = kHeadCanary;
    int value          = 0;
    char body[kBodySize];
    std::uint32_t tail = kTailCanary;

private:
    void ResetValue(int initial) {
        value = initial;
        head  = kHeadCanary;
        tail  = kTailCanary;
        for (int i = 0; i < kBodySize; ++i) {
            body[i] = static_cast<char>(kBodyByte);
        }
        const int slot = recorded.fetch_add(1, std::memory_order_relaxed);
        if (slot < kMaxRecorded) {
            addresses[slot] = reinterpret_cast<std::uintptr_t>(this);
        }
    }
};

std::atomic<int> WidePayload::recorded{0};
std::uintptr_t WidePayload::addresses[WidePayload::kMaxRecorded] = {};

}    // namespace

// The `alignof(T) > kPayloadAlignment` branch of PayloadAlignment() had no
// coverage: the widest payload the suite used was Message (alignof 8). A cell
// that ignores alignof(T) is not merely slow, it is undefined behaviour for the
// placement-new, so this asserts both the address alignment and that the stride
// keeps neighbouring cells (`body` canaries) intact across many ring laps.
TEST(SpscQueueTest, OverAlignedPayloadKeepsEveryCellAlignedAndIntact) {
    static_assert(alignof(WidePayload) == 128, "the case only means something for alignof(T) > 64");
    static_assert(sizeof(WidePayload) == 128, "the payload must occupy a full over-aligned cell");

    WidePayload::ResetRecords();
    SpscQueue<WidePayload> queue(8);
    constexpr int kPrefill = 8;
    constexpr int kItems   = 96;
    for (int i = 1; i <= kPrefill; ++i) {
        ASSERT_TRUE(queue.push(WidePayload(i)));
    }
    int next = kPrefill + 1;
    for (int i = 1; i <= kItems; ++i) {
        WidePayload out;
        ASSERT_TRUE(queue.tryPop(out));
        EXPECT_EQ(out.value, i);
        EXPECT_TRUE(out.Intact()) << "cell " << i << " was corrupted by the payload stride";
        if (next <= kItems) {
            ASSERT_TRUE(queue.push(WidePayload(next)));
            ++next;
        }
    }
    EXPECT_TRUE(queue.isEmpty());

    // Every construction site (including the in-place construction in a cell)
    // recorded its `this`; a misaligned cell breaks alignof(T) here.
    const int recorded = WidePayload::RecordCount();
    ASSERT_GT(recorded, kItems);
    for (int i = 0; i < recorded && i < WidePayload::kMaxRecorded; ++i) {
        EXPECT_EQ(WidePayload::addresses[i] % alignof(WidePayload), std::uintptr_t(0))
            << "an element was constructed at a misaligned address (record " << i << ")";
    }
}

// The constructor's new size_t overflow guard (m_slotCount * m_payloadStride)
// cannot be reached from a 64-bit build: capacity is an int (<= 2^31-1) and the
// widest instantiated payload is a few hundred bytes, so the product stays far
// below 2^64 no matter what a caller passes. What is testable is that the guard
// did not turn a normal capacity into a rejection, and that capacity <= 0 still
// takes the documented ConcurrentQueue fallback before the guard is reached.
TEST(SpscQueueTest, ConstructionAcceptsNormalCapacitiesAndKeepsTheFallback) {
    // A normal capacity (1 and a large one) must construct: reaching the overflow
    // guard with a legitimate block size would throw std::length_error here.
    SpscQueue<int> single(1);
    EXPECT_TRUE(single.hasLockFreeStorage());
    EXPECT_EQ(single.capacity(), 1);

    SpscQueue<WidePayload> wide(4096);    // 512 KiB payload block
    EXPECT_TRUE(wide.hasLockFreeStorage());
    EXPECT_EQ(wide.capacity(), 4096);
    ASSERT_TRUE(wide.push(WidePayload(1)));

    // capacity <= 0 is the documented fallback: it returns before the payload
    // block and its overflow check are ever computed.
    SpscQueue<int> zero(0);
    SpscQueue<int> negative(-7);
    EXPECT_FALSE(zero.hasLockFreeStorage());
    EXPECT_FALSE(negative.hasLockFreeStorage());
    ASSERT_TRUE(zero.push(1));
    ASSERT_TRUE(negative.push(2));
    EXPECT_EQ(zero.GetStats().capacity, std::size_t(0));
    EXPECT_EQ(negative.GetStats().size, std::size_t(1));
    // capacity <= 0 is unbounded; waitForRoom() must report room immediately.
    EXPECT_TRUE(zero.waitForRoom(std::chrono::milliseconds(10)));
    EXPECT_TRUE(negative.waitForRoom(std::chrono::milliseconds(10)));
}

// GetStats() is allowed to run while clear()/restart() fold live indices into
// the relaxed atomic baselines and rewind the ring. Every cumulative *Total
// must stay monotonic across those folds, including under overwrite-oldest
// evictions (where poppedTotal subtracts live evictions).
TEST(SpscQueueTest, GetStatsStaysMonotonicAcrossConcurrentClearAndRestart) {
    SpscQueue<int> queue(4);
    queue.SetOverwriteOldest(true);

    std::atomic<bool> observerStarted{false};
    std::atomic<bool> done{false};
    std::atomic<bool> regressed{false};
    std::atomic<int> samples{0};

    std::thread observer([&]() {
        SpscQueue<int>::QueueStats prev = queue.GetStats();
        observerStarted.store(true, std::memory_order_release);
        while (!done.load(std::memory_order_acquire)) {
            const SpscQueue<int>::QueueStats cur = queue.GetStats();
            if (cur.pushedTotal < prev.pushedTotal ||
                cur.poppedTotal < prev.poppedTotal ||
                cur.evictedTotal < prev.evictedTotal ||
                cur.clearedTotal < prev.clearedTotal) {
                regressed.store(true, std::memory_order_relaxed);
            }
            prev = cur;
            samples.fetch_add(1, std::memory_order_relaxed);
        }
    });

    while (!observerStarted.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    constexpr int kRounds = 2000;
    for (int round = 0; round < kRounds; ++round) {
        // Push 6 items into a 4-slot overwrite-oldest ring: 2 evictions, 4 buffered.
        for (int i = 0; i < 6; ++i) {
            ASSERT_TRUE(queue.pushEvictOldest(round * 10 + i));
        }
        int out = 0;
        ASSERT_TRUE(queue.tryPop(out));
        ASSERT_TRUE(queue.tryPop(out));
        // Shutdown + clear folds 6 pushed, 2 delivered, 2 evicted, 2 cleared.
        queue.shutdown();
        queue.clear();
        queue.restart();
    }

    while (samples.load(std::memory_order_relaxed) < 10) {
        std::this_thread::yield();
    }
    done.store(true, std::memory_order_release);
    observer.join();

    EXPECT_FALSE(regressed.load(std::memory_order_relaxed))
        << "a cumulative counter went backwards across concurrent clear()/restart()";
    EXPECT_GT(samples.load(std::memory_order_relaxed), 0);
    const auto finalStats = queue.GetStats();
    EXPECT_EQ(finalStats.pushedTotal, static_cast<std::uint64_t>(kRounds * 6));
    EXPECT_EQ(finalStats.poppedTotal, static_cast<std::uint64_t>(kRounds * 2));
    EXPECT_EQ(finalStats.evictedTotal, static_cast<std::uint64_t>(kRounds * 2));
    EXPECT_EQ(finalStats.clearedTotal, static_cast<std::uint64_t>(kRounds * 2));
    EXPECT_EQ(finalStats.pushedTotal,
              finalStats.poppedTotal + finalStats.size + finalStats.evictedTotal + finalStats.clearedTotal);
}

// tryPush(..., &rejectedClosed) reports whether the refusal came from shutdown
// (already charged to closedPushRejectedTotal) or from a full ring (not charged
// to closedPushRejectedTotal), removing the TOCTOU window between tryPush() and
// a separate isShutdown() check.
TEST(SpscQueueTest, TryPushDistinguishesFullFromClosedAtomically) {
    SpscQueue<int> queue(1);
    ASSERT_TRUE(queue.push(1));

    bool rejectedClosed = true;
    EXPECT_FALSE(queue.tryPush(2, &rejectedClosed));
    EXPECT_FALSE(rejectedClosed) << "a full open ring must not report closed rejection";
    EXPECT_EQ(queue.GetStats().closedPushRejectedTotal, std::uint64_t(0));

    queue.shutdown();
    rejectedClosed = false;
    EXPECT_FALSE(queue.tryPush(3, &rejectedClosed));
    EXPECT_TRUE(rejectedClosed) << "a shut-down ring must report closed rejection";
    EXPECT_EQ(queue.GetStats().closedPushRejectedTotal, std::uint64_t(1));
}

}    // namespace

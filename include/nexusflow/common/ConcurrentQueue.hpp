#ifndef NEXUSFLOW_COMMON_CONCURRENT_QUEUE_HPP_
#define NEXUSFLOW_COMMON_CONCURRENT_QUEUE_HPP_

#include <nexusflow/common/Optional.hpp>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <queue>

/**
 * @class ConcurrentQueue
 * @brief A thread-safe, blocking queue for producer-consumer scenarios.
 *
 * This queue can be configured as bounded (with a fixed capacity) or unbounded.
 * It uses condition variables to block producing threads when the queue is full
 * and consuming threads when the queue is empty, preventing busy-waiting.
 *
 * @tparam T The type of elements stored in the queue.
 */
template <typename T>
class ConcurrentQueue {
public:
    /**
     * @brief Constructs a ConcurrentQueue.
     * @param capacity The maximum capacity of the queue. A value of -1 (default)
     *                 indicates an unbounded queue.
     */
    explicit ConcurrentQueue(int capacity = -1) : m_capacity(capacity), m_shutdown(false) {}

    /**
     * @brief Snapshot of the queue size and its lifetime counters.
     * @details Each counter answers one objective fact, so the edge layer can
     * derive its own totals without a second, duplicated counter:
     * `evictedTotal` is what the drop-oldest policy removed, and
     * `closedPushRejectedTotal` is a push refused because the queue was shut
     * down. Whether a shutdown refusal counts as a runtime drop or as a
     * shutdown discard is a pipeline question, not a queue one.
     */
    struct QueueStats {
        std::size_t size = 0;
        std::size_t capacity = 0; // 0 means unbounded
        /// Deepest backlog seen since the last reset (a water mark).
        std::size_t maxSize = 0;
        /// Items pushed into the queue (cumulative count).
        std::uint64_t pushedTotal = 0;
        /// Items popped out of the queue (cumulative count).
        std::uint64_t poppedTotal = 0;
        /// Items evicted by pushEvictOldest() (the kDropOldest policy).
        std::uint64_t evictedTotal = 0;
        /// Pushes refused because the queue was already shut down.
        std::uint64_t closedPushRejectedTotal = 0;
        /// Items clear()/restart() destroyed, including a previous run's backlog.
        std::uint64_t clearedTotal = 0;
    };

    /**
     * @brief Returns a consistent snapshot, sampled under the queue lock.
     */
    QueueStats GetStats() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        QueueStats counters;
        counters.size = m_queue.size();
        counters.capacity = m_capacity < 0 ? 0 : static_cast<std::size_t>(m_capacity);
        counters.maxSize = m_maxSize;
        counters.pushedTotal = m_pushedTotal;
        counters.poppedTotal = m_poppedTotal;
        counters.evictedTotal = m_evictedTotal;
        counters.closedPushRejectedTotal = m_closedPushRejectedTotal;
        counters.clearedTotal = m_clearedTotal;
        return counters;
    }

    /**
     * @brief Destroys whatever is still buffered, counting it as cleared.
     * @details Only safe while no thread is using the queue: Pipeline::Stop()
     * calls it once every worker has been joined. Shutdown keeps buffered
     * messages until this clear; the shut-down state is left alone, so this
     * throws the backlog away without reopening the queue.
     *
     * The destroyed items are charged to clearedTotal and to neither m_pushed
     * nor m_popped, which is what keeps
     * pushed == popped + size + evicted + cleared true across any number of clears.
     */
    void clear() {
        std::lock_guard<std::mutex> lock(m_mutex);
        DiscardBufferedLocked();
    }

    /**
     * @brief Forgets the deepest backlog seen so far.
     * @details Only the water mark restarts; pushed/popped keep growing so two
     * snapshots are still subtractable.
     */
    void resetHighWaterMark() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_maxSize = m_queue.size();
    }

    // Disable copy and move semantics to ensure a single owner.
    ConcurrentQueue(const ConcurrentQueue&) = delete;
    ConcurrentQueue& operator=(const ConcurrentQueue&) = delete;

    /**
     * @brief Pushes an item into the queue (blocking).
     * If the queue is bounded and full, this call will block until space becomes available
     * or the queue is shut down.
     * @param item The item to be pushed (rvalue reference for move semantics).
     * @return true if the item was successfully pushed, false if the queue has been shut down.
     */
    bool push(T&& item) {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_condNotFull.wait(lock, [this] { return m_shutdown || !isFull(); });

        if (m_shutdown) {
            ++m_closedPushRejectedTotal;
            return false;
        }

        PushLocked(std::move(item));
        return true;
    }

    /**
     * @brief Pushes an item into the queue (lvalue reference overload).
     */
    bool push(const T& item) {
        T temp = item;
        return push(std::move(temp));
    }

    /**
     * @brief Tries to push an item, waiting up to a specified timeout.
     * @param item The item to push.
     * @param timeout The maximum duration to wait.
     * @return true if pushed, false if timed out or shutdown.
     */
    template <class Rep, class Per>
    bool pushFor(T&& item, const std::chrono::duration<Rep, Per>& timeout) {
        std::unique_lock<std::mutex> lock(m_mutex);
        if (!m_condNotFull.wait_for(lock, timeout, [this] { return m_shutdown || !isFull(); })) {
            // wait_for returned false, meaning it timed out.
            return false;
        }
        if (m_shutdown) {
            ++m_closedPushRejectedTotal;
            return false;
        }
        PushLocked(std::move(item));
        return true;
    }

    template <class Rep, class Per>
    bool pushFor(const T& item, const std::chrono::duration<Rep, Per>& timeout) {
        return pushFor(T(item), timeout);
    }

    /**
     * @brief Tries to push an item into the queue without blocking.
     * If the queue is bounded and currently full, this method will return immediately
     * with false instead of waiting for space.
     * @param item The item to be pushed (rvalue reference for move semantics).
     * @param rejectedClosed Optional output set to true if and only if this call
     *        was refused because the queue was shut down (and therefore charged
     *        to closedPushRejectedTotal). Always cleared on entry so a full-queue
     *        refusal leaves it false without a separate isShutdown() race.
     * @return true if the item was successfully pushed, false if the queue was full or has been shut down.
     */
    bool tryPush(T&& item, bool* rejectedClosed = nullptr) {
        if (rejectedClosed != nullptr) {
            *rejectedClosed = false;
        }
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_shutdown) {
            ++m_closedPushRejectedTotal;
            if (rejectedClosed != nullptr) {
                *rejectedClosed = true;
            }
            return false;
        }
        if (isFull()) {
            // A full queue is a policy refusal, and the policy layer counts it.
            return false;
        }

        PushLocked(std::move(item));
        return true;
    }

    /**
     * @brief Tries to push an item into the queue without blocking (lvalue reference overload).
     */
    bool tryPush(const T& item, bool* rejectedClosed = nullptr) {
        T temp = item;
        return tryPush(std::move(temp), rejectedClosed);
    }

    /**
     * @brief Pushes an item, evicting the oldest buffered one when full.
     *
     * @details The evicted item is charged to evictedTotal and to neither
     * index, so pushed == popped + size + evicted + cleared stays exact. Used by
     * the drop-oldest policy when an edge falls back to this queue (an unbounded
     * fallback is never full, so it simply pushes).
     */
    bool pushEvictOldest(T&& item) {
        std::unique_lock<std::mutex> lock(m_mutex);
        if (m_shutdown) {
            ++m_closedPushRejectedTotal;
            return false;
        }
        if (isFull()) {
            ++m_evictedTotal;
            m_queue.pop();
        }
        PushLocked(std::move(item));
        return true;
    }

    bool pushEvictOldest(const T& item) {
        T temp = item;
        return pushEvictOldest(std::move(temp));
    }

    /**
     * @brief Tries to pop an item, waiting up to a specified timeout.
     * @param itemRef Reference to store the popped item.
     * @param timeout The maximum duration to wait.
     * @return true if popped, false if timed out or shutdown.
     */
    template <class Rep, class Per>
    bool waitAndPopFor(T& itemRef, const std::chrono::duration<Rep, Per>& timeout) {
        std::unique_lock<std::mutex> lock(m_mutex);
        if (!m_condNotEmpty.wait_for(lock, timeout, [this] { return m_shutdown || !m_queue.empty(); })) {
            // wait_for returned false, meaning it timed out.
            return false;
        }
        // Shutdown rejects new consumption even when a backlog remains; the
        // backlog stays for the owner to clear() after workers have exited.
        if (m_shutdown) return false;
        itemRef = PopLocked();
        return true;
    }

    /**
     * @brief Tries to pop an item, waiting until @p deadline.
     * @param itemRef Reference to store the popped item.
     * @param deadline The steady_clock time point to wait until.
     * @return true if popped, false if @p deadline expired or queue is shut down.
     */
    bool PopUntil(T& itemRef, const std::chrono::steady_clock::time_point& deadline) {
        std::unique_lock<std::mutex> lock(m_mutex);
        if (!m_condNotEmpty.wait_until(lock, deadline, [this] { return m_shutdown || !m_queue.empty(); })) {
            return false;
        }
        // Shutdown rejects new consumption even when a backlog remains; the
        // backlog stays for the owner to clear() after workers have exited.
        if (m_shutdown) {
            return false;
        }
        itemRef = PopLocked();
        return true;
    }

    /**
     * @brief Waits for and pops an item from the queue (blocking).
     * If the queue is empty, this call will block until an item becomes available
     * or the queue is shut down.
     * @param itemRef A reference to store the popped item.
     * @return true if an item was successfully popped, false once the queue is
     * shut down (backlog is not consumed after shutdown).
     */
    bool waitAndPop(T& itemRef) {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_condNotEmpty.wait(lock, [this] { return m_shutdown || !m_queue.empty(); });

        if (m_shutdown) {
            return false;
        }

        itemRef = PopLocked();
        return true;
    }

    /**
     * @brief Tries to pop an item from the queue without blocking.
     * @return An Optional holding the item if the queue was not empty,
     *         otherwise nullOpt.
     */
    nexusflow::Optional<T> tryPop() {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_shutdown || m_queue.empty()) {
            return nexusflow::nullOpt;
        }
        return PopLocked();
    }

    /**
     * @brief Tries to pop an item from the queue without blocking.
     * @param itemRef Reference to store the popped item (rvalue reference for move semantics).
     * @return true if an item was successfully popped, false if the queue was empty or has been shut down.
     */
    bool tryPop(T& itemRef) {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_shutdown || m_queue.empty()) {
            return false;
        }
        itemRef = PopLocked();
        return true;
    }

    /**
     * @brief Shuts down the queue.
     * This will wake up all waiting producer and consumer threads.
     */
    void shutdown() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_shutdown = true;
        m_condNotEmpty.notify_all();
        m_condNotFull.notify_all();
    }

    /**
     * @brief Reopens a shut-down queue, discarding anything still buffered.
     * Only safe while no thread is using the queue.
     */
    void restart() {
        std::lock_guard<std::mutex> lock(m_mutex);
        DiscardBufferedLocked();
        m_shutdown = false;
    }

    /**
     * @brief Checks if the queue is currently empty.
     */
    bool isEmpty() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_queue.empty();
    }

    /**
     * @brief True once shutdown() was called; no further pushes are accepted.
     */
    bool isShutdown() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_shutdown;
    }

    /**
     * @brief Returns the current number of items in the queue.
     */
    std::size_t getSize() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_queue.size();
    }

private:
    /**
     * @brief Checks if the queue is full. Must be called while holding the lock.
     */
    bool isFull() const {
        if (m_capacity == -1) {
            return false;
        }
        return m_queue.size() >= static_cast<std::size_t>(m_capacity);
    }

    /**
     * @brief Pushes an item and updates the counters. Caller must hold m_mutex.
     */
    void PushLocked(T&& item) {
        m_queue.push(std::move(item));
        ++m_pushedTotal;
        if (m_queue.size() > m_maxSize) {
            m_maxSize = m_queue.size();
        }
        m_condNotEmpty.notify_one();
    }

    /**
     * @brief Pops an item and updates the counters. Caller must hold m_mutex.
     */
    T PopLocked() {
        T item = std::move(m_queue.front());
        m_queue.pop();
        ++m_poppedTotal;
        m_condNotFull.notify_one();
        return item;
    }

    /**
     * @brief Drops the buffered items and counts them as cleared.
     * Caller must hold m_mutex. Shared by clear() and restart().
     */
    void DiscardBufferedLocked() {
        m_clearedTotal += static_cast<std::uint64_t>(m_queue.size());
        std::queue<T> empty;
        m_queue.swap(empty);
    }

    mutable std::mutex m_mutex;
    std::condition_variable m_condNotEmpty;
    std::condition_variable m_condNotFull;
    std::queue<T> m_queue;
    std::uint64_t m_pushedTotal = 0;
    std::uint64_t m_poppedTotal = 0;
    /// Items pushEvictOldest() removed; kept apart from m_pushedTotal/m_poppedTotal
    /// so pushed == popped + size + evicted + cleared stays exact.
    std::uint64_t m_evictedTotal = 0;
    /// Pushes refused because the queue was shut down.
    std::uint64_t m_closedPushRejectedTotal = 0;
    /// Items clear()/restart() destroyed.
    std::uint64_t m_clearedTotal = 0;
    /// Deepest backlog seen since the last reset.
    std::size_t m_maxSize = 0;
    const int m_capacity;
    bool m_shutdown;
};

#endif // CONCURRENT_QUEUE_HPP
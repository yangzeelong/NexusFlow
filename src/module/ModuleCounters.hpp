#ifndef NEXUSFLOW_MODULE_MODULE_COUNTERS_HPP
#define NEXUSFLOW_MODULE_MODULE_COUNTERS_HPP

#include <atomic>
#include <cstdint>

namespace nexusflow {

/**
 * @class ModuleCounters
 * @brief The atomic counters and publication fences of one module runtime.
 *
 * The counters are a plain value object owned by ModuleRuntime. The execution
 * loop, the dispatcher's drop reports and snapshot readers all reach them
 * through the runtime facade; this type owns no thread, callback or queue.
 */
class ModuleCounters {
public:
    ModuleCounters() = default;
    ModuleCounters(const ModuleCounters&) = delete;
    ModuleCounters& operator=(const ModuleCounters&) = delete;

    std::uint64_t ProcessTotalCount() const {
        ObserveCounters();
        return m_processTotal.load(std::memory_order_relaxed);
    }

    std::uint64_t DroppedCount() const {
        ObserveCounters();
        return m_droppedCount.load(std::memory_order_relaxed);
    }

    std::uint64_t JoinExpiredCount() const {
        ObserveCounters();
        return m_joinExpiredCount.load(std::memory_order_relaxed);
    }

    std::uint64_t FailedCount() const {
        ObserveCounters();
        return m_failedCount.load(std::memory_order_relaxed);
    }

    /// False once a second thread recorded a drop or failure.
    bool CountersAreSingleWriter() const {
        return m_counterWriters.load(std::memory_order_acquire) == 1U;
    }

    /// Bumps the drop counter; the first call from another thread flips the
    /// single-writer diagnostic.
    void RecordDropped(std::uint64_t count = 1) {
        EnterMultiWriter();
        AddDropped(count);
    }

    void AddProcessCall() { m_processTotal.fetch_add(1, std::memory_order_relaxed); }
    void AddFailed() { m_failedCount.fetch_add(1, std::memory_order_relaxed); }
    void AddDropped(std::uint64_t count) { m_droppedCount.fetch_add(count, std::memory_order_relaxed); }
    void AddJoinExpired(std::uint64_t count) {
        m_joinExpiredCount.fetch_add(count, std::memory_order_relaxed);
    }

    /// Acquire-side bookend: every snapshot reader loads this first.
    void ObserveCounters() const { std::atomic_thread_fence(std::memory_order_acquire); }

    /// Release-side bookend: called once per loop iteration / publication point.
    void PublishCounters() const { std::atomic_thread_fence(std::memory_order_release); }

private:
    void EnterMultiWriter() {
        unsigned expected = 1U;
        (void)m_counterWriters.compare_exchange_strong(expected, 0U, std::memory_order_acq_rel,
                                                       std::memory_order_relaxed);
    }

    std::atomic<std::uint64_t> m_processTotal{0};
    std::atomic<std::uint64_t> m_droppedCount{0};
    /// Subset of m_droppedCount: join groups dropped after the timeout.
    std::atomic<std::uint64_t> m_joinExpiredCount{0};
    /// Subset of m_processTotal: calls that threw.
    std::atomic<std::uint64_t> m_failedCount{0};
    /// 1 while only the loop thread writes, 0 once a second thread reported a drop.
    std::atomic<unsigned> m_counterWriters{1};
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MODULE_COUNTERS_HPP

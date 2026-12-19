#include "core/ThreadPool.hpp"
#include "module/ModuleRuntime.hpp"

#include <chrono>
#include <unordered_map>

#if defined(_MSC_VER)
#include <intrin.h>
#elif defined(__GNUC__) && (defined(__x86_64__) || defined(__i386__))
#include <immintrin.h>
#endif

namespace nexusflow {
namespace core {

ThreadPool::ThreadPool(std::size_t threadCount, ThreadPoolMapping mapping)
    : m_threadCount(threadCount == 0 ? 1 : threadCount),
      m_mapping(mapping),
      m_workers(threadCount == 0 ? 1 : threadCount) {}

ThreadPool::~ThreadPool() { StopAndJoin(); }

namespace {

/// RunStep() calls one module may run before its slot moves on. Small on
/// purpose: with several modules per thread the budget bounds how long a hot
/// module keeps the others of its slot waiting.
constexpr int kTurnBudget = 16;

/// Publish a slot's local stats deltas this often. The counters are diagnostic
/// only, so per-round locked RMWs are unnecessary; batches keep live snapshots
/// fresh without touching a shared cache line on every turn.
constexpr std::uint64_t kStatsPublishRounds = 64;

/// Spins the core without giving it away: see the blocked branch in Loop().
void Pause() {
#if defined(_MSC_VER)
    _mm_pause();
#elif defined(__GNUC__) && (defined(__x86_64__) || defined(__i386__))
    __builtin_ia32_pause();
#else
    std::this_thread::yield();
#endif
}

/// Backs off a slot that just found nothing to do: spin, then yield, then park.
///
/// Re-checking is nanoseconds, so spin first and only park once the slot has been
/// idle for a while. A parked slot is not woken by queue pushes - it re-checks on
/// the next system tick - so parking during a burst gap turns that gap into a
/// millisecond stall.
///
/// The ladder counts rounds, never microseconds. Windows rounds a sub-millisecond
/// sleep up to the system tick, so the old sleep_for(10 us)/sleep_for(50 us) steps
/// were 1.9 ms parks with timeBeginPeriod(1) in effect and 15.6 ms without it
/// (measured), which cost about 35% of the pooled throughput on a 4-module linear
/// pipeline.
class IdleBackoff {
public:
    /// Called when the slot did some work again.
    void Reset() { m_rounds = 0; }

    /// One backoff step for a slot that found nothing to do.
    void Wait() {
        if (m_rounds < kSpinRounds) {
            ++m_rounds;
            Pause();
            return;
        }
        if (m_rounds < kSpinRounds + kYieldRounds) {
            ++m_rounds;
            std::this_thread::yield();
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

private:
    static const unsigned kSpinRounds = 4096;
    /// Yielding is a scheduler round trip, so a slot that keeps finding nothing
    /// parks after a short yield phase instead of burning thousands of them.
    static const unsigned kYieldRounds = 64;
    unsigned m_rounds = 0;
};

}  // namespace

void ThreadPool::AddWorker(const std::shared_ptr<ModuleRuntime>& worker) {
    if (!worker) {
        return;
    }
    m_registered.push_back(worker);
}

void ThreadPool::Start() {
    if (m_started.load(std::memory_order_acquire)) {
        return;
    }
    // Slots are assigned here because the contiguous mapping needs the final
    // module count, which is only known once every actor has registered.
    // Module i goes to slot i while there are at most m_threadCount modules
    // (one thread each); otherwise kContiguous (the default) blocks them as
    // (i * threadCount) / total and kRoundRobin deals them as i % threadCount.
    const std::size_t total = m_registered.size();
    for (std::size_t i = 0; i < total; ++i) {
        std::size_t slot = i;
        if (total > m_threadCount) {
            slot = m_mapping == ThreadPoolMapping::kRoundRobin ? i % m_threadCount
                                                               : (i * m_threadCount) / total;
        }
        m_workers[slot].push_back(m_registered[i]);
    }
    m_registered.clear();
    // An edge whose producer and consumer live on the same slot never crosses a
    // thread, so its queue can drop the publication barriers: plain stores are
    // enough when the only reader is the thread that wrote them.
    std::unordered_map<const MessageQueue*, std::size_t> consumerSlot;
    for (std::size_t slot = 0; slot < m_threadCount; ++slot) {
        for (auto& worker : m_workers[slot]) {
            for (auto& queue : worker->InputQueues()) {
                consumerSlot[queue.operator->()] = slot;
            }
        }
    }
    for (std::size_t slot = 0; slot < m_threadCount; ++slot) {
        for (auto& worker : m_workers[slot]) {
            if (worker->ExternalProducer()) {
                // The real producer is the thread calling Pipeline::Push(), so
                // this edge crosses threads and must keep its blocking push.
                continue;
            }
            for (auto& queue : worker->OutputQueues()) {
                const auto it = consumerSlot.find(queue.operator->());
                if (it != consumerSlot.end() && it->second == slot) {
                    queue->SetLocalMode(true);
                }
            }
        }
    }
    m_stop.store(false, std::memory_order_relaxed);
    for (std::size_t i = 0; i < m_threadCount; ++i) {
        m_threads.emplace_back([this, i]() { Loop(i); });
    }
    m_started.store(true, std::memory_order_release);
}

void ThreadPool::StopAndJoin() {
    m_stop.store(true, std::memory_order_release);
    for (auto& thread : m_threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    m_threads.clear();
    m_started.store(false, std::memory_order_release);
    for (auto& slot : m_workers) {
        slot.clear();
    }
    m_registered.clear();
}

ThreadPoolStats ThreadPool::Snapshot() const {
    ThreadPoolStats stats;
    stats.roundsTotal = m_rounds.load(std::memory_order_relaxed);
    stats.turnsTotal = m_turns.load(std::memory_order_relaxed);
    stats.blockedRoundsTotal = m_blockedRounds.load(std::memory_order_relaxed);
    stats.idleRoundsTotal = m_idleRounds.load(std::memory_order_relaxed);
    return stats;
}

void ThreadPool::Loop(std::size_t index) {
    std::vector<std::shared_ptr<ModuleRuntime>>& mine = m_workers[index];
    IdleBackoff idle;
    // A blocked slot normally unblocks within a few hundred cycles, so spin
    // first; only yield if the consumer appears preempted (e.g. SMT or full-core
    // saturation on Windows where spinning burns the entire quantum).
    static constexpr unsigned kBlockedSpinRounds = 4096;
    unsigned blockedStreak = 0;
    std::uint64_t rounds = 0;
    std::uint64_t turns = 0;
    std::uint64_t blockedRounds = 0;
    std::uint64_t idleRounds = 0;
    const auto publishStats = [&]() {
        if (rounds != 0) m_rounds.fetch_add(rounds, std::memory_order_relaxed);
        if (turns != 0) m_turns.fetch_add(turns, std::memory_order_relaxed);
        if (blockedRounds != 0) m_blockedRounds.fetch_add(blockedRounds, std::memory_order_relaxed);
        if (idleRounds != 0) m_idleRounds.fetch_add(idleRounds, std::memory_order_relaxed);
        rounds = 0;
        turns = 0;
        blockedRounds = 0;
        idleRounds = 0;
    };
    while (!m_stop.load(std::memory_order_relaxed)) {
        if (rounds >= kStatsPublishRounds) {
            publishStats();
        }
        ++rounds;
        bool didWork = false;
        bool blocked = false;
        // Downstream first: a stage that shares this thread with the one feeding
        // it must hand its output on before upstream fills the edge again.
        for (auto it = mine.rbegin(); it != mine.rend(); ++it) {
            const std::shared_ptr<ModuleRuntime>& worker = *it;
            for (int turn = 0; turn < kTurnBudget; ++turn) {
                PoolStepResult step = worker->RunStep();
                blocked = blocked || step.blocked;
                if (!step.didWork) {
                    break;
                }
                didWork = true;
                ++turns;
            }
        }
        if (didWork) {
            idle.Reset();
            blockedStreak = 0;
            continue;
        }
        if (blocked) {
            ++blockedRounds;
            idle.Reset();
            // Spin first: a blocked slot normally unblocks within a few hundred
            // cycles once the consumer drains one slot. If it stays blocked for
            // thousands of rounds, the consumer is likely preempted on an
            // oversubscribed/SMT core, so yield the time slice instead of
            // starving it for a full OS quantum.
            if (blockedStreak < kBlockedSpinRounds) {
                ++blockedStreak;
                Pause();
            } else {
                std::this_thread::yield();
            }
            continue;
        }
        blockedStreak = 0;
        ++idleRounds;
        idle.Wait();
    }
    publishStats();
    // A worker whose actor is stopped by the pipeline is normally stepped one
    // last time and publishes its own exit; this covers a worker that was never
    // stepped again before the pool went away.
    for (auto& worker : mine) {
        worker->MarkExited();
    }
}

}  // namespace core
}  // namespace nexusflow

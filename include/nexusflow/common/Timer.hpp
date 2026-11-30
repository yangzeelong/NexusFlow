#ifndef NEXUSFLOW_COMMON_TIMER_HPP
#define NEXUSFLOW_COMMON_TIMER_HPP

#include <chrono>

namespace nexusflow {
namespace time {

/// Monotonic clock: readings never jump backwards when the wall clock is adjusted.
using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;

/// Current monotonic reading.
inline TimePoint Now() { return Clock::now(); }

/// Duration aliases for Timer::Elapsed<Duration>(): the integer forms truncate,
/// the *F forms keep fractional counts.
using Ns = std::chrono::nanoseconds;
using Us = std::chrono::microseconds;
using Ms = std::chrono::milliseconds;
using S = std::chrono::seconds;
using Min = std::chrono::minutes;
using H = std::chrono::hours;

using NsF = std::chrono::duration<double, std::nano>;
using UsF = std::chrono::duration<double, std::micro>;
using MsF = std::chrono::duration<double, std::milli>;
using SF = std::chrono::duration<double, std::ratio<1>>;
using MinF = std::chrono::duration<double, std::ratio<60>>;
using HF = std::chrono::duration<double, std::ratio<3600>>;

/**
 * @brief A small RAII timer: records its start and reports elapsed time in any unit.
 *
 *     time::Timer timer;
 *     DoWork();
 *     const std::uint64_t elapsedMs = timer.ElapsedCount<time::Ms>();
 *     const double elapsedUs = timer.ElapsedCount<time::UsF>();
 *
 * It stores only the start reading: every Elapsed*() call reads the clock again.
 * It does not own a thread or a scheduling timer; the profiling registry's timers
 * are a different thing (see MetricsCollector).
 */
class Timer {
public:
    Timer() : m_start(Clock::now()) {}

    /// Restarts from now, e.g. between repetitions.
    void Restart() { m_start = Clock::now(); }

    /// The reading taken at construction or the last Restart().
    TimePoint Start() const { return m_start; }

    /// Elapsed time since Start() as @p Duration (e.g. time::Us, time::MsF).
    /// Nothing is cached: each call reads the clock again.
    template <typename Duration>
    Duration Elapsed() const {
        return std::chrono::duration_cast<Duration>(Clock::now() - m_start);
    }

    /// Elapsed<Duration>().count(), i.e. the number in that unit.
    template <typename Duration>
    typename Duration::rep ElapsedCount() const {
        return Elapsed<Duration>().count();
    }

private:
    TimePoint m_start;
};

} // namespace time
} // namespace nexusflow

#endif // NEXUSFLOW_COMMON_TIMER_HPP

// Fixed-rate / burst pacing shared by the comparison harness. Kept free of the
// rest of common.hpp (and of C++17 features) so it can be unit-tested with an
// injected clock.

#pragma once

#include <chrono>
#include <cstdint>
#include <thread>

namespace cmp
{

struct PacingConfig
{
    int fps = 0;            ///< 0 = unpaced
    int burst = 0;          ///< 0 = no bursts
    int burstPeriodMs = 0;  ///< idle gap between bursts
};

inline std::uint64_t PacingNowNs()
{
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

inline void PacingSleepUs(double microseconds)
{
    if (microseconds > 0.0)
    {
        std::this_thread::sleep_for(std::chrono::duration<double, std::micro>(microseconds));
    }
}

/// The first `Wait()` anchors the schedule; later calls block until the next
/// frame is due. If the caller falls behind (slow start, backpressure), the
/// missed periods are dropped instead of replayed back-to-back.
class PacingCore
{
public:
    using NowFn = std::uint64_t (*)();
    using SleepFn = void (*)(double);

    explicit PacingCore(const PacingConfig& config, NowFn now = &PacingNowNs, SleepFn sleep = &PacingSleepUs)
        : m_config(config), m_now(now), m_sleep(sleep)
    {
    }

    void Wait()
    {
        if (m_config.fps > 0)
        {
            const std::uint64_t now = m_now();
            if (!m_anchored)
            {
                // Anchor on the first frame, not on construction: a slow start
                // must not leave a backlog of expired deadlines.
                m_startNs = now;
                m_anchored = true;
            }
            const std::uint64_t offset = static_cast<std::uint64_t>(m_seq * 1e9 / m_config.fps);
            const std::uint64_t due = m_startNs + offset;
            if (due > now)
            {
                m_sleep(static_cast<double>(due - now) / 1000.0);
            }
            else
            {
                // Behind schedule: drop the missed periods. The next frame is
                // then due one interval from now.
                m_startNs = now - offset;
            }
        }
        else if (m_config.burst > 0)
        {
            if (m_seq > 0 && m_config.burstPeriodMs > 0 &&
                m_seq % static_cast<std::uint64_t>(m_config.burst) == 0)
            {
                m_sleep(static_cast<double>(m_config.burstPeriodMs) * 1000.0);
                m_startNs = m_now();
            }
        }
        ++m_seq;
    }

private:
    PacingConfig m_config;
    NowFn m_now;
    SleepFn m_sleep;
    std::uint64_t m_startNs = 0;
    bool m_anchored = false;
    std::uint64_t m_seq = 0;
};

} // namespace cmp

#include <nexusflow/Message.hpp>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#elif defined(__linux__)
#include <time.h>
#else
#include <chrono>
#endif

namespace nexusflow {

uint64_t Message::GetCurrentTimestamp() {
    // Read the clock per message. A previous per-thread cache refreshed every
    // 64 messages, which let a message created after an idle period (or at a
    // low frame rate) carry a stale creation time -- at 60 FPS the cache
    // spanned about one second.
    //
    // This is a wall clock (UTC), not a monotonic clock: it is meant to record
    // creation time, not to measure elapsed intervals. The coarse variants are
    // chosen for cost on the hot path; their resolution is system-dependent
    // (on Windows it follows the system time update interval, which is not a
    // fixed 15.6 ms and may be configured per machine).
#if defined(_WIN32)
    FILETIME fileTime;
    GetSystemTimeAsFileTime(&fileTime);
    ULARGE_INTEGER ticks;
    ticks.LowPart = fileTime.dwLowDateTime;
    ticks.HighPart = fileTime.dwHighDateTime;
    // 100 ns units since 1601-01-01; drop the 1970 epoch offset, then to ms.
    return static_cast<uint64_t>((ticks.QuadPart - 116444736000000000ULL) / 10000ULL);
#elif defined(__linux__)
    timespec now;
    clock_gettime(CLOCK_REALTIME_COARSE, &now);
    return static_cast<uint64_t>(now.tv_sec) * 1000ULL +
           static_cast<uint64_t>(now.tv_nsec) / 1000000ULL;
#else
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count());
#endif
}

}  // namespace nexusflow

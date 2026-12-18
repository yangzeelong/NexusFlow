// Shared measurement helpers for the cross-framework comparison.
//
// One message ("frame") is a 64-byte record carrying a sequence number and the
// timestamp taken when it was produced. Every implementation runs the same
// chain: source -> `--stages` work stages (default 4) -> sink, each stage doing
// `--iters` rounds of the same integer work. Cases C1-C8 switch the shape:
// stage count, one slow stage, a video-sized payload, parallel branches, worker
// count, queue capacity, and a paced/bursty source (see CASES.md).
//
// Every program reports the same numbers: delivered frames / wall second,
// process CPU seconds (user+kernel), a sink-side latency histogram, and the
// whole-process resident set (end of run and peak).
//
// Not part of the library build: these are standalone programs with their own
// build scripts (`build_wsl.sh`, `build_win.bat`).

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <bbcore/cli/CommandParser.hpp>

#include "PacingCore.hpp"

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <mmsystem.h>
#pragma comment(lib, "winmm.lib")
#include <psapi.h>
#pragma comment(lib, "psapi.lib")
#else
#include <sys/resource.h>
#endif

namespace cmp
{

using Clock = std::chrono::steady_clock;

/// Windows rounds a sleep up to the current timer tick (15.6 ms by default),
/// while the NexusFlow harness raises it to 1 ms for its lifetime. Without the
/// same guard a 2 ms slow stage means 15.6 ms here and the two are not
/// comparable.
class TimerResolutionGuard
{
public:
    TimerResolutionGuard()
    {
#if defined(_WIN32)
        timeBeginPeriod(1);
#endif
    }
    ~TimerResolutionGuard()
    {
#if defined(_WIN32)
        timeEndPeriod(1);
#endif
    }
    TimerResolutionGuard(const TimerResolutionGuard&) = delete;
    TimerResolutionGuard& operator=(const TimerResolutionGuard&) = delete;
};

inline std::uint64_t NowNs()
{
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

/// Process CPU seconds (user + kernel), the same quantity `pipeline_benchmark` reports.
inline double CpuSeconds()
{
#if defined(_WIN32)
    FILETIME created{};
    FILETIME exited{};
    FILETIME kernel{};
    FILETIME user{};
    if (!GetProcessTimes(GetCurrentProcess(), &created, &exited, &kernel, &user))
    {
        return 0.0;
    }
    auto toSeconds = [](const FILETIME& t) {
        const std::uint64_t ticks = (static_cast<std::uint64_t>(t.dwHighDateTime) << 32) | t.dwLowDateTime;
        return static_cast<double>(ticks) * 1e-7;  // 100 ns ticks
    };
    return toSeconds(kernel) + toSeconds(user);
#else
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0)
    {
        return 0.0;
    }
    return static_cast<double>(usage.ru_utime.tv_sec) + static_cast<double>(usage.ru_stime.tv_sec) +
           1e-6 * (static_cast<double>(usage.ru_utime.tv_usec) + static_cast<double>(usage.ru_stime.tv_usec));
#endif
}

/// One message. 64 bytes, so an implementation that copies it pays the same cost.
/// `payload[1]`, when non-zero, is a `cmp::Payload*` (C3 media cases); the sink
/// releases it. Keeping the pointer inside the 64-byte record means the core
/// cases keep exactly the frame they were measured with.
struct Frame
{
    std::uint64_t seq = 0;
    std::uint64_t stampNs = 0;
    std::uint64_t payload[6] = {0, 0, 0, 0, 0, 0};
};

/// A media-sized buffer handed from stage to stage by pointer, the way a real
/// video pipeline moves frames (shared handle, no per-hop pixel copy).
struct Payload
{
    std::size_t bytes = 0;
    std::vector<std::uint8_t> data;
};

constexpr std::size_t kPayloadIndex = 1;

inline std::size_t PayloadBytesFor(const std::string& name)
{
    // Exact bytes, so the names cannot drift between documents. "2k" here is
    // QHD (2560x1440), the same definition benchmarks/harness/BenchmarkNodes.hpp uses
    // for `--payload 2k-rgb|2k-yuv420`; 1080p is 1920x1080; yuv420p is 1.5
    // bytes/pixel, rgb24 is 3.
    if (name == "yuv420-1080p")
    {
        return 1920u * 1080u * 3u / 2u;  // 3,110,400
    }
    if (name == "rgb24-1080p")
    {
        return 1920u * 1080u * 3u;  // 6,220,800
    }
    if (name == "yuv420-2k" || name == "yuv420-qhd")
    {
        return 2560u * 1440u * 3u / 2u;  // 5,529,600
    }
    if (name == "rgb24-2k" || name == "rgb24-qhd")
    {
        return 2560u * 1440u * 3u;  // 11,059,200
    }
    return 0;
}

/// Deliberately the same arithmetic as NexusFlow's Compute workload
/// (benchmarks/harness/BenchmarkNodes.hpp, RunCompute): a serial sin/cos chain per
/// stage. Keeping the arithmetic identical is what lets "500 iterations" mean
/// the same thing in all three frameworks.
inline std::uint64_t Work(std::uint64_t seed, int iterations)
{
    double value = static_cast<double>(seed % 97u) * 0.01;
    for (int i = 0; i < iterations; ++i)
    {
        const double x = static_cast<double>(i) * 0.001;
        value += std::sin(x) * std::cos(x);
    }
    std::uint64_t bits = 0;
    std::memcpy(&bits, &value, sizeof(bits));
    return bits;
}

inline Frame MakeFrame(std::uint64_t seq, std::size_t payloadBytes = 0)
{
    Frame f;
    f.seq = seq;
    f.stampNs = NowNs();
    f.payload[0] = Work(seq, 4);
    if (payloadBytes > 0)
    {
        Payload* buffer = new Payload;
        buffer->bytes = payloadBytes;
        buffer->data.assign(payloadBytes, static_cast<std::uint8_t>(0x5a));
        f.payload[kPayloadIndex] = reinterpret_cast<std::uint64_t>(buffer);
    }
    return f;
}

inline void ReleasePayload(Frame& frame)
{
    if (frame.payload[kPayloadIndex] != 0)
    {
        delete reinterpret_cast<Payload*>(frame.payload[kPayloadIndex]);
        frame.payload[kPayloadIndex] = 0;
    }
}

inline void SleepUs(double microseconds)
{
    if (microseconds > 0.0)
    {
        std::this_thread::sleep_for(std::chrono::duration<double, std::micro>(microseconds));
    }
}

/// 1 µs buckets up to 100 ms; enough for latency work and cheap to fill under load.
class LatencyHistogram
{
public:
    static constexpr std::size_t kBuckets = 100000;

    void Add(std::uint64_t ns)
    {
        std::size_t idx = static_cast<std::size_t>(ns / 1000);
        if (idx >= kBuckets)
        {
            idx = kBuckets - 1;
        }
        ++m_buckets[idx];
        ++m_count;
    }

    std::uint64_t Percentile(double p) const
    {
        if (m_count == 0)
        {
            return 0;
        }
        const std::uint64_t target = static_cast<std::uint64_t>(p * static_cast<double>(m_count - 1));
        std::uint64_t seen = 0;
        for (std::size_t i = 0; i < kBuckets; ++i)
        {
            seen += m_buckets[i];
            if (seen > target)
            {
                return static_cast<std::uint64_t>(i) * 1000;  // bucket -> ns
            }
        }
        return 0;
    }

    std::uint64_t Count() const { return m_count; }

    void Reset()
    {
        std::fill(m_buckets.begin(), m_buckets.end(), 0);
        m_count = 0;
    }

private:
    std::vector<std::uint64_t> m_buckets = std::vector<std::uint64_t>(kBuckets, 0);
    std::uint64_t m_count = 0;
};

struct Options
{
    int workers = 4;            ///< concurrency: threads (TBB arena, Taskflow) / pool size
    std::size_t capacity = 64;  ///< per-edge queue capacity (0 = implementation default)
    double seconds = 5.0;       ///< measured window
    int warmupMs = 1000;        ///< unmeasured run-in before the window opens
    int iters = 500;            ///< integer work per message per stage
    int cpus = 0;               ///< pin to the first N logical CPUs (0 = leave it alone)
    int slowMs = 0;             ///< extra sleep in every work stage, to make the consumer slower than the source
    int stages = 4;             ///< processing stages between source and sink (C1)
    int slowStage = -1;         ///< 0-based stage that also sleeps (C2); -1 = none (same index as pipeline_benchmark)
    double slowUs = 0.0;        ///< that stage's extra sleep in microseconds (C2)
    std::size_t payloadBytes = 0;  ///< C3: bytes of pixel buffer per frame (0 = 64-byte frame)
    std::string payload;        ///< C3 name: yuv420-1080p | rgb24-1080p | yuv420-2k | rgb24-2k
    int fps = 0;                ///< C7: paced source, 0 = as fast as the pipeline accepts
    int burst = 0;              ///< C8: frames per burst, 0 = off
    int burstPeriodMs = 0;      ///< C8: idle gap between bursts
    int branches = 0;           ///< C4: parallel branches, 0 = linear chain
    std::string label;
};

/// Test seam for the C2 slow-stage policy. Counts applied delays and records
/// which stage indices applied them, so the C4 runtime test can observe the
/// selected branch worker without comparing wall-clock timings.
inline std::atomic<unsigned long long>& SlowStageDelayHits()
{
    static std::atomic<unsigned long long> hits{0};
    return hits;
}

inline std::atomic<unsigned long long>& SlowStageDelayMask()
{
    static std::atomic<unsigned long long> mask{0};
    return mask;
}

/// Applies the C2 delay policy to one stage and records it for SlowStageDelayHits().
inline void ApplyStageDelay(const Options& opt, int stage)
{
    const bool matched = opt.slowStage == stage && opt.slowUs > 0.0;
    const bool every = opt.slowStage < 0 && opt.slowMs > 0;
    if (matched)
    {
        SleepUs(opt.slowUs);
    }
    if (every)
    {
        SleepUs(static_cast<double>(opt.slowMs) * 1000.0);
    }
#if defined(NEXUSFLOW_CMP_TRACE)
    // Test-only: compiled out of normal benchmark targets so the counters
    // cannot bias the comparison.
    if (!matched && !every)
    {
        return;
    }
    SlowStageDelayHits().fetch_add(1, std::memory_order_relaxed);
    if (stage >= 0 && stage < 64)
    {
        SlowStageDelayMask().fetch_or(1ull << stage, std::memory_order_relaxed);
    }
#else
    (void)stage;
#endif
}

/// Source pacing for the C7 (fixed rate) and C8 (burst) cases. The first
/// `Wait()` anchors the schedule; `Wait()` blocks until the next frame is due.
class SourcePacer
{
public:
    explicit SourcePacer(const Options& opt)
        : m_core(PacingConfig{opt.fps, opt.burst, opt.burstPeriodMs})
    {
    }

    void Wait() { m_core.Wait(); }

private:
    PacingCore m_core;
};

/// Pin the process to the first N logical CPUs, the same mask `pipeline_benchmark --cpus` uses.
inline void PinToLogicalCpus(int count)
{
    if (count <= 0)
    {
        return;
    }
#if defined(_WIN32)
    const DWORD_PTR mask = count >= 64 ? ~static_cast<DWORD_PTR>(0) : ((static_cast<DWORD_PTR>(1) << count) - 1);
    SetProcessAffinityMask(GetCurrentProcess(), mask);
#else
    cpu_set_t set;
    CPU_ZERO(&set);
    for (int i = 0; i < count && i < CPU_SETSIZE; ++i)
    {
        CPU_SET(i, &set);
    }
    sched_setaffinity(0, sizeof(set), &set);
#endif
}

inline Options ParseOptions(int argc, char** argv)
{
    bbcore::CommandParser parser("comparison", "NexusFlow cross-framework comparison");
    parser.addArgument<int>("--workers").defaultValue(4).help("concurrency: threads / pool size");
    parser.addArgument<std::size_t>("--capacity").defaultValue(64).help("per-edge queue capacity (0 = implementation default; see CASES.md)");
    parser.addArgument<double>("--seconds").defaultValue(5.0).help("measured window");
    parser.addArgument<int>("--warmup-ms").defaultValue(1000).help("unmeasured run-in before the window opens");
    parser.addArgument<int>("--iters").defaultValue(500).help("integer work per message per stage");
    parser.addArgument<int>("--cpus").defaultValue(0).help("pin to the first N logical CPUs (0 = no pinning)");
    parser.addArgument<int>("--slow-ms").defaultValue(0).help("extra sleep in every work stage");
    parser.addArgument<int>("--stages").defaultValue(4).help("processing stages between source and sink");
    parser.addArgument<int>("--slow-stage").defaultValue(-1).help("0-based stage that also sleeps (-1 = none)");
    parser.addArgument<double>("--slow-us").defaultValue(0.0).help("that stage's extra sleep in microseconds");
    parser.addArgument<std::string>("--payload")
        .defaultValue("")
        .help("yuv420-1080p | rgb24-1080p | yuv420-2k | rgb24-2k");
    parser.addArgument<int>("--fps").defaultValue(0).help("source pacing: frames per second (0 = unpaced)");
    parser.addArgument<int>("--burst").defaultValue(0).help("source pacing: frames per burst (0 = off)");
    parser.addArgument<int>("--period-ms").defaultValue(0).help("source pacing: idle gap between bursts, ms");
    parser.addArgument<int>("--branches").defaultValue(0).help("parallel branches (0 = linear chain)");
    parser.addArgument<std::string>("--label").defaultValue("").help("tag written into every CSV row");

    auto parsed = parser.parseArgs(argc, argv);
    if (parsed.isErr())
    {
        std::fprintf(stderr, "%s\ntry --help\n", parsed.error().c_str());
        std::exit(1);
    }
    bbcore::CommandArgs& values = parsed.value();
    if (values.helpRequested())
    {
        std::cout << parser.help();
        std::exit(0);
    }

    Options opt;
    opt.workers = values.get<int>("workers");
    opt.capacity = values.get<std::size_t>("capacity");
    opt.seconds = values.get<double>("seconds");
    opt.warmupMs = values.get<int>("warmup-ms");
    opt.iters = values.get<int>("iters");
    opt.cpus = values.get<int>("cpus");
    opt.slowMs = values.get<int>("slow-ms");
    opt.stages = values.get<int>("stages");
    opt.slowStage = values.get<int>("slow-stage");
    opt.slowUs = values.get<double>("slow-us");
    opt.fps = values.get<int>("fps");
    opt.burst = values.get<int>("burst");
    opt.burstPeriodMs = values.get<int>("period-ms");
    opt.branches = values.get<int>("branches");
    opt.label = values.get<std::string>("label");
    opt.payload = values.get<std::string>("payload");
    if (opt.stages <= 0)
    {
        std::fprintf(stderr, "--stages must be positive\n");
        std::exit(1);
    }
    if (opt.workers <= 0)
    {
        std::fprintf(stderr, "--workers must be positive\n");
        std::exit(1);
    }
    if (opt.warmupMs < 0)
    {
        std::fprintf(stderr, "--warmup-ms expects a non-negative duration\n");
        std::exit(1);
    }
    if (!std::isfinite(opt.seconds) || opt.seconds <= 0.0)
    {
        std::fprintf(stderr, "--seconds must be a finite, positive duration\n");
        std::exit(1);
    }
    if (opt.iters < 0)
    {
        std::fprintf(stderr, "--iters expects a non-negative count\n");
        std::exit(1);
    }
    if (opt.slowMs < 0)
    {
        std::fprintf(stderr, "--slow-ms expects a non-negative delay\n");
        std::exit(1);
    }
    if (opt.branches < 0)
    {
        std::fprintf(stderr, "--branches expects a non-negative count (0 = linear chain)\n");
        std::exit(1);
    }
    if (opt.fps < 0)
    {
        std::fprintf(stderr, "--fps expects a non-negative rate (0 = unpaced)\n");
        std::exit(1);
    }
    if (opt.burst < 0)
    {
        std::fprintf(stderr, "--burst expects a non-negative frame count (0 = off)\n");
        std::exit(1);
    }
    if (opt.fps > 0 && opt.burst > 0)
    {
        std::fprintf(stderr, "--fps and --burst are mutually exclusive\n");
        std::exit(1);
    }
    if (opt.burst > 0 && opt.burstPeriodMs <= 0)
    {
        std::fprintf(stderr, "--burst requires a positive --period-ms\n");
        std::exit(1);
    }
    const int slowStageLimit = opt.branches > 0 ? opt.branches : opt.stages;
    if (opt.slowStage < -1 || opt.slowStage >= slowStageLimit)
    {
        std::fprintf(stderr, "--slow-stage must be -1 or in [0, %d)\n", slowStageLimit);
        std::exit(1);
    }
    if (opt.slowUs < 0)
    {
        std::fprintf(stderr, "--slow-us expects a non-negative delay in microseconds\n");
        std::exit(1);
    }
    if (opt.slowUs > 0 && opt.slowStage < 0)
    {
        std::fprintf(stderr, "--slow-us requires --slow-stage\n");
        std::exit(1);
    }
    if (!opt.payload.empty())
    {
        opt.payloadBytes = PayloadBytesFor(opt.payload);
        if (opt.payloadBytes == 0)
        {
            std::fprintf(stderr, "unknown payload '%s' (yuv420-1080p | rgb24-1080p | yuv420-2k | rgb24-2k)\n",
                         opt.payload.c_str());
            std::exit(1);
        }
    }
    return opt;
}

/// One CSV row per run, prefixed so a `grep '^cmp,'` collection stays simple.
/// Whole-process resident memory, so a framework that buffers without bound shows up in the CSV.
inline double ResidentMiB()
{
#if defined(_WIN32)
    PROCESS_MEMORY_COUNTERS counters{};
    if (GetProcessMemoryInfo(GetCurrentProcess(), &counters, sizeof(counters)) == 0)
    {
        return 0.0;
    }
    return static_cast<double>(counters.WorkingSetSize) / (1024.0 * 1024.0);
#else
    long pages = 0, resident = 0;
    if (std::FILE* statm = std::fopen("/proc/self/statm", "r"))
    {
        if (std::fscanf(statm, "%ld %ld", &pages, &resident) != 2)
        {
            resident = 0;
        }
        std::fclose(statm);
    }
    return static_cast<double>(resident) * 4096.0 / (1024.0 * 1024.0);
#endif
}

/// Samples the resident set every 50 ms and keeps the maximum, so a large
/// payload that only sits in the queues during the run is still visible after
/// everything has drained. The NexusFlow harness samples the same quantity.
class ResidentSampler
{
public:
    ResidentSampler()
        : m_thread([this]() {
            while (!m_stop.load(std::memory_order_relaxed))
            {
                const double now = ResidentMiB();
                double peak = m_peak.load(std::memory_order_relaxed);
                while (now > peak &&
                       !m_peak.compare_exchange_weak(peak, now, std::memory_order_relaxed))
                {
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        })
    {
    }

    ~ResidentSampler()
    {
        m_stop.store(true, std::memory_order_relaxed);
        m_thread.join();
    }

    ResidentSampler(const ResidentSampler&) = delete;
    ResidentSampler& operator=(const ResidentSampler&) = delete;

    double PeakMiB() const { return m_peak.load(std::memory_order_relaxed); }

private:
    std::atomic<bool> m_stop{false};
    std::atomic<double> m_peak{0.0};
    std::thread m_thread;
};

inline void PrintCsv(const char* impl, const Options& opt, double wallSeconds, std::uint64_t delivered,
                     double cpuSeconds, const LatencyHistogram& histogram, double rssPeakMiB = -1.0)
{
    const double usPerFrame = delivered > 0 ? cpuSeconds * 1e6 / static_cast<double>(delivered) : 0.0;
    // Columns stay in the original order (results/*.csv rows from 2026-11-26);
    // the case coordinates were appended so older rows simply lack them.
    std::string label = opt.label.empty() ? "-" : opt.label;
    if (label.find_first_of(",\"\n\r") != std::string::npos)
    {
        std::string quoted = "\"";
        for (char ch : label)
        {
            if (ch == '"')
            {
                quoted += '"';
            }
            quoted += ch;
        }
        quoted += '"';
        label.swap(quoted);
    }
    std::printf("cmp,%s,%s,%d,%zu,%d,%.3f,%llu,%.3f,%.4f,%.2f,%.2f,%.2f,%d,%d,%.1f,%zu,%d,%d,%d,%d,%d\n", impl,
                label.c_str(), opt.workers, opt.capacity, opt.iters, wallSeconds,
                static_cast<unsigned long long>(delivered), cpuSeconds, usPerFrame,
                static_cast<double>(histogram.Percentile(0.50)) / 1000.0,
                static_cast<double>(histogram.Percentile(0.95)) / 1000.0,
                static_cast<double>(histogram.Percentile(0.99)) / 1000.0,
                opt.stages, opt.slowStage, opt.slowUs, opt.payloadBytes, opt.fps, opt.burst, opt.burstPeriodMs,
                opt.branches, opt.slowMs);
    const double rssNow = ResidentMiB();
    std::printf("rss,%.1f\n", rssNow);
    if (rssPeakMiB >= 0.0)
    {
        // The last sample can trail the final allocation (a lazily grown arena),
        // so the reported peak is never below the end-of-run value.
        std::printf("rsspeak,%.1f\n", rssPeakMiB > rssNow ? rssPeakMiB : rssNow);
    }
    std::fflush(stdout);
}

}  // namespace cmp

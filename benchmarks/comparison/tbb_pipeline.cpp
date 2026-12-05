// TBB `parallel_pipeline`: a thread-pipeline API, not a dataflow graph.
//
// One chain of filters: source -> `--stages` work stages -> sink. Every filter
// is serial_in_order, which is the same ordering the other implementations
// enforce, and `max_live_tokens` bounds how many frames are in flight. There is
// no queue node and no graph: the pipeline scheduler moves tokens between
// filters, so the cost per stage is the scheduler's, not a queue's.
//
// Case switches: --stages (C1, only 2/4/8/16), --slow-stage/--slow-us (C2),
// --payload (C3), --fps/--burst (C7/C8). C4 (--branches) is not offered here:
// parallel_pipeline has no fan-out/join, and a chain is the only shape it runs.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <string>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#endif

#include "common.hpp"
#include <tbb/global_control.h>
#include <tbb/tbb.h>

#if defined(TBB_INTERFACE_VERSION) && TBB_INTERFACE_VERSION >= 12000
#define CMP_SERIAL tbb::filter_mode::serial_in_order
#else
#define CMP_SERIAL tbb::filter::serial_in_order
#endif

namespace
{

/// One work stage: `--iters` rounds of the shared arithmetic and the optional
/// slow sleep. `index` is 0-based, the same numbering `pipeline_benchmark`
/// uses for `--slow-stage`.
struct StageBody
{
    const cmp::Options* opt;
    int index;

    cmp::Frame operator()(const cmp::Frame& in) const
    {
        cmp::Frame out = in;
        out.payload[0] = cmp::Work(out.seq, opt->iters);
        if (opt->slowStage == index)
        {
            cmp::SleepUs(opt->slowUs);
        }
        if (opt->slowStage < 0 && opt->slowMs > 0)
        {
            cmp::SleepUs(static_cast<double>(opt->slowMs) * 1000.0);
        }
        return out;
    }
};

#define CMP_STAGE(i) tbb::make_filter<cmp::Frame, cmp::Frame>(CMP_SERIAL, StageBody{&opt, (i)})

/// Shared state between the source filter (warm-up/window bookkeeping) and the
/// sink filter (delivery + latency). Both filters are serial_in_order, so no
/// member here is touched by two threads at once.
struct State
{
    const cmp::Options& opt;
    std::atomic<std::uint64_t> nextSeq{0};
    std::uint64_t windowStartNs = 0;
    std::uint64_t windowEndNs = 0;
    std::atomic<bool> measuring{false};
    std::atomic<double> cpuAtWindowStart{0.0};
    std::atomic<double> cpuAtWindowEnd{0.0};
    std::uint64_t delivered = 0;
    cmp::LatencyHistogram histogram;
    cmp::SourcePacer pacer;

    explicit State(const cmp::Options& options) : opt(options), pacer(options) {}

    cmp::Frame Produce(tbb::flow_control& fc)
    {
        const std::uint64_t now = cmp::NowNs();
        if (windowStartNs == 0)
        {
            // Warm-up frames are produced but not counted anywhere.
            if (now - m_processStartNs < static_cast<std::uint64_t>(opt.warmupMs) * 1000000ull)
            {
                pacer.Wait();
                return cmp::MakeFrame(nextSeq.fetch_add(1, std::memory_order_relaxed), opt.payloadBytes);
            }
            cpuAtWindowStart.store(cmp::CpuSeconds(), std::memory_order_relaxed);
            windowStartNs = now;
            measuring.store(true, std::memory_order_release);
        }
        if (now - windowStartNs >= static_cast<std::uint64_t>(opt.seconds * 1e9))
        {
            measuring.store(false, std::memory_order_release);
            windowEndNs = now;
            cpuAtWindowEnd.store(cmp::CpuSeconds(), std::memory_order_relaxed);
            fc.stop();
            return cmp::Frame{};
        }
        pacer.Wait();
        return cmp::MakeFrame(nextSeq.fetch_add(1, std::memory_order_relaxed), opt.payloadBytes);
    }

    void Consume(cmp::Frame& f)
    {
        if (measuring.load(std::memory_order_relaxed))
        {
            ++delivered;
            histogram.Add(cmp::NowNs() - f.stampNs);
        }
        cmp::ReleasePayload(f);
    }

    std::uint64_t m_processStartNs = cmp::NowNs();
};

}  // namespace

int main(int argc, char** argv)
{
    const cmp::Options opt = cmp::ParseOptions(argc, argv);
    if (opt.branches > 0)
    {
        std::fprintf(stderr, "tbb-pipeline: --branches is not supported (no fan-out/join); use raw/nexusflow\n");
        return 2;
    }
    if (opt.stages != 2 && opt.stages != 4 && opt.stages != 8 && opt.stages != 16)
    {
        std::fprintf(stderr, "tbb-pipeline: --stages must be 2, 4, 8 or 16 (the filter chain is compile-time)\n");
        return 2;
    }
    if (opt.cpus > 0)
    {
        cmp::PinToLogicalCpus(opt.cpus);
    }
    cmp::TimerResolutionGuard timerGuard;
    cmp::ResidentSampler sampler;

    // Same concurrency budget as the other implementations: without this the
    // arena defaults to every logical CPU, which is not the four-worker shape
    // this comparison is about.
    tbb::global_control parallelism(tbb::global_control::max_allowed_parallelism,
                                   static_cast<std::size_t>(opt.workers > 0 ? opt.workers : 1));

    // `--capacity` bounds how much work may be in flight, the same bound the
    // other implementations enforce on their queues; `--workers` only sets the
    // concurrency of the arena.
    const std::size_t tokens = opt.capacity == 0 ? 1024u : opt.capacity;

    State state(opt);
    auto src = tbb::make_filter<void, cmp::Frame>(CMP_SERIAL, [&state](tbb::flow_control& fc) { return state.Produce(fc); });
    auto sink = tbb::make_filter<cmp::Frame, void>(CMP_SERIAL, [&state](cmp::Frame f) { state.Consume(f); });

    // The filter chain has to be written out: `operator&` composes gobjects at
    // compile time, so the stage count is one of four literal chains.
    switch (opt.stages)
    {
    case 2:
        tbb::parallel_pipeline(tokens, src & CMP_STAGE(0) & CMP_STAGE(1) & sink);
        break;
    case 4:
        tbb::parallel_pipeline(tokens, src & CMP_STAGE(0) & CMP_STAGE(1) & CMP_STAGE(2) & CMP_STAGE(3) & sink);
        break;
    case 8:
        tbb::parallel_pipeline(tokens, src & CMP_STAGE(0) & CMP_STAGE(1) & CMP_STAGE(2) & CMP_STAGE(3) &
                                           CMP_STAGE(4) & CMP_STAGE(5) & CMP_STAGE(6) & CMP_STAGE(7) & sink);
        break;
    default:
        tbb::parallel_pipeline(tokens, src & CMP_STAGE(0) & CMP_STAGE(1) & CMP_STAGE(2) & CMP_STAGE(3) &
                                           CMP_STAGE(4) & CMP_STAGE(5) & CMP_STAGE(6) & CMP_STAGE(7) &
                                           CMP_STAGE(8) & CMP_STAGE(9) & CMP_STAGE(10) & CMP_STAGE(11) &
                                           CMP_STAGE(12) & CMP_STAGE(13) & CMP_STAGE(14) & CMP_STAGE(15) & sink);
        break;
    }

    const double wallSeconds = state.windowEndNs > state.windowStartNs
                                   ? static_cast<double>(state.windowEndNs - state.windowStartNs) / 1e9
                                   : 0.0;
    const double cpuSeconds = state.cpuAtWindowEnd.load(std::memory_order_relaxed) -
                              state.cpuAtWindowStart.load(std::memory_order_relaxed);
    cmp::PrintCsv("tbb-pipeline", opt, wallSeconds, state.delivered, cpuSeconds, state.histogram, sampler.PeakMiB());
    return 0;
}

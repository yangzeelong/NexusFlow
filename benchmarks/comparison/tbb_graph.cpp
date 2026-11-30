// TBB flow::graph implementation of the comparison chain.
//
// Graph: input_node -> [queue -> serial stage] x N -> sink
// Each stage is `serial` (one message at a time), so the chain buys concurrency
// from the stages only, exactly like NexusFlow's per-module-thread build.
//
// Note on fairness: TBB's queue_node is unbounded, so `--capacity` is enforced
// on the first edge with an in-flight counter (the standard TBB backpressure
// pattern). Everything downstream is bounded implicitly by upstream throughput.
//
// Case switches: --stages (C1), --slow-stage/--slow-us (C2), --payload (C3),
// --fps/--burst (C7/C8). C4 (--branches) is not offered here: a runtime-width
// join would need a fixed tbb::flow::join_node tuple, and the harness keeps one
// binary per framework.

#include <atomic>
#include <cstdio>
#include <memory>
#include <thread>
#include <vector>

#include <tbb/flow_graph.h>
#if defined(__has_include)
#if __has_include(<tbb/version.h>)
#include <tbb/version.h>
#endif
#endif
#include <tbb/global_control.h>

#include "common.hpp"

int main(int argc, char** argv)
{
    const cmp::Options opt = cmp::ParseOptions(argc, argv);
    if (opt.branches > 0)
    {
        std::fprintf(stderr, "tbb-flow: --branches is not supported (runtime-width join); use raw/taskflow/nexusflow\n");
        return 2;
    }
    const cmp::TimerResolutionGuard timerGuard;
    cmp::ResidentSampler sampler;
    cmp::PinToLogicalCpus(opt.cpus);

    const int stageCount = opt.stages < 1 ? 1 : opt.stages;
    std::atomic<bool> stop{false};
    std::atomic<bool> measuring{false};  // true only inside the measured window
    std::atomic<std::uint64_t> seq{0};
    std::atomic<std::uint64_t> delivered{0};
    std::atomic<std::int64_t> inFlight{0};  // produced minus consumed; bounds the chain
    cmp::LatencyHistogram histogram;

    tbb::global_control parallelism(tbb::global_control::max_allowed_parallelism,
                                   static_cast<std::size_t>(opt.workers));
    tbb::flow::graph graph;

    const std::size_t capacity = opt.capacity == 0 ? (1u << 20) : opt.capacity;

    // oneTBB 2021 renamed source_node to input_node; keep both buildable.
    // Backpressure: spin in the source until the chain has fewer than `capacity`
    // frames in flight (TBB's own queues are unbounded).
    cmp::SourcePacer pacer(opt);
#if defined(TBB_INTERFACE_VERSION) && TBB_INTERFACE_VERSION >= 12000
    tbb::flow::input_node<cmp::Frame> source(graph, [&](tbb::flow_control& fc) -> cmp::Frame {
        while (!stop.load(std::memory_order_relaxed) &&
               inFlight.load(std::memory_order_relaxed) >= static_cast<std::int64_t>(capacity))
        {
            std::this_thread::yield();
        }
        if (stop.load(std::memory_order_relaxed))
        {
            fc.stop();
            return cmp::Frame{};
        }
        pacer.Wait();
        inFlight.fetch_add(1, std::memory_order_relaxed);
        return cmp::MakeFrame(seq.fetch_add(1, std::memory_order_relaxed), opt.payloadBytes);
    });
#else
    tbb::flow::source_node<cmp::Frame> source(
        graph,
        [&](cmp::Frame& out) -> bool {
            if (stop.load(std::memory_order_relaxed))
            {
                return false;
            }
            while (!stop.load(std::memory_order_relaxed) &&
                   inFlight.load(std::memory_order_relaxed) >= static_cast<std::int64_t>(capacity))
            {
                std::this_thread::yield();
            }
            pacer.Wait();
            inFlight.fetch_add(1, std::memory_order_relaxed);
            out = cmp::MakeFrame(seq.fetch_add(1, std::memory_order_relaxed), opt.payloadBytes);
            return true;
        },
        false);
#endif

    using FrameNode = tbb::flow::function_node<cmp::Frame, cmp::Frame>;
    std::vector<std::unique_ptr<tbb::flow::queue_node<cmp::Frame>>> queues;
    std::vector<std::unique_ptr<FrameNode>> stages;
    queues.reserve(static_cast<std::size_t>(stageCount));
    stages.reserve(static_cast<std::size_t>(stageCount));
    for (int i = 0; i < stageCount; ++i)
    {
        queues.emplace_back(new tbb::flow::queue_node<cmp::Frame>(graph));
        const int index = i;
        stages.emplace_back(new FrameNode(graph, tbb::flow::serial, [opt, index](cmp::Frame frame) {
            frame.payload[0] = cmp::Work(frame.seq, opt.iters);
            if (opt.slowStage == index)
            {
                cmp::SleepUs(opt.slowUs);
            }
            if (opt.slowStage < 0 && opt.slowMs > 0)
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(opt.slowMs));
            }
            return frame;
        }));
    }

    tbb::flow::function_node<cmp::Frame, tbb::flow::continue_msg> sink(
        graph, tbb::flow::serial, [&](cmp::Frame frame) {
            // Only frames that reach the sink inside the window count, so the
            // warm-up and the shutdown drain are not part of the throughput.
            if (measuring.load(std::memory_order_relaxed))
            {
                histogram.Add(cmp::NowNs() - frame.stampNs);
                delivered.fetch_add(1, std::memory_order_relaxed);
            }
            cmp::ReleasePayload(frame);
            inFlight.fetch_sub(1, std::memory_order_relaxed);
            return tbb::flow::continue_msg{};
        });

    tbb::flow::make_edge(source, *queues[0]);
    for (int i = 0; i < stageCount; ++i)
    {
        tbb::flow::make_edge(*queues[i], *stages[i]);
        if (i + 1 < stageCount)
        {
            tbb::flow::make_edge(*stages[i], *queues[i + 1]);
        }
    }
    tbb::flow::make_edge(*stages[stageCount - 1], sink);

    source.activate();

    // Warm-up: the same load for `--warmup-ms`, then the counters start clean.
    std::this_thread::sleep_for(std::chrono::milliseconds(opt.warmupMs));
    histogram.Reset();
    delivered.store(0, std::memory_order_relaxed);
    measuring.store(true, std::memory_order_relaxed);

    const double cpu0 = cmp::CpuSeconds();
    const std::uint64_t wall0 = cmp::NowNs();
    std::this_thread::sleep_for(std::chrono::duration<double>(opt.seconds));
    const std::uint64_t wall1 = cmp::NowNs();
    const double cpu1 = cmp::CpuSeconds();

    measuring.store(false, std::memory_order_relaxed);
    stop.store(true, std::memory_order_relaxed);
    graph.wait_for_all();

    const double wall = static_cast<double>(wall1 - wall0) * 1e-9;
    cmp::PrintCsv("tbb-flow", opt, wall, delivered.load(std::memory_order_relaxed), cpu1 - cpu0, histogram,
                  sampler.PeakMiB());
    return 0;
}

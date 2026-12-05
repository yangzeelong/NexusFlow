// FastFlow (https://github.com/fastflow/fastflow), measured with the same
// protocol as the other comparison programs: the same 64-byte frame, the same
// chain, the same sink-side latency histogram.
//
// Mapping: ff_pipeline runs one thread per stage, so the graph has the shape of
// raw and NexusFlow's default setting (source + `--stages` + sink = 6 threads at
// the default four stages); `--workers` is ignored (there is no pool to size).
//
// Capacity: FastFlow leaves its inter-stage queues *unbounded* by default
// (ff/config.hpp: FF_FIXED_SIZE false unless FF_BOUNDED_BUFFER is defined). To
// compare against the other 64-slot runs, both queue directions are explicitly
// bounded here via setXNode{Input,Output}QueueLength(64, true).
//
// Case switches: --stages (C1), --slow-stage/--slow-us (C2), --payload (C3),
// --fps/--burst (C7/C8). C4 (--branches) is not offered: ff_pipeline is a linear
// chain, and a true diamond would need a hand-written multi-output node.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <thread>
#include <vector>

#include <ff/ff.hpp>

#include "common.hpp"

namespace
{

class Source : public ff::ff_node_t<cmp::Frame>
{
public:
    Source(std::atomic<bool>& stop, const cmp::Options& opt) : m_stop(stop), m_opt(opt), m_pacer(opt) {}

    cmp::Frame* svc(cmp::Frame*) override
    {
        if (m_stop.load(std::memory_order_relaxed))
        {
            return EOS;  // end of stream, propagated to every downstream stage
        }
        m_pacer.Wait();
        return new cmp::Frame(cmp::MakeFrame(m_seq++, m_opt.payloadBytes));
    }

private:
    std::atomic<bool>& m_stop;
    const cmp::Options& m_opt;
    cmp::SourcePacer m_pacer;
    std::uint64_t m_seq = 0;
};

class Stage : public ff::ff_node_t<cmp::Frame>
{
public:
    Stage(const cmp::Options& opt, int index) : m_opt(opt), m_index(index) {}

    cmp::Frame* svc(cmp::Frame* frame) override
    {
        frame->payload[0] = cmp::Work(frame->seq, m_opt.iters);
        if (m_opt.slowStage == m_index)
        {
            cmp::SleepUs(m_opt.slowUs);
        }
        if (m_opt.slowStage < 0 && m_opt.slowMs > 0)
        {
            cmp::SleepUs(static_cast<double>(m_opt.slowMs) * 1000.0);
        }
        return frame;
    }

private:
    const cmp::Options& m_opt;
    int m_index;
};

class Sink : public ff::ff_node_t<cmp::Frame>
{
public:
    Sink(std::atomic<bool>& measuring, std::uint64_t& delivered, cmp::LatencyHistogram& histogram)
        : m_measuring(measuring), m_delivered(delivered), m_histogram(histogram)
    {
    }

    cmp::Frame* svc(cmp::Frame* frame) override
    {
        if (m_measuring.load(std::memory_order_relaxed))
        {
            ++m_delivered;
            m_histogram.Add(cmp::NowNs() - frame->stampNs);
        }
        cmp::ReleasePayload(*frame);
        delete frame;
        return GO_ON;
    }

private:
    std::atomic<bool>& m_measuring;
    std::uint64_t& m_delivered;
    cmp::LatencyHistogram& m_histogram;
};

}  // namespace

int main(int argc, char** argv)
{
    const cmp::Options opt = cmp::ParseOptions(argc, argv);
    if (opt.branches > 0)
    {
        std::fprintf(stderr, "fastflow: --branches is not supported (ff_pipeline is a linear chain); use raw/nexusflow\n");
        return 2;
    }
    if (opt.cpus > 0)
    {
        cmp::PinToLogicalCpus(opt.cpus);
    }
    cmp::TimerResolutionGuard timerGuard;
    cmp::ResidentSampler sampler;

    std::atomic<bool> stop{false};
    std::atomic<bool> measuring{false};
    std::uint64_t delivered = 0;
    cmp::LatencyHistogram histogram;

    const int stageCount = opt.stages < 1 ? 1 : opt.stages;

    Source source(stop, opt);
    std::vector<std::unique_ptr<Stage>> stages;
    stages.reserve(static_cast<std::size_t>(stageCount));
    for (int i = 0; i < stageCount; ++i)
    {
        // 0-based, the same numbering --slow-stage uses.
        stages.emplace_back(new Stage(opt, i));
    }
    Sink sink(measuring, delivered, histogram);

    ff::ff_pipeline pipe;
    pipe.add_stage(&source);
    for (auto& stage : stages)
    {
        pipe.add_stage(stage.get());
    }
    pipe.add_stage(&sink);

    if (opt.capacity > 0)
    {
        const int depth = static_cast<int>(opt.capacity);
        pipe.setXNodeInputQueueLength(depth, true);
        pipe.setXNodeOutputQueueLength(depth, true);
    }

    if (pipe.run() < 0)
    {
        std::fprintf(stderr, "fastflow: pipeline failed to start\n");
        return 1;
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(opt.warmupMs));
    const std::uint64_t windowStart = cmp::NowNs();
    const double cpuAtWindowStart = cmp::CpuSeconds();
    measuring.store(true, std::memory_order_release);

    std::this_thread::sleep_for(std::chrono::duration<double>(opt.seconds));

    const std::uint64_t windowEnd = cmp::NowNs();
    const double cpuAtWindowEnd = cmp::CpuSeconds();
    measuring.store(false, std::memory_order_release);
    stop.store(true, std::memory_order_release);
    if (pipe.wait() < 0)
    {
        std::fprintf(stderr, "fastflow: pipeline did not shut down cleanly\n");
    }

    const double wallSeconds = static_cast<double>(windowEnd - windowStart) / 1e9;
    const double cpuSeconds = cpuAtWindowEnd - cpuAtWindowStart;
    cmp::PrintCsv("fastflow", opt, wallSeconds, delivered, cpuSeconds, histogram, sampler.PeakMiB());
    return 0;
}

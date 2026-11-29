// FastFlow (https://github.com/fastflow/fastflow), measured with the same
// protocol as the other comparison programs: the same 64-byte frame, the same
// four stages, the same sink-side latency histogram.
//
// Mapping: ff_pipeline runs one thread per stage. The graph therefore has the
// same shape as raw and NexusFlow's default setting (source + 4 stages + sink =
// six threads); `--workers` is ignored (there is no pool to size).
//
// Capacity: FastFlow leaves its inter-stage queues *unbounded* by default
// (ff/config.hpp: FF_FIXED_SIZE false unless FF_BOUNDED_BUFFER is defined). To
// compare against the other 64-slot runs, both queue directions are explicitly
// bounded here via setXNode{Input,Output}QueueLength(64, true).

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <thread>

#include <ff/ff.hpp>

#include "common.hpp"

namespace
{

class Source : public ff::ff_node_t<cmp::Frame>
{
public:
    explicit Source(std::atomic<bool>& stop) : m_stop(stop) {}

    cmp::Frame* svc(cmp::Frame*) override
    {
        if (m_stop.load(std::memory_order_relaxed))
        {
            return EOS;  // end of stream, propagated to every downstream stage
        }
        return new cmp::Frame(cmp::MakeFrame(m_seq++));
    }

private:
    std::atomic<bool>& m_stop;
    std::uint64_t m_seq = 0;
};

class Stage : public ff::ff_node_t<cmp::Frame>
{
public:
    Stage(int iterations, int slowMs) : m_iterations(iterations), m_slowMs(slowMs) {}

    cmp::Frame* svc(cmp::Frame* frame) override
    {
        frame->payload[0] = cmp::Work(frame->seq, m_iterations);
        if (m_slowMs > 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(m_slowMs));
        }
        return frame;
    }

private:
    int m_iterations;
    int m_slowMs;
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
    if (opt.cpus > 0)
    {
        cmp::PinToLogicalCpus(opt.cpus);
    }
    cmp::TimerResolutionGuard timerGuard;

    std::atomic<bool> stop{false};
    std::atomic<bool> measuring{false};
    std::uint64_t delivered = 0;
    cmp::LatencyHistogram histogram;

    Source source(stop);
    Stage stages[4] = {Stage(opt.iters, opt.slowMs), Stage(opt.iters, opt.slowMs),
                       Stage(opt.iters, opt.slowMs), Stage(opt.iters, opt.slowMs)};
    Sink sink(measuring, delivered, histogram);

    ff::ff_pipeline pipe;
    pipe.add_stage(&source);
    for (Stage& stage : stages)
    {
        pipe.add_stage(&stage);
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
    measuring.store(false, std::memory_order_release);
    stop.store(true, std::memory_order_release);
    if (pipe.wait() < 0)
    {
        std::fprintf(stderr, "fastflow: pipeline did not shut down cleanly\n");
    }

    const double wallSeconds = static_cast<double>(windowEnd - windowStart) / 1e9;
    const double cpuSeconds = cmp::CpuSeconds() - cpuAtWindowStart;
    cmp::PrintCsv("fastflow", opt, wallSeconds, delivered, cpuSeconds, histogram);
    return 0;
}

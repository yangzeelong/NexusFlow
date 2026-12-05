// A hand-written pipeline. No framework, no graph, no allocator on the hot path:
// one thread per stage, one bounded SPSC ring per edge, and a 64-byte frame
// copied by value. This is the lower bound the frameworks are measured against
// -- the smallest amount of machinery that still runs the same graph with the
// same ordering and blocking behaviour.
//
// Case switches: --stages (C1), --slow-stage/--slow-us (C2), --payload (C3),
// --branches (C4, source -> B parallel stages -> join), --fps/--burst (C7/C8).

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <vector>

#include "common.hpp"

namespace
{

/// Bounded single-producer single-consumer ring. Full means "try again", never
/// "drop": this is the blocking behaviour the graph wants.
class SpscRing
{
public:
    explicit SpscRing(std::size_t capacity) : m_capacity(capacity == 0 ? 1 : capacity), m_slots(new cmp::Frame[m_capacity]) {}

    bool TryPush(const cmp::Frame& frame)
    {
        const std::size_t write = m_write.load(std::memory_order_relaxed);
        if (write - m_read.load(std::memory_order_acquire) >= m_capacity)
        {
            return false;
        }
        m_slots[write % m_capacity] = frame;
        m_write.store(write + 1, std::memory_order_release);
        return true;
    }

    bool TryPop(cmp::Frame& frame)
    {
        const std::size_t read = m_read.load(std::memory_order_relaxed);
        if (read == m_write.load(std::memory_order_acquire))
        {
            return false;
        }
        frame = m_slots[read % m_capacity];
        m_read.store(read + 1, std::memory_order_release);
        return true;
    }

    /// No producer will push again. Consumers drain what is buffered, then exit.
    void Shutdown() { m_closed.store(true, std::memory_order_release); }

    bool IsClosed() const { return m_closed.load(std::memory_order_acquire); }

private:
    std::size_t m_capacity;
    std::unique_ptr<cmp::Frame[]> m_slots;
    alignas(64) std::atomic<std::size_t> m_write{0};
    alignas(64) std::atomic<std::size_t> m_read{0};
    std::atomic<bool> m_closed{false};
};

/// Push with backpressure. Returns false only if the consumer side shut down
/// the ring, which the shutdown order below prevents while a producer runs.
bool PushBlocking(SpscRing& ring, const cmp::Frame& frame)
{
    unsigned spins = 0;
    while (!ring.TryPush(frame))
    {
        if (ring.IsClosed())
        {
            return false;
        }
        if (++spins < 64)
        {
            continue;
        }
        std::this_thread::yield();
    }
    return true;
}

/// Pop with backpressure: returns false only after the ring is shut down and
/// drained. Shutdown is propagated edge by edge, so no timeout is involved.
bool PopBlocking(SpscRing& ring, cmp::Frame& frame)
{
    for (;;)
    {
        if (ring.TryPop(frame))
        {
            return true;
        }
        if (ring.IsClosed())
        {
            return false;
        }
        std::this_thread::yield();
    }
}

}  // namespace

int main(int argc, char** argv)
{
    const cmp::Options opt = cmp::ParseOptions(argc, argv);
    if (opt.branches > 0 && opt.payloadBytes > 0)
    {
        std::fprintf(stderr, "raw: --branches and --payload cannot be combined (the frame copy would double-own the buffer)\n");
        return 2;
    }
    if (opt.cpus > 0)
    {
        cmp::PinToLogicalCpus(opt.cpus);
    }
    cmp::TimerResolutionGuard timerGuard;
    cmp::ResidentSampler sampler;

    const int stageCount = opt.stages < 1 ? 1 : opt.stages;
    const int branches = opt.branches < 0 ? 0 : opt.branches;
    const std::size_t capacity = opt.capacity == 0 ? 4096 : opt.capacity;

    // Linear chain: stageCount + 1 rings. Diamond: one entry ring per branch,
    // one exit ring per branch, then one merged ring into the sink.
    std::vector<std::unique_ptr<SpscRing>> edges;
    std::vector<std::unique_ptr<SpscRing>> branchIn;
    std::vector<std::unique_ptr<SpscRing>> branchOut;
    std::unique_ptr<SpscRing> merged;
    if (branches == 0)
    {
        for (int i = 0; i <= stageCount; ++i)
        {
            edges.emplace_back(new SpscRing(capacity));
        }
    }
    else
    {
        for (int b = 0; b < branches; ++b)
        {
            branchIn.emplace_back(new SpscRing(capacity));
            branchOut.emplace_back(new SpscRing(capacity));
        }
        merged.reset(new SpscRing(capacity));
    }

    std::atomic<bool> measuring{false};
    std::atomic<std::uint64_t> windowStartNs{0};
    std::atomic<std::uint64_t> windowEndNs{0};
    std::atomic<double> cpuAtWindowStart{0.0};
    std::atomic<double> cpuAtWindowEnd{0.0};
    std::atomic<std::uint64_t> delivered{0};
    cmp::LatencyHistogram histogram;

    std::thread producer([&]() {
        const std::uint64_t warmupNs = static_cast<std::uint64_t>(opt.warmupMs) * 1000000ull;
        const std::uint64_t targetNs = static_cast<std::uint64_t>(opt.seconds * 1e9);
        std::uint64_t seq = 0;
        cmp::SourcePacer pacer(opt);

        auto emit = [&]() {
            pacer.Wait();
            const cmp::Frame frame = cmp::MakeFrame(seq++, opt.payloadBytes);
            if (branches == 0)
            {
                PushBlocking(*edges[0], frame);
            }
            else
            {
                for (int b = 0; b < branches; ++b)
                {
                    PushBlocking(*branchIn[b], frame);
                }
            }
        };

        // Warm-up: the same graph, the same load, nothing counted. Keeps the
        // first-second page faults and thread start-up out of the window.
        const std::uint64_t processStart = cmp::NowNs();
        while (cmp::NowNs() - processStart < warmupNs)
        {
            emit();
        }

        const std::uint64_t windowStart = cmp::NowNs();
        cpuAtWindowStart.store(cmp::CpuSeconds(), std::memory_order_relaxed);
        windowStartNs.store(windowStart, std::memory_order_release);
        measuring.store(true, std::memory_order_release);
        while (cmp::NowNs() - windowStart < targetNs)
        {
            emit();
        }
        // The measured window ends when the producer stops, not when the last
        // stage has drained its ring: draining is shutdown cost, and counting it
        // as throughput would make a 2 s run look 3x slower than it is.
        windowEndNs.store(cmp::NowNs(), std::memory_order_release);
        cpuAtWindowEnd.store(cmp::CpuSeconds(), std::memory_order_relaxed);
        measuring.store(false, std::memory_order_release);
        // Shutdown propagates downstream: each stage closes its output only
        // after draining its input, so no producer can block on an abandoned ring.
        if (branches == 0)
        {
            edges[0]->Shutdown();
        }
        else
        {
            for (auto& ring : branchIn)
            {
                ring->Shutdown();
            }
        }
    });

    auto runStage = [&](int index, SpscRing& in, SpscRing& out) {
        cmp::Frame frame;
        while (PopBlocking(in, frame))
        {
            frame.payload[0] = cmp::Work(frame.seq, opt.iters);
            cmp::ApplyStageDelay(opt, index);
            PushBlocking(out, frame);
        }
        out.Shutdown();
    };

    std::vector<std::thread> stageThreads;
    if (branches == 0)
    {
        stageThreads.reserve(stageCount);
        for (int i = 0; i < stageCount; ++i)
        {
            stageThreads.emplace_back(runStage, i, std::ref(*edges[i]), std::ref(*edges[i + 1]));
        }
    }
    else
    {
        // Each branch is one stage of the same width; the join merges one copy
        // per branch back into a single stream.
        stageThreads.reserve(branches);
        for (int b = 0; b < branches; ++b)
        {
            stageThreads.emplace_back([&, b]() {
                cmp::Frame frame;
                while (PopBlocking(*branchIn[b], frame))
                {
                    frame.payload[0] = cmp::Work(frame.seq, opt.iters);
                    cmp::ApplyStageDelay(opt, b);
                    PushBlocking(*branchOut[b], frame);
                }
                branchOut[b]->Shutdown();
            });
        }
    }

    std::thread joiner;
    if (branches > 0)
    {
        joiner = std::thread([&]() {
            for (;;)
            {
                cmp::Frame keep;
                if (!PopBlocking(*branchOut[0], keep))
                {
                    // Drain the other branches so none of their workers can
                    // block on a full ring after the joiner is gone. The
                    // leftover copies share payloads with frames that were
                    // already released, so they must not be released again.
                    for (int b = 1; b < branches; ++b)
                    {
                        cmp::Frame discard;
                        while (PopBlocking(*branchOut[b], discard))
                        {
                        }
                    }
                    merged->Shutdown();
                    break;
                }
                bool complete = true;
                for (int b = 1; b < branches; ++b)
                {
                    cmp::Frame discard;
                    if (!PopBlocking(*branchOut[b], discard))
                    {
                        complete = false;
                        break;
                    }
                }
                if (!complete)
                {
                    // A branch ended before the others (shutdown): do not hand a
                    // half-filled group to the sink. All branch copies share the
                    // same payload, so release it once here.
                    cmp::ReleasePayload(keep);
                    merged->Shutdown();
                    break;
                }
                PushBlocking(*merged, keep);
            }
        });
    }

    SpscRing& sinkRing = branches == 0 ? *edges[stageCount] : *merged;
    std::thread sink([&]() {
        cmp::Frame frame;
        while (PopBlocking(sinkRing, frame))
        {
            // Only frames that reach the sink inside the window count; the
            // drain after `stop` is shutdown cost.
            if (measuring.load(std::memory_order_relaxed))
            {
                ++delivered;
                histogram.Add(cmp::NowNs() - frame.stampNs);
            }
            cmp::ReleasePayload(frame);
        }
    });

    producer.join();
    for (auto& thread : stageThreads)
    {
        thread.join();
    }
    if (joiner.joinable())
    {
        joiner.join();
    }
    sink.join();

    const std::uint64_t windowStart = windowStartNs.load(std::memory_order_relaxed);
    const std::uint64_t windowEnd = windowEndNs.load(std::memory_order_relaxed);
    const double wallSeconds = windowEnd > windowStart ? static_cast<double>(windowEnd - windowStart) / 1e9 : 0.0;
    const double cpuSeconds = cpuAtWindowEnd.load(std::memory_order_relaxed) -
                              cpuAtWindowStart.load(std::memory_order_relaxed);
    cmp::PrintCsv("raw", opt, wallSeconds, delivered.load(), cpuSeconds, histogram, sampler.PeakMiB());
#if defined(NEXUSFLOW_CMP_TRACE)
    const char* traceSlowDelay = std::getenv("CMP_SLOW_DELAY_TRACE");
    if (traceSlowDelay != nullptr && traceSlowDelay[0] == '1' && traceSlowDelay[1] == '\0')
    {
        const unsigned long long hits = cmp::SlowStageDelayHits().load(std::memory_order_relaxed);
        const unsigned long long mask = cmp::SlowStageDelayMask().load(std::memory_order_relaxed);
        std::fprintf(stderr, "slow_delay_hits=%llu slow_delay_mask=0x%llx\n", hits, mask);
    }
#endif
    return 0;
}

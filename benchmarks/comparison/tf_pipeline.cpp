// Taskflow implementation of the same streaming chain.
//
// Taskflow's model is task-graph rather than message-queue: a `tf::Pipeline`
// runs `num_lines` tokens concurrently through the same sequence of pipes, and
// each pipe is a task. There are no user-visible queues, so `--capacity` has no
// meaning here; `--workers` becomes the number of parallel lines.
//
// Tokens do not carry data; each line owns a Frame slot (`buffer[pf.line()]`),
// which is the pattern the Taskflow pipeline examples use.
//
// Case switches: --stages (C1, only 2/4/8/16 because tf::Pipeline's pipe list is
// part of its type), --slow-stage/--slow-us (C2), --payload (C3), --fps/--burst
// (C7/C8). C4 (--branches) is not offered: tf::Pipeline has no per-token
// fan-out/join, so a diamond would have to be hand-built outside the API.

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdint>
#include <thread>

#include <taskflow/taskflow.hpp>
#include <taskflow/algorithm/pipeline.hpp>

#include "common.hpp"

namespace
{

constexpr std::size_t kMaxLines = 64;

/// State shared by every pipe. Source and sink are serial pipes, so their
/// bookkeeping happens on one token at a time; the frame itself is per line.
struct State
{
    const cmp::Options& opt;
    std::array<cmp::Frame, kMaxLines> buffer{};
    std::atomic<bool> measuring{false};
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> delivered{0};
    cmp::LatencyHistogram histogram;
    cmp::SourcePacer pacer;

    explicit State(const cmp::Options& options) : opt(options), pacer(options) {}

    void Source(tf::Pipeflow& pf)
    {
        if (stop.load(std::memory_order_relaxed))
        {
            pf.stop();
            return;
        }
        pacer.Wait();
        buffer[pf.line()] = cmp::MakeFrame(pf.token(), opt.payloadBytes);
    }

    /// `index` is 0-based, the same numbering `pipeline_benchmark` uses for
    /// `--slow-stage`.
    void Stage(tf::Pipeflow& pf, int index)
    {
        cmp::Frame& frame = buffer[pf.line()];
        frame.payload[0] = cmp::Work(frame.seq, opt.iters);
        if (opt.slowStage == index)
        {
            cmp::SleepUs(opt.slowUs);
        }
        if (opt.slowStage < 0 && opt.slowMs > 0)
        {
            cmp::SleepUs(static_cast<double>(opt.slowMs) * 1000.0);
        }
    }

    void Sink(tf::Pipeflow& pf)
    {
        cmp::Frame& frame = buffer[pf.line()];
        if (measuring.load(std::memory_order_relaxed))
        {
            delivered.fetch_add(1, std::memory_order_relaxed);
            histogram.Add(cmp::NowNs() - frame.stampNs);
        }
        cmp::ReleasePayload(frame);
    }
};

struct SourcePipe
{
    State* state;
    void operator()(tf::Pipeflow& pf) const { state->Source(pf); }
};

struct StagePipe
{
    State* state;
    int index;
    void operator()(tf::Pipeflow& pf) const { state->Stage(pf, index); }
};

struct SinkPipe
{
    State* state;
    void operator()(tf::Pipeflow& pf) const { state->Sink(pf); }
};

/// Runs the measurement protocol around a fully constructed pipeline. The
/// pipeline's type depends on the number of pipes, so this is a template and
/// the switch in main picks the instantiation.
template <typename P>
void RunAndReport(const cmp::Options& opt, State& state, P& pipeline, const char* impl,
                  const cmp::ResidentSampler& sampler)
{
    const std::size_t lines = static_cast<std::size_t>(opt.workers > 0 ? opt.workers : 1);
    tf::Executor executor(lines);
    tf::Taskflow taskflow;
    taskflow.composed_of(pipeline);
    auto future = executor.run(taskflow);

    std::this_thread::sleep_for(std::chrono::milliseconds(opt.warmupMs));
    state.histogram.Reset();
    state.delivered.store(0, std::memory_order_relaxed);
    state.measuring.store(true, std::memory_order_relaxed);

    const double cpu0 = cmp::CpuSeconds();
    const std::uint64_t wall0 = cmp::NowNs();
    std::this_thread::sleep_for(std::chrono::duration<double>(opt.seconds));
    const std::uint64_t wall1 = cmp::NowNs();
    const double cpu1 = cmp::CpuSeconds();

    state.measuring.store(false, std::memory_order_relaxed);
    state.stop.store(true, std::memory_order_relaxed);
    future.wait();

    const double wall = static_cast<double>(wall1 - wall0) * 1e-9;
    cmp::PrintCsv(impl, opt, wall, state.delivered.load(std::memory_order_relaxed), cpu1 - cpu0, state.histogram,
                  sampler.PeakMiB());
}

}  // namespace

int main(int argc, char** argv)
{
    const cmp::Options opt = cmp::ParseOptions(argc, argv);
    if (opt.branches > 0)
    {
        std::fprintf(stderr, "taskflow: --branches is not supported (tf::Pipeline has no fan-out/join); use raw/nexusflow\n");
        return 2;
    }
    if (opt.stages != 2 && opt.stages != 4 && opt.stages != 8 && opt.stages != 16)
    {
        std::fprintf(stderr, "taskflow: --stages must be 2, 4, 8 or 16 (the pipe list is compile-time)\n");
        return 2;
    }
    if (opt.workers > static_cast<int>(kMaxLines))
    {
        std::fprintf(stderr, "--workers must be <= %zu\n", kMaxLines);
        return 1;
    }
    const cmp::TimerResolutionGuard timerGuard;
    cmp::PinToLogicalCpus(opt.cpus);
    cmp::ResidentSampler sampler;

    State state(opt);
    const std::size_t lines = static_cast<std::size_t>(opt.workers > 0 ? opt.workers : 1);

    // The pipe objects must be passed as prvalues: tf::Pipeline stores its
    // arguments as `Ps...`, so named lvalues would be stored by reference.
    // Stage pipes are 0-based, the same numbering --slow-stage uses.
#define CMP_TF_STAGE(i) tf::Pipe{tf::PipeType::SERIAL, StagePipe{&state, (i)}}
#define CMP_TF_SOURCE tf::Pipe{tf::PipeType::SERIAL, SourcePipe{&state}}
#define CMP_TF_SINK tf::Pipe{tf::PipeType::SERIAL, SinkPipe{&state}}

    switch (opt.stages)
    {
    case 2:
    {
        tf::Pipeline pipeline(lines, CMP_TF_SOURCE, CMP_TF_STAGE(0), CMP_TF_STAGE(1), CMP_TF_SINK);
        RunAndReport(opt, state, pipeline, "taskflow", sampler);
        break;
    }
    case 4:
    {
        tf::Pipeline pipeline(lines, CMP_TF_SOURCE, CMP_TF_STAGE(0), CMP_TF_STAGE(1), CMP_TF_STAGE(2), CMP_TF_STAGE(3),
                              CMP_TF_SINK);
        RunAndReport(opt, state, pipeline, "taskflow", sampler);
        break;
    }
    case 8:
    {
        tf::Pipeline pipeline(lines, CMP_TF_SOURCE, CMP_TF_STAGE(0), CMP_TF_STAGE(1), CMP_TF_STAGE(2), CMP_TF_STAGE(3),
                              CMP_TF_STAGE(4), CMP_TF_STAGE(5), CMP_TF_STAGE(6), CMP_TF_STAGE(7), CMP_TF_SINK);
        RunAndReport(opt, state, pipeline, "taskflow", sampler);
        break;
    }
    default:
    {
        tf::Pipeline pipeline(lines, CMP_TF_SOURCE, CMP_TF_STAGE(0), CMP_TF_STAGE(1), CMP_TF_STAGE(2), CMP_TF_STAGE(3),
                              CMP_TF_STAGE(4), CMP_TF_STAGE(5), CMP_TF_STAGE(6), CMP_TF_STAGE(7), CMP_TF_STAGE(8),
                              CMP_TF_STAGE(9), CMP_TF_STAGE(10), CMP_TF_STAGE(11), CMP_TF_STAGE(12), CMP_TF_STAGE(13),
                              CMP_TF_STAGE(14), CMP_TF_STAGE(15), CMP_TF_SINK);
        RunAndReport(opt, state, pipeline, "taskflow", sampler);
        break;
    }
    }
    return 0;
}

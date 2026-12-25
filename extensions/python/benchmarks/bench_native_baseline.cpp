// Native baseline for extensions/python/benchmarks/bench_python_sdk.py.
//
// The Python benchmark times a 3-stage pipeline driven by Pipeline::Push() from
// the Python main thread: build, push for a fixed wall-clock window, wait until
// the sink has seen every pushed message, then divide. This program mirrors that
// protocol exactly -- same topology, same edge capacity, same "push then wait"
// timing, same warmup/repeat/median statistics -- so the two results differ only
// by the Python binding layer rather than by the measurement method.
//
// Payloads are semantically equivalent but not representationally identical: the
// Python side carries PyPayload/TensorPayload, this baseline carries
// int/shared_ptr<vector<float>>. The representation difference is part of the
// binding cost, so read the results as end-to-end SDK cost versus end-to-end
// native cost, not as pure call overhead.
//
// Scenarios 2 and 3 of the Python benchmark collapse into one here: both scale a
// 64x64 float32 buffer, and the only difference on the Python side is whether
// the scaling runs in NumPy or in CppTensorScaleModule. A pure C++ baseline has
// no such split, so this program reports the scale case once and adds a
// pass-through case with the same payload to isolate the payload cost.

// This target does not inherit the NOMINMAX / WIN32_LEAN_AND_MEAN definitions
// the _nexusflow target gets, so set them before any header can pull in
// <windows.h> and define the min/max macros. They must stay above every
// #include: a nexusflow header that starts including <windows.h> transitively
// would otherwise win the race.
#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#endif

#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>

#if defined(_WIN32)
#include <windows.h>
#else
#include <sys/resource.h>
#endif

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

/// Shared buffer payload. Copying a Message copies this pointer, which mirrors
/// how the Python benchmark reuses one NumPy array across every push.
using FloatBuffer = std::shared_ptr<std::vector<float>>;

/**
 * @brief CPU time consumed by this process so far, in seconds.
 *
 * Reported next to wall-clock throughput because the two answer different
 * questions: wall time says how fast the pipeline delivers messages, CPU time
 * says how much machine it burns to do that. A pipeline that spins while waiting
 * looks fine in wall time and terrible here.
 *
 * std::clock() is not used: on Windows it returns wall time, not CPU time.
 *
 * This duplicates benchmarks/harness/ProcessCpuTime.hpp on purpose: that header
 * is not on this target's include path and is not installed with the extension,
 * so including it would break both the build and the installed tree.
 */
double ProcessCpuSeconds() {
#if defined(_WIN32)
    FILETIME creation = {}, exit = {}, kernel = {}, user = {};
    if (!GetProcessTimes(GetCurrentProcess(), &creation, &exit, &kernel, &user)) {
        return 0.0;
    }
    auto toSeconds = [](const FILETIME& time) -> double {
        ULARGE_INTEGER value;
        value.LowPart = time.dwLowDateTime;
        value.HighPart = time.dwHighDateTime;
        // 100-nanosecond units.
        return static_cast<double>(value.QuadPart) / 1.0e7;
    };
    return toSeconds(kernel) + toSeconds(user);
#else
    struct rusage usage = {};
    if (getrusage(RUSAGE_SELF, &usage) != 0) {
        return 0.0;
    }
    return static_cast<double>(usage.ru_utime.tv_sec) + static_cast<double>(usage.ru_utime.tv_usec) / 1.0e6 +
           static_cast<double>(usage.ru_stime.tv_sec) + static_cast<double>(usage.ru_stime.tv_usec) / 1.0e6;
#endif
}

class PassiveSource : public nexusflow::Module {
public:
    explicit PassiveSource(std::string name) : Module(std::move(name)) {}

    bool IsPassiveSource() const override { return true; }

    void Process(nexusflow::Message&) override {}
};

class PassNode : public nexusflow::Module {
public:
    explicit PassNode(std::string name) : Module(std::move(name)) {}

    void Process(nexusflow::Message& message) override { Broadcast(message); }
};

class ScaleNode : public nexusflow::Module {
public:
    explicit ScaleNode(std::string name, float factor) : Module(std::move(name)), m_factor(factor) {}

    void Process(nexusflow::Message& message) override {
        const FloatBuffer& input = message.Borrow<FloatBuffer>();
        FloatBuffer output = std::make_shared<std::vector<float>>(input->size());
        for (std::size_t i = 0; i < input->size(); ++i) {
            (*output)[i] = (*input)[i] * m_factor;
        }
        Broadcast(nexusflow::Message(std::move(output), GetModuleName()));
    }

private:
    float m_factor;
};

class CountingSink : public nexusflow::Module {
public:
    explicit CountingSink(std::string name) : Module(std::move(name)) {}

    void Process(nexusflow::Message&) override {
        m_count.fetch_add(1, std::memory_order_acq_rel);
        // Only pay for the wakeup while someone is waiting: the push loop runs
        // at millions of messages per second and a notify per message would
        // dominate the measurement.
        if (m_waiting.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_done.notify_all();
        }
    }

    /// Blocks until at least `target` messages have been seen, or `timeout`.
    bool WaitFor(std::size_t target, std::chrono::seconds timeout) {
        const Clock::time_point deadline = Clock::now() + timeout;
        std::unique_lock<std::mutex> lock(m_mutex);
        m_waiting.store(true, std::memory_order_release);
        while (m_count.load(std::memory_order_acquire) < target) {
            if (Clock::now() >= deadline) {
                return false;
            }
            // The 1 ms slice is a safety net, not the normal path: a message
            // that increments the count right after the waiter checked it can
            // miss the notify. The slice bounds that to 1 ms instead of the
            // whole timeout, and matches the Python side's DRAIN_POLL_S.
            m_done.wait_for(lock, std::chrono::milliseconds(1));
        }
        return true;
    }

    std::size_t Count() const { return m_count.load(std::memory_order_acquire); }

private:
    std::atomic<std::size_t> m_count{0};
    std::atomic<bool> m_waiting{false};
    std::mutex m_mutex;
    std::condition_variable m_done;
};

struct Built {
    std::unique_ptr<nexusflow::Pipeline> pipeline;
    std::shared_ptr<CountingSink> sink;
};

Built BuildPassThrough(int capacity) {
    auto source = std::make_shared<PassiveSource>("src");
    auto middle = std::make_shared<PassNode>("mid");
    auto sink = std::make_shared<CountingSink>("sink");

    nexusflow::PipelineBuilder builder;
    builder.AddModule(source);
    builder.AddModule(middle);
    builder.AddModule(sink);
    builder.Connect("src", "mid");
    builder.Connect("mid", "sink");

    Built built;
    built.pipeline = builder.Build(capacity);
    built.sink = sink;
    return built;
}

Built BuildScale(int capacity, float factor) {
    auto source = std::make_shared<PassiveSource>("src");
    auto middle = std::make_shared<ScaleNode>("mid", factor);
    auto sink = std::make_shared<CountingSink>("sink");

    nexusflow::PipelineBuilder builder;
    builder.AddModule(source);
    builder.AddModule(middle);
    builder.AddModule(sink);
    builder.Connect("src", "mid");
    builder.Connect("mid", "sink");

    Built built;
    built.pipeline = builder.Build(capacity);
    built.sink = sink;
    return built;
}

/// One measurement window: push for `durationSeconds`, then wait for the sink.
struct Measurement {
    unsigned long long pushed = 0;
    double seconds = 0.0;
    double cpuSeconds = 0.0;
};

template <typename BuildFn, typename MakeMessageFn>
bool MeasureOnce(const char* name, int durationSeconds, const BuildFn& build, const MakeMessageFn& makeMessage,
                 Measurement* out) {
    Built built = build();
    nexusflow::Pipeline& pipeline = *built.pipeline;

    if (pipeline.Init() != nexusflow::ErrorCode::SUCCESS) {
        std::fprintf(stderr, "%s: Init failed\n", name);
        return false;
    }
    if (pipeline.Start() != nexusflow::ErrorCode::SUCCESS) {
        std::fprintf(stderr, "%s: Start failed\n", name);
        // Mirror the Python side, which calls deinit() before raising: a failed
        // Start() must not leave the modules initialized.
        pipeline.DeInit();
        return false;
    }

    const Clock::time_point begin = Clock::now();
    const double cpuBegin = ProcessCpuSeconds();
    const std::chrono::seconds window(durationSeconds);

    unsigned long long pushed = 0;
    while (Clock::now() - begin < window) {
        if (pipeline.Push("src", makeMessage()) != nexusflow::PushResult::kOk) {
            std::fprintf(stderr, "%s: Push failed after %llu messages\n", name, pushed);
            pipeline.Stop();
            pipeline.DeInit();
            return false;
        }
        ++pushed;
    }

    if (!built.sink->WaitFor(static_cast<std::size_t>(pushed), std::chrono::seconds(30))) {
        std::fprintf(stderr, "%s: timed out after %llu of %llu messages\n", name,
                     static_cast<unsigned long long>(built.sink->Count()), pushed);
        pipeline.Stop();
        pipeline.DeInit();
        return false;
    }

    const Clock::time_point end = Clock::now();
    const double cpuEnd = ProcessCpuSeconds();

    pipeline.Stop();
    pipeline.DeInit();

    out->pushed = pushed;
    out->seconds = std::chrono::duration<double>(end - begin).count();
    out->cpuSeconds = cpuEnd - cpuBegin;
    return true;
}

/// Median of `values`; for an even count this averages the two middle samples,
/// matching Python's statistics.median().
double Median(std::vector<double> values) {
    if (values.empty()) {
        return 0.0;
    }
    std::sort(values.begin(), values.end());
    const std::size_t count = values.size();
    if (count % 2 == 1) {
        return values[count / 2];
    }
    return 0.5 * (values[count / 2 - 1] + values[count / 2]);
}

template <typename BuildFn, typename MakeMessageFn>
bool RunScenario(const char* name, int repeats, int durationSeconds, BuildFn build, MakeMessageFn makeMessage) {
    // One full measurement is thrown away so the measured windows never sit on
    // top of a cold pipeline (first-touch page faults, thread start, caches).
    Measurement warmup;
    if (!MeasureOnce(name, durationSeconds, build, makeMessage, &warmup)) {
        return false;
    }

    std::vector<double> rates;
    std::vector<double> cpuUsPerMsg;
    std::vector<double> cores;
    std::vector<double> pushedCounts;
    rates.reserve(static_cast<std::size_t>(repeats));
    cpuUsPerMsg.reserve(static_cast<std::size_t>(repeats));
    cores.reserve(static_cast<std::size_t>(repeats));
    pushedCounts.reserve(static_cast<std::size_t>(repeats));

    for (int repeat = 0; repeat < repeats; ++repeat) {
        Measurement sample;
        if (!MeasureOnce(name, durationSeconds, build, makeMessage, &sample)) {
            return false;
        }
        rates.push_back(static_cast<double>(sample.pushed) / sample.seconds);
        cpuUsPerMsg.push_back(sample.cpuSeconds / static_cast<double>(sample.pushed) * 1.0e6);
        cores.push_back(sample.cpuSeconds / sample.seconds);
        pushedCounts.push_back(static_cast<double>(sample.pushed));
    }

    const double medianRate = Median(rates);
    const double medianCpuUs = Median(cpuUsPerMsg);
    const double medianCores = Median(cores);
    const unsigned long long medianPushed = static_cast<unsigned long long>(Median(pushedCounts));

    std::sort(rates.begin(), rates.end());
    const double lowest = rates.front();
    const double highest = rates.back();
    const double spread = medianRate > 0.0 ? (highest - lowest) / medianRate * 100.0 : 0.0;
    const char* flag = spread > 10.0 ? "  UNSTABLE" : "";
    const double wallUsPerMsg = medianRate > 0.0 ? 1.0e6 / medianRate : 0.0;

    std::printf("%-40s | %8llu msgs | %10.0f msg/s [%10.0f..%10.0f] spread %5.1f%% | %6.1f us/msg | cpu %6.1f "
                "us/msg | %4.2f cores%s\n",
                name, medianPushed, medianRate, lowest, highest, spread, wallUsPerMsg, medianCpuUs, medianCores,
                flag);
    return true;
}

bool ParsePositiveInt(const char* text, int* out) {
    char* end = nullptr;
    errno = 0;
    const long value = std::strtol(text, &end, 10);
    // `long` is 32-bit on Windows and 64-bit on LP64, so both failure modes have to
    // be rejected: ERANGE catches the saturation on Windows (where LONG_MAX equals
    // INT_MAX and the narrowing cast looks harmless), and the INT_MAX bound catches
    // the wrap on LP64. Either one would otherwise turn a huge --duration into a
    // window that measures nothing.
    if (end == text || *end != '\0' || errno == ERANGE || value < 1 || value > INT_MAX) {
        return false;
    }
    *out = static_cast<int>(value);
    return true;
}

void PrintUsage(const char* program) {
    std::printf("Usage: %s [--repeats N] [--duration S] [--help]\n", program);
    std::printf("\n");
    std::printf("Native baseline for extensions/python/benchmarks/bench_python_sdk.py.\n");
    std::printf("\n");
    std::printf("  --repeats N   measured repetitions per scenario, after one discarded warmup (default: 5)\n");
    std::printf("  --duration S  wall-clock seconds per measurement (default: 5)\n");
    std::printf("  --help        print this message and exit\n");
}

} // namespace

int main(int argc, char** argv) {
    int repeats = 5;
    int durationSeconds = 5;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            PrintUsage(argv[0]);
            return 0;
        }
        if (arg == "--repeats" || arg == "--duration") {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "%s: %s needs a value\n", argv[0], arg.c_str());
                PrintUsage(argv[0]);
                return 2;
            }
            int value = 0;
            if (!ParsePositiveInt(argv[++i], &value)) {
                std::fprintf(stderr, "%s: %s expects a positive integer, got '%s'\n", argv[0], arg.c_str(), argv[i]);
                return 2;
            }
            if (arg == "--repeats") {
                repeats = value;
            } else {
                durationSeconds = value;
            }
            continue;
        }
        std::fprintf(stderr, "%s: unknown argument '%s'\n", argv[0], arg.c_str());
        PrintUsage(argv[0]);
        return 2;
    }

    std::printf("NexusFlow native baseline for the Python SDK benchmark | repeats=%d | duration=%ds\n", repeats,
                durationSeconds);
    // Same 172-character rule as bench_python_sdk.py's `print("-" * 172)`, so the
    // two reports line up when pasted side by side.
    std::printf("%s\n", std::string(172, '-').c_str());

    const FloatBuffer buffer = std::make_shared<std::vector<float>>(64 * 64, 1.0f);

    bool ok = true;
    if (!RunScenario("1. 3-stage pass (int)", repeats, durationSeconds, [] { return BuildPassThrough(256); },
                     [] { return nexusflow::Message(42); })) {
        ok = false;
    }
    if (!RunScenario("2. 3-stage pass (64x64 f32)", repeats, durationSeconds, [] { return BuildPassThrough(64); },
                     [buffer] { return nexusflow::Message(buffer); })) {
        ok = false;
    }
    if (!RunScenario("3. 3-stage scale (64x64 f32)", repeats, durationSeconds, [] { return BuildScale(64, 2.0f); },
                     [buffer] { return nexusflow::Message(buffer); })) {
        ok = false;
    }

    return ok ? 0 : 1;
}

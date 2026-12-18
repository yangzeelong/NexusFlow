#ifndef NEXUSFLOW_METRICS_HPP
#define NEXUSFLOW_METRICS_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace nexusflow {

/// One cumulative counter value. Counters are event counts, not samples.
struct CounterSnapshot {
    std::string name;
    std::uint64_t total = 0;
};

/// Aggregated view of one named sample series. `sum` is the raw sum of the
/// recorded values; the remaining numeric fields describe one item, where a
/// sample recorded with `items = N` contributes value / N per item.
///
/// The two "how many" fields are deliberately named apart (AGENTS.md §5):
/// `itemsTotal` is the cumulative *item* count (a sample with items=N adds N),
/// while `windowSamples` counts *sample records* in the recent window, not the
/// sum of their items. One AddSample/EndTimer call is one sample and may cover
/// many items.
struct Summary {
    std::string name;
    std::uint64_t itemsTotal = 0;
    double last = 0.0;
    double sum = 0.0;
    double average = 0.0;
    double min = 0.0;
    double max = 0.0;
    double p95 = 0.0;
    double p99 = 0.0;
    std::uint64_t windowSamples = 0;
    double windowSpanMs = 0.0;
    std::string file;
    int line = 0;
};

/// Number of recent samples a Summary's p95/p99 are computed over when the
/// Metrics instance was not given a capacity of its own.
constexpr std::size_t kDefaultRecentCapacity = 1024;

/// When a timer reports. Values are always accumulated; the policy only decides
/// how often a line is logged and which numbers that line carries.
struct TimerPrintPolicy {
    bool printEachCall = false;
    std::uint64_t everyMs = 0;
    std::uint64_t everyCalls = 0;
    bool windowed = false;

    static TimerPrintPolicy EachCall();
    static TimerPrintPolicy EveryMs(std::uint64_t ms);
    static TimerPrintPolicy EveryCalls(std::uint64_t calls);
    static TimerPrintPolicy Interval(std::uint64_t calls);
};

/// Process-wide metrics store. Counter observations and numeric sample series
/// live in separate tables, both addressed by name. A timer is a sample series
/// that records elapsed milliseconds.
class Metrics {
public:
    class TimerScope;

    static Metrics& Instance();

    /// @param recentCapacity How many recent samples the p95/p99 window keeps
    ///        per series. The process-wide Instance() uses the default.
    explicit Metrics(std::size_t recentCapacity = kDefaultRecentCapacity);
    ~Metrics();
    Metrics(const Metrics&) = delete;
    Metrics& operator=(const Metrics&) = delete;

    void IncrementCounter(const std::string& name, std::uint64_t delta = 1);
    bool GetCounter(const std::string& name, CounterSnapshot& counter) const;
    std::vector<CounterSnapshot> GetAllCounters() const;

    void AddSample(const std::string& name, double value, std::uint64_t items = 1,
                   const char* file = "", int line = 0);
    std::vector<double> GetSamples(const std::string& name) const;
    bool GetSummary(const std::string& name, Summary& summary) const;
    std::vector<Summary> GetAllSummaries() const;

    void StartTimer(const std::string& name, TimerPrintPolicy policy,
                    const char* file = "", int line = 0);
    void IncrementTimerItems(const std::string& name, std::uint64_t items = 1);
    double EndTimer(const std::string& name);
    TimerScope ScopeTimer(const std::string& name, TimerPrintPolicy policy,
                          const char* file = "", int line = 0);

    void Print() const;
    bool PrintIfDue(std::uint64_t intervalMs = 1000);
    void Reset();

private:
    struct Impl;
    std::unique_ptr<Impl> m_impl;
};

/// RAII timer returned by Metrics::ScopeTimer() / TIMER_SCOPE*.
class Metrics::TimerScope {
public:
    TimerScope(Metrics& metrics, std::string name, TimerPrintPolicy policy,
               const char* file, int line);
    ~TimerScope();

    TimerScope(const TimerScope&) = delete;
    TimerScope& operator=(const TimerScope&) = delete;
    TimerScope(TimerScope&& other) noexcept;
    TimerScope& operator=(TimerScope&& other) noexcept;

private:
    void End();
    Metrics* m_metrics = nullptr;
    std::string m_name;
    bool m_active = false;
};

} // namespace nexusflow

// ---------------------------------------------------------------------------
// Instrumentation macros
//
// All macros use the process-wide Metrics::Instance(). A name should be
// composed as "<module>.<label>" so it stays attributable.
//
//   TIMER_START(moduleName + ".Decode");
//   // do something
//   TIMER_STOP(moduleName + ".Decode");
//
// Aggregated timing reports every `ms` milliseconds or every `calls`
// measurements:
//
//   TIMER_START_AVERAGE_MS(moduleName + ".Batch", 5000);
//   TIMER_INCREMENT_AVERAGE(moduleName + ".Batch", batchSize);
//   // do something
//   TIMER_STOP_AVERAGE(moduleName + ".Batch");
//
// Scoped timing ends at scope exit and is preferable with early returns:
//
//   TIMER_SCOPE_AVERAGE_MS(moduleName + ".Preprocess", 5000);
//
// Record an already measured duration with TIMER_ADD_ITEMS. Wrap arguments
// containing commas in parentheses.
// ---------------------------------------------------------------------------

#define NEXUSFLOW_TIMER_CONCAT_INNER(a, b) a##b
#define NEXUSFLOW_TIMER_CONCAT(a, b) NEXUSFLOW_TIMER_CONCAT_INNER(a, b)

#define TIMER_START(name) \
    ::nexusflow::Metrics::Instance().StartTimer( \
        (name), ::nexusflow::TimerPrintPolicy::EachCall(), __FILE__, __LINE__)

#define TIMER_STOP(name) \
    ::nexusflow::Metrics::Instance().EndTimer((name))

#define TIMER_START_AVERAGE_MS(name, ms) \
    ::nexusflow::Metrics::Instance().StartTimer( \
        (name), ::nexusflow::TimerPrintPolicy::EveryMs(ms), __FILE__, __LINE__)

#define TIMER_START_AVERAGE_N(name, calls) \
    ::nexusflow::Metrics::Instance().StartTimer( \
        (name), ::nexusflow::TimerPrintPolicy::EveryCalls(calls), \
        __FILE__, __LINE__)

#define TIMER_STOP_AVERAGE(name) TIMER_STOP(name)

#define TIMER_INCREMENT_AVERAGE(name, items) \
    ::nexusflow::Metrics::Instance().IncrementTimerItems((name), (items))

#define TIMER_START_INTERVAL(name, calls) \
    ::nexusflow::Metrics::Instance().StartTimer( \
        (name), ::nexusflow::TimerPrintPolicy::Interval(calls), \
        __FILE__, __LINE__)

#define TIMER_STOP_INTERVAL(name) TIMER_STOP(name)

#define TIMER_SCOPE(name) \
    auto NEXUSFLOW_TIMER_CONCAT(nexusflowTimer_, __LINE__) = \
        ::nexusflow::Metrics::Instance().ScopeTimer( \
            (name), ::nexusflow::TimerPrintPolicy::EachCall(), \
            __FILE__, __LINE__)

#define TIMER_SCOPE_AVERAGE_MS(name, ms) \
    auto NEXUSFLOW_TIMER_CONCAT(nexusflowTimer_, __LINE__) = \
        ::nexusflow::Metrics::Instance().ScopeTimer( \
            (name), ::nexusflow::TimerPrintPolicy::EveryMs(ms), \
            __FILE__, __LINE__)

#define TIMER_ADD_ITEMS(name, ms, items) \
    ::nexusflow::Metrics::Instance().AddSample( \
        (name), ((ms) < 0.0 ? 0.0 : (ms)), (items), __FILE__, __LINE__)

#endif // NEXUSFLOW_METRICS_HPP

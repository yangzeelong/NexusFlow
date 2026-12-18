#include "nexusflow/Metrics.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "nexusflow/Logging.hpp"

namespace nexusflow {
namespace {

struct RecentWindow {
    /// Number of samples this window keeps; set by Reserve() from the owning
    /// Metrics instance, so the p95/p99 horizon is a run-time choice.
    std::size_t capacity = kDefaultRecentCapacity;

    void Reserve(std::size_t cap) {
        capacity = cap == 0 ? 1 : cap;
        values.reserve(capacity);
        moments.reserve(capacity);
    }

    std::vector<double> values;
    std::size_t cursor = 0;
    std::vector<std::chrono::steady_clock::time_point> moments;

    void Push(double value, std::chrono::steady_clock::time_point moment) {
        if (values.size() < capacity) {
            values.push_back(value);
            moments.push_back(moment);
            if (values.size() == capacity) {
                cursor = 0;
            }
            return;
        }
        values[cursor] = value;
        moments[cursor] = moment;
        cursor = (cursor + 1) % capacity;
    }

    double SpanMs() const {
        if (moments.size() < 2) {
            return 0.0;
        }
        // Moments are appended in chronological order, so the window's ends are
        // its oldest and newest slots; scanning the whole window is unnecessary.
        if (moments.size() < capacity || cursor == 0) {
            return std::chrono::duration<double, std::milli>(moments.back() - moments.front()).count();
        }
        const auto& oldest = moments[cursor];
        const auto& newest = moments[(cursor + capacity - 1) % capacity];
        return std::chrono::duration<double, std::milli>(newest - oldest).count();
    }

    std::vector<double> OrderedValues() const {
        if (values.size() < capacity || cursor == 0) {
            return values;
        }
        std::vector<double> ordered;
        ordered.reserve(values.size());
        ordered.insert(ordered.end(), values.begin() + static_cast<std::ptrdiff_t>(cursor), values.end());
        ordered.insert(ordered.end(), values.begin(), values.begin() + static_cast<std::ptrdiff_t>(cursor));
        return ordered;
    }

    void Percentiles(const double* requested, std::size_t count, double* out) const {
        for (std::size_t i = 0; i < count; ++i) {
            out[i] = 0.0;
        }
        if (values.empty()) {
            return;
        }
        std::vector<double> scratch(values);
        std::sort(scratch.begin(), scratch.end());
        for (std::size_t i = 0; i < count; ++i) {
            const std::size_t rank = PercentileIndex(requested[i], scratch.size());
            out[i] = scratch[rank];
        }
    }

    static std::size_t PercentileIndex(double percentile, std::size_t size) {
        return static_cast<std::size_t>(percentile * static_cast<double>(size - 1) + 0.5);
    }
};

struct SampleData {
    std::uint64_t calls = 0;
    std::uint64_t count = 0;
    double sum = 0.0;
    double last = 0.0;
    double min = 0.0;
    double max = 0.0;
    std::uint64_t callsSincePrint = 0;
    std::chrono::steady_clock::time_point lastPrint;
    std::chrono::steady_clock::time_point windowStart;
    std::uint64_t windowItems = 0;
    double windowServiceMs = 0.0;
    std::string file;
    int line = 0;
    RecentWindow recent;
    bool isTimer = false;
};

struct SampleSlot {
    std::string name;
    SampleData data;
};

struct CounterSlot {
    std::string name;
    std::uint64_t total = 0;
};

struct ActiveTimer {
    std::chrono::steady_clock::time_point started;
    TimerPrintPolicy policy;
    std::uint64_t items = 0;
    const char* file = "";
    int line = 0;
};

struct ActiveKey {
    const Metrics* owner = nullptr;
    std::string name;

    bool operator==(const ActiveKey& other) const {
        return owner == other.owner && name == other.name;
    }
};

struct ActiveKeyHash {
    std::size_t operator()(const ActiveKey& key) const {
        return std::hash<const Metrics*>()(key.owner) ^
               (std::hash<std::string>()(key.name) << 1);
    }
};

thread_local std::unordered_map<ActiveKey, std::vector<ActiveTimer>, ActiveKeyHash> g_activeTimers;

std::uint64_t ItemCount(std::uint64_t items) {
    return items == 0 ? 1 : items;
}

std::string BaseName(const std::string& path) {
    if (path.empty()) {
        return {};
    }
    const std::size_t slash = path.find_last_of("/\\");
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

struct CompletedSample {
    std::string name;
    double elapsedMs = 0.0;
    std::uint64_t items = 0;
    bool printSample = false;
    bool printAverage = false;
    bool windowed = false;
    Summary summary;
    std::uint64_t windowItems = 0;
    double windowWallMs = 0.0;
    double windowServiceMs = 0.0;
};

void Accumulate(SampleData& data, double value, std::uint64_t items,
                const char* file, int line) {
    const std::uint64_t counted = ItemCount(items);
    const double perItem = counted == 1
        ? value : value / static_cast<double>(counted);

    ++data.calls;
    data.count += counted;
    data.sum += value;
    data.last = perItem;
    data.recent.Push(perItem, std::chrono::steady_clock::now());
    if (data.calls == 1) {
        data.min = perItem;
        data.max = perItem;
        data.file = file != nullptr ? file : "";
        data.line = line;
    } else {
        data.min = std::min(data.min, perItem);
        data.max = std::max(data.max, perItem);
    }
}

void FillPercentiles(const SampleData& data, Summary& summary) {
    const double requested[2] = {0.95, 0.99};
    double out[2] = {0.0, 0.0};
    data.recent.Percentiles(requested, 2, out);
    summary.p95 = out[0];
    summary.p99 = out[1];
}

Summary MakeSummary(const std::string& name, const SampleData& data) {
    Summary summary;
    summary.name = name;
    summary.itemsTotal = data.count;
    summary.last = data.last;
    summary.sum = data.sum;
    summary.average = data.count == 0
        ? 0.0 : data.sum / static_cast<double>(data.count);
    summary.min = data.min;
    summary.max = data.max;
    summary.windowSamples = static_cast<std::uint64_t>(data.recent.values.size());
    summary.windowSpanMs = data.recent.SpanMs();
    summary.file = data.file;
    summary.line = data.line;
    return summary;
}

} // namespace

TimerPrintPolicy TimerPrintPolicy::EachCall() {
    TimerPrintPolicy policy;
    policy.printEachCall = true;
    return policy;
}

TimerPrintPolicy TimerPrintPolicy::EveryMs(std::uint64_t ms) {
    TimerPrintPolicy policy;
    policy.everyMs = ms;
    return policy;
}

TimerPrintPolicy TimerPrintPolicy::EveryCalls(std::uint64_t calls) {
    TimerPrintPolicy policy;
    policy.everyCalls = calls;
    return policy;
}

TimerPrintPolicy TimerPrintPolicy::Interval(std::uint64_t calls) {
    TimerPrintPolicy policy;
    policy.everyCalls = calls;
    policy.windowed = true;
    return policy;
}

struct Metrics::Impl {
    explicit Impl(std::size_t recentCapacity) : recentCapacity(recentCapacity == 0 ? 1 : recentCapacity) {}

    mutable std::mutex mutex;
    /// p95/p99 window size applied to every sample series of this instance.
    const std::size_t recentCapacity;
    std::vector<SampleSlot> samples;
    std::unordered_map<std::string, std::size_t> sampleIndex;
    std::vector<CounterSlot> counters;
    std::unordered_map<std::string, std::size_t> counterIndex;
    mutable std::mutex reportMutex;
    std::chrono::steady_clock::time_point lastReport;

    SampleSlot& EnsureSample(const std::string& name, bool timer) {
        const auto found = sampleIndex.find(name);
        if (found != sampleIndex.end()) {
            SampleSlot& slot = samples[found->second];
            if (timer) {
                slot.data.isTimer = true;
            }
            return slot;
        }
        SampleSlot slot;
        slot.name = name;
        slot.data.isTimer = timer;
        slot.data.recent.Reserve(recentCapacity);
        samples.push_back(std::move(slot));
        const std::size_t index = samples.size() - 1;
        sampleIndex.emplace(name, index);
        return samples[index];
    }

    const SampleSlot* FindSample(const std::string& name) const {
        const auto found = sampleIndex.find(name);
        return found == sampleIndex.end() ? nullptr : &samples[found->second];
    }

    CompletedSample RecordTimer(const std::string& name, double elapsedMs,
                                std::uint64_t items, const TimerPrintPolicy& policy,
                                std::chrono::steady_clock::time_point started,
                                std::chrono::steady_clock::time_point ended,
                                const char* file, int line);

    void PrintStats(const Summary& summary) const;
    void PrintWindow(const CompletedSample& sample) const;
    void PrintSample(const CompletedSample& sample) const;
};

CompletedSample Metrics::Impl::RecordTimer(
    const std::string& name, double elapsedMs, std::uint64_t items,
    const TimerPrintPolicy& policy,
    std::chrono::steady_clock::time_point started,
    std::chrono::steady_clock::time_point ended,
    const char* file, int line) {
    elapsedMs = std::max(0.0, elapsedMs);
    CompletedSample completed;
    completed.elapsedMs = elapsedMs;
    completed.items = ItemCount(items);
    completed.printSample = policy.printEachCall;

    const std::uint64_t counted = ItemCount(items);
    std::lock_guard<std::mutex> lock(mutex);
    SampleSlot& slot = EnsureSample(name, true);
    SampleData& data = slot.data;
    Accumulate(data, elapsedMs, items, file, line);
    ++data.callsSincePrint;
    data.windowItems += counted;
    data.windowServiceMs += elapsedMs;
    if (data.windowStart.time_since_epoch().count() == 0) {
        data.windowStart = started;
    }

    const bool dueByCalls = policy.everyCalls > 0 &&
        data.callsSincePrint >= policy.everyCalls;
    bool dueByTime = false;
    if (policy.everyMs > 0) {
        if (data.lastPrint.time_since_epoch().count() == 0) {
            data.lastPrint = started;
        }
        dueByTime = std::chrono::duration_cast<std::chrono::milliseconds>(
            ended - data.lastPrint).count() >=
            static_cast<std::int64_t>(policy.everyMs);
    }

    if (dueByCalls || dueByTime) {
        data.callsSincePrint = 0;
        data.lastPrint = ended;
        completed.printAverage = true;
        if (policy.windowed) {
            completed.windowed = true;
            completed.windowItems = data.windowItems;
            completed.windowWallMs = std::chrono::duration<double, std::milli>(
                ended - data.windowStart).count();
            completed.windowServiceMs = data.windowServiceMs;
            data.windowStart = ended;
            data.windowItems = 0;
            data.windowServiceMs = 0.0;
        } else {
            completed.summary = MakeSummary(slot.name, data);
            FillPercentiles(data, completed.summary);
        }
    }
    if (completed.printSample || completed.printAverage) {
        completed.name = slot.name;
    }
    return completed;
}

void Metrics::Impl::PrintStats(const Summary& summary) const {
    LOG_INFO("Execute '{}' for {} items cost: {:.3f} ms, "
             "avg: {:.3f} ms/item, p95/p99: {:.3f}/{:.3f} ms/item "
             "(window: {} samples / {:.1f} ms), "
             "min/max: {:.3f}/{:.3f} ms/item",
             summary.name, summary.itemsTotal, summary.sum,
             summary.average, summary.p95, summary.p99,
             summary.windowSamples, summary.windowSpanMs,
             summary.min, summary.max);
}

void Metrics::Impl::PrintWindow(const CompletedSample& sample) const {
    const double wallMs = sample.windowWallMs;
    const double itemsPerSecond = wallMs <= 0.0
        ? 0.0 : static_cast<double>(sample.windowItems) * 1000.0 / wallMs;
    const double avgItem = sample.windowItems == 0
        ? 0.0 : sample.windowServiceMs / static_cast<double>(sample.windowItems);
    LOG_INFO("Execute '{}' for {} items in {:.3f} ms, qps: {:.3f} items/s, "
             "avg: {:.3f} ms/item",
             sample.name, sample.windowItems, wallMs, itemsPerSecond, avgItem);
}

void Metrics::Impl::PrintSample(const CompletedSample& sample) const {
    if (sample.items <= 1) {
        LOG_INFO("Execute '{}' once cost: {:.3f} ms", sample.name, sample.elapsedMs);
        return;
    }
    LOG_INFO("Execute '{}' once: {} items cost: {:.3f} ms ({:.3f} ms/item)",
             sample.name, sample.items, sample.elapsedMs,
             sample.elapsedMs / static_cast<double>(sample.items));
}

Metrics::Metrics(std::size_t recentCapacity) : m_impl(new Impl(recentCapacity)) {}

Metrics::~Metrics() = default;

Metrics& Metrics::Instance() {
    static Metrics metrics(kDefaultRecentCapacity);
    return metrics;
}

void Metrics::IncrementCounter(const std::string& name, std::uint64_t delta) {
    if (name.empty() || delta == 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    const auto found = m_impl->counterIndex.find(name);
    if (found == m_impl->counterIndex.end()) {
        CounterSlot slot;
        slot.name = name;
        slot.total = delta;
        m_impl->counters.push_back(std::move(slot));
        m_impl->counterIndex.emplace(name, m_impl->counters.size() - 1);
        return;
    }
    m_impl->counters[found->second].total += delta;
}

bool Metrics::GetCounter(const std::string& name, CounterSnapshot& counter) const {
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    const auto found = m_impl->counterIndex.find(name);
    if (found == m_impl->counterIndex.end()) {
        return false;
    }
    const CounterSlot& slot = m_impl->counters[found->second];
    counter.name = slot.name;
    counter.total = slot.total;
    return true;
}

std::vector<CounterSnapshot> Metrics::GetAllCounters() const {
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    std::vector<CounterSnapshot> result;
    result.reserve(m_impl->counters.size());
    for (const auto& slot : m_impl->counters) {
        CounterSnapshot counter;
        counter.name = slot.name;
        counter.total = slot.total;
        result.push_back(std::move(counter));
    }
    return result;
}

void Metrics::AddSample(const std::string& name, double value, std::uint64_t items,
                        const char* file, int line) {
    if (name.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    SampleSlot& slot = m_impl->EnsureSample(name, false);
    Accumulate(slot.data, value, items, file, line);
}

std::vector<double> Metrics::GetSamples(const std::string& name) const {
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    const SampleSlot* slot = m_impl->FindSample(name);
    if (slot == nullptr || slot->data.count == 0) {
        return {};
    }
    return slot->data.recent.OrderedValues();
}

bool Metrics::GetSummary(const std::string& name, Summary& summary) const {
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    const SampleSlot* slot = m_impl->FindSample(name);
    if (slot == nullptr || slot->data.count == 0) {
        return false;
    }
    summary = MakeSummary(slot->name, slot->data);
    FillPercentiles(slot->data, summary);
    return true;
}

std::vector<Summary> Metrics::GetAllSummaries() const {
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    std::vector<Summary> result;
    result.reserve(m_impl->samples.size());
    for (const auto& slot : m_impl->samples) {
        if (slot.data.count == 0) {
            continue;
        }
        Summary summary = MakeSummary(slot.name, slot.data);
        FillPercentiles(slot.data, summary);
        result.push_back(std::move(summary));
    }
    return result;
}

void Metrics::StartTimer(const std::string& name, TimerPrintPolicy policy,
                         const char* file, int line) {
    if (name.empty()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(m_impl->mutex);
        m_impl->EnsureSample(name, true);
    }
    ActiveKey key;
    key.owner = this;
    key.name = name;
    g_activeTimers[key].push_back(
        ActiveTimer{std::chrono::steady_clock::now(), policy, 0, file, line});
}

void Metrics::IncrementTimerItems(const std::string& name, std::uint64_t items) {
    if (name.empty()) {
        return;
    }
    ActiveKey key;
    key.owner = this;
    key.name = name;
    const auto found = g_activeTimers.find(key);
    if (found == g_activeTimers.end() || found->second.empty()) {
        return;
    }
    found->second.back().items += items;
}

double Metrics::EndTimer(const std::string& name) {
    if (name.empty()) {
        return 0.0;
    }
    ActiveKey key;
    key.owner = this;
    key.name = name;
    const auto found = g_activeTimers.find(key);
    if (found == g_activeTimers.end() || found->second.empty()) {
        return 0.0;
    }
    const ActiveTimer active = found->second.back();
    found->second.pop_back();
    const auto ended = std::chrono::steady_clock::now();
    const double elapsedMs = std::chrono::duration<double, std::milli>(
        ended - active.started).count();
    const CompletedSample completed = m_impl->RecordTimer(
        name, elapsedMs, active.items, active.policy, active.started, ended,
        active.file, active.line);
    if (completed.printSample) {
        m_impl->PrintSample(completed);
    }
    if (completed.printAverage) {
        if (completed.windowed) {
            m_impl->PrintWindow(completed);
        } else {
            m_impl->PrintStats(completed.summary);
        }
    }
    return elapsedMs;
}

Metrics::TimerScope Metrics::ScopeTimer(const std::string& name,
                                        TimerPrintPolicy policy,
                                        const char* file, int line) {
    return TimerScope(*this, name, policy, file, line);
}

void Metrics::Print() const {
    std::vector<Summary> summaries;
    std::vector<CounterSnapshot> counters;
    {
        std::lock_guard<std::mutex> lock(m_impl->mutex);
        for (const auto& slot : m_impl->samples) {
            if (!slot.data.isTimer || slot.data.count == 0) {
                continue;
            }
            Summary summary = MakeSummary(slot.name, slot.data);
            FillPercentiles(slot.data, summary);
            summaries.push_back(std::move(summary));
        }
        counters.reserve(m_impl->counters.size());
        for (const auto& slot : m_impl->counters) {
            CounterSnapshot counter;
            counter.name = slot.name;
            counter.total = slot.total;
            counters.push_back(std::move(counter));
        }
    }
    for (const auto& summary : summaries) {
        m_impl->PrintStats(summary);
    }
    for (const auto& counter : counters) {
        LOG_INFO("Counter '{}' total: {}", counter.name, counter.total);
    }
}

bool Metrics::PrintIfDue(std::uint64_t intervalMs) {
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(m_impl->reportMutex);
    if (m_impl->lastReport.time_since_epoch().count() != 0 &&
        std::chrono::duration_cast<std::chrono::milliseconds>(
            now - m_impl->lastReport).count() < static_cast<std::int64_t>(intervalMs)) {
        return false;
    }
    m_impl->lastReport = now;
    Print();
    return true;
}

void Metrics::Reset() {
    {
        std::lock_guard<std::mutex> lock(m_impl->mutex);
        m_impl->samples.clear();
        m_impl->sampleIndex.clear();
        m_impl->counters.clear();
        m_impl->counterIndex.clear();
    }
    std::lock_guard<std::mutex> lock(m_impl->reportMutex);
    m_impl->lastReport = std::chrono::steady_clock::time_point();
}

Metrics::TimerScope::TimerScope(Metrics& metrics, std::string name,
                                TimerPrintPolicy policy, const char* file,
                                int line)
    : m_metrics(&metrics), m_name(std::move(name)), m_active(!m_name.empty()) {
    if (m_active) {
        m_metrics->StartTimer(m_name, policy, file, line);
    }
}

Metrics::TimerScope::~TimerScope() { End(); }

Metrics::TimerScope::TimerScope(TimerScope&& other) noexcept
    : m_metrics(other.m_metrics), m_name(std::move(other.m_name)), m_active(other.m_active) {
    other.m_metrics = nullptr;
    other.m_active = false;
}

Metrics::TimerScope& Metrics::TimerScope::operator=(TimerScope&& other) noexcept {
    if (this == &other) {
        return *this;
    }
    End();
    m_metrics = other.m_metrics;
    m_name = std::move(other.m_name);
    m_active = other.m_active;
    other.m_metrics = nullptr;
    other.m_active = false;
    return *this;
}

void Metrics::TimerScope::End() {
    if (m_active && m_metrics != nullptr) {
        m_metrics->EndTimer(m_name);
    }
    m_active = false;
}

} // namespace nexusflow

#ifndef NEXUSFLOW_MODULE_MODULE_METRICS_HPP
#define NEXUSFLOW_MODULE_MODULE_METRICS_HPP

#include <nexusflow/MetricsCollector.hpp>

#include <cstdint>
#include <string>

namespace nexusflow {

/**
 * @class ModuleMetrics
 * @brief Aggregate <MODULE>_WAIT / <MODULE>_PROCESS timers and
 *        <MODULE>_DROPPED / <MODULE>_FAILED / <MODULE>_JOIN_EXPIRED counters
 *        for one module.
 *
 * Internal component behind the `moduleMetrics` config switch. It owns the
 * normalized label names, their interned timer handles and the small RAII
 * scopes used by the dedicated source/stage loops. When disabled no clock is
 * read and no registry lock is taken.
 */
class ModuleMetrics {
public:
    class WaitScope {
    public:
        WaitScope() = default;
        WaitScope(WaitScope&& other) noexcept : m_metrics(other.m_metrics) { other.m_metrics = nullptr; }
        WaitScope& operator=(WaitScope&& other) noexcept {
            if (this != &other) {
                End();
                m_metrics = other.m_metrics;
                other.m_metrics = nullptr;
            }
            return *this;
        }
        WaitScope(const WaitScope&) = delete;
        WaitScope& operator=(const WaitScope&) = delete;
        ~WaitScope() { End(); }

        void End() {
            if (m_metrics != nullptr) {
                m_metrics->EndWait();
                m_metrics = nullptr;
            }
        }

    private:
        friend class ModuleMetrics;
        explicit WaitScope(ModuleMetrics* metrics) : m_metrics(metrics) {}
        ModuleMetrics* m_metrics = nullptr;
    };

    class ProcessScope {
    public:
        ProcessScope() = default;
        ProcessScope(ProcessScope&& other) noexcept : m_metrics(other.m_metrics) { other.m_metrics = nullptr; }
        ProcessScope& operator=(ProcessScope&& other) noexcept {
            if (this != &other) {
                End();
                m_metrics = other.m_metrics;
                other.m_metrics = nullptr;
            }
            return *this;
        }
        ProcessScope(const ProcessScope&) = delete;
        ProcessScope& operator=(const ProcessScope&) = delete;
        ~ProcessScope() { End(); }

        void End() {
            if (m_metrics != nullptr) {
                m_metrics->EndProcess();
                m_metrics = nullptr;
            }
        }

    private:
        friend class ModuleMetrics;
        explicit ProcessScope(ModuleMetrics* metrics) : m_metrics(metrics) {}
        ModuleMetrics* m_metrics = nullptr;
    };

    ModuleMetrics() = default;
    ModuleMetrics(const ModuleMetrics&) = delete;
    ModuleMetrics& operator=(const ModuleMetrics&) = delete;

    void Init(const std::string& moduleName, bool enabled, profiling::MetricsCollector& registry);

    bool Enabled() const { return m_enabled; }
    const std::string& ProcessLabel() const { return m_processLabel; }
    const std::string& WaitLabel() const { return m_waitLabel; }

    ProcessScope BeginProcess(bool countSample, const char* file, int line);
    WaitScope BeginWait(const char* file, int line);

    void RecordDropped(std::uint64_t count);
    void RecordFailed(std::uint64_t count = 1);
    void RecordJoinExpired(std::uint64_t count);

    static std::string NormalizeLabel(const std::string& moduleName);

private:
    void EndWait();
    void EndProcess();

    bool m_enabled = false;
    profiling::MetricsCollector* m_registry = nullptr;
    std::string m_processLabel;
    std::string m_waitLabel;
    profiling::MetricsCollector::TimerHandle m_processTimer = 0;
    profiling::MetricsCollector::TimerHandle m_waitTimer = 0;
    profiling::MetricsCollector::CounterHandle m_droppedCounter = 0;
    profiling::MetricsCollector::CounterHandle m_failedCounter = 0;
    profiling::MetricsCollector::CounterHandle m_joinExpiredCounter = 0;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MODULE_METRICS_HPP

#ifndef NEXUSFLOW_MODULE_MODULE_PROFILER_HPP
#define NEXUSFLOW_MODULE_MODULE_PROFILER_HPP

#include <nexusflow/MetricsCollector.hpp>

#include <cstdint>
#include <string>

namespace nexusflow {

/**
 * @class ModuleProfiler
 * @brief Aggregate <MODULE>_WAIT / <MODULE>_PROCESS timers and
 *        <MODULE>_DROPPED / <MODULE>_FAILED / <MODULE>_JOIN_EXPIRED counters
 *        for one module.
 *
 * Internal component behind the `moduleProfiler` config switch. It owns the
 * normalized label names, their interned timer handles and the small RAII
 * scopes used by the dedicated source/stage loops. When disabled no clock is
 * read and no registry lock is taken.
 */
class ModuleProfiler {
public:
    class WaitScope {
    public:
        WaitScope() = default;
        WaitScope(WaitScope&& other) noexcept : m_profiler(other.m_profiler) { other.m_profiler = nullptr; }
        WaitScope& operator=(WaitScope&& other) noexcept {
            if (this != &other) {
                End();
                m_profiler = other.m_profiler;
                other.m_profiler = nullptr;
            }
            return *this;
        }
        WaitScope(const WaitScope&) = delete;
        WaitScope& operator=(const WaitScope&) = delete;
        ~WaitScope() { End(); }

        void End() {
            if (m_profiler != nullptr) {
                m_profiler->EndWait();
                m_profiler = nullptr;
            }
        }

    private:
        friend class ModuleProfiler;
        explicit WaitScope(ModuleProfiler* profiler) : m_profiler(profiler) {}
        ModuleProfiler* m_profiler = nullptr;
    };

    class ProcessScope {
    public:
        ProcessScope() = default;
        ProcessScope(ProcessScope&& other) noexcept : m_profiler(other.m_profiler) { other.m_profiler = nullptr; }
        ProcessScope& operator=(ProcessScope&& other) noexcept {
            if (this != &other) {
                End();
                m_profiler = other.m_profiler;
                other.m_profiler = nullptr;
            }
            return *this;
        }
        ProcessScope(const ProcessScope&) = delete;
        ProcessScope& operator=(const ProcessScope&) = delete;
        ~ProcessScope() { End(); }

        void End() {
            if (m_profiler != nullptr) {
                m_profiler->EndProcess();
                m_profiler = nullptr;
            }
        }

    private:
        friend class ModuleProfiler;
        explicit ProcessScope(ModuleProfiler* profiler) : m_profiler(profiler) {}
        ModuleProfiler* m_profiler = nullptr;
    };

    ModuleProfiler() = default;
    ModuleProfiler(const ModuleProfiler&) = delete;
    ModuleProfiler& operator=(const ModuleProfiler&) = delete;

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

#endif // NEXUSFLOW_MODULE_MODULE_PROFILER_HPP

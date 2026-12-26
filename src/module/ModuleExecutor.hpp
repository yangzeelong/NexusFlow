#ifndef NEXUSFLOW_MODULE_MODULE_EXECUTOR_HPP
#define NEXUSFLOW_MODULE_MODULE_EXECUTOR_HPP

#include "ModuleMetrics.hpp"

#include <chrono>
#include <cstddef>
#include <mutex>
#include <string>

namespace nexusflow {

class Message;
class ModuleRuntime;

/// Result of one non-blocking execution step; see ModuleRuntime::RunStep().
struct PoolStepResult {
    bool didWork = false;
    bool blocked = false;
};

/**
 * @class ModuleExecutor
 * @brief The single execution kernel for one ModuleRuntime.
 *
 * It drives the dedicated source/stage loops, the join loop and the pooled
 * non-blocking step. It owns invocation-time state (the pull cursor and the
 * source-blocked flag) and calls the module through one InvokeOnce() protocol.
 * Thread ownership, pool registration, stop signalled exit publication remain
 * in ModuleRuntime.
 */
class ModuleExecutor {
public:
    explicit ModuleExecutor(ModuleRuntime& runtime);
    ModuleExecutor(const ModuleExecutor&) = delete;
    ModuleExecutor& operator=(const ModuleExecutor&) = delete;

    void RunLoop();
    PoolStepResult RunStep();
    void ReportBlockedWaitEnded();
    std::size_t OutputRoom() const;

private:
    struct InvocationResult {
        bool succeeded = false;
        bool produced = false;
    };

    void RunJoin();
    InvocationResult InvokeOnce(Message& message, ModuleMetrics::ProcessScope* processScope = nullptr,
                                bool joined = false);
    bool QueryIdleDeadline(std::chrono::steady_clock::time_point& outDeadline);
    InvocationResult InvokeIdleTimeoutOnce();
    bool DropPulledMessageIfStopping();
    bool TryPullMessage(Message& out);
    bool PullMessage(Message& out, std::chrono::milliseconds timeout);
    bool PullMessageUntil(Message& out, const std::chrono::steady_clock::time_point& deadline);
    bool StopObserved() const;
    bool AllInputsShutdown() const;
    bool AllOutputsShutdown() const;
    bool ConsumeBlockedFlag();
    void IdleAfterEmptyOutput();
    void RecordExecutionError(const std::string& message);

    ModuleRuntime& m_runtime;
    std::size_t m_pullCursor = 0;
    bool m_sourceBlocked = false;
    mutable std::mutex m_blockedMutex;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MODULE_EXECUTOR_HPP

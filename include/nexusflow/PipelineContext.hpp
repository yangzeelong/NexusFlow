#ifndef NEXUSFLOW_PIPELINE_CONTEXT_HPP
#define NEXUSFLOW_PIPELINE_CONTEXT_HPP

#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/QueueFullPolicy.hpp>
#include <nexusflow/Logging.hpp>
#include <nexusflow/Metrics.hpp>
#include <nexusflow/ThreadPoolMapping.hpp>

#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>

namespace nexusflow {

class Pipeline;  // lifecycle owner
class ModuleRuntime;

/**
 * @class PipelineContext
 * @brief Services shared by all modules of one Pipeline.
 *
 * A pipeline owns one context and hands it to every module before Init() runs
 * (see Module::GetContext()). It deliberately contains only cross-module
 * services; the graph, the edge queues and the module tables stay private to
 * Pipeline::Impl.
 *
 * The context is optional from a module's point of view: modules that do not
 * care about per-pipeline logging, profiling, stop signals or custom metrics
 * keep using the process-wide defaults and do not need to touch it.
 *
 * Thread safety: all query and mutate methods are safe to call from module
 * worker threads while the pipeline runs.
 */
class PipelineContext {
public:
    explicit PipelineContext(std::string name);
    ~PipelineContext();

    PipelineContext(const PipelineContext&) = delete;
    PipelineContext& operator=(const PipelineContext&) = delete;

    /// Name of the pipeline this context belongs to (the graph name).
    const std::string& GetName() const;

    /// Installs a sink for records logged by this pipeline's module threads.
    /// Passing nullptr removes the override and falls back to the process-wide
    /// sink. The override only affects threads owned by this pipeline.
    /// Chainable, like the other setters on this context.
    PipelineContext& SetSink(std::shared_ptr<log::LogSink> sink);
    std::shared_ptr<log::LogSink> GetSink() const;
    bool HasOwnSink() const;

    /// Metrics owned by this pipeline. Modules use this for custom samples,
    /// timers and counters so each pipeline's diagnostics stay isolated.
    Metrics& GetMetrics() { return m_metrics; }

    /**
     * @brief Enables or disables per-message profiling for this pipeline.
     *
     * When enabled, every message a module dispatches carries the accumulated
     * per-stage elapsed times (`MessageMeta::GetMessageTimings()`). That chain
     * copies a map on every hop: measured on a 3-stage linear pipeline it cost
     * roughly 2x the end-to-end throughput, so it is **off by default**.
     *
     * Chainable with the other setters:
     *     pipeline->GetContext()->SetSink(sink).EnableMessageMetrics();
     *
     * Safe to call while the pipeline runs; modules observe the change on their
     * next message. This is the only per-message timing switch.
     */
    PipelineContext& EnableMessageMetrics(bool enabled = true);

    /// Whether this pipeline's modules record per-message stage timings.
    bool MessageMetricsEnabled() const { return m_messageMetricsEnabled.load(std::memory_order_relaxed); }

    /**
     * @brief Sets how many host threads drive the modules of this pipeline.
     * @details 0 (the default) keeps the historical model: every module owns
     * one thread. A positive value shares that many threads between the
     * modules; the packing is chosen by WithThreadPoolMapping(): kContiguous
     * (default) gives each thread a block of consecutive stages and only the
     * block boundaries cross cores, while kRoundRobin deals module i to thread
     * i % threadCount. Either way the assignment is fixed for the run, which is
     * what lets a worker keep its single-writer counters.
     * Join modules (a sink with several synchronised inputs) block on
     * every input of a group and therefore keep their own thread.
     *
     * Chainable with the other setters:
     *     pipeline->GetContext()->WithThreadPoolSize(4);
     *
     * Must be set before Start(); the value is read when the pipeline
     * starts and stays fixed for that run.
     */
    PipelineContext& WithThreadPoolSize(std::size_t threadCount);

    /// Threads the next Start() will share between this pipeline's modules;
    /// 0 means one thread per module.
    std::size_t GetThreadPoolSize() const;

    /**
     * @brief How the next Start() packs modules into the pool's threads.
     *
     * kContiguous (default) gives each thread a run of consecutive stages;
     * kRoundRobin deals them out one per thread. Ignored when the pool size
     * is 0. Must be set before Start().
     */
    PipelineContext& WithThreadPoolMapping(ThreadPoolMapping mapping);

    /// See WithThreadPoolMapping().
    ThreadPoolMapping GetThreadPoolMapping() const;

    /** Selects what modules do when an output queue is full (default kBlock).
     *  Set it before Start(): the dispatcher and each edge freeze the policy when
     *  the run starts, so changing it while running is not supported. */
    PipelineContext& WithQueueFullPolicy(QueueFullPolicy policy);
    QueueFullPolicy GetQueueFullPolicy() const;

    /**
     * @brief Opts this pipeline into strict topology/policy preflight (default off).
     * @details Strict mode makes Start() refuse a run it is not certified for
     * (a shared thread pool, a multi-input join, a fan-out, or a non-blocking
     * queue policy) with FAILED_STRICT_MODE_UNSUPPORTED before any queue or
     * worker is touched. It is certified only for a single-threaded, linear graph
     * with one output per stage. Must be set before Start().
     */
    PipelineContext& EnableStrictLifecycle(bool enabled = true);
    bool StrictLifecycleEnabled() const;

private:
    friend class Pipeline;
    friend class ModuleRuntime;
    friend class ModuleExecutor;

    /// Per-run execution result: reset by Pipeline::Start(), updated by the
    /// first module invocation that fails during the run, and exposed through
    /// PipelineSnapshot::code/msg.
    void ResetRunError();
    void RecordRunError(const std::string& moduleName, const std::string& message);

    struct RunErrorState {
        ErrorCode code = ErrorCode::SUCCESS;
        std::string message;
    };
    RunErrorState GetRunError() const;

    std::string m_name;

    mutable std::mutex m_sinkMutex;
    std::shared_ptr<log::LogSink> m_sink;

    Metrics m_metrics;

    /// Guards the per-run execution result below.
    mutable std::mutex m_runErrorMutex;
    ErrorCode m_runErrorCode = ErrorCode::SUCCESS;
    std::string m_runErrorMessage;
    /// See EnableMessageMetrics(): pressing this switch is the only pipeline-wide
    /// reason to pay for the per-message timing map.
    std::atomic<bool> m_messageMetricsEnabled{false};
    /// 0 means one thread per module; see WithThreadPoolSize().
    std::atomic<std::size_t> m_threadPoolSize{0};
    /// See WithThreadPoolMapping(); stored as int like the other enums.
    std::atomic<int> m_threadPoolMapping{static_cast<int>(ThreadPoolMapping::kContiguous)};
    /// Stored as int because every trivially copyable enum works that way.
    std::atomic<int> m_queueFullPolicy{static_cast<int>(QueueFullPolicy::kBlock)};
    /// See EnableStrictLifecycle(): off means no preflight certification.
    std::atomic<bool> m_strictLifecycle{false};
};

} // namespace nexusflow

#endif // NEXUSFLOW_PIPELINE_CONTEXT_HPP

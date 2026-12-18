#ifndef NEXUSFLOW_MODULE_MODULE_RUNTIME_HPP
#define NEXUSFLOW_MODULE_MODULE_RUNTIME_HPP

#include "base/Define.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "module/ModuleCounters.hpp"
#include "module/ModuleExecutor.hpp"
#include "module/ModuleMetrics.hpp"
#include "module/ModuleRunOptions.hpp"
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Logging.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/QueueFullPolicy.hpp>
#include <nexusflow/common/ViewPtr.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace nexusflow {

class PipelineContext;

namespace core { class ThreadPool; }

/**
 * @class ModuleRuntime
 * @brief Facade and host for one Module: wiring, lifecycle, thread/pool
 *        ownership, exit state and snapshot queries.
 *
 * The actual execution kernel lives in ModuleExecutor, parsed configuration in
 * ModuleRunOptions, counters in ModuleCounters and aggregate timers in
 * ModuleMetrics. Per-message timing lives privately in Module. ModuleRuntime
 * only hosts these collaborators and forwards the small query surface used by
 * Pipeline, ThreadPool and white-box tests.
 */
class ModuleRuntime : public std::enable_shared_from_this<ModuleRuntime> {
public:
    ModuleRuntime(const std::shared_ptr<Module>& module, const Config& config,
                  const std::shared_ptr<PipelineContext>& context = nullptr);

    /**
     * @brief Destructor. A runtime that still owns a joinable thread is stopped
     *        here rather than detached: a detached loop would keep touching this
     *        module and its queues after the owner is gone.
     */
    ~ModuleRuntime();

    ModuleRuntime(const ModuleRuntime&) = delete;
    ModuleRuntime& operator=(const ModuleRuntime&) = delete;

    // --- Wiring (done by the Pipeline at Init) ---

    /// Registers one input edge. Throws on a duplicate name.
    void AddInputQueue(const std::string& name, ViewPtr<MessageQueue> queue);

    /// Registers one output edge; the Dispatcher delivers to it.
    void AddOutputQueue(const std::string& name, ViewPtr<MessageQueue> queue);

    std::shared_ptr<Module>& GetModule() { return m_module; }

    std::string GetModuleName() const { return m_module->GetModuleName(); }

    /// Edges this runtime writes to, as the loop and the pool see them.
    /// A reference: Pipeline::Push() reads it once per injected message.
    const std::vector<ViewPtr<MessageQueue>>& GetOutputQueues() const {
        static const std::vector<ViewPtr<MessageQueue>> kNoOutputs;
        if (!m_dispatcher) {
            return kNoOutputs;
        }
        return m_dispatcher->GetOutputQueues();
    }

    // --- Lifecycle ---

    ErrorCode Init();

    ErrorCode DeInit();

    /// Preflight used by Pipeline before starting any module or attaching a pool.
    ErrorCode ValidateStart() const;

    /**
     * @brief Prepares the run and starts executing it.
     * @details In dedicated-thread mode this creates and owns the thread that
     * runs RunLoop(); in ThreadPool mode it registers the runtime with the
     * attached pool and creates no thread.
     */
    ErrorCode Start();

    /**
     * @brief Requests the stop of the loop and synchronously waits for it to
     *        exit.
     */
    ErrorCode Stop();

    /**
     * @brief Hands the next Start() to a shared pool instead of a private
     *        thread. Pass nullptr to go back to one thread per module.
     */
    void AttachThreadPool(core::ThreadPool* pool) { m_pool = pool; }

    /// Closes the edges this module feeds, see Dispatcher::ShutdownOutputs().
    void ShutdownOutputs() {
        if (m_dispatcher) {
            m_dispatcher->ShutdownOutputs();
        }
    }

    /// Whether this runtime was started (and is therefore joinable/pooled).
    bool IsStarted() const { return m_workThread.joinable() || m_poolStarted; }

    /// Whether the loop of a previous run is still executing.
    bool IsWorkerRunning() const;

    /// Whether this runtime drives a source module.
    bool IsSource() const { return m_inputQueuesFlat.empty(); }

    /// True when this runtime joins several inputs into one message, i.e. when
    /// it cannot share a thread with other modules.
    bool HasJoinInputs() const { return m_options.syncInputs; }

    /// Prepares the loop for one run: clears the stop flag and the exit state.
    void PrepareForStart();

    /// Blocks until the current run's loop has published its exit.
    void WaitUntilExited();

    /// Marks the loop of the current run as finished without running it.
    void MarkExited();

    /**
     * @brief Evaluates IsPassiveSource() once for the upcoming run and freezes it.
     * @details Pipeline::Start() calls this for every actor after all Module::Init()
     * calls and before any worker starts. The slow Push path and the
     * injection-target cache read this frozen value instead of calling the
     * virtual again while workers may be running Process().
     */
    void FreezePassiveSource() {
        m_passiveSourceValue = m_module && m_module->IsPassiveSource();
        m_passiveSourceFrozen = true;
    }

    /// Whether the frozen passive-source decision is true (false before freeze).
    bool FrozenPassiveSource() const { return m_passiveSourceValue; }

    /// Clears the frozen decision so a standalone next Start() re-evaluates it.
    void UnfreezePassiveSource() {
        m_passiveSourceFrozen = false;
        m_passiveSourceValue = false;
    }

    /// A passive source has no pool-side producer: Pipeline::Push() writes its
    /// output edges from the caller's thread, so those edges must keep blocking.
    void SetExternalProducer(bool external) { m_externalProducer = external; }
    bool ExternalProducer() const { return m_externalProducer; }

    /// Freezes the run's queue-full policy so Start() does not re-read the context.
    void FreezeQueueFullPolicy(QueueFullPolicy policy) {
        m_queueFullPolicy = policy;
        m_queueFullPolicyFrozen = true;
    }

    /// Clears the frozen policy flag so a standalone next Start() re-reads the context.
    void UnfreezeQueueFullPolicy() { m_queueFullPolicyFrozen = false; }

    /// Queue-full policy frozen for the current run (Start()).
    QueueFullPolicy QueueFullPolicyForRun() const { return m_queueFullPolicy; }

    // --- Execution (forwarded to ModuleExecutor) ---

    /// Runs the module until the loop observes a stop or every responsible queue
    /// is closed. Used by the dedicated thread and by Join modules.
    void RunLoop();

    /**
     * @brief One non-blocking unit of work, used when a shared pool hosts this
     *        runtime.
     */
    PoolStepResult RunStep();

    const std::vector<ViewPtr<MessageQueue>>& OutputQueues() const { return m_outputQueues; }
    const std::vector<ViewPtr<MessageQueue>>& InputQueues() const { return m_inputQueuesFlat; }

    /// Edges a source fills; used to decide what an empty invocation waits on.
    void SetOutputQueues(const std::vector<ViewPtr<MessageQueue>>& queues) { m_outputQueues = queues; }

    // --- Counters ---

    std::uint64_t ProcessTotalCount() const { return m_counters.ProcessTotalCount(); }

    std::uint64_t DroppedCount() const { return m_counters.DroppedCount(); }

    /// Collects this module's per-edge kDropCurrent refusals for the snapshot.
    void CollectEdgeDropCounts(std::unordered_map<const MessageQueue*, std::uint64_t>& out) const {
        if (m_dispatcher) {
            m_dispatcher->CollectEdgeDropCounts(out);
        }
    }

    /// Returns false once a second thread recorded a drop or a failure.
    bool CountersAreSingleWriter() const { return m_counters.CountersAreSingleWriter(); }

    /// Bumps the drop counter.
    void RecordDropped(std::uint64_t count = 1) {
        m_counters.RecordDropped(count);
        m_moduleMetrics.RecordDropped(count);
    }

    std::uint64_t JoinExpiredCount() const { return m_counters.JoinExpiredCount(); }

    std::uint64_t FailedCount() const { return m_counters.FailedCount(); }

    /// Milliseconds the most recent stop spent waiting for this module's loop to
    /// return once it had been asked to.
    std::uint64_t LastExitLoopMs() const { return m_lastExitLoopMs.load(std::memory_order_relaxed); }

    /// Forgets the previous stop's timing, so a snapshot taken during the next
    /// run does not report how the previous one ended.
    void ResetStopTiming() { m_lastExitLoopMs.store(0, std::memory_order_relaxed); }

    // --- Metrics (aggregate ModuleMetrics view) ---

    /// True when this module opted into per-module aggregate timers.
    bool MetricsEnabled() const { return m_moduleMetrics.Enabled(); }

    /// Label this module reports its process timer under ("<MODULE>_PROCESS");
    /// empty when metrics are off.
    const std::string& ProcessTimerLabel() const { return m_moduleMetrics.ProcessLabel(); }

    /// Label this module reports its wait timer under ("<MODULE>_WAIT"); empty
    /// when metrics are off.
    const std::string& WaitTimerLabel() const { return m_moduleMetrics.WaitLabel(); }

    /**
     * @brief Normalizes a module name into a metrics label fragment.
     * @details ASCII letters and digits are kept (letters upper-cased), every
     * other character becomes '_', and a label that would start with a digit is
     * prefixed with '_'. Two modules whose names normalize to the same fragment
     * would share one aggregate, so Pipeline::Init() rejects that collision
     * before any run starts instead of silently merging their timings.
     */
    static std::string NormalizeMetricsLabel(const std::string& moduleName);

    /**
     * @brief Records that a module's blocking call came back without work.
     */
    void ReportBlockedWaitEnded() { m_executor.ReportBlockedWaitEnded(); }

private:
    friend class ModuleExecutor;

    /// Registry the work loop reports to: the pipeline context's own registry
    /// when one is attached, otherwise the process-wide singleton.
    Metrics& MetricsRegistry();

    /// Publishes the loop exit exactly once and wakes any waiters.
    void PublishExit();

private:
    std::shared_ptr<Module> m_module;
    std::shared_ptr<PipelineContext> m_context;
    std::shared_ptr<dispatcher::Dispatcher> m_dispatcher;

    std::thread m_workThread;
    /// Non-null while this runtime is hosted by a shared pool.
    core::ThreadPool* m_pool = nullptr;
    /// True between Start() and Stop() while the loop runs on that pool.
    bool m_poolStarted = false;

    /// True when Module::DeInit completed since the last successful Init.
    bool m_deinitialized = false;

    std::atomic<std::uint64_t> m_lastExitLoopMs{0};

    bool m_externalProducer = false;
    bool m_passiveSourceFrozen = false;
    bool m_passiveSourceValue = false;
    bool m_queueFullPolicyFrozen = false;
    QueueFullPolicy m_queueFullPolicy = QueueFullPolicy::kBlock;
    std::unordered_map<std::string, ViewPtr<MessageQueue>> m_inputQueueMap;

    /// The same queues as m_inputQueueMap, in insertion order.
    std::vector<ViewPtr<MessageQueue>> m_inputQueuesFlat;

    /// Edges a source fills; used to decide what an empty invocation should wait
    /// on.
    std::vector<ViewPtr<MessageQueue>> m_outputQueues;

    std::atomic<bool> m_stopFlag{false};

    mutable std::mutex m_loopMutex;
    mutable std::condition_variable m_loopCv;
    /// True when no loop of the current run is executing: it starts out true, and
    /// PrepareForStart() clears it before the loop is spawned.
    bool m_loopExited = true;

    ModuleRunOptions m_options;
    ModuleCounters m_counters;
    ModuleMetrics m_moduleMetrics;
    ModuleExecutor m_executor;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MODULE_RUNTIME_HPP

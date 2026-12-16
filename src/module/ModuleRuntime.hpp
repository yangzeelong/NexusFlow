#ifndef NEXUSFLOW_MODULE_MODULE_RUNTIME_HPP
#define NEXUSFLOW_MODULE_MODULE_RUNTIME_HPP

#include "base/Define.hpp"
#include "dispatcher/Dispatcher.hpp"
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Logging.hpp>
#include <nexusflow/MetricsCollector.hpp>
#include <nexusflow/Module.hpp>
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
 * @brief Owns the execution of one Module: its thread, its queues and its counters.
 *
 * The class merges what used to be ModuleActor (lifecycle, thread ownership) and
 * core::Worker (loop, pulling, counting). One Module has exactly one
 * ModuleRuntime, and the runtime is the only place that "framework logic" runs:
 * pulling from input edges, invoking Process(), handing outputs to the
 * Dispatcher, and publishing stop/exit state to the Pipeline.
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

    // Runtimes own a thread and are unique; they are not copied or moved.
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
    std::vector<ViewPtr<MessageQueue>> GetOutputQueues() const {
        if (!m_dispatcher) {
            return std::vector<ViewPtr<MessageQueue>>();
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
     * attached pool and creates no thread. A runtime that fails validation
     * creates nothing, so a retry reports the configuration error again.
     */
    ErrorCode Start();

    /**
     * @brief Requests the stop of the loop and synchronously waits for it to
     *        exit. In dedicated-thread mode this joins the owned thread; in
     *        ThreadPool mode it waits for the exit state instead of joining a
     *        thread it does not own.
     */
    ErrorCode Stop();

    /**
     * @brief Hands the next Start() to a shared pool instead of a private
     *        thread. Pass nullptr to go back to one thread per module.
     * @details The pool must already be attached when Start() runs: it is told
     * about the runtime there, and it is started by the pipeline once every
     * module has been started. Join runtimes ignore the pool.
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
    bool HasJoinInputs() const { return m_syncInputs; }

    /// Prepares the loop for one run: clears the stop flag and the exit state.
    void PrepareForStart();

    /// Blocks until the current run's loop has published its exit.
    void WaitUntilExited();

    /// Marks the loop of the current run as finished without running it.
    void MarkExited();

    /// A passive source has no pool-side producer: Pipeline::Push() writes its
    /// output edges from the caller's thread, so those edges must keep blocking.
    void SetExternalProducer(bool external) { m_externalProducer = external; }
    bool ExternalProducer() const { return m_externalProducer; }

    // --- Execution ---

    /// Runs the module until the loop observes a stop or every responsible queue
    /// is closed. Used by the dedicated thread and by Join modules.
    void RunLoop();

    /**
     * @brief One non-blocking unit of work, used when a shared pool hosts this
     *        runtime (see PipelineContext::WithThreadPoolSize()).
     * @details A pooled thread cannot afford the blocking waits of RunLoop():
     * a stage pulls only what is already queued, and a source gets exactly one
     * invocation. Returns true when this step advanced at least one unit of
     * work, false when there was nothing to do, so the caller can break out of
     * its turn budget and move on to the next module it hosts.
     *
     * Join runtimes are not stepped: RunJoin() waits for a whole group and
     * keeps a dedicated thread. RunStep() reports false for them.
     */
    bool RunStep();

    /// True when the last RunStep() stopped because an output edge was full.
    /// Written and read by the owning slot only, so no atomics are needed.
    bool BlockedOnOutputs() const { return m_outputsBlocked; }

    /// Free slots in the tightest bounded output edge.
    /// SIZE_MAX when every output edge is unbounded (or there is none).
    std::size_t OutputRoom() const;

    const std::vector<ViewPtr<MessageQueue>>& OutputQueues() const { return m_outputQueues; }
    const std::vector<ViewPtr<MessageQueue>>& InputQueues() const { return m_inputQueuesFlat; }

    /// Edges a source fills; used to decide what an empty invocation waits on.
    void SetOutputQueues(const std::vector<ViewPtr<MessageQueue>>& queues) { m_outputQueues = queues; }

    // --- Counters ---

    /**
     * @brief Process() calls this runtime has made.
     * @details Every invocation counts exactly once whether it succeeded or
     * threw, and a source turn that produced nothing is still one call. The
     * successful calls are this total minus FailedCount(); because the two are
     * sampled independently, ModuleSnapshot::SucceededTotal() performs exactly
     * that subtraction with a clamp, so it cannot underflow. Its value is exact
     * only on a quiesced snapshot — a successful Stop() and every worker loop
     * exited — and is an approximation while the run is going, like every other
     * cross-counter snapshot (AGENTS.md §5).
     */
    std::uint64_t ProcessTotalCount() const {
        ObserveCounters();
        return m_processTotal.load(std::memory_order_relaxed);
    }

    /**
     * @brief Messages this module lost inside itself.
     * @details Only drops that cannot be attributed to one output edge: partial
     * joined groups that hit the join timeout, their stop cleanup, and a message
     * pulled right before Stop was observed. Output-edge losses are counted by the
     * edge (a kDropCurrent refusal by the dispatcher, an eviction or a shutdown
     * clear by the queue), so this must not aggregate them.
     */
    std::uint64_t DroppedCount() const {
        ObserveCounters();
        return m_droppedCount.load(std::memory_order_relaxed);
    }

    /// Collects this module's per-edge kDropCurrent refusals for the snapshot.
    void CollectEdgeDropCounts(std::unordered_map<const MessageQueue*, std::uint64_t>& out) const {
        if (m_dispatcher) {
            m_dispatcher->CollectEdgeDropCounts(out);
        }
    }

    /// Returns false once a second thread recorded a drop or a failure, i.e.
    /// once these counters are no longer driven by the loop thread alone.
    bool CountersAreSingleWriter() const { return m_counterWriters.load(std::memory_order_acquire) == 1U; }

    /// Bumps the drop counter.
    void RecordDropped(std::uint64_t count = 1) {
        EnterMultiWriter();
        AddDropped(count);
    }

    /**
     * @brief Partial joined messages dropped after the join timeout.
     * @details A subset of DroppedCount(), broken out because it is a different
     * failure: the inputs arrived, one of them just arrived too late.
     */
    std::uint64_t JoinExpiredCount() const {
        ObserveCounters();
        return m_joinExpiredCount.load(std::memory_order_relaxed);
    }

    /**
     * @brief Calls that threw, always a subset of ProcessTotalCount().
     * @details Counted per call, never per message: a call that throws is still
     * one completed Process() invocation, so processTotal and failedTotal stay
     * consistent by construction and success = processTotal - failedTotal. The
     * failures are recorded only by the real invocation path, never by hand.
     */
    std::uint64_t FailedCount() const {
        ObserveCounters();
        return m_failedCount.load(std::memory_order_relaxed);
    }

    /// Milliseconds the most recent stop spent waiting for this module's loop to
    /// return once it had been asked to.
    std::uint64_t LastExitLoopMs() const { return m_lastExitLoopMs.load(std::memory_order_relaxed); }

    /// Forgets the previous stop's timing, so a snapshot taken during the next
    /// run does not report how the previous one ended.
    void ResetStopTiming() { m_lastExitLoopMs.store(0, std::memory_order_relaxed); }

    // --- Profiling ---

    /// True when this module opted into per-module profiler timers.
    bool ProfilingEnabled() const { return m_profileTimers; }

    /// Label this module reports its process timer under ("<MODULE>_PROCESS");
    /// empty when profiling is off.
    const std::string& ProcessTimerLabel() const { return m_processLabel; }

    /// Label this module reports its wait timer under ("<MODULE>_WAIT"); empty
    /// when profiling is off.
    const std::string& WaitTimerLabel() const { return m_waitLabel; }

    /**
     * @brief Normalizes a module name into a profiler label fragment.
     * @details ASCII letters and digits are kept (letters upper-cased), every
     * other character becomes '_', and a label that would start with a digit is
     * prefixed with '_'. Two modules whose names normalize to the same fragment
     * would share one aggregate, so Pipeline::Init() rejects that collision
     * before any run starts instead of silently merging their timings.
     */
    static std::string NormalizeProfilingLabel(const std::string& moduleName);

    /**
     * @brief Records that a module's blocking call came back without work.
     * @details Only a source that owns a wait can say this: a decoder that
     * blocked on a device until the run stopped produced nothing, but there is
     * no reason to back it off — it just spent its whole turn waiting. The flag
     * is cleared by the loop before the next invocation, so it only describes
     * the call that has just returned.
     */
    void NoteBlockedWait() {
        std::lock_guard<std::mutex> lock(m_blockedMutex);
        m_sourceBlocked = true;
    }

private:
    /// Registry the work loop reports to: the pipeline context's own registry
    /// when one is attached, otherwise the process-wide singleton.
    profiling::MetricsCollector& Profiler();

    /// Reads the per-module tuning knobs and pre-builds the timer labels.
    void LoadConfig();

    /// Drives a Join module: collects one group per pass from every input.
    void RunJoin();

    /// Drops a just-pulled message if stop was observed before Process entry.
    bool DropPulledMessageIfStopping();

    /// Publishes the loop exit exactly once and wakes any waiters.
    void PublishExit();

    /// Records the first module execution failure of this run on the context.
    void RecordExecutionError(const std::string& message);

    /// Waits for one message from any input edge, round-robin.
    bool PullMessage(Message& out, std::chrono::milliseconds timeout);

    /// Non-blocking form of PullMessage(): only what is already queued.
    bool TryPullMessage(Message& out);

    /**
     * @brief Handles a source invocation that produced nothing.
     * @details The old mechanism slept a fixed `sourceIdleMs` after every empty
     * invocation, which throttles the producer by wall-clock time. The real
     * signal that a source is ahead of the pipeline is a full output edge, so
     * this parks on that edge when one is full and paces by the idle budget
     * otherwise (see the implementation for the three cases).
     */
    void IdleAfterEmptyOutput();

    bool AllInputsShutdown() const {
        if (m_inputQueuesFlat.empty()) {
            return false;
        }
        for (const auto& queue : m_inputQueuesFlat) {
            if (queue && !queue->isShutdown()) {
                return false;
            }
        }
        return true;
    }

    bool AllOutputsShutdown() const {
        if (m_outputQueues.empty()) {
            return false;
        }
        for (const auto& queue : m_outputQueues) {
            if (queue && !queue->isShutdown()) {
                return false;
            }
        }
        return true;
    }

    /// The single exit condition: a stop request or all responsible queues closed.
    bool StopObserved() const {
        if (m_stopFlag.load(std::memory_order_acquire)) {
            return true;
        }
        if (m_inputQueuesFlat.empty()) {
            return AllOutputsShutdown();
        }
        return AllInputsShutdown();
    }

    /// Claims the multi-writer state. Only the transition matters; a thread that
    /// arrives after it finds the flag already 0 and changes nothing.
    void EnterMultiWriter() {
        unsigned expected = 1U;
        (void)m_counterWriters.compare_exchange_strong(expected, 0U, std::memory_order_acq_rel,
                                                       std::memory_order_relaxed);
    }

    void AddProcessCall() { m_processTotal.fetch_add(1, std::memory_order_relaxed); }
    void AddFailed() { m_failedCount.fetch_add(1, std::memory_order_relaxed); }
    void AddDropped(std::uint64_t count) { m_droppedCount.fetch_add(count, std::memory_order_relaxed); }
    void AddJoinExpired(std::uint64_t count) { m_joinExpiredCount.fetch_add(count, std::memory_order_relaxed); }

    /// Acquire-side bookend: everyone who reads a counter loads this first.
    void ObserveCounters() const { std::atomic_thread_fence(std::memory_order_acquire); }

    /// Publishes everything this runtime recorded; called by the loop thread once
    /// per iteration. See AGENTS.md section 5: this is a freshness hint, not a
    /// cross-counter consistency guarantee.
    void PublishCounters() const { std::atomic_thread_fence(std::memory_order_release); }

private:
    std::shared_ptr<Module> m_module;
    /// The runtime owns its config copy: the view handed to LoadConfig() points
    /// here, so the knobs survive as long as the runtime does.
    std::unique_ptr<Config> m_config;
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
    std::unordered_map<std::string, ViewPtr<MessageQueue>> m_inputQueueMap;

    /// The same queues as m_inputQueueMap, in insertion order. The pull paths
    /// walk this instead of the hash map: hashing a string name on every turn
    /// was pure overhead.
    std::vector<ViewPtr<MessageQueue>> m_inputQueuesFlat;

    /// Round-robin start index shared by the pull paths: each pull begins here and
    /// the cursor advances afterwards, so a continuously hot input cannot starve
    /// the others. A single-input runtime keeps it at 0 and adds no extra scan.
    std::size_t m_pullCursor = 0;

    std::atomic<bool> m_stopFlag{false};

    /*
     * Counters. Each is a std::atomic updated with a relaxed fetch_add. The loop
     * thread is the usual writer, but RecordDropped() is public so a second
     * thread can report too; the atomic read-modify-write is what makes that
     * legal. A fence-to-fence pair with no atomic object in between establishes
     * no happens-before, so plain counters read while a second thread wrote them
     * would be a data race by the letter of the standard.
     *
     * A relaxed fetch_add is still a locked RMW on x86 (lock xadd), not a plain
     * add: relaxed ordering drops the surrounding barriers, not the lock prefix.
     */
    std::atomic<std::uint64_t> m_processTotal{0};
    std::atomic<std::uint64_t> m_droppedCount{0};
    /// Subset of m_droppedCount: join groups dropped after the timeout.
    std::atomic<std::uint64_t> m_joinExpiredCount{0};
    /// Subset of m_processTotal: calls that threw.
    std::atomic<std::uint64_t> m_failedCount{0};
    /// 1 while only the loop thread writes, 0 once a second thread has reported a
    /// drop.
    std::atomic<unsigned> m_counterWriters{1};

    // Guards m_loopExited: IsWorkerRunning() reads it from another thread while
    // the loop thread writes it at the end of a run. m_loopCv wakes waiters
    // synchronously without polling.
    mutable std::mutex m_loopMutex;
    mutable std::condition_variable m_loopCv;
    /// True when no loop of the current run is executing: it starts out true, and
    /// PrepareForStart() clears it before the loop is spawned.
    bool m_loopExited = true;

    // Per-module tuning, resolved once in LoadConfig().
    /// How long an empty input poll waits before the loop re-checks stop/closed
    /// state. One message per pull, so this is not a batch-collection window.
    std::chrono::milliseconds m_inputWait{100};
    std::chrono::milliseconds m_joinTimeout{60000};
    int m_sourceIdleMs = 1;
    /// Non-empty when the module config uses a key this version no longer accepts
    /// (e.g. the removed framework batch knobs); Start() fails instead of running
    /// with a silently ignored setting.
    std::string m_configError;
    /// Set by a source module for the invocation that has just returned, see
    /// NoteBlockedWait().
    bool m_sourceBlocked = false;
    mutable std::mutex m_blockedMutex;
    /// Edges a source fills; used to decide what an empty invocation should wait
    /// on (see IdleAfterEmptyOutput()).
    std::vector<ViewPtr<MessageQueue>> m_outputQueues;
    bool m_syncInputs = false;
    bool m_outputsBlocked = false;  ///< see BlockedOnOutputs()
    // Profiling costs a name copy and a registry lock per measurement; the
    // work loop only pays it for modules that opt in.
    bool m_profileTimers = false;
    // Labels are resolved once, so a profiled iteration measures without name
    // work and Pipeline::Init() can detect collisions up front.
    std::string m_processLabel;
    std::string m_waitLabel;
    // Timer handles are interned once per module so a profiled iteration
    // measures without name work.
    profiling::MetricsCollector::TimerHandle m_processTimer = 0;
    profiling::MetricsCollector::TimerHandle m_waitTimer = 0;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MODULE_RUNTIME_HPP

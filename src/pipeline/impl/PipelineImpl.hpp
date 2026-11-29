#ifndef NEXUSFLOW_PIPELINE_PIPELINEIMPL_HPP
#define NEXUSFLOW_PIPELINE_PIPELINEIMPL_HPP

#include "base/Define.hpp"
#include "base/Graph.hpp"
#include "core/Worker.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "module/ModuleActor.hpp"
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <string>
#include <vector>

namespace nexusflow {

// Forward declarations
class Pipeline;

// An internal struct to group all runtime components related to a single module.
using ActorName = std::string;
using ActorNode = ModuleActor;

// --- Pipeline's Private Implementation (m_pImpl) ---
class Pipeline::Impl {
public:
    std::unique_ptr<Graph> graph;

    // Shared services handed to every module of this pipeline.
    std::shared_ptr<PipelineContext> context;
    std::vector<MessageQueueUPtr> queues;

    // Set for a run that opted into a shared pool (see
    // PipelineContext::WithThreadPoolSize()); null keeps one thread per module.
    std::shared_ptr<core::ThreadPool> threadPool;

    // Edge queue configuration and names, used by Pipeline::GetSnapshot().
    // Required: the builder (Build(capacity)) or the yaml config states it
    // before Init() runs, so 0 here means a caller skipped InitWithGraph().
    int messageQueueCapacity = 0;
    std::vector<std::string> queueNames;

    // Set once Stop()/Cancel() starts. The teardown hands work downstream first,
    // so a source still inside a Process() call can run into a closed edge; that
    // is expected loss during shutdown and the dispatcher reports it through this
    // flag instead of warning again.
    std::atomic<bool> drainInProgress{false};

    /// Internal lifecycle of one run. Not exposed as public API: it records which
    /// phase a stop reached, so the stop report can tell a completed drain from a
    /// cancel or a failed stop. Stored as int in an atomic, like the context enums.
    enum class LifecycleState {
        kStopped = 0, ///< no run in progress
        kRunning,     ///< Start() completed; external injection is open
        kQuiescing,   ///< Stop() closed the entry, waiting for in-flight commits
        kDraining,    ///< producers joined, downstream still consuming
        kCancelling   ///< Cancel(): queues closed, no drain
    };
    std::atomic<int> lifecycle{static_cast<int>(LifecycleState::kStopped)};

    void SetLifecycle(LifecycleState state) {
        lifecycle.store(static_cast<int>(state), std::memory_order_relaxed);
    }

    LifecycleState GetLifecycle() const {
        return static_cast<LifecycleState>(lifecycle.load(std::memory_order_relaxed));
    }

    // --- Per-run stop report ------------------------------------------------
    // The report describes THIS run: Start() records a baseline of the lifetime
    // counters and resets the verdict, Stop()/Cancel() publish the result from the
    // delta. A previous run's failure therefore cannot make a clean restart look
    // failed, and the cumulative counters stay monotonic.
    struct StopReport {
        bool drainComplete = false;
        bool executionSucceeded = false;
        StopReason reason = StopReason::kNone;
        std::string errorModule;
        ErrorCode errorCode = ErrorCode::SUCCESS;
    };

    /// One module's lifetime counters at Start(), the baseline for this run.
    struct ModuleBaseline {
        std::string name;
        std::uint64_t failedTotal = 0;
        std::uint64_t droppedTotal = 0;
    };

    void CaptureRunBaseline();
    /// Fills the report from the current counters against the baseline. `normalStop`
    /// is false for Cancel(), which by definition does not drain.
    void PublishStopReport(bool normalStop);
    StopReport GetStopReport() const;

    mutable std::mutex stopReportMutex;
    StopReport stopReport;
    std::vector<ModuleBaseline> runBaseline;
    /// Sum of every edge's discardedTotal at Start().
    std::uint64_t runBaselineDiscarded = 0;

    // Wall time of the most recent Stop()/Cancel() in milliseconds, published by
    // Pipeline::Stop()/Cancel() and cleared by Pipeline::Start() (see
    // PipelineSnapshot::stopPipelineMs).
    std::atomic<std::uint64_t> lastStopPipelineMs{0};

    // Actors in graph order (producers before consumers). Pipeline::Init and
    // Pipeline::Start walk this forward, DeInit walks it backward.
    std::vector<std::shared_ptr<ActorNode>> actorOrderedNodes;

    // Lifecycle bookkeeping so Pipeline can be defensive instead of relying on
    // the caller to hit Init/Start/Stop/DeInit in exactly the right order.
    bool graphReady = false;
    bool initialized = false;
    // Atomic because Push()/TryPush() may be called from a producer thread while
    // the control thread is in Stop()/Cancel(); push only needs a stale-is-fine
    // read of "is the pipeline running".
    std::atomic<bool> started{false};

    // Serialises the public control plane (Start/Stop/Cancel/DeInit). Without it
    // two callers could each observe "started" and both join the same worker
    // thread, or Cancel could overwrite the stop mode of a Stop whose OnDrain is
    // already running. Recursive because DeInit() and ~Pipeline() request a stop
    // from inside a call path that may already hold it.
    std::recursive_mutex controlMutex;

    // External-injection admission gate, serving ONLY Pipeline::Push()/TryPush().
    // Internal module sends go through the Dispatcher and never touch this gate.
    // entryOpen is true only while a run accepts injection; inFlight counts commits
    // that passed the gate and are still sending. Registration and the open check
    // share one critical section so Stop cannot close the entry between them; the
    // possibly-blocking send runs outside the mutex (see PushToSource).
    std::mutex admissionMutex;
    std::condition_variable admissionCv;
    bool entryOpen = false;
    std::size_t inFlight = 0;

    /// Opens the entry once a run is up (Pipeline::Start).
    void OpenEntry() {
        std::lock_guard<std::mutex> lock(admissionMutex);
        entryOpen = true;
    }
    /// Closes the entry (Cancel: before shutting queues down to wake blocked sends).
    void CloseEntry() {
        std::lock_guard<std::mutex> lock(admissionMutex);
        entryOpen = false;
    }
    /// Closes the entry and waits for registered commits to finish, under one lock.
    /// Normal Stop uses this while downstream keeps consuming and outputs stay open.
    void CloseEntryAndWait() {
        std::unique_lock<std::mutex> lock(admissionMutex);
        entryOpen = false;
        admissionCv.wait(lock, [this] { return inFlight == 0; });
    }
    /// Waits for registered commits to finish (Cancel: after queues are shut down).
    void WaitForInFlight() {
        std::unique_lock<std::mutex> lock(admissionMutex);
        admissionCv.wait(lock, [this] { return inFlight == 0; });
    }

    ErrorCode Init();

    /**
     * @brief Implements Pipeline::Push()/TryPush().
     * @param blocking true to wait for room on a full edge, false to fail fast.
     */
    PushResult PushToSource(const std::string& sourceName, const Message& msg, bool blocking);

    std::unordered_map<ActorName, std::shared_ptr<ActorNode>> actorModuleMap;

private:
    std::shared_ptr<ActorNode> GetOrCreateActorNode(const std::shared_ptr</*Graph::*/ Node>& node);
};

} // namespace nexusflow

#endif // NEXUSFLOW_PIPELINE_PIPELINEIMPL_HPP

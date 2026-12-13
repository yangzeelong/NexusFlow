
#include "base/Define.hpp"
#include "base/Graph.hpp"
#include "base/GraphUtils.hpp"
#include <nexusflow/common/Timer.hpp>
#include <nexusflow/common/ViewPtr.hpp>
#include "core/ThreadPool.hpp"
#include "core/Worker.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "nexusflow/Logging.hpp"
#include <nexusflow/ModuleFactory.hpp>

#include "impl/PipelineImpl.hpp"
#include <yaml-cpp/yaml.h>
#include <algorithm>
#include <chrono>
#include <memory>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/Pipeline.hpp>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace nexusflow {

namespace {

// Post-order DFS over the downstream adjacency: a stage is emitted only after
// every stage it feeds, so the result is a valid "sinks first" order. Recursion
// is bounded by the graph depth, not its width, and the visited set keeps a
// malformed (cyclic) graph from recursing forever.
void CollectDownstream(const std::string& name,
                       const std::unordered_map<std::string, std::vector<std::string>>& downstream,
                       std::unordered_set<std::string>& placed, std::vector<std::string>& order) {
    // Mark before recursing, not after: the visited set only guards anything if a
    // cycle sees the node already marked, and marking on the way out left an
    // A -> B -> A graph recursing until the stack ran out. Both build paths
    // reject cycles today, so this is the second line of defence, not the first.
    if (!placed.insert(name).second) {
        return;
    }
    const auto it = downstream.find(name);
    if (it != downstream.end()) {
        for (const auto& dst : it->second) {
            if (dst != name) {
                CollectDownstream(dst, downstream, placed, order);
            }
        }
    }
    order.push_back(name);
}

} // namespace

namespace {

// Reads one module's counters into a snapshot. Each counter is a separate relaxed
// atomic load (after an acquire fence), so this is NOT a mutually consistent set:
// the loop may advance between loads. Only a quiesced (stopped) pipeline makes the
// combination exact; see AGENTS.md §5.
ModuleSnapshot TakeModuleSnapshot(const ModuleActor& actor) {
    ModuleSnapshot module;
    module.name = actor.GetModuleName();
    module.processedTotal = actor.ProcessedCount();
    module.droppedTotal = actor.DroppedCount();
    module.joinExpiredTotal = actor.JoinExpiredCount();
    module.failedTotal = actor.FailedCount();
    module.drainInputsMs = actor.LastDrainInputsMs();
    module.exitLoopMs = actor.LastExitLoopMs();
    return module;
}

// Milliseconds between two points of the stop are read through nexusflow::time;
// Stop() only ever feeds strictly increasing readings, so the result cannot be
// negative.

} // namespace

Pipeline::Pipeline() : m_pImpl(std::make_unique<Pipeline::Impl>()) {}

Pipeline::~Pipeline() {
    if (!m_pImpl) {
        return;
    }
    if (m_pImpl->started) {
        // A running pipeline owns joinable worker threads. Letting them run past
        // this point would call std::terminate from ~std::thread, so stop first.
        LOG_WARN("Pipeline destroyed while still running; stopping its workers.");
        Stop();
    }
}

ErrorCode Pipeline::InitWithGraph(std::unique_ptr<Graph> graph) {
    if (!m_pImpl) {
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    if (!graph) {
        LOG_ERROR("Pipeline::InitWithGraph received an empty graph.");
        m_pImpl->graphReady = false;
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    LOG_DEBUG("Initializing pipeline with graph, graph={}", graph->toString());
    m_pImpl->graph = std::move(graph);
    const ErrorCode code = m_pImpl->Init();
    if (code != ErrorCode::SUCCESS) {
        LOG_ERROR("Pipeline graph initialization failed, code={}", static_cast<int>(code));
        m_pImpl->graphReady = false;
    }
    return code;
}

// --- Public APIs ---
std::unique_ptr<Pipeline> Pipeline::CreateFromYaml(const std::string& configPath) {
    auto graph = graphutils::CreateGraphFromYaml(configPath);
    if (!graph) {
        LOG_ERROR("Failed to create a pipeline graph from '{}'.", configPath);
        return nullptr;
    }

    // A yaml pipeline states its own edge depth; the framework has no default.
    int queueCapacity = 0;
    // Pipeline-level queue policy; the same parameter WithQueueFullPolicy() sets
    // programmatically, so a yaml pipeline is configured entirely at load time.
    QueueFullPolicy queuePolicy = QueueFullPolicy::kBlock;
    bool hasQueuePolicy = false;
    try {
        const YAML::Node root = YAML::LoadFile(configPath);
        const YAML::Node graphNode = root["graph"];
        if (graphNode && graphNode["messageQueueCapacity"]) {
            const int configured = graphNode["messageQueueCapacity"].as<int>();
            if (configured > 0) {
                queueCapacity = configured;
            } else {
                LOG_ERROR("graph.messageQueueCapacity must be positive (got {}); refusing to build a pipeline "
                          "without an edge capacity.",
                          configured);
                return nullptr;
            }
        }
        if (graphNode && graphNode["queueFullPolicy"]) {
            const std::string name = graphNode["queueFullPolicy"].as<std::string>();
            if (name == "block") {
                queuePolicy = QueueFullPolicy::kBlock;
            } else if (name == "drop") {
                queuePolicy = QueueFullPolicy::kDropCurrent;
            } else if (name == "dropOldest") {
                queuePolicy = QueueFullPolicy::kDropOldest;
            } else {
                LOG_ERROR("graph.queueFullPolicy '{}' is not one of block/drop/dropOldest in '{}'.", name,
                          configPath);
                return nullptr;
            }
            hasQueuePolicy = true;
        }
    } catch (const std::exception& e) {
        LOG_ERROR("Could not read graph.messageQueueCapacity from '{}': {}; refusing to build a pipeline without an "
                  "edge capacity.",
                  configPath, e.what());
        return nullptr;
    }

    if (queueCapacity <= 0) {
        LOG_ERROR("'{}' has no graph.messageQueueCapacity; every pipeline states its own edge queue depth.",
                  configPath);
        return nullptr;
    }

    auto pipeline = std::unique_ptr<Pipeline>(new Pipeline());
    pipeline->m_pImpl->messageQueueCapacity = queueCapacity;
    if (pipeline->InitWithGraph(std::move(graph)) != ErrorCode::SUCCESS) {
        return nullptr;
    }
    // The context only exists after Init(), so the policy the file declared is
    // applied here, before the caller can Start() the pipeline.
    if (hasQueuePolicy && pipeline->GetContext()) {
        pipeline->GetContext()->WithQueueFullPolicy(queuePolicy);
    }
    return pipeline;
}

ErrorCode Pipeline::Init() {
    if (!m_pImpl) return ErrorCode::UNINITIALIZED_ERROR;
    if (!m_pImpl->graphReady) {
        LOG_ERROR("Cannot init pipeline: its graph is not ready.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    if (m_pImpl->initialized) {
        LOG_WARN("Pipeline is already initialized.");
        return ErrorCode::SUCCESS;
    }

    std::vector<std::shared_ptr<ActorNode>> initializedActors;
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        const ErrorCode errCode = actorNode->Init();
        if (errCode != ErrorCode::SUCCESS) {
            LOG_ERROR("Init module failed, actorName={}", actorNode->GetModuleName());
            // Roll back so a failed Init does not leave half-initialized modules behind.
            for (auto it = initializedActors.rbegin(); it != initializedActors.rend(); ++it) {
                (*it)->DeInit();
            }
            return errCode;
        }
        initializedActors.push_back(actorNode);
        LOG_DEBUG("Init module success, actorName={}", actorNode->GetModuleName());
    }
    m_pImpl->initialized = true;
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::DeInit() {
    if (!m_pImpl) {
        return ErrorCode::SUCCESS; // Nothing to de-initialize
    }
    // Keep Start()/Stop()/Abort() out while the actors are torn down. The stop
    // below re-enters this lock, which is why it is recursive.
    std::lock_guard<std::recursive_mutex> controlLock(m_pImpl->controlMutex);
    if (m_pImpl->started) {
        Stop();
    }
    if (!m_pImpl->initialized) {
        return ErrorCode::SUCCESS;
    }
    LOG_DEBUG("De-initializing pipeline...");

    // Reverse order
    for (auto it = m_pImpl->actorOrderedNodes.rbegin(); it != m_pImpl->actorOrderedNodes.rend(); ++it) {
        auto& actorNode = *it;
        ErrorCode errCode = actorNode->DeInit();
        if (errCode != ErrorCode::SUCCESS) {
            LOG_ERROR("DeInit module failed, actorName={}", actorNode->GetModuleName());
            return errCode;
        } else {
            LOG_DEBUG("DeInit module success, actorName={}", actorNode->GetModuleName());
        }
    }
    m_pImpl->initialized = false;

    LOG_DEBUG("Pipeline de-initialized successfully.");
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Start() {
    if (!m_pImpl) {
        LOG_ERROR("Cannot start pipeline: not initialized.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    // Serialised with Stop()/Abort(): a start racing a stop would reopen the
    // edges while the stop's workers are still joining.
    std::lock_guard<std::recursive_mutex> controlLock(m_pImpl->controlMutex);
    if (!m_pImpl->graphReady || !m_pImpl->initialized) {
        LOG_ERROR("Cannot start pipeline: it has not been initialized.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    // Start() is idempotent: a pipeline that is already running is a no-op. Asking
    // twice used to fail, which forced every caller to track the run state it had
    // just set itself; a restart loop or a guard that already started the pipeline
    // can simply call Start() again.
    if (m_pImpl->started) {
        LOG_DEBUG("Pipeline is already started; Start() is a no-op.");
        return ErrorCode::SUCCESS;
    }
    // An Abort() that was accepted for the run that just ended may still be
    // publishing its upgrade (it is deliberately not under the control lock, or it
    // could not interrupt a draining Stop). Let it finish before touching any run
    // state: its worker stop requests and queue shutdowns belong to the run that
    // ended, and must not land on the one starting here. The publisher never takes
    // the control lock, so waiting for it here cannot deadlock.
    {
        std::unique_lock<std::mutex> lock(m_pImpl->stopStateMutex);
        m_pImpl->stopStateCv.wait(lock, [this] { return m_pImpl->abortPublishPending == 0; });
    }
    LOG_DEBUG("Starting pipeline...");
    m_pImpl->drainInProgress.store(false);
    // Reopening an edge rewinds its indices, so it is only safe while no thread is
    // using the queue (SpscQueue::restart). Stop()/Abort() always join every
    // worker, so this only trips when a caller started a module actor behind
    // Pipeline's back.
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        if (actorNode->IsStarted()) {
            LOG_ERROR("Cannot start pipeline: module '{}' still owns a worker thread from an earlier run. "
                      "Stop the pipeline before starting it again.",
                      actorNode->GetModuleName());
            return ErrorCode::FAILED_ALREADY_START;
        }
    }
    // Reject configuration and scheduling errors before any source can enter
    // Process(), and before resetting the previous run's tokens or queues.
    const std::size_t poolThreads = m_pImpl->context ? m_pImpl->context->GetThreadPoolSize() : 0;
    for (const auto& actorNode : m_pImpl->actorOrderedNodes) {
        const ErrorCode validation = actorNode->ValidateStart(poolThreads > 0);
        if (validation != ErrorCode::SUCCESS) {
            return validation;
        }
    }
    // A genuinely new run begins here (a no-op Start on a running pipeline already
    // returned above): clear the previous run's stop mode so modules that observe
    // it resume processing instead of staying stopped from the last Stop()/Abort().
    if (m_pImpl->context) {
        m_pImpl->context->ResetStopMode();
    }
    // A pipeline may be started again after Stop(): the edges were closed at
    // teardown so that every worker was certain to exit, and they have to be
    // reopened before the workers look at them again.
    // kDropOldest needs the consumer-side slot claim armed on every edge before a
    // worker starts; every other policy leaves the overwrite path off so its hot
    // loop is untouched.
    const QueueFullPolicy queuePolicy =
        m_pImpl->context ? m_pImpl->context->GetQueueFullPolicy() : QueueFullPolicy::kBlock;
    for (auto& queue : m_pImpl->queues) {
        queue->restart();
        queue->SetOverwriteOldest(queuePolicy == QueueFullPolicy::kDropOldest);
    }

    // What the previous stop measured describes the previous run, so a snapshot
    // taken from here on reports this one (all zeros until it stops again).
    m_pImpl->lastStopPipelineMs.store(0, std::memory_order_relaxed);
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        actorNode->ResetStopTiming();
    }
    // Baseline for this run's stop report: the lifetime counters as they stand
    // before any worker starts, so Stop() can tell this run's failures from the
    // ones a previous run already recorded.
    m_pImpl->CaptureRunBaseline();

    // An opt-in shared pool: 0 keeps the historical one-thread-per-module model.
    if (poolThreads > 0) {
        const unsigned usableCpus = std::thread::hardware_concurrency();
        if (usableCpus > 0 && poolThreads > usableCpus) {
            // The pool spins before parking, so more worker threads than CPUs is not a mild
            // slowdown: on 2 CPUs a pool of 8 measured 39 K msg/s against 2 M for a pool of 8
            // on 16 CPUs. Warn once at start; sizing stays the caller's decision.
            LOG_WARN("Thread pool has {} threads but this machine reports {} logical CPUs; "
                     "the pool spins before parking, so oversubscribing it is far slower than "
                     "sizing it to the core count.",
                     static_cast<unsigned long long>(poolThreads), static_cast<unsigned long long>(usableCpus));
        }
        m_pImpl->threadPool =
            std::make_shared<core::ThreadPool>(poolThreads, m_pImpl->context->GetThreadPoolMapping());
    }

    std::vector<std::shared_ptr<ActorNode>> startedActors;
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        actorNode->AttachThreadPool(m_pImpl->threadPool.get());
        const ErrorCode errCode = actorNode->Start();
        if (errCode != ErrorCode::SUCCESS) {
            LOG_ERROR("Start worker failed, actorName={}", actorNode->GetModuleName());
            // A failed start cannot drain: some consumers may never have
            // started. Wake both cooperative modules and blocked queue writers
            // before joining any of the workers that did start.
            if (m_pImpl->context) {
                m_pImpl->context->RequestStop(StopMode::kAbort);
            }
            for (auto& queue : m_pImpl->queues) {
                queue->shutdown();
            }
            for (const auto& startedActor : startedActors) {
                startedActor->RequestStopAbort();
            }
            for (auto it = startedActors.rbegin(); it != startedActors.rend(); ++it) {
                (*it)->Stop();
            }
            if (m_pImpl->threadPool) {
                m_pImpl->threadPool->StopAndJoin();
            }
            for (const auto& actor : m_pImpl->actorOrderedNodes) {
                actor->AttachThreadPool(nullptr);
            }
            m_pImpl->threadPool.reset();
            for (auto& queue : m_pImpl->queues) {
                queue->clear();
            }
            return errCode;
        }
        startedActors.push_back(actorNode);
        LOG_DEBUG("Start module success, actorName={}", actorNode->GetModuleName());
    }
    // Every worker is registered and prepared, so the shared threads can
    // start stepping them.
    if (m_pImpl->threadPool) {
        m_pImpl->threadPool->Start();
    }
    // Open the external entry first, then publish started=true. A Push that
    // observes the open entry but not yet started returns kNotRunning (it checks
    // started before the admission gate), so no data is accepted before the run
    // is fully up. Stop()/Abort() waited for the previous run's in-flight commits,
    // so the gate starts clean.
    m_pImpl->OpenEntry();
    m_pImpl->started = true;
    m_pImpl->SetLifecycle(Pipeline::Impl::LifecycleState::kRunning);
    LOG_DEBUG("Pipeline started successfully.");
    return ErrorCode::SUCCESS;
}

void Pipeline::BuildStopOrder(std::vector<std::string>& order) const {
    order.clear();
    if (!m_pImpl || !m_pImpl->graph) {
        return;
    }
    // Node names are unique and equal to the module names (see
    // Pipeline::Impl::GetOrCreateActorNode), so the order can be computed on the
    // graph directly and mapped back afterwards.
    std::unordered_map<std::string, std::vector<std::string>> downstream;
    for (const auto& edge : m_pImpl->graph->toEdgeListBFS()) {
        const auto src = edge.srcNodePtr.lock();
        const auto dst = edge.dstNodePtr.lock();
        if (!src || !dst) {
            continue;
        }
        downstream[src->name].push_back(dst->name);
    }

    std::unordered_set<std::string> placed;
    for (const auto& actor : m_pImpl->actorOrderedNodes) {
        const std::string name = actor->GetModuleName();
        if (placed.find(name) == placed.end()) {
            CollectDownstream(name, downstream, placed, order);
        }
    }
}

ErrorCode Pipeline::Stop() {
    if (!m_pImpl) {
        return ErrorCode::SUCCESS; // Nothing to stop.
    }
    // One control call at a time: a concurrent Abort() would otherwise ask the
    // same workers for a different final callback and join them a second time.
    std::lock_guard<std::recursive_mutex> controlLock(m_pImpl->controlMutex);
    // Elect this call as the stop flow's finisher. Holding controlMutex means no
    // other finisher is running, so stopInProgress is false here; the check is
    // defensive. A completed stop reports FAILED_ALREADY_STOP.
    {
        std::lock_guard<std::mutex> lock(m_pImpl->stopStateMutex);
        if (m_pImpl->stopCompleted || !m_pImpl->started) {
            LOG_DEBUG("Pipeline is already stopped.");
            return ErrorCode::FAILED_ALREADY_STOP;
        }
        m_pImpl->stopInProgress = true;
        m_pImpl->stopCompleted = false;
        // abortAccepted is deliberately NOT reset: an Abort() may have been
        // accepted before this Stop() began, and it must still win.
    }

    LOG_DEBUG("Stopping pipeline...");
    m_pImpl->SetLifecycle(Pipeline::Impl::LifecycleState::kQuiescing);
    // Timed from here so a caller can ask afterwards where the stop went: the
    // per-stage split lands in ModuleSnapshot::drainInputsMs/exitLoopMs, the total in
    // PipelineSnapshot::stopPipelineMs.
    const auto stopStart = time::Now();
    std::uint64_t drainInputsTotalMs = 0;
    std::uint64_t slowestDrainInputsMs = 0;
    std::string slowestDrainStage;
    // Close the external entry and wait for in-flight Push()/TryPush() commits to
    // finish BEFORE tearing anything down. Downstream keeps consuming and the output
    // write ends stay open during this wait, so a blocked injection completes rather
    // than being refused; only after it returns is the drain guaranteed lossless.
    m_pImpl->CloseEntryAndWait();
    // An Abort that arrived while we waited for in-flight commits wins: finish as
    // an abort instead of draining.
    if (m_pImpl->AbortRequested()) {
        return AbortTeardown();
    }
    m_pImpl->SetLifecycle(Pipeline::Impl::LifecycleState::kDraining);
    // From here on, pushes into an edge that the drain already closed count as
    // expected shutdown loss rather than a warning per message.
    m_pImpl->drainInProgress.store(true);
    // Let cooperative modules observe that the pipeline is going away before the
    // queues are torn down. kGraceful is the normal-drain mode: stop producing,
    // finish what was already delivered.
    if (m_pImpl->context) {
        m_pImpl->context->RequestStop(StopMode::kGraceful);
    }

    // Drain instead of discarding. Shutting the queues down first (the previous
    // behaviour) threw away whatever was still buffered on every edge, which is
    // what produced the "the queue is shut down" warnings on every shutdown.
    //
    // The stages are torn down producers-first. A stage can only finish what it
    // was given once nothing more can arrive, and that is true exactly when every
    // stage that feeds it has been joined and its output edges closed. So each
    // stage is joined before the stages it feeds are touched, which is also what
    // releases a source parked inside a blocking push.
    //
    // Closing a stage's outputs is what tells the next stage "nothing more will
    // ever arrive", which is what lets its batch pull return instead of idling out
    // its timeout, and what lets it drain the backlog it still holds.
    //
    // There is no drain budget: with the producers already joined, an empty input
    // edge is a state the stage reaches by itself, and the wait for it ends as
    // soon as it does. A budget only decided *when* to give up on a stage that is
    // slow rather than stuck, and giving up meant leaving work behind that a
    // later Start() would never deliver.
    std::vector<std::string> stopOrder;
    BuildStopOrder(stopOrder);
    // BuildStopOrder produces a valid reverse topological order (sinks first);
    // reversing it gives a valid topological one, producers first.
    std::reverse(stopOrder.begin(), stopOrder.end());
    // Every stage learns about the drain up front: a stage that is waiting for
    // inputs that will never arrive (a join module missing one of its sources)
    // has to stop waiting now, not when its turn in the order comes up.
    for (const auto& name : stopOrder) {
        auto actorIt = m_pImpl->actorModuleMap.find(name);
        if (actorIt != m_pImpl->actorModuleMap.end() && actorIt->second) {
            actorIt->second->RequestDrain();
        }
    }

    for (const auto& name : stopOrder) {
        // An Abort that arrived during the drain wins: abandon the drain and
        // finish as an abort. The stages already joined stay joined; the rest are
        // torn down by AbortTeardown().
        if (m_pImpl->AbortRequested()) {
            return AbortTeardown();
        }
        auto actorIt = m_pImpl->actorModuleMap.find(name);
        if (actorIt == m_pImpl->actorModuleMap.end() || !actorIt->second) {
            continue;
        }
        const std::shared_ptr<ModuleActor>& actor = actorIt->second;
        if (!actor->IsStarted()) {
            continue;
        }

        if (actor->IsSource()) {
            // A source never idles on its own: it keeps filling its output until
            // someone stops it, so it has to be told. Drain mode: the worker runs
            // OnStop(kGraceful) on its own thread before the loop returns.
            actor->RequestStopGraceful();
            const auto joinStart = time::Now();
            // Join BEFORE closing the outputs: the source's current call must finish
            // and dispatch its pending outputs to the still-open downstream edge.
            // Closing first would refuse those outputs and lose them. During a normal
            // drain the downstream is alive, so a source parked in a blocking push is
            // released by the consumer taking an item, not by shutting the edge. (A
            // downstream that never consumes hangs the join -- the accepted boundary
            // of a lossless drain; Abort() is the way out that does not wait.)
            actor->Stop();
            actor->ShutdownOutputs();
            // A source has nothing to drain, so its drain weight is always zero.
            actor->RecordStopTiming(
                0, static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - joinStart).count()));
            continue;
        }

        // Every stage that feeds this one has already been joined and had its
        // output edges closed, so this worker leaves its loop by itself once its
        // batch pull comes back empty. Waiting for its queues to empty is what
        // turns the drain into an actual drain instead of a deadline.
        const auto drainStart = time::Now();
        const bool drained = actor->WaitForInputsDrained();
        const auto drainEnd = time::Now();
        if (!drained) {
            // An Abort shut an input down while it still held messages: the drain
            // cannot complete, so finish as an abort.
            return AbortTeardown();
        }
        // Inputs are empty and the outputs are still open, so OnStop(kGraceful)
        // can emit its tail message to a live edge.
        actor->RequestStopGraceful();
        actor->Stop();
        const auto joinEnd = time::Now();

        const std::uint64_t drainInputsMs = static_cast<std::uint64_t>(
            std::chrono::duration_cast<time::Ms>(drainEnd - drainStart).count());
        actor->RecordStopTiming(
            drainInputsMs, static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(joinEnd - drainEnd).count()));
        drainInputsTotalMs += drainInputsMs;
        if (drainInputsMs > slowestDrainInputsMs) {
            slowestDrainInputsMs = drainInputsMs;
            slowestDrainStage = name;
        }
        // The stage can push no more, so the edges it feeds are closed before the
        // next stage is handled: that is what tells the next one "nothing more
        // will ever arrive".
        actor->ShutdownOutputs();
    }

    // An Abort that arrived after the last stage was joined still wins: the
    // report must say kAborted, not kNormal. AbortTeardown() handles the already
    // joined stages (IsStarted() is false) and the shared pool.
    if (m_pImpl->AbortRequested()) {
        return AbortTeardown();
    }

    // The shared threads have nothing left to step: every worker already
    // published its exit, so joining them here is just teardown.
    if (m_pImpl->threadPool) {
        m_pImpl->threadPool->StopAndJoin();
        m_pImpl->threadPool.reset();
        for (auto& actorNode : m_pImpl->actorOrderedNodes) {
            if (actorNode) {
                actorNode->AttachThreadPool(nullptr);
            }
        }
    }

    // Nothing can push any more, so every edge can be closed. A stopped pipeline
    // is reusable: Start() with a closed edge used to fail in the middle of its
    // worker rollback, leaving some workers running.
    //
    // Stop() leaves every edge empty by construction, so EdgeSnapshot::size is 0
    // and discardedTotal does not move. Anything a producer could not hand over
    // was refused *inside* the module and is already in its droppedTotal -- see
    // PipelineMetricsTest.ProcessedDroppedAndFailedAccountForEveryMessage and
    // .StopAccountsForMessagesTheDispatcherCouldNotPush.
    for (auto& queue : m_pImpl->queues) {
        queue->shutdown();
    }
    m_pImpl->started = false;
    m_pImpl->drainInProgress.store(false);
    m_pImpl->SetLifecycle(Pipeline::Impl::LifecycleState::kStopped);
    const std::uint64_t stopPipelineMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - stopStart).count());
    m_pImpl->lastStopPipelineMs.store(stopPipelineMs, std::memory_order_relaxed);
    // Every worker has been joined, so the counters below are stable. The report
    // says whether this drain delivered everything it promised this run.
    m_pImpl->PublishStopReport(true);
    if (slowestDrainInputsMs > 0) {
        LOG_DEBUG("Pipeline drained in {} ms of waiting, slowest stage '{}' at {} ms; whole stop took {} ms.",
                  drainInputsTotalMs, slowestDrainStage, slowestDrainInputsMs, stopPipelineMs);
    } else {
        LOG_DEBUG("Pipeline stopped successfully, nothing left to drain; whole stop took {} ms.", stopPipelineMs);
    }
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Abort() {
    if (!m_pImpl) {
        return ErrorCode::SUCCESS; // Nothing to abort.
    }
    // Phase 1: accept the abort, remembering which run it belongs to.
    //
    // Two paths, because a draining Stop() holds the control lock for its whole
    // duration: taking that lock first would make the drain uninterruptible.
    bool interrupting = false;
    std::uint64_t generation = 0;
    {
        std::lock_guard<std::mutex> lock(m_pImpl->stopStateMutex);
        if (m_pImpl->stopInProgress) {
            m_pImpl->abortAccepted = true;
            // Registering the pending publish in the same critical section that
            // observed stopInProgress is what makes this safe: the finisher needs
            // this mutex to commit, so it cannot have completed a moment later and
            // let a Start() slip in before the publish below.
            ++m_pImpl->abortPublishPending;
            generation = m_pImpl->runGeneration;
            interrupting = true;
        }
    }
    if (!interrupting) {
        // No stop flow is running, so there is nothing to interrupt: serialise with
        // Start() and decide here. Reading `started` outside the control lock used
        // to report ALREADY_STOP for an Abort that raced a Start, which then went on
        // to leave its workers running.
        std::lock_guard<std::recursive_mutex> controlLock(m_pImpl->controlMutex);
        {
            std::lock_guard<std::mutex> lock(m_pImpl->stopStateMutex);
            if (m_pImpl->stopCompleted) {
                LOG_DEBUG("Pipeline is already stopped.");
                return ErrorCode::FAILED_ALREADY_STOP;
            }
            if (!m_pImpl->started) {
                LOG_DEBUG("Pipeline is not running.");
                return ErrorCode::FAILED_ALREADY_STOP;
            }
            m_pImpl->abortAccepted = true;
            m_pImpl->stopInProgress = true;
            m_pImpl->stopCompleted = false;
        }
        PublishAbortStop();
        return AbortTeardown();
    }

    // Phase 2: publish the upgrade and wake every waiter BEFORE waiting for the
    // flow to finish, otherwise a stop that is draining a slow consumer could never
    // be interrupted.
    PublishAbortStop();
    {
        std::lock_guard<std::mutex> lock(m_pImpl->stopStateMutex);
        --m_pImpl->abortPublishPending;
    }
    m_pImpl->stopStateCv.notify_all();
    // Phase 3: the flow that owns the control lock is the finisher; wait for it.
    // The generation check covers the case where it committed and a Start() has
    // already begun the next run: this call then belongs to a run that is over and
    // must return without touching anything.
    std::unique_lock<std::mutex> lock(m_pImpl->stopStateMutex);
    m_pImpl->stopStateCv.wait(lock, [this, generation] {
        return m_pImpl->stopCompleted || m_pImpl->runGeneration != generation;
    });
    return ErrorCode::SUCCESS;
}

void Pipeline::PublishAbortStop() {
    if (m_pImpl->context) {
        m_pImpl->context->RequestStop(StopMode::kAbort);
    }
    m_pImpl->CloseEntry();
    m_pImpl->drainInProgress.store(true);
    // Publish the stop to every worker before shutting the queues down, so a
    // worker woken from a blocked pull re-checks the stop mode and does not start
    // a new Process(). This is also what lets a draining Stop's
    // WaitForInputsDrained() give up instead of waiting for a backlog nobody will
    // take.
    //
    // Deliberately not guarded by IsStarted(): this runs without the control
    // lock, while a draining Stop() may be joining these very actors, and
    // IsStarted() reads the std::thread object that join() mutates. RequestStopAbort()
    // only touches the worker's atomics, so it is safe for an actor that is
    // already joined or was never started; PrepareForStart() resets the mode on
    // the next Start().
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        if (actorNode) {
            actorNode->RequestStopAbort();
        }
    }
    for (auto& queue : m_pImpl->queues) {
        queue->shutdown();
    }
}

ErrorCode Pipeline::AbortTeardown() {
    // Caller holds the control lock and owns the stop flow (stopInProgress true).
    LOG_DEBUG("Aborting pipeline...");
    m_pImpl->SetLifecycle(Pipeline::Impl::LifecycleState::kAborting);
    // Timed like Stop(): the per-stage weight is join only, because an abort never
    // drains (ModuleSnapshot::drainInputsMs stays zero).
    const auto abortStart = time::Now();
    // Close the entry first so no new injection registers, then shut the queues down
    // to wake any blocked Push, then wait for the registered commits to exit. The
    // order matters: waiting for the count BEFORE shutting down would block forever
    // on a Push that can never get room (the opposite of Stop(), which waits while
    // the downstream is still consuming).
    m_pImpl->CloseEntry();
    m_pImpl->drainInProgress.store(true);
    for (auto& queue : m_pImpl->queues) {
        queue->shutdown();
    }
    m_pImpl->WaitForInFlight();
    if (m_pImpl->context) {
        m_pImpl->context->RequestStop(StopMode::kAbort);
    }

    // An abort has no order to respect, so every stage is told at once and joined.
    // The queues are already closed, which releases a worker parked in a blocking
    // push or pull, so the joins below return instead of waiting for a backlog nobody
    // is going to take. Abort mode: each worker runs OnStop(kAbort) before it returns.
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        if (actorNode && actorNode->IsStarted()) {
            actorNode->RequestStopAbort();
        }
    }
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        if (!actorNode) {
            continue;
        }
        if (!actorNode->IsStarted()) {
            // A stage the interrupted Stop() already joined keeps the time its
            // loop took to exit, but must not report a drain: an aborted snapshot
            // has drainInputsMs == 0 for every stage.
            actorNode->RecordStopTiming(0, actorNode->LastExitLoopMs());
            continue;
        }
        const auto joinStart = time::Now();
        actorNode->Stop();
        actorNode->RecordStopTiming(
            0, static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - joinStart).count()));
    }

    if (m_pImpl->threadPool) {
        m_pImpl->threadPool->StopAndJoin();
        m_pImpl->threadPool.reset();
        for (auto& actorNode : m_pImpl->actorOrderedNodes) {
            if (actorNode) {
                actorNode->AttachThreadPool(nullptr);
            }
        }
    }

    // Every worker is gone, so nothing races these: what a stage managed to take
    // out of an edge before it stopped is a pop, and whatever is left is discarded
    // here. The two are counted apart on purpose (EdgeSnapshot::discardedTotal vs
    // poppedTotal) so the accounting stays exact across Abort() and Start().
    for (auto& queue : m_pImpl->queues) {
        queue->clear();
    }
    m_pImpl->started = false;
    m_pImpl->drainInProgress.store(false);
    m_pImpl->SetLifecycle(Pipeline::Impl::LifecycleState::kStopped);
    const std::uint64_t abortPipelineMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - abortStart).count());
    m_pImpl->lastStopPipelineMs.store(abortPipelineMs, std::memory_order_relaxed);
    // An abort never drains, so the report is explicitly not a successful drain.
    m_pImpl->PublishStopReport(false);
    LOG_DEBUG("Pipeline aborted in {} ms; nothing was drained.", abortPipelineMs);
    return ErrorCode::SUCCESS;
}

ThreadPoolSnapshot Pipeline::GetThreadPoolStats() const {
    ThreadPoolSnapshot snapshot;
    if (m_pImpl && m_pImpl->threadPool) {
        const core::ThreadPoolStats stats = m_pImpl->threadPool->Snapshot();
        snapshot.rounds = stats.rounds;
        snapshot.turns = stats.turns;
        snapshot.blockedRounds = stats.blockedRounds;
        snapshot.idleRounds = stats.idleRounds;
    }
    return snapshot;
}

PipelineSnapshot Pipeline::GetSnapshot() const {
    PipelineSnapshot metrics;
    if (!m_pImpl) {
        return metrics;
    }
    if (m_pImpl->graph) {
        metrics.name = m_pImpl->graph->getName();
    }
    metrics.stopPipelineMs = m_pImpl->lastStopPipelineMs.load(std::memory_order_relaxed);
    // The stop report describes the last completed stop (kNone while the run is
    // still going), copied under its lock because Stop() may publish concurrently.
    const Pipeline::Impl::StopReport report = m_pImpl->GetStopReport();
    metrics.drainComplete = report.drainComplete;
    metrics.executionSucceeded = report.executionSucceeded;
    metrics.reason = report.reason;
    metrics.errorModule = report.errorModule;
    metrics.errorCode = report.errorCode;

    // Modules before their edges: a module records a message as processed only
    // after ProcessTimed() returned, while the message reached its edge from
    // inside that same call. Reading modules first therefore keeps a reader from
    // seeing an edge that already holds a message the module has not counted yet.
    // Pipeline.hpp, Stats.hpp and AGENTS.md §5 all state this order; the loops
    // used to run the other way round while the comment claimed otherwise.
    metrics.modules.reserve(m_pImpl->actorOrderedNodes.size());
    for (const auto& actor : m_pImpl->actorOrderedNodes) {
        metrics.modules.push_back(TakeModuleSnapshot(*actor));
    }

    metrics.edges.reserve(m_pImpl->queues.size());
    for (std::size_t i = 0; i < m_pImpl->queues.size(); ++i) {
        const auto stats = m_pImpl->queues[i]->GetStats();
        EdgeSnapshot edge;
        // The edge name is "from -> to"; the snapshot keeps the two ends apart so
        // a reader can look up either side without splitting a string.
        if (i < m_pImpl->queueNames.size()) {
            const std::string& edgeName = m_pImpl->queueNames[i];
            const std::string::size_type arrow = edgeName.find(" -> ");
            if (arrow != std::string::npos) {
                edge.from = edgeName.substr(0, arrow);
                edge.to = edgeName.substr(arrow + 4);
            } else {
                edge.from = edgeName;
            }
        }
        edge.capacity = stats.capacity;
        edge.size = stats.size;
        edge.maxSize = stats.highWaterMark;
        edge.pushedTotal = stats.pushed;
        edge.poppedTotal = stats.popped;
        edge.discardedTotal = stats.discardedTotal;
        metrics.edges.push_back(std::move(edge));
    }

    return metrics;
}

void Pipeline::ResetMetrics() {
    if (!m_pImpl) {
        return;
    }
    for (const auto& queue : m_pImpl->queues) {
        if (queue) {
            queue->resetHighWaterMark();
        }
    }
}

int Pipeline::GetEdgeCapacity() const { return m_pImpl ? m_pImpl->messageQueueCapacity : 0; }

PushResult Pipeline::Push(const std::string& sourceName, const Message& msg) {
    return m_pImpl ? m_pImpl->PushToSource(sourceName, msg, true) : PushResult::kNotRunning;
}

PushResult Pipeline::TryPush(const std::string& sourceName, const Message& msg) {
    return m_pImpl ? m_pImpl->PushToSource(sourceName, msg, false) : PushResult::kNotRunning;
}

std::shared_ptr<PipelineContext> Pipeline::GetContext() const {
    if (!m_pImpl) {
        return nullptr;
    }
    return m_pImpl->context;
}

}; // namespace nexusflow

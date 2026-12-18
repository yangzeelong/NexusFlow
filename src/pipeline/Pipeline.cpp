#include "base/Define.hpp"
#include "base/Graph.hpp"
#include "base/GraphUtils.hpp"
#include <nexusflow/common/Timer.hpp>
#include <nexusflow/common/ViewPtr.hpp>
#include "core/ThreadPool.hpp"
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

// Reads one module's counters into a snapshot. Each counter is a separate relaxed
// atomic load (after an acquire fence), so this is NOT a mutually consistent set:
// the loop may advance between loads. Only a quiesced (stopped) pipeline makes the
// combination exact; see AGENTS.md §5.
ModuleSnapshot TakeModuleSnapshot(const ModuleRuntime& actor) {
    ModuleSnapshot module;
    module.name = actor.GetModuleName();
    // failedTotal is read before processTotal on purpose: the loop increments
    // processTotal first and failedTotal second (a throwing call is still one
    // call), so sampling the failure count first keeps the pair from inverting in
    // practice. It is a mitigation, not a guarantee — see ModuleSnapshot.
    module.failedTotal = actor.FailedCount();
    module.processTotal = actor.ProcessTotalCount();
    module.droppedTotal = actor.DroppedCount();
    module.joinExpiredTotal = actor.JoinExpiredCount();
    module.exitLoopMs = actor.LastExitLoopMs();
    return module;
}

// The strict lifecycle is certified only for a single-threaded, linear graph with
// one output per stage. Refusing the other topologies up front keeps the
// preflight a promise instead of a best effort.
ErrorCode ValidateStrictTopology(const std::vector<Edge>& edges,
                                 const std::vector<std::shared_ptr<ActorNode>>& actors) {
    std::unordered_map<std::string, std::size_t> inDegree;
    std::unordered_map<std::string, std::size_t> outDegree;
    for (const auto& edge : edges) {
        const auto src = edge.srcNodePtr.lock();
        const auto dst = edge.dstNodePtr.lock();
        if (!src || !dst) {
            continue;
        }
        ++outDegree[src->name];
        ++inDegree[dst->name];
    }
    for (const auto& actor : actors) {
        if (!actor) {
            continue;
        }
        const std::string name = actor->GetModuleName();
        const std::size_t in = inDegree[name];
        const std::size_t out = outDegree[name];
        if (in > 1) {
            LOG_ERROR("Strict lifecycle does not support module '{}': it joins {} inputs.", name, in);
            return ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED;
        }
        if (out > 1) {
            LOG_ERROR("Strict lifecycle does not support module '{}': it fans out to {} outputs.", name, out);
            return ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED;
        }
        if (actor->GetModule() && actor->GetModule()->IsPassiveSource() && out != 1) {
            LOG_ERROR("Strict lifecycle requires the passive source '{}' to feed exactly one edge (it has {}).",
                      name, out);
            return ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED;
        }
    }
    return ErrorCode::SUCCESS;
}

} // namespace

Pipeline::Pipeline() : m_pImpl(std::make_unique<Pipeline::Impl>()) {}

Pipeline::~Pipeline() {
    if (!m_pImpl) {
        return;
    }
    if (m_pImpl->running.load(std::memory_order_acquire)) {
        // A running pipeline owns joinable worker threads / a live pool. Letting
        // them run past this point would terminate the process.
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
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    LOG_DEBUG("Initializing pipeline with graph, graph={}", graph->toString());
    m_pImpl->graph = std::move(graph);
    const ErrorCode code = m_pImpl->Init();
    if (code != ErrorCode::SUCCESS) {
        LOG_ERROR("Pipeline graph initialization failed, code={}", static_cast<int>(code));
        m_pImpl->graph.reset();
        m_pImpl->edges.clear();
        m_pImpl->topologicalOrder.clear();
    }
    return code;
}

// --- Public APIs ---
std::unique_ptr<Pipeline> Pipeline::CreateFromYaml(const std::string& configPath) {
    YAML::Node root;
    try {
        root = YAML::LoadFile(configPath);
    } catch (const YAML::Exception& e) {
        LOG_ERROR("Failed to process YAML file '{}' due to a parsing error: {}", configPath, e.what());
        return nullptr;
    } catch (const std::exception& e) {
        LOG_ERROR("Failed to build a graph from '{}': {}", configPath, e.what());
        return nullptr;
    }

    auto graph = graphutils::CreateGraphFromYaml(root, configPath);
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
        const YAML::Node& graphNode = root["graph"];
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
    // The context only exists after build initialization, so the policy the file
    // declared is applied here, before the caller can Start() the pipeline.
    if (hasQueuePolicy && pipeline->GetContext()) {
        pipeline->GetContext()->WithQueueFullPolicy(queuePolicy);
    }
    return pipeline;
}

ErrorCode Pipeline::Init() {
    if (!m_pImpl) {
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    std::lock_guard<std::mutex> controlLock(m_pImpl->controlMutex);
    if (!m_pImpl->graph) {
        LOG_ERROR("Cannot init pipeline: its graph is not ready.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    if (m_pImpl->initialized) {
        LOG_WARN("Pipeline is already initialized.");
        return ErrorCode::SUCCESS;
    }

    // Two profiled modules whose names normalize to the same label would share
    // one aggregate, so the run never starts. Checked before any module Init()
    // so a rejected pipeline has nothing to roll back.
    const ErrorCode labelCode = m_pImpl->ValidateMetricsLabels();
    if (labelCode != ErrorCode::SUCCESS) {
        return labelCode;
    }

    std::vector<std::shared_ptr<ActorNode>> initializedActors;
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        const ErrorCode errCode = actorNode->Init();
        if (errCode != ErrorCode::SUCCESS) {
            LOG_ERROR("Init module failed, actorName={}", actorNode->GetModuleName());
            // Roll back so a failed Init does not leave half-initialized modules behind.
            for (auto it = initializedActors.rbegin(); it != initializedActors.rend(); ++it) {
                const ErrorCode rollbackCode = (*it)->DeInit();
                if (rollbackCode != ErrorCode::SUCCESS) {
                    LOG_ERROR("Rollback DeInit failed, actorName={}, code={}", (*it)->GetModuleName(),
                              static_cast<int>(rollbackCode));
                }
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
    std::lock_guard<std::mutex> controlLock(m_pImpl->controlMutex);
    if (!m_pImpl->initialized) {
        return ErrorCode::SUCCESS;
    }

    // DeInit never stops the pipeline: running workers may still touch modules,
    // queues and dispatchers. Check both the run flag and actual actor state.
    bool active = m_pImpl->running.load(std::memory_order_acquire);
    if (!active) {
        for (const auto& actor : m_pImpl->actorOrderedNodes) {
            if (actor && (actor->IsStarted() || actor->IsWorkerRunning())) {
                active = true;
                break;
            }
        }
    }
    if (active || m_pImpl->threadPool) {
        LOG_ERROR("Cannot de-initialize pipeline: it is still running or Stop() did not complete. "
                  "Call Stop(), ensure it returns SUCCESS, and then call DeInit().");
        return ErrorCode::FAILED_PIPELINE_NOT_STOPPED;
    }

    LOG_DEBUG("De-initializing pipeline...");
    const std::vector<std::string>& order = m_pImpl->topologicalOrder; // sources first, sinks last
    bool failed = false;
    ErrorCode failureCode = ErrorCode::SUCCESS;
    for (auto it = order.rbegin(); it != order.rend(); ++it) {
        auto actorIt = m_pImpl->actorModuleMap.find(*it);
        if (actorIt == m_pImpl->actorModuleMap.end() || !actorIt->second) {
            continue;
        }
        const ErrorCode errCode = actorIt->second->DeInit();
        if (errCode != ErrorCode::SUCCESS) {
            LOG_ERROR("DeInit module failed, actorName={}, code={}", *it, static_cast<int>(errCode));
            failed = true;
            failureCode = errCode;
            break;
        }
        LOG_DEBUG("DeInit module success, actorName={}", *it);
    }
    if (failed) {
        // Keep initialized and runtime resources: some modules still own them.
        // Modules that succeeded are recorded on their actor and skipped on retry.
        return failureCode;
    }

    // All Module DeInit calls completed; release the runtime resources created
    // during build initialization and clear per-initialization state.
    m_pImpl->threadPool.reset();
    // Drop the Push name cache before the actors it points at: an entry holds a
    // shared_ptr, so leaving it behind would keep the runtimes alive past DeInit.
    m_pImpl->injectTargetCache.store(nullptr, std::memory_order_release);
    m_pImpl->injectTargets.clear();
    m_pImpl->queues.clear();
    m_pImpl->queueNames.clear();
    m_pImpl->actorModuleMap.clear();
    m_pImpl->actorOrderedNodes.clear();
    m_pImpl->edges.clear();
    m_pImpl->topologicalOrder.clear();
    m_pImpl->graph.reset();
    m_pImpl->context.reset();
    m_pImpl->initialized = false;

    LOG_DEBUG("Pipeline de-initialized successfully.");
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Start() {
    if (!m_pImpl) {
        LOG_ERROR("Cannot start pipeline: not initialized.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    // Serialised with Stop()/DeInit(): a start racing a stop must not reopen the
    // edges while the stop's workers are still exiting.
    std::lock_guard<std::mutex> controlLock(m_pImpl->controlMutex);
    if (!m_pImpl->graph || !m_pImpl->initialized) {
        LOG_ERROR("Cannot start pipeline: it has not been initialized.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    // Start() is idempotent: a pipeline that is already running is a no-op.
    if (m_pImpl->running.load(std::memory_order_acquire)) {
        LOG_DEBUG("Pipeline is already started; Start() is a no-op.");
        return ErrorCode::SUCCESS;
    }
    LOG_DEBUG("Starting pipeline...");
    // Reopening an edge rewinds its indices, so it is only safe while no thread is
    // using the queue (SpscQueue::restart). Stop() always joins every worker, so
    // this only trips when a caller started a module actor behind Pipeline's back.
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        if (actorNode->IsStarted() || actorNode->IsWorkerRunning()) {
            LOG_ERROR("Cannot start pipeline: module '{}' still owns a worker from an earlier run. "
                      "Stop the pipeline before starting it again.",
                      actorNode->GetModuleName());
            return ErrorCode::FAILED_ALREADY_START;
        }
    }
    // Strict preflight: refuse an uncertified run before touching any queue or
    // worker, so a refused Start() leaves the pipeline exactly as it was.
    if (m_pImpl->context && m_pImpl->context->StrictLifecycleEnabled()) {
        if (m_pImpl->context->GetThreadPoolSize() > 0) {
            LOG_ERROR("Strict lifecycle does not support the shared thread pool; "
                      "it is certified only with one thread per module.");
            return ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED;
        }
        if (m_pImpl->context->GetQueueFullPolicy() != QueueFullPolicy::kBlock) {
            LOG_ERROR("Strict lifecycle requires QueueFullPolicy::kBlock; a dropping policy is not certified.");
            return ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED;
        }
        const ErrorCode topology = ValidateStrictTopology(m_pImpl->edges, m_pImpl->actorOrderedNodes);
        if (topology != ErrorCode::SUCCESS) {
            return topology;
        }
    }
    // Reject configuration and scheduling errors before any source can enter
    // Process(), and before resetting queues or timing of a previous run.
    const std::size_t poolThreads = m_pImpl->context ? m_pImpl->context->GetThreadPoolSize() : 0;
    for (const auto& actorNode : m_pImpl->actorOrderedNodes) {
        const ErrorCode validation = actorNode->ValidateStart();
        if (validation != ErrorCode::SUCCESS) {
            return validation;
        }
    }

    if (m_pImpl->context) {
        m_pImpl->context->ResetRunError();
    }

    // A pipeline may be started again after Stop(): the edges were closed at
    // teardown so every worker was certain to exit, and they have to be reopened
    // before the workers look at them again.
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

    // An opt-in shared pool: 0 keeps the one-thread-per-module model.
    if (poolThreads > 0) {
        const unsigned usableCpus = std::thread::hardware_concurrency();
        if (usableCpus > 0 && poolThreads > usableCpus) {
            LOG_WARN("Thread pool has {} threads but this machine reports {} logical CPUs; "
                     "the pool spins before parking, so oversubscribing it is far slower than "
                     "sizing it to the core count.",
                     static_cast<unsigned long long>(poolThreads), static_cast<unsigned long long>(usableCpus));
        }
        m_pImpl->threadPool =
            std::make_shared<core::ThreadPool>(poolThreads, m_pImpl->context->GetThreadPoolMapping());
    }

    ErrorCode startError = ErrorCode::SUCCESS;
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        actorNode->AttachThreadPool(m_pImpl->threadPool.get());
        const ErrorCode errCode = actorNode->Start();
        if (errCode != ErrorCode::SUCCESS) {
            LOG_ERROR("Start worker failed, actorName={}", actorNode->GetModuleName());
            startError = errCode;
            break;
        }
        LOG_DEBUG("Start module success, actorName={}", actorNode->GetModuleName());
    }

    if (startError != ErrorCode::SUCCESS) {
        // Failed Start rollback: the Push gate was never opened. Close the queues
        // to wake blocked operations, stop already-started workers in the same
        // Source -> Sink order as Stop(), keep the pool alive until they exited,
        // then stop/join the pool and clear whatever startup queued.
        m_pImpl->DisablePush();
        for (auto& queue : m_pImpl->queues) {
            if (queue) {
                queue->shutdown();
            }
        }
        m_pImpl->WaitForPushes();
        for (const auto& name : m_pImpl->topologicalOrder) {
            auto actorIt = m_pImpl->actorModuleMap.find(name);
            if (actorIt == m_pImpl->actorModuleMap.end() || !actorIt->second) {
                continue;
            }
            if (!actorIt->second->IsStarted()) {
                continue;
            }
            const ErrorCode stopCode = actorIt->second->Stop();
            if (stopCode != ErrorCode::SUCCESS) {
                LOG_ERROR("Rollback stop failed for module '{}', code={}", name, static_cast<int>(stopCode));
            }
        }
        if (m_pImpl->threadPool) {
            m_pImpl->threadPool->StopAndJoin();
            m_pImpl->threadPool.reset();
        }
        for (auto& actorNode : m_pImpl->actorOrderedNodes) {
            if (actorNode) {
                actorNode->AttachThreadPool(nullptr);
            }
        }
        for (auto& queue : m_pImpl->queues) {
            if (queue) {
                queue->clear();
            }
        }
        return startError;
    }

    // Every worker is registered and prepared; the shared threads can now start
    // stepping them. Only after that do we open external Push as the final step.
    if (m_pImpl->threadPool) {
        m_pImpl->threadPool->Start();
    }
    m_pImpl->running.store(true, std::memory_order_release);
    // Freeze the Push name cache here, not at build initialization: a module may
    // answer IsPassiveSource() from state its own Init() writes, and every
    // Module::Init() has run by this point. The gate is still closed, so no Push
    // can be in flight while the records are rebuilt, and a Stop() -> Start()
    // restart rebuilds them instead of reusing the previous run's entries.
    m_pImpl->BuildInjectTargets();
    m_pImpl->EnablePush();
    LOG_DEBUG("Pipeline started successfully.");
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Impl::StopInternal() {
    LOG_DEBUG("Stopping pipeline...");
    const auto stopStart = time::Now();

    // Close the external entry, then shut every queue down so blocked Push/Pull
    // calls wake up, then wait for already-admitted Push calls to leave. The
    // order is essential: waiting before shutdown could block forever on a Push
    // parked on a full edge.
    DisablePush();
    for (auto& queue : queues) {
        if (queue) {
            queue->shutdown();
        }
    }
    WaitForPushes();

    // ModuleRuntime::Stop() management call order is deterministic Source -> Sink.
    // Physical loop exit order is not guaranteed because queue shutdown woke
    // them all; an already-exited module makes its Stop wait immediate.
    for (const auto& name : topologicalOrder) {
        auto actorIt = actorModuleMap.find(name);
        if (actorIt == actorModuleMap.end() || !actorIt->second) {
            continue;
        }
        const std::shared_ptr<ModuleRuntime>& actor = actorIt->second;
        if (!actor->IsStarted()) {
            continue;
        }
        const ErrorCode code = actor->Stop();
        if (code != ErrorCode::SUCCESS) {
            LOG_ERROR("Stop failed for module '{}', code={}; pipeline remains running.", name,
                      static_cast<int>(code));
            return code;
        }
    }

    // Every worker loop has exited. Only now stop and join the shared pool's
    // threads, then clear remaining queue backlog (counted as edge discarded).
    if (threadPool) {
        threadPool->StopAndJoin();
        threadPool.reset();
        for (auto& actorNode : actorOrderedNodes) {
            if (actorNode) {
                actorNode->AttachThreadPool(nullptr);
            }
        }
    }
    for (auto& queue : queues) {
        if (queue) {
            queue->clear();
        }
    }

    running.store(false, std::memory_order_release);
    const std::uint64_t stopPipelineMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - stopStart).count());
    lastStopPipelineMs.store(stopPipelineMs, std::memory_order_relaxed);
    LOG_DEBUG("Pipeline stopped in {} ms.", stopPipelineMs);
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Stop() {
    if (!m_pImpl) {
        return ErrorCode::SUCCESS; // Nothing to stop.
    }
    std::lock_guard<std::mutex> controlLock(m_pImpl->controlMutex);
    if (!m_pImpl->running.load(std::memory_order_acquire)) {
        LOG_DEBUG("Pipeline is already stopped.");
        return ErrorCode::FAILED_ALREADY_STOP;
    }
    return m_pImpl->StopInternal();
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
    // Per-run execution result (code/msg) is recorded by the first failing
    // module invocation and reset by Start(); Stop() itself does not touch it.
    if (m_pImpl->context) {
        const PipelineContext::RunErrorState error = m_pImpl->context->GetRunError();
        metrics.code = error.code;
        metrics.msg = error.message;
    }

    // Modules before their edges: a module records a message as processed only
    // after InvokeProcess() returned, while the message reached its edge from
    // inside that same call. Reading modules first therefore keeps a reader from
    // seeing an edge that already holds a message the module has not counted yet.
    metrics.modules.reserve(m_pImpl->actorOrderedNodes.size());
    for (const auto& actor : m_pImpl->actorOrderedNodes) {
        if (actor) {
            metrics.modules.push_back(TakeModuleSnapshot(*actor));
        }
    }

    // One kDropCurrent refusal counter per output edge, owned by the producing
    // module's dispatcher; collected once so each edge can report its own total.
    std::unordered_map<const MessageQueue*, std::uint64_t> edgeDropCurrent;
    for (const auto& actor : m_pImpl->actorOrderedNodes) {
        if (actor) {
            actor->CollectEdgeDropCounts(edgeDropCurrent);
        }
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
        // Dropped is everything this edge lost while the pipeline was running: the
        // policy refused it (kDropCurrent, counted by the dispatcher) or the queue
        // evicted an older message to make room (kDropOldest). Neither ever
        // reached a consumer.
        const auto dropIt = edgeDropCurrent.find(m_pImpl->queues[i].get());
        const std::uint64_t dropCurrent = dropIt == edgeDropCurrent.end() ? 0U : dropIt->second;
        edge.droppedTotal = dropCurrent + stats.evictedTotal;
        // Discarded is what shutdown destroyed: the queue's own backlog, plus a
        // push the queue refused because it had already closed.
        edge.discardedTotal = stats.closedPushRejectedTotal + stats.clearedTotal;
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

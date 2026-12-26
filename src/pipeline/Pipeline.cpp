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
#include <functional>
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
    bool hasActiveActors = false;
    for (const auto& actor : m_pImpl->actorOrderedNodes) {
        if (actor && (actor->IsStarted() || actor->IsWorkerRunning())) {
            hasActiveActors = true;
            break;
        }
    }
    if (m_pImpl->running.load(std::memory_order_acquire) || hasActiveActors || m_pImpl->LoadThreadPool()) {
        // A running pipeline (or one with lingering workers from an incomplete
        // Stop()) owns joinable worker threads / a live pool. Letting them run
        // past this point would terminate the process.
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

namespace {

std::unique_ptr<Pipeline> CreatePipelineFromYamlNode(const YAML::Node& root, const std::string& sourceLabel,
                                                     ErrorCode* outCode,
                                                     std::function<std::unique_ptr<Pipeline>(int, std::unique_ptr<Graph>,
                                                                                             ErrorCode&)> buildFn) {
    const auto refuse = [outCode](ErrorCode code) -> std::unique_ptr<Pipeline> {
        if (outCode) {
            *outCode = code;
        }
        return nullptr;
    };

    auto graph = graphutils::CreateGraphFromYaml(root, sourceLabel);
    if (!graph) {
        LOG_ERROR("Failed to create a pipeline graph from '{}'.", sourceLabel);
        return refuse(ErrorCode::UNINITIALIZED_ERROR);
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
                return refuse(ErrorCode::FAILURE);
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
                          sourceLabel);
                return refuse(ErrorCode::FAILURE);
            }
            hasQueuePolicy = true;
        }
    } catch (const std::exception& e) {
        LOG_ERROR("Could not read graph.messageQueueCapacity from '{}': {}; refusing to build a pipeline without an "
                  "edge capacity.",
                  sourceLabel, e.what());
        return refuse(ErrorCode::FAILURE);
    }

    if (queueCapacity <= 0) {
        LOG_ERROR("'{}' has no graph.messageQueueCapacity; every pipeline states its own edge queue depth.",
                  sourceLabel);
        return refuse(ErrorCode::FAILURE);
    }

    ErrorCode initCode = ErrorCode::SUCCESS;
    auto pipeline = buildFn(queueCapacity, std::move(graph), initCode);
    if (!pipeline || initCode != ErrorCode::SUCCESS) {
        return refuse(initCode != ErrorCode::SUCCESS ? initCode : ErrorCode::FAILURE);
    }
    // The context only exists after build initialization, so the policy the config
    // declared is applied here, before the caller can Start() the pipeline.
    if (hasQueuePolicy && pipeline->GetContext()) {
        pipeline->GetContext()->WithQueueFullPolicy(queuePolicy);
    }
    return pipeline;
}

} // namespace

// --- Public APIs ---
std::unique_ptr<Pipeline> Pipeline::CreateFromYaml(const std::string& configPath, ErrorCode* outCode) {
    const auto refuse = [outCode](ErrorCode code) -> std::unique_ptr<Pipeline> {
        if (outCode) {
            *outCode = code;
        }
        return nullptr;
    };

    YAML::Node root;
    try {
        root = YAML::LoadFile(configPath);
    } catch (const YAML::BadFile& e) {
        LOG_ERROR("Failed to open YAML file '{}': {}", configPath, e.what());
        return refuse(ErrorCode::FAILED_TO_OPEN_FILE);
    } catch (const YAML::Exception& e) {
        LOG_ERROR("Failed to process YAML file '{}' due to a parsing error: {}", configPath, e.what());
        return refuse(ErrorCode::UNINITIALIZED_ERROR);
    } catch (const std::exception& e) {
        LOG_ERROR("Failed to build a graph from '{}': {}", configPath, e.what());
        return refuse(ErrorCode::UNINITIALIZED_ERROR);
    }

    return CreatePipelineFromYamlNode(
        root, configPath, outCode, [](int queueCapacity, std::unique_ptr<Graph> graph, ErrorCode& initCode) {
            auto pipeline = std::unique_ptr<Pipeline>(new Pipeline());
            pipeline->m_pImpl->messageQueueCapacity = queueCapacity;
            initCode = pipeline->InitWithGraph(std::move(graph));
            return initCode == ErrorCode::SUCCESS ? std::move(pipeline) : nullptr;
        });
}

std::unique_ptr<Pipeline> Pipeline::CreateFromYamlString(const std::string& content, ErrorCode* outCode,
                                                         const std::string& sourceLabel) {
    const auto refuse = [outCode](ErrorCode code) -> std::unique_ptr<Pipeline> {
        if (outCode) {
            *outCode = code;
        }
        return nullptr;
    };

    YAML::Node root;
    try {
        root = YAML::Load(content);
    } catch (const YAML::Exception& e) {
        LOG_ERROR("Failed to process YAML/JSON string '{}' due to a parsing error: {}", sourceLabel, e.what());
        return refuse(ErrorCode::UNINITIALIZED_ERROR);
    } catch (const std::exception& e) {
        LOG_ERROR("Failed to build a graph from '{}': {}", sourceLabel, e.what());
        return refuse(ErrorCode::UNINITIALIZED_ERROR);
    }

    return CreatePipelineFromYamlNode(
        root, sourceLabel, outCode, [](int queueCapacity, std::unique_ptr<Graph> graph, ErrorCode& initCode) {
            auto pipeline = std::unique_ptr<Pipeline>(new Pipeline());
            pipeline->m_pImpl->messageQueueCapacity = queueCapacity;
            initCode = pipeline->InitWithGraph(std::move(graph));
            return initCode == ErrorCode::SUCCESS ? std::move(pipeline) : nullptr;
        });
}

ErrorCode Pipeline::ValidateYamlString(const std::string& content, std::string* outError,
                                       const std::string& sourceLabel) {
    const auto fail = [outError](ErrorCode code, const std::string& message) -> ErrorCode {
        if (outError) {
            *outError = message;
        }
        return code;
    };

    YAML::Node root;
    try {
        root = YAML::Load(content);
    } catch (const YAML::Exception& e) {
        return fail(ErrorCode::UNINITIALIZED_ERROR,
                    std::string("YAML/JSON parse error in '") + sourceLabel + "': " + e.what());
    } catch (const std::exception& e) {
        return fail(ErrorCode::UNINITIALIZED_ERROR,
                    std::string("Failed to parse '") + sourceLabel + "': " + e.what());
    }

    int queueCapacity = 0;
    try {
        const YAML::Node& graphNode = root["graph"];
        if (!graphNode || !graphNode.IsMap()) {
            return fail(ErrorCode::FAILURE, "Missing top-level 'graph' object.");
        }
        if (graphNode["messageQueueCapacity"]) {
            const int configured = graphNode["messageQueueCapacity"].as<int>();
            if (configured > 0) {
                queueCapacity = configured;
            } else {
                return fail(ErrorCode::FAILURE,
                            "graph.messageQueueCapacity must be positive (got " + std::to_string(configured) + ").");
            }
        }
        if (graphNode["queueFullPolicy"]) {
            const std::string name = graphNode["queueFullPolicy"].as<std::string>();
            if (name != "block" && name != "drop" && name != "dropOldest") {
                return fail(ErrorCode::FAILURE,
                            "graph.queueFullPolicy '" + name + "' must be one of block, drop, dropOldest.");
            }
        }
    } catch (const std::exception& e) {
        return fail(ErrorCode::FAILURE, std::string("Invalid graph header options: ") + e.what());
    }

    if (queueCapacity <= 0) {
        return fail(ErrorCode::FAILURE, "Missing or non-positive graph.messageQueueCapacity.");
    }

    auto graph = graphutils::CreateGraphFromYaml(root, sourceLabel);
    if (!graph) {
        return fail(ErrorCode::UNINITIALIZED_ERROR,
                    "C++ graph validation failed for '" + sourceLabel + "' (check module classes, configs, and DAG edges).");
    }

    auto& moduleFactory = ModuleFactory::GetInstance();
    for (const auto& entry : graph->getNodeMap()) {
        if (auto* nodIns = dynamic_cast<NodeWithModuleClassName*>(entry.second.get())) {
            ErrorCode createCode = ErrorCode::SUCCESS;
            auto module = moduleFactory.CreateModule(nodIns->moduleClassName, nodIns->name, nodIns->config, &createCode);
            if (!module) {
                return fail(createCode != ErrorCode::SUCCESS ? createCode : ErrorCode::FAILURE,
                            "Module '" + nodIns->name + "' (" + nodIns->moduleClassName +
                                ") failed factory creation or Configure().");
            }
        }
    }

    return ErrorCode::SUCCESS;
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
    if (active || m_pImpl->LoadThreadPool()) {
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
    // Withdraw the published snapshot view FIRST: a GetSnapshot() that starts from
    // here on reports an empty pipeline instead of the resources released below,
    // while a reader that already copied the view keeps its own copy (and with it
    // the queues, runtimes and context) alive until it finishes.
    m_pImpl->RetireSnapshotView();
    m_pImpl->StoreThreadPool(nullptr);
    // Drop the Push name cache before the actors it points at: an entry holds a
    // shared_ptr, so leaving it behind would keep the runtimes alive past DeInit.
    m_pImpl->injectTargetCache.store(nullptr, std::memory_order_release);
    m_pImpl->injectTargets.clear();
    m_pImpl->queues.clear();
    // Same lifetime as `queues`: an edge key would dangle once its queue is gone.
    m_pImpl->injectDropCounts.clear();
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
            return ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE;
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
    m_pImpl->frozenQueuePolicy = queuePolicy;
    for (auto& queue : m_pImpl->queues) {
        queue->restart();
        queue->SetOverwriteOldest(queuePolicy == QueueFullPolicy::kDropOldest);
    }

    // Freeze every actor's queue-full policy and passive-source answer once,
    // after all Module::Init() calls have run and before any worker starts.
    // FreezeQueueFullPolicy runs before FreezePassiveSource so a mid-Start()
    // mutation cannot split the edge queue policy from any actor's Dispatcher.
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        if (actorNode) {
            actorNode->FreezeQueueFullPolicy(queuePolicy);
            actorNode->FreezePassiveSource();
        }
    }
    m_pImpl->BuildInjectTargets();

    // What the previous stop measured describes the previous run, so a snapshot
    // taken from here on reports this one (all zeros until it stops again). The
    // pool counters kept from the last run are cleared for the same reason: the
    // new pool (if any) starts counting from zero.
    m_pImpl->lastStopPipelineMs.store(0, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> statsLock(m_pImpl->threadPoolStatsMutex);
        m_pImpl->lastThreadPoolStats = ThreadPoolSnapshot();
    }
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        actorNode->ResetStopTiming();
    }

    // An opt-in shared pool: 0 keeps the one-thread-per-module model.
    // Held in a local as well: the members below are reached through the atomic
    // accessors, and the run must use the same pool object it installed.
    std::shared_ptr<core::ThreadPool> pool;
    if (poolThreads > 0) {
        const unsigned usableCpus = std::thread::hardware_concurrency();
        if (usableCpus > 0 && poolThreads > usableCpus) {
            LOG_WARN("Thread pool has {} threads but this machine reports {} logical CPUs; "
                     "the pool spins before parking, so oversubscribing it is far slower than "
                     "sizing it to the core count.",
                     static_cast<unsigned long long>(poolThreads), static_cast<unsigned long long>(usableCpus));
        }
        pool = std::make_shared<core::ThreadPool>(poolThreads, m_pImpl->context->GetThreadPoolMapping());
        m_pImpl->StoreThreadPool(pool);
    }

    ErrorCode startError = ErrorCode::SUCCESS;
    for (auto& actorNode : m_pImpl->actorOrderedNodes) {
        actorNode->AttachThreadPool(pool.get());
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
        if (pool) {
            pool->StopAndJoin();
            m_pImpl->StoreThreadPool(nullptr);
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
    if (pool) {
        pool->Start();
    }
    m_pImpl->running.store(true, std::memory_order_release);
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
    //
    // A module whose Stop() fails does NOT skip stopping the remaining modules:
    // we still stop every other actor so one bad join does not leave healthy
    // stages running. However, if any actor failed to stop, we must NOT call
    // queue->clear() (the unjoined worker may still access queues) and must NOT
    // mark the pipeline cleanly stopped: a later Stop() retry can then attempt
    // to join the lingering actor, while DeInit() safely keeps refusing with
    // FAILED_PIPELINE_NOT_STOPPED until every worker has exited.
    ErrorCode firstStopFailure = ErrorCode::SUCCESS;
    std::string failedModule;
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
            LOG_ERROR("Stop failed for module '{}', code={}; remaining actors will still be stopped, "
                      "and queue cleanup / stopped transition are deferred until a retry joins every worker.",
                      name, static_cast<int>(code));
            if (firstStopFailure == ErrorCode::SUCCESS) {
                firstStopFailure = code;
                failedModule = name;
            }
        }
    }

    // Stop and join the shared pool (if any) once all pooled actors have exited.
    // Dedicated-thread actors whose join() failed never belong to the pool, so
    // stopping the pool here is safe when no pooled actor remains active.
    const std::shared_ptr<core::ThreadPool> pool = LoadThreadPool();
    if (pool) {
        pool->StopAndJoin();
        // Capture the pool's final counters BEFORE releasing it: it is the only
        // object that knows them, and GetThreadPoolStats() must keep reporting the
        // run that just ended instead of always reading zeros afterwards.
        const core::ThreadPoolStats poolStats = pool->Snapshot();
        {
            std::lock_guard<std::mutex> statsLock(threadPoolStatsMutex);
            lastThreadPoolStats.roundsTotal = poolStats.roundsTotal;
            lastThreadPoolStats.turnsTotal = poolStats.turnsTotal;
            lastThreadPoolStats.blockedRoundsTotal = poolStats.blockedRoundsTotal;
            lastThreadPoolStats.idleRoundsTotal = poolStats.idleRoundsTotal;
        }
        StoreThreadPool(nullptr);
        for (auto& actorNode : actorOrderedNodes) {
            if (actorNode) {
                actorNode->AttachThreadPool(nullptr);
            }
        }
    }

    const std::uint64_t stopPipelineMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - stopStart).count());
    lastStopPipelineMs.store(stopPipelineMs, std::memory_order_relaxed);
    // Always clear `running`: Push is closed, queues are shut down, healthy
    // actors have exited and the pool has been released. Leaving `running` true
    // on a partial failure would let a subsequent Start() hit the idempotent
    // `if (running) return SUCCESS;` fast path on a half-stopped pipeline instead
    // of reaching the active-actor guard; Stop(), DeInit() and ~Pipeline() all
    // check active actors directly so retries and cleanup guards keep working.
    running.store(false, std::memory_order_release);
    if (firstStopFailure != ErrorCode::SUCCESS) {
        // Leave queues un-cleared so SpscQueue::clear() never races an unjoined
        // worker; a follow-up Stop() can retry joining it.
        LOG_ERROR("Pipeline Stop() did not complete in {} ms: module '{}' failed to stop (code={}); "
                  "retry Stop() before DeInit() or Start().",
                  stopPipelineMs, failedModule, static_cast<int>(firstStopFailure));
        return firstStopFailure;
    }

    for (auto& queue : queues) {
        if (queue) {
            queue->clear();
        }
    }

    LOG_DEBUG("Pipeline stopped in {} ms.", stopPipelineMs);
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Stop() {
    if (!m_pImpl) {
        return ErrorCode::SUCCESS; // Nothing to stop.
    }
    std::lock_guard<std::mutex> controlLock(m_pImpl->controlMutex);
    bool hasActiveActors = false;
    for (const auto& actor : m_pImpl->actorOrderedNodes) {
        if (actor && (actor->IsStarted() || actor->IsWorkerRunning())) {
            hasActiveActors = true;
            break;
        }
    }
    if (!m_pImpl->running.load(std::memory_order_acquire) && !hasActiveActors && !m_pImpl->LoadThreadPool()) {
        // Same rule as Start() on a running pipeline: the two symmetric operations
        // are both idempotent no-ops when nothing is active, so a repeat reports
        // SUCCESS without touching any worker, queue or pool.
        LOG_DEBUG("Pipeline is already stopped; Stop() is a no-op.");
        return ErrorCode::SUCCESS;
    }
    return m_pImpl->StopInternal();
}

ThreadPoolSnapshot Pipeline::GetThreadPoolStats() const {
    ThreadPoolSnapshot snapshot;
    if (!m_pImpl) {
        return snapshot;
    }
    // Live pool first: while the pipeline runs, this reports the counters of the
    // current run (the documented meaning of the call). The reference is taken
    // through the atomic accessor, so a concurrent StopInternal() releasing the
    // pool can neither free it early nor race with a plain shared_ptr read.
    const std::shared_ptr<core::ThreadPool> pool = m_pImpl->LoadThreadPool();
    if (pool) {
        const core::ThreadPoolStats stats = pool->Snapshot();
        snapshot.roundsTotal = stats.roundsTotal;
        snapshot.turnsTotal = stats.turnsTotal;
        snapshot.blockedRoundsTotal = stats.blockedRoundsTotal;
        snapshot.idleRoundsTotal = stats.idleRoundsTotal;
        return snapshot;
    }
    // No pool: the run either never used one (all zeros) or has already been
    // stopped. In the second case report the copy StopInternal() published before
    // it released the pool, instead of the permanent zeros this used to return.
    std::lock_guard<std::mutex> statsLock(m_pImpl->threadPoolStatsMutex);
    return m_pImpl->lastThreadPoolStats;
}

PipelineSnapshot Pipeline::GetSnapshot() const {
    PipelineSnapshot metrics;
    if (!m_pImpl) {
        return metrics;
    }

    // Pin the immutable view for the whole read (see Impl::SnapshotView). EVERY
    // pointer used below comes from `view`, which owns shared_ptrs to the edge
    // queues, the module runtimes and the context: a DeInit() that clears the Impl
    // members concurrently can therefore no longer free an object this call is
    // reading. No lock besides the one copy of the pointer: controlMutex is not
    // taken here on purpose, because StopInternal() holds it while it waits for
    // the workers and a worker is allowed to call GetSnapshot().
    const std::shared_ptr<const Pipeline::Impl::SnapshotView> view = m_pImpl->AcquireSnapshotView();

    metrics.stopPipelineMs = m_pImpl->lastStopPipelineMs.load(std::memory_order_relaxed);
    if (view) {
        metrics.name = view->name;
        // Per-run execution result (code/msg) is recorded by the first failing
        // module invocation and reset by Start(); Stop() itself does not touch it.
        if (view->context) {
            const PipelineContext::RunErrorState error = view->context->GetRunError();
            metrics.code = error.code;
            metrics.msg = error.message;
        }
    }

    // Modules before their edges: a module records a message as processed only
    // after InvokeProcess() returned, while the message reached its edge from
    // inside that same call. Reading modules first therefore keeps a reader from
    // seeing an edge that already holds a message the module has not counted yet.
    // No view means the pipeline was never built or has been de-initialized; both
    // module and edge lists then stay empty instead of reporting released state.
    if (!view) {
        return metrics;
    }

    metrics.modules.reserve(view->actors.size());
    for (const auto& actor : view->actors) {
        if (actor) {
            metrics.modules.push_back(TakeModuleSnapshot(*actor));
        }
    }

    // One kDropCurrent refusal counter per output edge, owned by the producing
    // module's dispatcher; collected once so each edge can report its own total.
    // Only the module path is here: the external injection path counts its own
    // refusals in Impl::injectDropCounts (see Pipeline::Impl::RecordInjectDrop),
    // because a Pipeline::Push() does not go through any module's dispatcher.
    std::unordered_map<const MessageQueue*, std::uint64_t> edgeDropCurrent;
    for (const auto& actor : view->actors) {
        if (actor) {
            actor->CollectEdgeDropCounts(edgeDropCurrent);
        }
    }

    metrics.edges.reserve(view->edgeQueues.size());
    for (std::size_t i = 0; i < view->edgeQueues.size(); ++i) {
        const std::shared_ptr<MessageQueue>& queue = view->edgeQueues[i];
        if (!queue) {
            continue;
        }
        const auto stats = queue->GetStats();
        EdgeSnapshot edge;
        // The edge name is "from -> to"; the snapshot keeps the two ends apart so
        // a reader can look up either side without splitting a string.
        if (i < view->edgeNames.size()) {
            const std::string& edgeName = view->edgeNames[i];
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
        edge.maxSize = stats.maxSize;
        edge.pushedTotal = stats.pushedTotal;
        edge.poppedTotal = stats.poppedTotal;
        // Dropped is everything this edge lost while the pipeline was running:
        // the policy refused it (kDropCurrent) or the queue evicted an older
        // message to make room (kDropOldest). Neither ever reached a consumer.
        //
        // The kDropCurrent part has two producers and both are summed here, so
        // one edge reports one number no matter who fed it: a module's own send
        // is counted per edge by its dispatcher, while an externally injected
        // message (Pipeline::Push()/TryPush()) is counted per edge by
        // Impl::injectDropCounts. A refusal is charged to the edge that refused
        // it, never to a module.
        const auto dispatchDropIt = edgeDropCurrent.find(queue.get());
        const std::uint64_t dispatchDropCurrent =
            dispatchDropIt == edgeDropCurrent.end() ? 0U : dispatchDropIt->second;
        const auto injectDropIt = view->injectDropCounts.find(queue.get());
        const std::uint64_t injectDropCurrent =
            injectDropIt == view->injectDropCounts.end() ? 0U : injectDropIt->second->load(std::memory_order_relaxed);
        edge.droppedTotal = dispatchDropCurrent + injectDropCurrent + stats.evictedTotal;
        // Discarded is what shutdown destroyed: the queue's own backlog, plus a
        // push the queue refused because it had already closed.
        edge.discardedTotal = stats.closedPushRejectedTotal + stats.clearedTotal;
        metrics.edges.push_back(std::move(edge));
    }

    return metrics;
}

void Pipeline::ResetWatermarks() {
    if (!m_pImpl) {
        return;
    }
    // Walk the published view, not m_pImpl->queues: DeInit() clears that vector,
    // and a caller resetting the water marks while another thread de-initializes
    // would then iterate a vector that is being emptied. The view holds its own
    // shared_ptrs, so the queues it names stay alive for the whole loop -- the
    // same reason GetSnapshot() reads through it.
    const std::shared_ptr<const Pipeline::Impl::SnapshotView> view = m_pImpl->AcquireSnapshotView();
    if (!view) {
        return;
    }
    for (const auto& queue : view->edgeQueues) {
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
    // Read the context through the published snapshot view instead of the bare
    // m_pImpl->context: DeInit() resets that member, and an unsynchronised read of
    // a shared_ptr racing its reset is a data race (a plain double load/store, not
    // the atomic refcount the type promises). The view is the same hand-off
    // GetSnapshot() uses: one lock to copy the pointer, then the reader owns the
    // context it points at, and a reader arriving after DeInit() finds no view and
    // reports null as documented.
    const std::shared_ptr<const Pipeline::Impl::SnapshotView> view = m_pImpl->AcquireSnapshotView();
    return view ? view->context : nullptr;
}

}; // namespace nexusflow

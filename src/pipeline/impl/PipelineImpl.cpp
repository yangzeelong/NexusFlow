#include "PipelineImpl.hpp"
#include "base/Graph.hpp"
#include <nexusflow/ModuleFactory.hpp>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_set>

namespace nexusflow {

std::shared_ptr<ActorNode> Pipeline::Impl::GetOrCreateActorNode(const std::shared_ptr<Node>& node) {
    // 此处NodeName == ModuleName
    const auto& nodeName = node->name;

    // 检查 activeNodeMap 中是否已存在
    auto it = actorModuleMap.find(nodeName);
    if (it != actorModuleMap.end()) {
        return it->second; // 已存在，直接返回
    }

    // 不存在，则创建新的 ActiveNode
    // 1. 获取或创建 Module
    // TODO: 使用Any优化一下?
    Config config;
    std::shared_ptr<Module> module;
    if (auto* nodeIns = dynamic_cast<NodeWithModulePtr*>(node.get())) {
        module = nodeIns->modulePtr;
        config = nodeIns->config;
    } else if (auto* nodIns = dynamic_cast<NodeWithModuleClassName*>(node.get())) {
        auto& moduleFactory = ModuleFactory::GetInstance();
        module = moduleFactory.CreateModule(nodIns->moduleClassName, nodIns->name, nodIns->config);
        config = nodIns->config;
    } else {
        LOG_ERROR("Cannot create an actor node for '{}': unsupported node type.", nodeName);
        return nullptr;
    }

    if (!module) {
        // CreateModule() already logged the reason (unregistered class, or the
        // module threw from Configure()). Keep going is not an option: the actor
        // would own a null module and crash on the first Init()/Start().
        LOG_ERROR("Cannot create an actor node for '{}': module instance is null.", nodeName);
        return nullptr;
    }

    // 2. 创建 ActiveNode 并存入 map
    auto actorNode = std::make_shared<ActorNode>(module, config, context);
    // Expected losses during the graceful drain are routed through the pipeline
    // flag instead of each producer warning once per message.
    actorNode->SetShutdownFlag(&drainInProgress);
    actorModuleMap.emplace(nodeName, actorNode);

    return actorNode;
}

ErrorCode Pipeline::Impl::Init() {
    if (!graph) {
        LOG_ERROR("Cannot initialize a pipeline without a graph.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    LOG_TRACE("Try init pipeline with graph, [graphName={}]", graph->getName());

    // One context per pipeline instance; rebuilt when Init() runs again.
    context = std::make_shared<PipelineContext>(graph->getName().empty() ? std::string("pipeline")
                                                                        : graph->getName());

    auto edgeList = graph->toEdgeListBFS();
    LOG_TRACE("edgeList size: {}", edgeList.size());

    std::unordered_set<ActorNode*> seenActors;

    for (const auto& edge : edgeList) {
        auto srcNode = edge.srcNodePtr.lock();
        auto dstNode = edge.dstNodePtr.lock();

        if (!srcNode || !dstNode) {
            LOG_ERROR("An edge contains an expired node pointer. Pipeline initialization failed.");
            return ErrorCode::FAILURE;
        }

        auto srcActorNode = GetOrCreateActorNode(srcNode);
        auto dstActorNode = GetOrCreateActorNode(dstNode);
        if (!srcActorNode || !dstActorNode) {
            LOG_ERROR("Failed to create the actor nodes for edge '{} -> {}'.", srcNode->name, dstNode->name);
            return ErrorCode::FAILURE;
        }

        // Join edges carry one sample per member, so they get a little more
        // headroom than a pipeline asked for.
        const bool joinEdge = dstNode->name.rfind("PeerGroup", 0) == 0;
        const int edgeCapacity = messageQueueCapacity + (joinEdge ? kPeerGroupHeadroom : 0);
        auto queue = std::make_unique<MessageQueue>(edgeCapacity);
        auto queueView = makeViewPtr(queue.get());

        std::string queueName = srcNode->name + " -> " + dstNode->name;
        queueNames.push_back(queueName);

        srcActorNode->AddOutputQueue(queueName, queueView);
        dstActorNode->AddInputQueue(queueName, queueView);

        queues.push_back(std::move(queue));

        // Store actors in the order the graph exposes them. The edge list comes
        // from a BFS over the DAG, so producers are recorded before consumers;
        // Pipeline::Init/Start walk this order forward and DeInit reverses it.
        // (A std::set here used to order actors by shared_ptr address, which is
        // arbitrary and made init/start/teardown order nondeterministic.)
        if (seenActors.insert(srcActorNode.get()).second) {
            actorOrderedNodes.push_back(srcActorNode);
        }
        if (seenActors.insert(dstActorNode.get()).second) {
            actorOrderedNodes.push_back(dstActorNode);
        }
    }

    CHECK(actorModuleMap.size() == actorOrderedNodes.size(), "actorModuleMap size != actorOrderedNodes size, [{} != {}]",
          actorModuleMap.size(), actorOrderedNodes.size());

    graphReady = true;
    return ErrorCode::SUCCESS;
}

void Pipeline::Impl::CaptureRunBaseline() {
    std::vector<ModuleBaseline> baseline;
    baseline.reserve(actorOrderedNodes.size());
    for (const auto& actor : actorOrderedNodes) {
        if (!actor) {
            continue;
        }
        ModuleBaseline entry;
        entry.name = actor->GetModuleName();
        entry.failedTotal = actor->FailedCount();
        entry.droppedTotal = actor->DroppedCount();
        baseline.push_back(std::move(entry));
    }
    std::uint64_t discarded = 0;
    for (const auto& queue : queues) {
        if (queue) {
            discarded += queue->GetStats().discardedTotal;
        }
    }
    std::lock_guard<std::mutex> lock(stopStateMutex);
    runBaseline = std::move(baseline);
    runBaselineDiscarded = discarded;
    // A new run has not been verified yet: the verdict belongs to the stop.
    stopReport = StopReport();
    // A new run starts with no stop flow and no pending abort.
    stopInProgress = false;
    stopCompleted = false;
    abortAccepted = false;
    // Start() waited for every accepted Abort to finish publishing before it got
    // here, so moving to a new generation cannot strand one of them.
    ++runGeneration;
}

void Pipeline::Impl::PublishStopReport(bool normalStop) {
    StopReport report;
    report.drainComplete = normalStop;
    if (!normalStop) {
        report.reason = StopReason::kAborted;
        std::lock_guard<std::mutex> lock(stopStateMutex);
        stopReport = std::move(report);
        // Committing the report and marking the flow complete share one critical
        // section: an Abort that arrives after this point is too late and must not
        // change the verdict.
        stopCompleted = true;
        stopInProgress = false;
        stopStateCv.notify_all();
        return;
    }

    // Compare this run's counters against the baseline captured by Start(), so a
    // failure from an earlier run cannot condemn a clean restart. Counters are
    // stable here: Stop() only publishes after every worker has been joined.
    bool lost = false;
    std::string firstFailed;
    std::string firstDropped;
    for (const auto& base : runBaseline) {
        const auto actorIt = actorModuleMap.find(base.name);
        if (actorIt == actorModuleMap.end() || !actorIt->second) {
            continue;
        }
        const std::shared_ptr<ActorNode>& actor = actorIt->second;
        const std::uint64_t failed = actor->FailedCount();
        const std::uint64_t dropped = actor->DroppedCount();
        if (failed > base.failedTotal) {
            lost = true;
            if (firstFailed.empty()) {
                firstFailed = base.name;
            }
        }
        // Any delivered-loss this run is unexpected for a lossless drain. A
        // deliberately dropping policy would report its refused messages here.
        if (dropped > base.droppedTotal) {
            lost = true;
            if (firstDropped.empty()) {
                firstDropped = base.name;
            }
        }
    }
    // An Abort() clears the backlog and charges those messages to the edge, so
    // discardedTotal is only a reliable "unexpected" signal for a normal drain.
    std::uint64_t discarded = 0;
    for (const auto& queue : queues) {
        if (queue) {
            discarded += queue->GetStats().discardedTotal;
        }
    }
    if (discarded > runBaselineDiscarded) {
        lost = true;
    }

    report.executionSucceeded = !lost;
    report.reason = lost ? StopReason::kFailed : StopReason::kNormal;
    if (!firstFailed.empty()) {
        report.errorModule = firstFailed;
        report.errorCode = ErrorCode::FAILURE;
    } else if (!firstDropped.empty()) {
        // Loss without a throwing invocation: charge it to the module that
        // could not hand a message on, which is where the loss happened.
        report.errorModule = firstDropped;
        report.errorCode = ErrorCode::FAILURE;
    }

    std::lock_guard<std::mutex> lock(stopStateMutex);
    // An Abort accepted before this commit wins: the run did not complete its
    // drain, so the report must say kAborted even though the drain loop finished.
    if (abortAccepted) {
        StopReport aborted;
        aborted.drainComplete = false;
        aborted.reason = StopReason::kAborted;
        stopReport = std::move(aborted);
    } else {
        stopReport = std::move(report);
    }
    stopCompleted = true;
    stopInProgress = false;
    stopStateCv.notify_all();
}

Pipeline::Impl::StopReport Pipeline::Impl::GetStopReport() const {
    std::lock_guard<std::mutex> lock(stopStateMutex);
    return stopReport;
}

PushResult Pipeline::Impl::PushToSource(const std::string& sourceName, const Message& msg, bool blocking) {    if (!started) {
        return PushResult::kNotRunning;
    }

    const auto actorIt = actorModuleMap.find(sourceName);
    if (actorIt == actorModuleMap.end() || !actorIt->second) {
        return PushResult::kUnknownModule;
    }
    auto& actor = actorIt->second;
    if (!actor->IsSource()) {
        return PushResult::kNotSource;
    }
    if (!actor->GetModule() || !actor->GetModule()->IsPassiveSource()) {
        return PushResult::kNotPassiveSource;
    }

    // Admission: check the entry is open and register this commit in the SAME
    // critical section, so Stop()/Abort() cannot close the entry between the check
    // and the registration (a loose atomic flag + counter would leave that window).
    {
        std::lock_guard<std::mutex> lock(admissionMutex);
        if (!entryOpen) {
            return PushResult::kClosed;
        }
        ++inFlight;
    }
    // Every exit/exception path below decrements the count and wakes a stop waiter;
    // the possibly-blocking send runs OUTSIDE the admission mutex so a full edge
    // never holds the gate against Stop().
    struct InFlightGuard {
        Pipeline::Impl* self;
        ~InFlightGuard() {
            std::lock_guard<std::mutex> lock(self->admissionMutex);
            --self->inFlight;
            if (self->inFlight == 0) {
                self->admissionCv.notify_all();
            }
        }
    } guard{this};

    // Same edges Module::Broadcast() writes from inside Process(): the caller is
    // the only producer of a passive source, so the SPSC contract still holds.
    // The pipeline-level queue policy decides how a full edge is handled, exactly
    // as it does for a module's own sends: drop-oldest replaces, drop refuses,
    // block waits for room.
    const QueueFullPolicy policy = context ? context->GetQueueFullPolicy() : QueueFullPolicy::kBlock;
    const auto outputQueues = actor->GetOutputQueues();
    // Non-blocking fan-out must not deliver to an earlier edge and then refuse a
    // later one. The caller is the only producer of these SPSC edges, so a room
    // pre-check is stable: consumers only free space between it and the pushes.
    // Shutdown can still race, but that is reported as kClosed rather than
    // silently leaving a half-delivered message.
    if (policy != QueueFullPolicy::kDropOldest && (policy == QueueFullPolicy::kDropCurrent || !blocking)) {
        for (const auto& queue : outputQueues) {
            if (queue->isShutdown()) {
                return PushResult::kClosed;
            }
            const int capacity = queue->capacity();
            if (capacity > 0 && queue->getSize() >= static_cast<std::size_t>(capacity)) {
                return PushResult::kQueueFull;
            }
        }
    }
    for (const auto& queue : outputQueues) {
        bool pushed = false;
        if (policy == QueueFullPolicy::kDropOldest) {
            pushed = queue->pushEvictOldest(msg);
        } else if (policy == QueueFullPolicy::kDropCurrent) {
            pushed = queue->tryPush(msg);
        } else {
            pushed = blocking ? queue->push(msg) : queue->tryPush(msg);
        }
        if (!pushed) {
            return queue->isShutdown() ? PushResult::kClosed : PushResult::kQueueFull;
        }
    }
    return PushResult::kOk;
}

} // namespace nexusflow

#include "PipelineImpl.hpp"
#include "base/Graph.hpp"
#include <nexusflow/ModuleFactory.hpp>
#include <algorithm>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>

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
    actorModuleMap.emplace(nodeName, actorNode);

    return actorNode;
}

ErrorCode Pipeline::Impl::Init() {
    if (!graph) {
        LOG_ERROR("Cannot initialize a pipeline without a graph.");
        return ErrorCode::UNINITIALIZED_ERROR;
    }
    LOG_TRACE("Try init pipeline with graph, [graphName={}]", graph->getName());

    // One context per pipeline instance; rebuilt for a new pipeline build.
    context = std::make_shared<PipelineContext>(graph->getName().empty() ? std::string("pipeline")
                                                                        : graph->getName());

    edges = graph->toEdgeListBFS();
    LOG_TRACE("edgeList size: {}", edges.size());

    std::unordered_set<ActorNode*> seenActors;

    for (const auto& edge : edges) {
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
        const int headroom = joinEdge ? kPeerGroupHeadroom : 0;
        // Saturate instead of overflowing into a negative capacity, which would
        // silently turn the edge into an unbounded queue.
        const int edgeCapacity =
            messageQueueCapacity > std::numeric_limits<int>::max() - headroom
                ? std::numeric_limits<int>::max()
                : messageQueueCapacity + headroom;
        auto queue = std::make_unique<MessageQueue>(edgeCapacity);
        auto queueView = makeViewPtr(queue.get());

        std::string queueName = srcNode->name + " -> " + dstNode->name;
        queueNames.push_back(queueName);

        srcActorNode->AddOutputQueue(queueName, queueView);
        dstActorNode->AddInputQueue(queueName, queueView);

        queues.push_back(std::move(queue));

        // Store actors in the order the graph exposes them. The edge list comes
        // from a BFS over the DAG, so producers are recorded before consumers.
        if (seenActors.insert(srcActorNode.get()).second) {
            actorOrderedNodes.push_back(srcActorNode);
        }
        if (seenActors.insert(dstActorNode.get()).second) {
            actorOrderedNodes.push_back(dstActorNode);
        }
    }

    CHECK(actorModuleMap.size() == actorOrderedNodes.size(), "actorModuleMap size != actorOrderedNodes size, [{} != {}]",
          actorModuleMap.size(), actorOrderedNodes.size());

    BuildTopologicalOrder();
    return ErrorCode::SUCCESS;
}

ErrorCode Pipeline::Impl::ValidateMetricsLabels() const {
    // Metrics labels are derived from module names, so two modules whose names
    // whose names normalize to the same label would write into one aggregate and
    // make the per-module timings meaningless. Reject that before any run starts
    // rather than merging the samples silently. Modules that did not opt in are
    // not involved: they do not publish timers.
    std::unordered_map<std::string, std::string> metricsLabels;
    for (const auto& actor : actorOrderedNodes) {
        if (!actor || !actor->MetricsEnabled()) {
            continue;
        }
        const std::string* const labels[] = {&actor->ProcessTimerLabel(), &actor->WaitTimerLabel()};
        for (const std::string* const label : labels) {
            if (label->empty()) {
                continue;
            }
            const auto inserted = metricsLabels.emplace(*label, actor->GetModuleName());
            if (!inserted.second) {
                LOG_ERROR("Pipeline cannot profile both '{}' and '{}': their timers would share the label '{}'. "
                          "Rename one of the modules so the per-module timings stay separate.",
                          inserted.first->second, actor->GetModuleName(), *label);
                return ErrorCode::FAILURE;
            }
        }
    }
    return ErrorCode::SUCCESS;
}

void Pipeline::Impl::BuildTopologicalOrder() {
    topologicalOrder.clear();
    if (!graph) {
        return;
    }
    std::unordered_map<std::string, std::size_t> rank;
    rank.reserve(actorOrderedNodes.size());
    for (std::size_t i = 0; i < actorOrderedNodes.size(); ++i) {
        if (actorOrderedNodes[i]) {
            rank[actorOrderedNodes[i]->GetModuleName()] = i;
        }
    }

    std::unordered_map<std::string, std::vector<std::string>> downstream;
    std::unordered_map<std::string, std::size_t> indegree;
    for (const auto& name : rank) {
        indegree[name.first] = 0;
    }
    for (const auto& edge : edges) {
        const auto src = edge.srcNodePtr.lock();
        const auto dst = edge.dstNodePtr.lock();
        if (!src || !dst || src->name == dst->name) {
            continue;
        }
        if (rank.find(src->name) == rank.end() || rank.find(dst->name) == rank.end()) {
            continue;
        }
        downstream[src->name].push_back(dst->name);
        ++indegree[dst->name];
    }

    // Stable Kahn: ready nodes are emitted in graph/BFS actor order so repeated
    // runs produce the exact same Source -> Sink sequence.
    std::set<std::pair<std::size_t, std::string>> ready;
    for (const auto& name : rank) {
        if (indegree[name.first] == 0) {
            ready.emplace(name.second, name.first);
        }
    }
    while (!ready.empty()) {
        const std::string name = ready.begin()->second;
        ready.erase(ready.begin());
        topologicalOrder.push_back(name);
        const auto it = downstream.find(name);
        if (it == downstream.end()) {
            continue;
        }
        for (const auto& dst : it->second) {
            const auto degreeIt = indegree.find(dst);
            if (degreeIt == indegree.end()) {
                continue;
            }
            if (degreeIt->second > 0) {
                --degreeIt->second;
            }
            if (degreeIt->second == 0) {
                ready.emplace(rank[dst], dst);
            }
        }
    }
}

PushResult Pipeline::Impl::PushToSource(const std::string& sourceName, const Message& msg, bool blocking) {
    // Gate registration: check that the entry is open and register this call in
    // the SAME critical section, so Stop() cannot close the entry between them.
    {
        std::lock_guard<std::mutex> lock(pushMutex);
        if (!acceptingPushes) {
            return running.load(std::memory_order_acquire) ? PushResult::kClosed : PushResult::kNotRunning;
        }
        ++pushesInProgress;
    }
    // Every exit/exception path below leaves the gate and wakes a Stop waiter;
    // the possibly-blocking send runs OUTSIDE pushMutex so a full edge never
    // holds the gate against Stop().
    struct PushGuard {
        Pipeline::Impl* self;
        ~PushGuard() {
            std::lock_guard<std::mutex> lock(self->pushMutex);
            --self->pushesInProgress;
            if (self->pushesInProgress == 0) {
                self->pushCv.notify_all();
            }
        }
    } guard{this};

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

    // Same edges Module::Broadcast() writes from inside Process(): the caller is
    // the only producer of a passive source, so the SPSC contract still holds.
    // The pipeline-level queue policy decides how a full edge is handled, exactly
    // as it does for a module's own sends: drop-oldest replaces, drop refuses,
    // block waits for room.
    const QueueFullPolicy policy = context ? context->GetQueueFullPolicy() : QueueFullPolicy::kBlock;
    const auto& outputQueues = actor->GetOutputQueues();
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

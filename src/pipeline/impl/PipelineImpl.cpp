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

std::shared_ptr<ActorNode> Pipeline::Impl::GetOrCreateActorNode(const std::shared_ptr<Node>& node,
                                                                ErrorCode* outCode) {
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
        if (!module && outCode != nullptr) {
            *outCode = ErrorCode::FAILURE;
        }
    } else if (auto* nodIns = dynamic_cast<NodeWithModuleClassName*>(node.get())) {
        auto& moduleFactory = ModuleFactory::GetInstance();
        module = moduleFactory.CreateModule(nodIns->moduleClassName, nodIns->name, nodIns->config, outCode);
        config = nodIns->config;
    } else {
        LOG_ERROR("Cannot create an actor node for '{}': unsupported node type.", nodeName);
        if (outCode != nullptr) {
            *outCode = ErrorCode::FAILURE;
        }
        return nullptr;
    }

    if (!module) {
        // CreateModule() already logged the reason (unregistered class, or the
        // module refused/threw from Configure()) and populated *outCode. Keep
        // going is not an option: the actor would own a null module and crash on
        // the first Init()/Start().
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

        ErrorCode createCode = ErrorCode::FAILURE;
        auto srcActorNode = GetOrCreateActorNode(srcNode, &createCode);
        if (!srcActorNode) {
            LOG_ERROR("Failed to create the source actor node '{}' for edge '{} -> {}'.",
                      srcNode->name, srcNode->name, dstNode->name);
            return createCode;
        }
        auto dstActorNode = GetOrCreateActorNode(dstNode, &createCode);
        if (!dstActorNode) {
            LOG_ERROR("Failed to create the destination actor node '{}' for edge '{} -> {}'.",
                      dstNode->name, srcNode->name, dstNode->name);
            return createCode;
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
        auto queue = std::make_shared<MessageQueue>(edgeCapacity);
        auto queueView = makeViewPtr(queue.get());

        std::string queueName = srcNode->name + " -> " + dstNode->name;
        queueNames.push_back(queueName);

        srcActorNode->AddOutputQueue(queueName, queueView);
        dstActorNode->AddInputQueue(queueName, queueView);

        // One injection-path refusal counter per edge, created with the edge it
        // belongs to; RunLoop does not touch it (a refusal is the only writer).
        injectDropCounts.emplace(queue.get(), std::make_shared<std::atomic<std::uint64_t>>(0U));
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
    // Last step: publish the immutable view Pipeline::GetSnapshot() reads, so a
    // view is only ever visible once every member it mirrors is complete.
    PublishSnapshotView();
    return ErrorCode::SUCCESS;
}

void Pipeline::Impl::PublishSnapshotView() {
    std::shared_ptr<SnapshotView> view = std::make_shared<SnapshotView>();
    view->name = graph ? graph->getName() : std::string();
    view->context = context;
    view->edgeQueues = queues;
    view->edgeNames = queueNames;
    view->actors = actorOrderedNodes;
    // Shared handles, not copies of the counters: the injection thread keeps
    // charging these after the view is published, and GetSnapshot() sums them with
    // the dispatcher's per-edge counts.
    view->injectDropCounts = injectDropCounts;
    // Swap inside the lock and release the old view outside it: a reader may be
    // holding the previous one, and its destructor (which can release the last
    // reference to a queue) must not run under the lock.
    std::shared_ptr<const SnapshotView> previous;
    {
        std::lock_guard<std::mutex> lock(snapshotMutex);
        previous.swap(snapshotView);
        snapshotView = view;
    }
}

std::shared_ptr<const Pipeline::Impl::SnapshotView> Pipeline::Impl::AcquireSnapshotView() const {
    std::lock_guard<std::mutex> lock(snapshotMutex);
    return snapshotView;
}

void Pipeline::Impl::RetireSnapshotView() {
    std::shared_ptr<const SnapshotView> retired;
    {
        std::lock_guard<std::mutex> lock(snapshotMutex);
        retired.swap(snapshotView);
    }
    // `retired` is destroyed here, outside the lock; a reader that already copied
    // the view keeps the queues and runtimes it points at alive.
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

PushResult Pipeline::Impl::ResolveInjectTarget(const std::string& sourceName, ActorNode*& actor) {
    // Same three checks, in the same order, as the pre-cache implementation, so
    // the error code a caller sees is unchanged. This path also skips the
    // shared_ptr copy the old code made: the map entry is used by reference.
    const auto actorIt = actorModuleMap.find(sourceName);
    if (actorIt == actorModuleMap.end() || !actorIt->second) {
        return PushResult::kUnknownModule;
    }
    const std::shared_ptr<ActorNode>& resolved = actorIt->second;
    if (!resolved->IsSource()) {
        return PushResult::kNotSource;
    }
    if (!resolved->GetModule() || !resolved->GetModule()->IsPassiveSource()) {
        return PushResult::kNotPassiveSource;
    }
    actor = resolved.get();
    // Only a target that passed every check is worth publishing. A pass without a
    // record means the source joined the map after Start() froze the cache; the
    // call still works, it just does not get cached.
    for (const auto& candidate : injectTargets) {
        if (candidate && candidate->name == sourceName) {
            injectTargetCache.store(candidate.get(), std::memory_order_release);
            break;
        }
    }
    return PushResult::kOk;
}

void Pipeline::Impl::BuildInjectTargets() {
    // Unpublish before touching the records, so a (lifecycle-violating) concurrent
    // Push neither reads a half-filled vector nor a record that is about to go.
    injectTargetCache.store(nullptr, std::memory_order_release);
    injectTargets.clear();
    for (const auto& entry : actorModuleMap) {
        const std::shared_ptr<ActorNode>& actor = entry.second;
        if (!actor || !actor->IsSource()) {
            continue;
        }
        // The passive-source decision is frozen here, and Start() only gets to
        // call this after every Module::Init() has run: a module is free to base
        // IsPassiveSource() on a member its Init() writes, so freezing it any
        // earlier (build time) could cache a value the run never uses, and a
        // cached hit would then skip the per-message re-check. Everything else
        // about the validation still happens on the slow path; this cache only
        // skips the map lookup, not a check.
        if (!actor->GetModule() || !actor->GetModule()->IsPassiveSource()) {
            continue;
        }
        injectTargets.push_back(std::make_unique<InjectTarget>(entry.first, actor));
    }
}

PushResult Pipeline::Impl::PushToSource(const std::string& sourceName, const Message& msg, bool blocking) {
    // Gate entry: ONE RMW both registers this call and reports whether the entry
    // is open, so Stop() can no longer close the entry between the check and the
    // registration. The bit layout lives in PipelineImpl.hpp next to pushGate.
    // acq_rel: the acquire half keeps the edge writes below ordered after whatever
    // the closing side published; the release half is what Stop()'s acquire load
    // in WaitForPushes() synchronises with (via the release sequence of this word).
    const std::size_t entered =
        pushGate.fetch_add(static_cast<std::size_t>(kPushStep), std::memory_order_acq_rel);
    if ((entered & static_cast<std::size_t>(kPushClosedBit)) != 0) {
        // Closed. Undo the registration through the same helper the normal exit
        // uses: this is a decrement of the in-flight count like any other, and
        // skipping the wake-up here is exactly the lost-wakeup race documented on
        // ReleasePushSlot(). A store instead of that helper's fetch_sub would be
        // wrong too, since it could erase a concurrent leaver's decrement.
        ReleasePushSlot();
        return running.load(std::memory_order_acquire) ? PushResult::kClosed : PushResult::kNotRunning;
    }
    // Every exit/exception path below leaves the gate and wakes a Stop waiter; the
    // possibly-blocking send runs OUTSIDE pushMutex so a full edge never holds the
    // gate against Stop().
    struct PushGuard {
        Pipeline::Impl* self;
        ~PushGuard() { self->ReleasePushSlot(); }
    } guard{this};

    // Name resolution: the single-entry cache turns the per-message map lookup
    // plus shared_ptr refcount bump into one pointer load and one string compare.
    // A miss runs the full validation; it never accepts anything the slow path
    // would reject.
    const InjectTarget* target = injectTargetCache.load(std::memory_order_acquire);
    ActorNode* actor = nullptr;
    if (target && target->name == sourceName) {
        actor = target->actor.get();
    } else {
        const PushResult resolved = ResolveInjectTarget(sourceName, actor);
        if (resolved != PushResult::kOk) {
            return resolved;
        }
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
    // A single-edge kDropCurrent push skips this pre-check and goes straight to
    // tryPush(..., &rejectedClosed) so shutdown vs full is decided atomically
    // alongside closedPushRejectedTotal.
    const bool needFanOutPreCheck =
        outputQueues.size() > 1 && policy != QueueFullPolicy::kDropOldest &&
        (policy == QueueFullPolicy::kDropCurrent || !blocking);
    if (needFanOutPreCheck) {
        for (const auto& queue : outputQueues) {
            if (queue->isShutdown()) {
                return PushResult::kClosed;
            }
            const int capacity = queue->capacity();
            if (capacity > 0 && queue->getSize() >= static_cast<std::size_t>(capacity)) {
                // The drop policy refused this message on THIS edge. Charge it to
                // that edge, exactly as the dispatcher charges a module's own
                // refused send, so EdgeSnapshot::droppedTotal reports one number
                // per edge whichever producer fed it. Only a policy refusal is a
                // drop: TryPush() under kBlock refuses because the CALLER asked
                // not to wait, and the module path has no such case (it blocks),
                // so counting it would make the two paths disagree.
                if (policy == QueueFullPolicy::kDropCurrent) {
                    RecordInjectDrop(queue.operator->());
                }
                return PushResult::kQueueFull;
            }
        }
    }
    for (const auto& queue : outputQueues) {
        bool pushed = false;
        bool usedTryPush = false;
        bool rejectedClosed = false;
        if (policy == QueueFullPolicy::kDropOldest) {
            pushed = queue->pushEvictOldest(msg);
        } else if (policy == QueueFullPolicy::kDropCurrent) {
            usedTryPush = true;
            pushed = queue->tryPush(msg, &rejectedClosed);
        } else if (blocking) {
            pushed = queue->push(msg);
        } else {
            usedTryPush = true;
            pushed = queue->tryPush(msg, &rejectedClosed);
        }
        if (!pushed) {
            const bool closed = usedTryPush ? rejectedClosed : queue->isShutdown();
            if (closed) {
                // Closing is not a policy drop: the queue already charged it as
                // closedPushRejectedTotal (EdgeSnapshot::discardedTotal).
                return PushResult::kClosed;
            }
            if (policy == QueueFullPolicy::kDropCurrent) {
                // tryPush() refused due to a full ring (not shutdown), so this
                // message was not counted in closedPushRejectedTotal and belongs
                // in EdgeSnapshot::droppedTotal with zero TOCTOU loss.
                RecordInjectDrop(queue.operator->());
            }
            return PushResult::kQueueFull;
        }
    }
    return PushResult::kOk;
}

} // namespace nexusflow

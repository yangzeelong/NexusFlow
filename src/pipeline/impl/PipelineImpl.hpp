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
#include <cstddef>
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

    // Wall time of the most recent Stop() in milliseconds, published by
    // Pipeline::Stop() and cleared by Pipeline::Start() (see
    // PipelineSnapshot::stopPipelineMs).
    std::atomic<std::uint64_t> lastStopPipelineMs{0};

    // Actors in graph order (producers before consumers). Pipeline::Init and
    // Pipeline::Start walk this forward, DeInit walks topological reverse.
    std::vector<std::shared_ptr<ActorNode>> actorOrderedNodes;

    // Lifecycle bookkeeping so Pipeline can be defensive instead of relying on
    // the caller to hit Init/Start/Stop/DeInit in exactly the right order.
    bool initialized = false;
    // Atomic because Push()/TryPush() may be called from a producer thread while
    // the control thread is in Start()/Stop().
    std::atomic<bool> running{false};

    // Serialises the public control plane (Start/Stop/DeInit). The lock covers
    // the complete state check, state change and resource operation of one
    // lifecycle action. It is never recursive: public methods call internal
    // helpers that assume the caller already holds this lock.
    std::mutex controlMutex;

    // External-injection gate, serving ONLY Pipeline::Push()/TryPush().
    // Internal module sends go through the Dispatcher and never touch this gate.
    // acceptingPushes is true only while a run accepts injection; pushesInProgress
    // counts calls that passed the gate and have not left it yet. Registration
    // and the open check share one critical section so Stop cannot close the
    // entry between them; the possibly-blocking send runs outside this mutex.
    std::mutex pushMutex;
    std::condition_variable pushCv;
    bool acceptingPushes = false;
    std::size_t pushesInProgress = 0;

    /// Opens the external Push entry (Pipeline::Start).
    void EnablePush() {
        std::lock_guard<std::mutex> lock(pushMutex);
        acceptingPushes = true;
    }
    /// Closes the external Push entry (Pipeline::Stop): new calls are rejected.
    void DisablePush() {
        std::lock_guard<std::mutex> lock(pushMutex);
        acceptingPushes = false;
    }
    /// Waits until every registered Push call has left the gate.
    void WaitForPushes() {
        std::unique_lock<std::mutex> lock(pushMutex);
        pushCv.wait(lock, [this] { return pushesInProgress == 0; });
    }

    /// Builds a valid "sources first, sinks last" topological actor order.
    void BuildTopologicalOrder(std::vector<std::string>& order) const;

    /// Closes the Push entry, shuts every queue down so blocked Push/Pull calls
    /// wake up, and waits for admitted Push calls to leave.
    void ClosePushAndShutdownQueues();

    /// Stops/joins the shared pool (if any) and detaches it from every actor.
    void ReleaseThreadPool();

    /// Clears every edge backlog, counting the discarded messages on the edge.
    void ClearQueues();

    /// Implements Pipeline::Stop(); the caller holds controlMutex and has
    /// verified running == true. Only Pipeline::Stop() calls this.
    ErrorCode StopInternal();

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

#ifndef NEXUSFLOW_PIPELINE_PIPELINEIMPL_HPP
#define NEXUSFLOW_PIPELINE_PIPELINEIMPL_HPP

#include "base/Define.hpp"
#include "base/Graph.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "module/ModuleRuntime.hpp"
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace nexusflow {

// Forward declarations
class Pipeline;

// An internal struct to group all runtime components related to a single module.
using ActorName = std::string;
using ActorNode = ModuleRuntime;

// --- Pipeline's Private Implementation (m_pImpl) ---
class Pipeline::Impl {
public:
    std::unique_ptr<Graph> graph;

    // Shared services handed to every module of this pipeline.
    std::shared_ptr<PipelineContext> context;
    // shared_ptr, not unique_ptr: the published SnapshotView below holds a copy of
    // every queue, so a GetSnapshot() that is already running keeps the queues
    // alive while DeInit() clears this vector. Nothing on a hot path copies these
    // pointers -- modules keep using their own ViewPtr handles.
    std::vector<std::shared_ptr<MessageQueue>> queues;
    // Edges and the stable Source -> Sink actor order, computed once at Init()
    // and reused by Start rollback, Stop() and DeInit().
    std::vector<Edge> edges;
    std::vector<std::string> topologicalOrder;

    // Set for a run that opted into a shared pool (see
    // PipelineContext::WithThreadPoolSize()); null keeps one thread per module.
    std::shared_ptr<core::ThreadPool> threadPool;

    /**
     * @brief Release/acquire access to `threadPool`.
     *
     * Start() installs the pool and StopInternal()/DeInit() clear it, all under
     * controlMutex; GetThreadPoolStats() reads it from an arbitrary thread without
     * that lock (it must not take controlMutex: StopInternal() holds it while it
     * waits for the workers). A plain read of a shared_ptr racing a reset() is a
     * data race on the control-block pointer, so every access goes through these
     * two: the std::atomic_* shared_ptr overloads (C++11, usable in C++14) hand
     * the reader its own reference, and the pool object stays alive for as long as
     * the caller holds it -- even if the reset happened in between.
     */
    std::shared_ptr<core::ThreadPool> LoadThreadPool() const {
        return std::atomic_load_explicit(&threadPool, std::memory_order_acquire);
    }
    void StoreThreadPool(const std::shared_ptr<core::ThreadPool>& pool) {
        std::atomic_store_explicit(&threadPool, pool, std::memory_order_release);
    }

    // Edge queue configuration and names, used by Pipeline::GetSnapshot().
    // Required: the builder (Build(capacity)) or the yaml config states it
    // before Init() runs, so 0 here means a caller skipped InitWithGraph().
    int messageQueueCapacity = 0;
    std::vector<std::string> queueNames;
    // Queue-full policy read once by Start() and used for the whole run by the
    // external Push path too, matching the edge queues and Dispatcher which freeze
    // it when the run starts.
    QueueFullPolicy frozenQueuePolicy = QueueFullPolicy::kBlock;

    /**
     * @brief Immutable read-only view of everything Pipeline::GetSnapshot() reads
     *        about the built graph.
     *
     * DeInit() releases the queues, the module runtimes and the context while a
     * user thread may be in the middle of a snapshot (GetSnapshot() is documented
     * safe to call while the pipeline runs). A lock is not an option: controlMutex
     * is non-recursive and StopInternal() holds it while it waits for the workers,
     * so a worker calling GetSnapshot() under that lock would deadlock.
     *
     * Instead Init() publishes one immutable copy of the read-only data set and
     * DeInit() only drops the published pointer. GetSnapshot() copies the
     * shared_ptr once at its entry and then touches nothing else, so a reader that
     * started before DeInit() keeps its own view (and therefore the queues, the
     * runtimes and the context) alive until it is done, while a reader that starts
     * after DeInit() finds no view and reports an empty pipeline.
     */
    struct SnapshotView {
        /// Graph name; captured so GetSnapshot() never dereferences `graph`.
        std::string name;
        /// Keeps the run-error holder (PipelineSnapshot::code/msg) alive.
        std::shared_ptr<PipelineContext> context;
        /// One entry per edge, in Init() order; shared with Impl::queues.
        std::vector<std::shared_ptr<MessageQueue>> edgeQueues;
        /// Edge names, index-aligned with edgeQueues.
        std::vector<std::string> edgeNames;
        /// The module runtimes, in graph order (already shared today).
        std::vector<std::shared_ptr<ActorNode>> actors;
        /// Injection-path kDropCurrent refusals per edge; see
        /// Impl::injectDropCounts, of which this is the reader's own copy of the
        /// owning handles.
        std::unordered_map<const MessageQueue*, std::shared_ptr<std::atomic<std::uint64_t>>> injectDropCounts;
    };

    /// Copies the published view; null before Init() and after DeInit().
    std::shared_ptr<const SnapshotView> AcquireSnapshotView() const;
    /// Publishes a fresh view built from the members Init() just filled in.
    void PublishSnapshotView();
    /// Drops the published view; a reader that already copied it keeps it alive.
    void RetireSnapshotView();

    // Wall time of the most recent Stop() in milliseconds, published by
    // Pipeline::Stop() and cleared by Pipeline::Start() (see
    // PipelineSnapshot::stopPipelineMs).
    std::atomic<std::uint64_t> lastStopPipelineMs{0};

    // Pool counters of the most recent run. StopInternal() copies ThreadPool::
    // Snapshot() in here just before it releases the pool, and Start() clears it,
    // so this is the same "most recent run" rule as lastStopPipelineMs and the
    // numbers survive the pool. GetThreadPoolStats() reports the live pool while
    // one exists and falls back to this copy once it is gone.
    //
    // A struct behind a mutex rather than four atomics: the counters are only
    // written once per stop and read by a diagnostic call, so a leaf lock costs
    // nothing on any hot path and makes the four fields a consistent set instead
    // of four independent instants. Lock order is controlMutex -> this mutex,
    // never the reverse (the reader takes only this one), so no cycle is possible.
    ThreadPoolSnapshot lastThreadPoolStats;
    mutable std::mutex threadPoolStatsMutex;

    /**
     * @brief One kDropCurrent refusal counter per output edge, owned by the
     *        external injection path.
     *
     * A message handed in by Pipeline::Push()/TryPush() never passes through a
     * module's Dispatcher, so the dispatcher's per-edge counter cannot see a
     * refusal it caused. The same edge therefore needs a second home for the
     * same event, and this is it: keyed by the edge queue pointer, exactly the
     * key the dispatcher uses, so GetSnapshot() can add both contributions of one
     * edge together (EdgeSnapshot::droppedTotal).
     *
     * Filled once in Impl::Init() while the edges are created, published to the
     * reader inside SnapshotView, and only ever incremented -- by the single
     * injection thread the Push() contract allows, and only on a refusal (see
     * PushToSource()), so the successful path pays no atomic at all.
     */
    std::unordered_map<const MessageQueue*, std::shared_ptr<std::atomic<std::uint64_t>>> injectDropCounts;

    /// Charges one kDropCurrent refusal to the edge that refused it.
    void RecordInjectDrop(const MessageQueue* queue) {
        const auto it = injectDropCounts.find(queue);
        if (it != injectDropCounts.end()) {
            it->second->fetch_add(1, std::memory_order_relaxed);
        }
    }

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

    // The published SnapshotView (see its declaration) and the mutex that guards
    // the pointer. snapshotMutex is a LEAF lock: it only protects the pointer and
    // is held for the length of one shared_ptr copy, never across a call into the
    // pipeline, so a reader can take it while controlMutex is held by Start()/
    // Stop()/DeInit(). The order is always controlMutex -> snapshotMutex and never
    // the reverse, which is what keeps the two from deadlocking.
    std::shared_ptr<const SnapshotView> snapshotView;
    mutable std::mutex snapshotMutex;

    // External-injection gate, serving ONLY Pipeline::Push()/TryPush().
    // Internal module sends go through the Dispatcher and never touch this gate.
    //
    // One atomic word packs both facts the gate needs, because a mutex pair per
    // injected message is pure overhead on a path that is otherwise just a queue
    // push:
    //   bit0      : 1 = closed, new Push calls are rejected
    //   bits 1..n : number of Push calls that passed the gate and have not left
    //               it yet (each entry adds 2, so the count never aliases bit0)
    // pushMutex/pushCv survive only to park Stop() until that count reaches zero;
    // the hot path touches the mutex solely when it is the last call out.
    enum : std::size_t {
        kPushClosedBit = 1,  ///< bit0: the entry is closed
        kPushStep = 2        ///< one admitted Push call
    };
    // Closed by default: a pipeline that was never started rejects Push with
    // kNotRunning, exactly as the mutex-based gate did.
    std::atomic<std::size_t> pushGate{static_cast<std::size_t>(kPushClosedBit)};
    std::mutex pushMutex;
    std::condition_variable pushCv;

    /// Opens the external Push entry (Pipeline::Start).
    void EnablePush() {
        // Clear bit0 only. NEVER store(0) here: a store would also erase the
        // in-flight count and swallow a concurrent fetch_sub, which leaves the
        // counter permanently underflowed (0 - 2 wraps to SIZE_MAX) or the gate
        // closed forever, and Stop() would then wait for calls that already left.
        pushGate.fetch_and(~static_cast<std::size_t>(kPushClosedBit), std::memory_order_release);
    }
    /// Closes the external Push entry (Pipeline::Stop): new calls are rejected.
    void DisablePush() {
        // or, not store: the in-flight count must survive the close.
        pushGate.fetch_or(static_cast<std::size_t>(kPushClosedBit), std::memory_order_acq_rel);
    }
    /// Waits until every Push call that passed the gate has left it.
    /// Must be called after DisablePush(), otherwise a new call could raise the
    /// count just after this observed zero.
    void WaitForPushes() {
        std::unique_lock<std::mutex> lock(pushMutex);
        pushCv.wait(lock, [this] {
            // Acquire so that everything a leaver did to the edge queues (the
            // objects Stop() clears right after this returns) is visible here:
            // the acquire load synchronises with that leaver's release fetch_sub
            // through the release sequence of this word.
            const std::size_t gate = pushGate.load(std::memory_order_acquire);
            return (gate & ~static_cast<std::size_t>(kPushClosedBit)) == 0;
        });
    }

    /**
     * @brief Unregisters one Push call and, when the gate is already closed,
     *        wakes Stop().
     *
     * This is the ONLY place that decrements pushGate, and both exit paths of
     * PushToSource() go through it: an admitted call leaving normally, and a call
     * that the fetch_add() in the entry registered just before it saw a closed
     * gate and had to undo it. One decrement site is not cosmetic. If the undo
     * path skipped the wake-up, the last decrement could land somewhere nobody
     * notifies: A is admitted (count bits = 2), DisablePush() sets bit0, B enters
     * and sees the closed gate, A leaves first (2 -> 1, "not last", no notify),
     * B then undoes its own registration (1 -> 0) -- and a Stop() already parked
     * in pushCv.wait() has no wake-up source left.
     *
     * The wake-up is conditional on bit0 of the value fetch_sub() returned, i.e.
     * on the gate having been CLOSED before this decrement. That is what keeps a
     * single-producer Push loop free of the mutex: while the gate is open every
     * call takes the counter 2 -> 0, and an unconditional notify would put the
     * lock and the condvar back on the per-message path that this gate exists to
     * avoid. Skipping the notify while open is safe because WaitForPushes() only
     * ever runs AFTER DisablePush():
     *   - bit0 clear in @c previous means this decrement precedes the closing
     *     fetch_or() in the modification order of the word (the RMW read a value
     *     with the flag clear). The closer, which loads the word after its own
     *     fetch_or(), then either sees the counter at zero -- and never parks --
     *     or sees it nonzero, which means at least one call is still in flight;
     *     every one of those calls decrements after the close, reads bit0 set and
     *     therefore does notify.
     *   - bit0 set means this call is racing the stop: it takes the lock so the
     *     parked waiter re-checks and leaves.
     * So there is no window in which the last call out stays silent while a
     * Stop() is parked. Because the decision no longer depends on reaching zero,
     * a closed-state leaver notifies even when others are still in flight, which
     * only costs a re-check in a parked Stop -- a path that happens at most once
     * per stop, not per message.
     *
     * The acq_rel release half is what Stop()'s acquire load above synchronises
     * with (through the release sequence of this word) so that everything the
     * leaving call wrote into the edge queues -- the objects Stop() may clear()
     * right after WaitForPushes() returns -- is visible, and clear() cannot
     * overlap a push that is still in flight.
     */
    void ReleasePushSlot() {
        const std::size_t previous =
            pushGate.fetch_sub(static_cast<std::size_t>(kPushStep), std::memory_order_acq_rel);
        if ((previous & static_cast<std::size_t>(kPushClosedBit)) == 0) {
            return;  // Gate open: a Stop() cannot be parked in WaitForPushes().
        }
        std::lock_guard<std::mutex> lock(pushMutex);
        pushCv.notify_all();
    }

    // Immutable record behind the single-entry injection-target cache used by
    // Push()/TryPush(). A hot call resolves a source name to one of these with a
    // pointer load and one string compare instead of an unordered_map lookup plus
    // a shared_ptr reference-count bump.
    struct InjectTarget {
        InjectTarget(const std::string& moduleName, const std::shared_ptr<ActorNode>& moduleActor)
            : name(moduleName), actor(moduleActor) {}
        // Frozen copy of the map key, which the framework never mutates for a
        // built pipeline.
        std::string name;
        // Keeps the runtime alive as long as the cache can hand this record out.
        std::shared_ptr<ActorNode> actor;
    };

    // One record per passive source, rebuilt by every Start() and owned for the
    // life of Impl. unique_ptr keeps record addresses stable while the vector
    // grows.
    std::vector<std::unique_ptr<InjectTarget>> injectTargets;
    // Last record a Push call resolved to; release-published, acquire-read. Null
    // means "resolve the slow way". Rebuilding the records (Start/DeInit) requires
    // that no Push is in flight, which the closed pushGate guarantees; the
    // actorModuleMap lookups this replaces carried the same requirement.
    std::atomic<const InjectTarget*> injectTargetCache{nullptr};

    /// Rebuilds the injection-target cache from actorModuleMap. Pipeline::Start()
    /// calls it after every Module::Init() has run, after the passive-source
    /// decision is frozen and before any worker starts or the Push gate opens.
    void BuildInjectTargets();

    /**
     * @brief Slow path of the name resolution: runs the full validation and
     *        refreshes the cache. Returns kOk and sets @p actor on success.
     */
    PushResult ResolveInjectTarget(const std::string& sourceName, ActorNode*& actor);

    /// Rebuilds topologicalOrder from the cached edges (called once by Init()).
    void BuildTopologicalOrder();

    /// Implements Pipeline::Stop(); the caller holds controlMutex and has
    /// verified running == true. Only Pipeline::Stop() calls this.
    ErrorCode StopInternal();

    ErrorCode Init();

    /// Rejects two metric-enabled modules whose normalized labels collide;
    /// Pipeline::Init() runs this before any module is initialised.
    ErrorCode ValidateMetricsLabels() const;

    /**
     * @brief Implements Pipeline::Push()/TryPush().
     * @param blocking true to wait for room on a full edge, false to fail fast.
     */
    PushResult PushToSource(const std::string& sourceName, const Message& msg, bool blocking);

    std::unordered_map<ActorName, std::shared_ptr<ActorNode>> actorModuleMap;

private:
    std::shared_ptr<ActorNode> GetOrCreateActorNode(const std::shared_ptr</*Graph::*/ Node>& node,
                                                    ErrorCode* outCode = nullptr);
};

} // namespace nexusflow

#endif // NEXUSFLOW_PIPELINE_PIPELINEIMPL_HPP

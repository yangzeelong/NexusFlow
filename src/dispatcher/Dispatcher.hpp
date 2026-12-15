#ifndef NEXUSFLOW_DISPATCHER_HPP
#define NEXUSFLOW_DISPATCHER_HPP

#include "base/Define.hpp"
#include <nexusflow/common/ViewPtr.hpp>
#include "nexusflow/QueueFullPolicy.hpp"
#include "nexusflow/Config.hpp"
#include "nexusflow/Message.hpp"
#include "nexusflow/ModuleTypes.hpp"
#include "nexusflow/Logging.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <unordered_map>
#include <vector>

namespace nexusflow { namespace dispatcher {

/**
 * @class Dispatcher
 * @brief An internal helper class responsible for dispatching messages to downstream queues.
 *
 * This class encapsulates the logic for broadcasting or sending messages to a set
 * of pre-configured output queues. It holds non-owning "view" pointers to the queues,
 * which are owned and managed by the Pipeline.
 *
 * This is an implementation detail of the framework and is not part of the public API.
 */
class Dispatcher {
public:
    Dispatcher(const ViewPtr<Config>& configView);

    ~Dispatcher();

    /**
     * @brief Broadcasts a message to all configured output queues.
     * @details Each subscriber receives its own copy of the message; Message
     * copies are cheap because they share one payload holder. Pushes are
     * blocking, so a slow subscriber applies backpressure to the producer.
     * @param msg The message to broadcast.
     */
    void Broadcast(const Message& msg);

    /**
     * @brief Broadcasts a message, moving it into the last output queue.
     * @details The first N-1 subscribers each receive a copy and the last one
     * receives the moved message, which saves one Message copy per broadcast.
     * After this call the caller's message is in a moved-from state.
     * @param msg The message to broadcast.
     */
    void Broadcast(Message&& msg);

    /**
     * @brief Sends a message to a specific output queue.
     * @param outputName The name of the output queue to send the message to.
     * @param msg The message to send.
     * @return true when the message was pushed to the named output queue; false
     * when the output is unknown or its queue has already been shut down.
     */
    bool SendTo(const std::string& outputName, const Message& msg);

    /**
     * @brief Adds a new output queue to the dispatcher.
     * @param name The name of the output queue.
     * @param queue The output queue to add.
     */
    /// Sets what Broadcast does when an output queue is full. Default kBlock.
    void SetQueueFullPolicy(QueueFullPolicy policy) { m_policy = policy; }

    /// Messages the drop policy discarded before they reached any queue.
    std::uint64_t PolicyDroppedCount() const {
        return m_policyDroppedCount.load(std::memory_order_relaxed);
    }

    /**
     * @brief One pending drop notice for Module::OnDropped().
     * @details `to` points at the stable output name owned by m_subscriberMap; it
     * stays valid for the life of the dispatcher. Count aggregates several drops
     * from one invocation.
     */
    struct DropEvent {
        const std::string* to = nullptr;
        DropReason reason = DropReason::kQueueFull;
        std::uint64_t count = 0;
    };

    /// Moves the pending drop notice out, if any. Called by the owning module
    /// after it committed the invocation's output.
    bool TakeDropEvent(DropEvent& out) {
        if (m_pendingDrop.count == 0) {
            return false;
        }
        out = m_pendingDrop;
        m_pendingDrop = DropEvent();
        return true;
    }

    void AddSubscriber(const std::string& name, ViewPtr<MessageQueue> queue) {
        if (m_subscriberMap.find(name) != m_subscriberMap.end()) {
            LOG_ERROR("Output queue with name {} already exists", name);
            throw std::invalid_argument("Output queue with name " + name + " already exists");
        }
        m_subscriberMap[name] = queue;
        // Cache the sole subscriber so Broadcast's hot path skips the
        // unordered_map iteration. Linear topologies (the benchmark's m6 chain)
        // have exactly one output edge per module, so this is the common case.
        m_singleSubscriber = m_subscriberMap.size() == 1 ? m_subscriberMap.begin()
                                                        : m_subscriberMap.end();
    }

    /**
     * @brief Messages this dispatcher could not hand to an output queue.
     * @details A push only fails when the queue was shut down underneath the
     * producer, so this counts the messages lost at teardown. It is reported as
     * the owning module's dropped counter: a queued message that never arrived
     * belongs to the module that tried to send it.
     */
    std::uint64_t DroppedCount() const {
        std::atomic_thread_fence(std::memory_order_acquire);
        return m_droppedCount.load(std::memory_order_relaxed);
    }

    /**
     * @brief Returns the edges this dispatcher writes to.
     */
    std::vector<ViewPtr<MessageQueue>> GetOutputQueues() const {
        std::vector<ViewPtr<MessageQueue>> queues;
        queues.reserve(m_subscriberMap.size());
        for (const auto& subscriber : m_subscriberMap) {
            queues.push_back(subscriber.second);
        }
        return queues;
    }

    /**
     * @brief Marks that the pipeline is shutting down, which stops the
     *        per-message drop warning.
     * @details Push failures during a drain are expected: the drain empties
     * stages from the sink backwards, so a producer can still hold a message when
     * its edge closes. The losses are still counted.
     */
    void SetShuttingDown(std::atomic<bool>* flag) { m_shuttingDown = flag; }

    /**
     * @brief Closes every edge this module writes to.
     * @details Called once the producing stage has left its loop: no further
     * message can be handed to these edges, and a closed queue makes the
     * downstream stage's pull return instead of blocking out its batch timeout.
     */
    void ShutdownOutputs() {
        for (const auto& subscriber : m_subscriberMap) {
            subscriber.second->shutdown();
        }
    }

private:
    /**
     * @brief Whether this dispatcher is inside a pipeline drain right now.
     */
    bool ShuttingDown() const {
        return m_shuttingDown && m_shuttingDown->load(std::memory_order_relaxed);
    }

    /**
     * @brief Hands a message to one output queue.
     * @details A push is normally blocking, which is what gives a slow stage
     * backpressure. During a drain that backpressure is a deadlock in waiting: the
     * stage that would consume the queue has already been stopped, so the producer
     * would block on a full queue until its whole stop budget ran out and its
     * worker thread had to be abandoned. While the pipeline shuts down the push
     * therefore fails fast instead, and the message is counted as dropped.
     */
    /// True when this bounded queue is full (an unbounded edge is never full).
    static bool QueueFull(const ViewPtr<MessageQueue>& queue) {
        const int capacity = queue->capacity();
        return capacity > 0 && queue->getSize() >= static_cast<std::size_t>(capacity);
    }

    /// True when every output queue has room for one more message.
    bool OutputsHaveRoom() const { return FirstFullOutput() == nullptr; }

    /// Returns the first output edge that is full, or nullptr when every edge
    /// has room. The name matters for a kDropCurrent refusal: the whole message
    /// is dropped, but OnDropped().to must point at a queue that really was
    /// full, not at an arbitrary subscriber.
    const std::string* FirstFullOutput() const {
        for (const auto& pair : m_subscriberMap) {
            if (QueueFull(pair.second)) {
                return &pair.first;
            }
        }
        return nullptr;
    }

    /// Counts a message the drop policy refused before any push (a full queue under
    /// kDropCurrent). It never reached a queue, but it is lost work all the same; the owning
    /// module's droppedTotal includes it via ModuleActor::DroppedCount().
    void RecordPolicyDrop(const std::string& outputName) {
        m_policyDroppedCount.fetch_add(1, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);
        RecordDropEvent(outputName, DropReason::kQueueFull);
    }

    /// Remembers one drop for OnDropped(); allocation-free: `to` is a stable map key.
    void RecordDropEvent(const std::string& outputName, DropReason reason) {
        if (m_pendingDrop.count == 0) {
            m_pendingDrop.to = &outputName;
            m_pendingDrop.reason = reason;
        }
        ++m_pendingDrop.count;
    }

    bool PushTo(const std::string& outputName, ViewPtr<MessageQueue> queue, const Message& msg) {
        // Stop shuts the queues down before workers are joined, so every push
        // path below fails fast on its own once the edge is closed.
        if (m_policy == QueueFullPolicy::kDropOldest) {
            // Evict the oldest buffered message instead of blocking; the edge's
            // discardedTotal records the eviction. During a drain the push above
            // still fails fast rather than evicting from a closing queue.
            bool evicted = false;
            const bool pushed = queue->pushEvictOldest(msg, &evicted);
            if (evicted) {
                RecordDropEvent(outputName, DropReason::kEvicted);
            }
            return pushed;
        }
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            // kDropCurrent never blocks on a full edge. Broadcast/SendTo count the refusal
            // as a policy drop before calling here; tryPush is the non-blocking path.
            return queue->tryPush(msg);
        }
        return queue->push(msg);
    }

    bool PushTo(const std::string& outputName, ViewPtr<MessageQueue> queue, Message&& msg) {
        if (m_policy == QueueFullPolicy::kDropOldest) {
            bool evicted = false;
            const bool pushed = queue->pushEvictOldest(std::move(msg), &evicted);
            if (evicted) {
                RecordDropEvent(outputName, DropReason::kEvicted);
            }
            return pushed;
        }
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            return queue->tryPush(std::move(msg));
        }
        return queue->push(std::move(msg));
    }

    void RecordDroppedPush(const std::string& outputName) {
        // Atomic rather than plain: Broadcast and SendTo both run on the owning
        // module's worker thread, but a counter read without an atomic object in
        // between the fence pair is a data race by the letter of the standard.
        m_droppedCount.fetch_add(1, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);
        RecordDropEvent(outputName, DropReason::kQueueClosed);
        bool closedQueue = m_shuttingDown && m_shuttingDown->load(std::memory_order_relaxed);
        if (!closedQueue) {
            const auto it = m_subscriberMap.find(outputName);
            closedQueue = it != m_subscriberMap.end() && it->second && it->second->isShutdown();
        }
        if (closedQueue) {
            LOG_DEBUG("Broadcast to output queue {} failed: the queue is already closed", outputName);
            return;
        }
        LOG_WARN("Broadcast to output queue {} failed: the queue is shut down", outputName);
    }

    ViewPtr<Config> m_configView;
    std::unordered_map<std::string, ViewPtr<MessageQueue>> m_subscriberMap;
    /// Cached iterator to the single subscriber when m_subscriberMap has exactly
    /// one entry; end() otherwise. Read on the worker hot path, written once at
    /// setup before the loop starts, so no synchronization is needed.
    decltype(m_subscriberMap)::iterator m_singleSubscriber;
    /// Only the owning module's worker thread writes this (Broadcast and SendTo
    /// run there), so the add is relaxed; DroppedCount() fences before it loads.
    std::atomic<std::uint64_t> m_droppedCount{0};
    /// Messages dropped by m_policy before any push; see PolicyDroppedCount().
    std::atomic<std::uint64_t> m_policyDroppedCount{0};
    /// Pending notice for Module::OnDropped(); only the owning worker thread touches it.
    DropEvent m_pendingDrop;
    QueueFullPolicy m_policy{QueueFullPolicy::kBlock};
    std::atomic<bool>* m_shuttingDown = nullptr;
};

}} // namespace nexusflow::dispatcher

#endif // NEXUSFLOW_DISPATCHER_HPP
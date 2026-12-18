#ifndef NEXUSFLOW_DISPATCHER_HPP
#define NEXUSFLOW_DISPATCHER_HPP

#include "base/Define.hpp"
#include <nexusflow/common/ViewPtr.hpp>
#include "nexusflow/QueueFullPolicy.hpp"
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
    struct Subscriber {
        const std::string* name;
        ViewPtr<MessageQueue> queue;
    };

public:
    Dispatcher();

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
     * @return kOk when the message was pushed to the named output queue;
     * kUnknownPort when no queue has that name; kQueueFull when a dropping
     * policy refused it; kClosed when its queue has already been shut down.
     */
    SendResult SendTo(const std::string& outputName, const Message& msg);

    /// True when @p outputName is one of the configured output ports.
    bool HasOutput(const std::string& outputName) const {
        return m_subscriberMap.find(outputName) != m_subscriberMap.end();
    }

    /**
     * @brief Adds a new output queue to the dispatcher.
     * @param name The name of the output queue.
     * @param queue The output queue to add.
     */
    /// Sets what Broadcast does when an output queue is full. Default kBlock.
    void SetQueueFullPolicy(QueueFullPolicy policy) { m_policy = policy; }

    /**
     * @brief Per-edge kDropCurrent refusals, keyed by the output queue.
     * @details The edge is the only owner of this event: a refused message never
     * entered any queue, so the queue cannot count it, and the module does not
     * report it either. Pipeline::GetSnapshot() derives EdgeSnapshot::droppedTotal
     * from this plus the queue's own eviction count.
     */
    void CollectEdgeDropCounts(std::unordered_map<const MessageQueue*, std::uint64_t>& out) const {
        std::atomic_thread_fence(std::memory_order_acquire);
        for (const auto& entry : m_edgeDropCurrent) {
            out[entry.first] = entry.second->load(std::memory_order_relaxed);
        }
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
        const auto inserted = m_subscriberMap.emplace(name, queue);
        if (!inserted.second) {
            LOG_ERROR("Output queue with name {} already exists", name);
            throw std::invalid_argument("Output queue with name " + name + " already exists");
        }
        // Keep a flat view for the broadcast hot path: the single-subscriber
        // case is the common linear topology, and fan-out avoids walking the
        // hash map node by node on every message.
        m_subscribers.push_back(Subscriber{&inserted.first->first, queue});
        // The same edges as a cache-friendly list, handed out by
        // GetOutputQueues() (Pipeline::Push() walks it once per message).
        m_outputQueues.push_back(queue);
        // One refusal counter per edge. Only touched on a refusal and on a
        // snapshot, never on the successful hot path.
        m_edgeDropCurrent.emplace(queue.operator->(), std::make_shared<std::atomic<std::uint64_t>>(0U));
    }

    /**
     * @brief Returns the edges this dispatcher writes to.
     * @details A reference, not a copy: Pipeline::Push() reads this list once per
     * injected message from the caller's thread, and rebuilding the vector there
     * cost one heap allocation per message. The list is filled by AddSubscriber()
     * during wiring and never mutated afterwards, so the reference stays valid
     * for the life of the dispatcher.
     */
    const std::vector<ViewPtr<MessageQueue>>& GetOutputQueues() const { return m_outputQueues; }

    /**
     * @brief Closes every edge this module writes to.
     * @details Called once the producing stage has left its loop: no further
     * message can be handed to these edges, and a closed queue makes the
     * downstream stage's pull return instead of blocking out its batch timeout.
     */
    void ShutdownOutputs() {
        for (const auto& subscriber : m_subscribers) {
            subscriber.queue->shutdown();
        }
    }

private:
    /// Counts a message this edge refused under kDropCurrent. It never reached
    /// the queue, so the edge is the only owner of the event.
    void RecordDropCurrent(const std::string& outputName, ViewPtr<MessageQueue> queue) {
        const auto it = m_edgeDropCurrent.find(queue.operator->());
        if (it != m_edgeDropCurrent.end()) {
            it->second->fetch_add(1, std::memory_order_relaxed);
        }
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

    /**
     * @brief Hands a message to one output queue.
     * @details A push is normally blocking, which is what gives a slow stage
     * backpressure. Pipeline::Stop() shuts every queue down before it waits for
     * the workers (Source -> Sink), so a push that would block on a full queue
     * fails fast on its own instead: the consumer is gone and the edge is closed.
     * The message is then counted as dropped; there is no separate shutdown flag
     * to consult.
     */
    bool PushTo(const std::string& outputName, ViewPtr<MessageQueue> queue, const Message& msg) {
        if (m_policy == QueueFullPolicy::kDropOldest) {
            // Evict the oldest buffered message instead of blocking; the edge's
            // droppedTotal records the eviction. Once Stop() has closed the
            // edge the eviction path fails fast too instead of dropping a
            // message that no consumer will ever read.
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

    /// Records a push the queue refused because it is closed. The queue counted
    /// it as closedPushRejectedTotal, which the edge reports as discarded, so this
    /// only keeps the OnDropped notice and the log line.
    void RecordClosedPushNotice(const std::string& outputName) {
        RecordDropEvent(outputName, DropReason::kQueueClosed);
        // Stop() closes every edge before the workers are joined, so a refused
        // push means the queue itself is shut down; ask it instead of a flag.
        const auto it = m_subscriberMap.find(outputName);
        const bool closedQueue = it != m_subscriberMap.end() && it->second && it->second->isShutdown();
        if (closedQueue) {
            LOG_DEBUG("Broadcast to output queue {} failed: the queue is already closed", outputName);
            return;
        }
        LOG_WARN("Broadcast to output queue {} failed: the queue is shut down", outputName);
    }

    /**
     * @brief Hands one message to one edge, applying the drop policy alone.
     * @details Each edge is decided on its own: under kDropCurrent a full edge is
     * refused and counted for that edge only, while the remaining edges still
     * receive the message. A refused group can therefore reach some join inputs
     * and not others; the join timeout cleans that up, by design.
     */
    SendResult Deliver(const std::string& name, ViewPtr<MessageQueue> queue, const Message& message) {
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            bool rejectedClosed = false;
            if (queue->tryPush(message, &rejectedClosed)) {
                return SendResult::kOk;
            }
            if (rejectedClosed) {
                RecordClosedPushNotice(name);
                return SendResult::kClosed;
            }
            RecordDropCurrent(name, queue);
            return SendResult::kQueueFull;
        }
        if (!PushTo(name, queue, message)) {
            RecordClosedPushNotice(name);
            return SendResult::kClosed;
        }
        return SendResult::kOk;
    }

    SendResult Deliver(const std::string& name, ViewPtr<MessageQueue> queue, Message&& message) {
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            bool rejectedClosed = false;
            if (queue->tryPush(std::move(message), &rejectedClosed)) {
                return SendResult::kOk;
            }
            if (rejectedClosed) {
                RecordClosedPushNotice(name);
                return SendResult::kClosed;
            }
            RecordDropCurrent(name, queue);
            return SendResult::kQueueFull;
        }
        if (!PushTo(name, queue, std::move(message))) {
            RecordClosedPushNotice(name);
            return SendResult::kClosed;
        }
        return SendResult::kOk;
    }

    std::unordered_map<std::string, ViewPtr<MessageQueue>> m_subscriberMap;
    /// Flat subscriber view for the broadcast hot path. Entries point at the
    /// stable keys of m_subscriberMap and are appended once at setup.
    std::vector<Subscriber> m_subscribers;
    /// The same queues without the names; see GetOutputQueues().
    std::vector<ViewPtr<MessageQueue>> m_outputQueues;
    /// One kDropCurrent refusal counter per output edge, keyed by queue. The
    /// owning worker thread is the only writer; a snapshot reader fences first.
    std::unordered_map<const MessageQueue*, std::shared_ptr<std::atomic<std::uint64_t>>> m_edgeDropCurrent;
    /// Pending notice for Module::OnDropped(); only the owning worker thread touches it.
    DropEvent m_pendingDrop;
    QueueFullPolicy m_policy{QueueFullPolicy::kBlock};
};

}} // namespace nexusflow::dispatcher

#endif // NEXUSFLOW_DISPATCHER_HPP
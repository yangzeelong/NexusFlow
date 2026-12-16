#include "Dispatcher.hpp"

#include <utility>

namespace nexusflow { namespace dispatcher {

Dispatcher::Dispatcher() = default;

Dispatcher::~Dispatcher() = default;

void Dispatcher::Broadcast(const Message& message) {
    // Single-subscriber fast path (linear topologies): skip the subscriber loop.
    if (m_subscribers.size() == 1) {
        const Subscriber& subscriber = m_subscribers.front();
        // No ShuttingDown() guard here: the broadcast path below does not have
        // one either, and a full edge is a policy drop (kQueueFull) even while
        // the pipeline drains. Adding the guard let a later failed tryPush on a
        // closing queue overwrite the notice with kQueueClosed.
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            if (const std::string* full = FirstFullOutput()) {
                RecordPolicyDrop(*full);
                return;
            }
        }
        if (!PushTo(*subscriber.name, subscriber.queue, message)) {
            RecordDroppedPush(*subscriber.name);
        }
        return;
    }
    if (m_policy == QueueFullPolicy::kDropCurrent) {
        if (const std::string* full = FirstFullOutput()) {
            RecordPolicyDrop(*full);
            return;
        }
    }
    for (const auto& subscriber : m_subscribers) {
        // Apply backpressure instead of silently dropping frames when a
        // downstream inference module is slower than the source. A false return
        // value means the queue was shut down while we were broadcasting.
        if (!PushTo(*subscriber.name, subscriber.queue, message)) {
            RecordDroppedPush(*subscriber.name);
        }
    }
}

void Dispatcher::Broadcast(Message&& message) {
    // Single-subscriber fast path: the sole subscriber takes the moved message.
    if (m_subscribers.size() == 1) {
        const Subscriber& subscriber = m_subscribers.front();
        // Same as the const overload: a full edge stays a kQueueFull policy drop
        // during the drain, matching the general broadcast path.
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            if (const std::string* full = FirstFullOutput()) {
                RecordPolicyDrop(*full);
                return;
            }
        }
        if (!PushTo(*subscriber.name, subscriber.queue, std::move(message))) {
            RecordDroppedPush(*subscriber.name);
        }
        return;
    }
    if (m_policy == QueueFullPolicy::kDropCurrent) {
        if (const std::string* full = FirstFullOutput()) {
            RecordPolicyDrop(*full);
            return;
        }
    }
    if (m_subscribers.empty()) {
        return;
    }
    // The first subscriber receives the moved message; the rest receive copies.
    for (std::size_t i = 1; i < m_subscribers.size(); ++i) {
        const Subscriber& subscriber = m_subscribers[i];
        if (!PushTo(*subscriber.name, subscriber.queue, message)) {
            RecordDroppedPush(*subscriber.name);
        }
    }
    const Subscriber& first = m_subscribers.front();
    if (!PushTo(*first.name, first.queue, std::move(message))) {
        RecordDroppedPush(*first.name);
    }
}

bool Dispatcher::SendTo(const std::string& outputName, const Message& msg) {
    auto it = m_subscriberMap.find(outputName);
    if (it == m_subscriberMap.end()) {
        LOG_WARN("SendTo failed: output queue {} does not exist", outputName);
        return false;
    }
    // kDropCurrent refuses a full single target instead of blocking, counted as
    // a kQueueFull policy drop just like Broadcast. No ShuttingDown() guard: a
    // full-but-not-yet-closed queue must not be misclassified as kQueueClosed
    // when the push below refuses it during a drain.
    if (m_policy == QueueFullPolicy::kDropCurrent && QueueFull(it->second)) {
        RecordPolicyDrop(it->first);
        return false;
    }
    if (!PushTo(it->first, it->second, msg)) {
        RecordDroppedPush(it->first);
        return false;
    }
    return true;
}

}} // namespace nexusflow::dispatcher

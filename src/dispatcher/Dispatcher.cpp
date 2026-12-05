#include "Dispatcher.hpp"
#include "nexusflow/Config.hpp"

#include <iterator>
#include <utility>

namespace nexusflow { namespace dispatcher {

Dispatcher::Dispatcher(const ViewPtr<Config>& configView)
    : m_configView(configView), m_singleSubscriber(m_subscriberMap.end()) {}

Dispatcher::~Dispatcher() = default;

void Dispatcher::Broadcast(const Message& message) {
    // Single-subscriber fast path (linear topologies): skip the map iteration.
    if (m_singleSubscriber != m_subscriberMap.end()) {
        const auto& pair = *m_singleSubscriber;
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
        if (!PushTo(pair.first, pair.second, message)) {
            RecordDroppedPush(pair.first);
        }
        return;
    }
    if (m_policy == QueueFullPolicy::kDropCurrent) {
        if (const std::string* full = FirstFullOutput()) {
            RecordPolicyDrop(*full);
            return;
        }
    }
    for (auto& pair : m_subscriberMap) {
        auto& subscriber = pair.second;
        // Apply backpressure instead of silently dropping frames when a
        // downstream inference module is slower than the source. A false return
        // value means the queue was shut down while we were broadcasting.
        if (!PushTo(pair.first, subscriber, message)) {
            RecordDroppedPush(pair.first);
        }
    }
}

void Dispatcher::Broadcast(Message&& message) {
    // Single-subscriber fast path: the sole subscriber takes the moved message.
    if (m_singleSubscriber != m_subscriberMap.end()) {
        const auto& pair = *m_singleSubscriber;
        // Same as the const overload: a full edge stays a kQueueFull policy drop
        // during the drain, matching the general broadcast path.
        if (m_policy == QueueFullPolicy::kDropCurrent) {
            if (const std::string* full = FirstFullOutput()) {
                RecordPolicyDrop(*full);
                return;
            }
        }
        if (!PushTo(pair.first, pair.second, std::move(message))) {
            RecordDroppedPush(pair.first);
        }
        return;
    }
    if (m_policy == QueueFullPolicy::kDropCurrent) {
        if (const std::string* full = FirstFullOutput()) {
            RecordPolicyDrop(*full);
            return;
        }
    }
    auto first = m_subscriberMap.begin();
    if (first == m_subscriberMap.end()) {
        return;
    }
    // The subscriber that takes ownership of the moved message is picked by
    // iterating from the *second* entry rather than by std::prev(end()):
    // unordered_map's iterator is only a forward iterator, so std::prev on it is
    // undefined behaviour. It happened to work under MSVC and produced a null
    // iterator under libstdc++, which hung (or crashed) the first broadcast.
    auto it = first;
    for (++it; it != m_subscriberMap.end(); ++it) {
        if (!PushTo(it->first, it->second, message)) {
            RecordDroppedPush(it->first);
        }
    }
    if (!PushTo(first->first, first->second, std::move(message))) {
        RecordDroppedPush(first->first);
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

#include "Dispatcher.hpp"

#include <utility>

namespace nexusflow { namespace dispatcher {

Dispatcher::Dispatcher() = default;

Dispatcher::~Dispatcher() = default;

void Dispatcher::Broadcast(const Message& message) {
    // Each edge is decided on its own (see Deliver): under kDropCurrent a full
    // edge is refused for that edge only, and the others still receive the
    // message. There is no all-or-nothing precheck any more.
    for (const auto& subscriber : m_subscribers) {
        Deliver(*subscriber.name, subscriber.queue, message);
    }
}

void Dispatcher::Broadcast(Message&& message) {
    if (m_subscribers.empty()) {
        return;
    }
    // The remaining subscribers get a copy (a holder reference), the front one
    // consumes the moved message, so a broadcast costs N-1 copies and no more.
    for (std::size_t i = 1; i < m_subscribers.size(); ++i) {
        const Subscriber& subscriber = m_subscribers[i];
        Deliver(*subscriber.name, subscriber.queue, message);
    }
    const Subscriber& first = m_subscribers.front();
    Deliver(*first.name, first.queue, std::move(message));
}

SendResult Dispatcher::SendTo(const std::string& outputName, const Message& msg) {
    auto it = m_subscriberMap.find(outputName);
    if (it == m_subscriberMap.end()) {
        LOG_WARN("SendTo failed: output queue {} does not exist", outputName);
        return SendResult::kUnknownPort;
    }
    // No extra shutdown check here: a full-but-not-yet-closed queue is a
    // kDropCurrent refusal, and a closed one is counted by the queue itself.
    return Deliver(it->first, it->second, msg);
}

}} // namespace nexusflow::dispatcher

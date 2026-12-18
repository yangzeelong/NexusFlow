#ifndef NEXUSFLOW_MODULE_TYPES_HPP
#define NEXUSFLOW_MODULE_TYPES_HPP

#include <nexusflow/ErrorCode.hpp>

#include <cstdint>
#include <string>

namespace nexusflow {

/// Context of one failed invocation, passed to Module::OnError().
struct ModuleError {
    ErrorCode code = ErrorCode::FAILURE;
    std::string message;
};

/// Why a message never reached its consumer.
enum class DropReason {
    kQueueFull = 0, ///< The edge was full under QueueFullPolicy::kDropCurrent.
    kQueueClosed,   ///< The pipeline was shutting down and the edge was closed.
    kJoinTimeout,   ///< A join group was abandoned after its timeout.
    kEvicted        ///< The edge evicted the oldest message under kDropOldest.
};

/// Outcome of Module::SendTo().
///
/// Split out of a plain bool because a misspelt output name (a programmer error
/// worth failing loudly) and a queue that is shutting down (a normal stop) used
/// to collapse into the same `false`. Named after PushResult, which separates
/// the same two situations.
enum class SendResult {
    kOk = 0,         ///< Handed to the named output port, or staged for the current invocation.
    kUnknownPort,    ///< The module has no output port with that name.
    kQueueFull,      ///< The port exists but a dropping policy refused the message.
    kClosed,         ///< The port exists but its queue is shut down (the pipeline is stopping).
};

/// One drop notification, passed to Module::OnDropped().
struct DropInfo {
    /// Module that tried to hand the message on.
    std::string from;
    /// Target edge/downstream module; empty for a join timeout.
    std::string to;
    DropReason reason = DropReason::kQueueFull;
    /// Events accumulated into this notification (a join pass may drop several).
    std::uint64_t count = 1;

    /// Stable text form: "queue-full" / "queue-closed" / "join-timeout" / "evicted".
    const char* ReasonName() const {
        switch (reason) {
        case DropReason::kQueueFull:
            return "queue-full";
        case DropReason::kQueueClosed:
            return "queue-closed";
        case DropReason::kJoinTimeout:
            return "join-timeout";
        case DropReason::kEvicted:
            return "evicted";
        }
        return "unknown";
    }
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_TYPES_HPP

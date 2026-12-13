#ifndef NEXUSFLOW_MODULE_TYPES_HPP
#define NEXUSFLOW_MODULE_TYPES_HPP

#include <nexusflow/ErrorCode.hpp>

#include <cstdint>
#include <string>

namespace nexusflow {

/**
 * @brief How a run is being stopped.
 *
 * One enum is shared by the pipeline context, the worker loop and
 * Module::OnStop(), so "which stop is this" has a single answer everywhere.
 * The value only ever moves forward: kNone -> kGraceful -> kAbort. A later
 * graceful request never downgrades an abort.
 */
enum class StopMode {
    kNone = 0, ///< No stop requested (also the plain teardown: no OnStop callback).
    kGraceful, ///< Stop(): stop taking input, drain what was delivered; OnStop may send one tail.
    kAbort     ///< Abort(): stop scheduling, discard buffered work; OnStop must not send.
};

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
    kEvicted,       ///< The edge evicted the oldest message under kDropOldest.
    kAborted        ///< Abort() discarded a cached join group; nothing timed out.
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

    /// Stable text form: "queue-full" / "queue-closed" / "join-timeout" / "evicted" / "aborted".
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
        case DropReason::kAborted:
            return "aborted";
        }
        return "unknown";
    }
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_TYPES_HPP

#ifndef NEXUSFLOW_QUEUE_FULL_POLICY_HPP
#define NEXUSFLOW_QUEUE_FULL_POLICY_HPP

namespace nexusflow {

/**
 * @enum QueueFullPolicy
 * @brief What a module does when one of its output queues is full.
 *
 * kBlock is the historical behaviour and stays the default: the push blocks, so
 * a slow stage slows its producers down instead of losing work.
 *
 * kDropCurrent trades work for liveness. Each output edge is decided on its own:
 * a full edge refuses (and counts) its copy of the message, while the remaining
 * edges still receive theirs, so one slow branch cannot cost the others their
 * frame. The producer never blocks. A fan-out into a join can therefore deliver a
 * partial input group; the join timeout cleans that group up, and no edge is
 * specially exempted.
 *
 * kDropOldest also trades work for liveness, but keeps the newest frames: when an
 * output queue is full the oldest buffered message is evicted and the new one is
 * queued in its place. A real-time consumer that is slower than its source then
 * always sees the freshest frame instead of a backlog that lags further behind
 * every second. Evicted messages are charged to the edge
 * (EdgeSnapshot::droppedTotal), never to a module's droppedTotal: the producer
 * already counted them as processed and pushed.
 */
enum class QueueFullPolicy {
    kBlock = 0,        ///< Block until the queue has room (default).
    kDropCurrent = 1,  ///< Drop the message currently being sent (it never enters the queue).
    kDropOldest = 2    ///< Evict the oldest queued message, then queue the new one.
};

} // namespace nexusflow

#endif // NEXUSFLOW_QUEUE_FULL_POLICY_HPP

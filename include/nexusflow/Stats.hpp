#ifndef NEXUSFLOW_STATS_HPP
#define NEXUSFLOW_STATS_HPP

#include <nexusflow/ErrorCode.hpp>

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace nexusflow {

/**
 * @brief Counters and water marks of one edge (the queue between two modules).
 *
 * Field naming follows one rule: a cumulative count carries a `Total` suffix
 * (it only ever grows, so two snapshots can be subtracted to get a rate), and
 * everything else is a plain name describing the value right now. `size` is the
 * current backlog, `maxSize` the deepest backlog since the last
 * Pipeline::ResetWatermarks().
 *
 * A reader may see a trough that never happened (pushedTotal from after a push
 * next to poppedTotal from before the matching pop). ModuleSnapshot lists the
 * modules before their edges for the same reason: read one module and then the
 * edge it writes into, never the other way round.
 */
struct EdgeSnapshot {
    /// Upstream module name.
    std::string from;
    /// Downstream module name.
    std::string to;
    /// Configured queue capacity, 0 when the queue is unbounded.
    std::size_t capacity = 0;
    /// Messages queued right now.
    std::size_t size = 0;
    /// Deepest backlog seen since the last reset (the reset baseline is the
    /// queue depth at the time of the reset).
    std::size_t maxSize = 0;
    /// Messages pushed into this edge.
    std::uint64_t pushedTotal = 0;
    /// Messages popped out of this edge.
    std::uint64_t poppedTotal = 0;
    /// Messages this edge lost while the pipeline ran: a kDropCurrent refusal
    /// (the message never entered the queue) plus every message the kDropOldest
    /// policy evicted to make room.
    ///
    /// Charged to the edge and never to a module's droppedTotal: the producer
    /// counted the message as processed and pushed, and no consumer ever popped
    /// it, so either module would be counting somebody else's loss.
    std::uint64_t droppedTotal = 0;
    /// Messages shutdown destroyed: the backlog Pipeline::Stop() clears plus any
    /// push a closed queue refused. Both never reach a consumer.
    ///
    /// The ledger is a two-sided bound, not an equality: every pushed message is
    /// popped, still queued, evicted (the eviction part of droppedTotal) or
    /// cleared, while a kDropCurrent refusal and a closed push rejection never
    /// entered pushedTotal at all.
    std::uint64_t discardedTotal = 0;

    /// "from -> to", the name a profile and a log line use.
    std::string Name() const { return from + " -> " + to; }
};

/**
 * @brief Counters of one module.
 *
 * processTotal counts Process() calls: every invocation, successful or not, and
 * a source turn that produced nothing is still one call. failedTotal is the part
 * of that which threw, so successful calls are derived from the two. droppedTotal
 * counts messages dropped inside the module itself, i.e. losses that cannot be
 * attributed to an output edge: joined messages whose group expired, private
 * join cache discarded on Stop, and a message pulled right before Stop observed;
 * joinExpiredTotal is the part of that which expired. Losses on an output edge
 * (kDropCurrent refusal, kDropOldest eviction, closed push rejection, Stop
 * backlog clearing) are charged to EdgeSnapshot::droppedTotal/discardedTotal and
 * never to the module.
 *
 * The two Process counters are read independently, so a snapshot taken while the
 * pipeline runs is not a consistent pair: the loop increments processTotal and
 * then failedTotal, and a reader that samples in between can observe the newer
 * failedTotal next to the older processTotal. This is the same approximation every
 * cross-counter snapshot of this framework has (AGENTS.md §5): each counter is
 * monotonic on its own, and only a quiesced pipeline makes the combination exact.
 * Quiesced means Stop() returned ErrorCode::SUCCESS *and* every worker loop has
 * exited: when a worker fails to stop, Pipeline::StopInternal() stops the
 * remaining actors and returns the failure code while deferring queue clearing
 * and the stopped transition until a retry joins every worker, so checking
 * Stop() == ErrorCode::SUCCESS is what guarantees quiescence. Use
 * SucceededTotal() instead of subtracting by hand: it clamps, so a live sample can
 * never underflow.
 *
 * The `exitLoopMs` field answers "where did the stop go": it is the timing of
 * the most recent Stop(), which is the part of a pipeline's lifetime that a
 * run-time profile cannot show. It is cleared when the pipeline is started
 * again, so a snapshot taken mid-run never reports how the previous run ended.
 */
struct ModuleSnapshot {
    std::string name;
    /// Process() calls: successful and failed invocations alike, including a
    /// source turn that produced no output.
    std::uint64_t processTotal = 0;
    /// Messages lost inside the module itself (never charged for output-edge
    /// losses): a joined message whose group expired, private join cache
    /// discarded on Stop, or a message pulled right before Stop observed.
    std::uint64_t droppedTotal = 0;
    /// Subset of droppedTotal: joined messages dropped because their group
    /// expired. Counts messages (partial group members), not groups. Stop
    /// cleanup of cached partial messages is not counted here.
    std::uint64_t joinExpiredTotal = 0;
    /// Subset of processTotal: calls that threw.
    std::uint64_t failedTotal = 0;

    /// Successful Process() calls.
    /// @details Exact on a quiesced snapshot — Stop() returned ErrorCode::SUCCESS and every
    /// worker has exited (see the struct comment). A live snapshot reads the two
    /// counters at different instants, so this clamps at zero rather than
    /// underflowing an unsigned subtraction.
    std::uint64_t SucceededTotal() const {
        return processTotal >= failedTotal ? processTotal - failedTotal : 0;
    }
    /// How long the most recent stop waited for this module's worker to leave
    /// its loop once it had been asked to. Large for a stage stuck inside
    /// Process().
    std::uint64_t exitLoopMs = 0;
};

/**
 * @brief Counters of the opt-in thread pool; all zero when no pool is used.
 *
 * One round is one pass of a pool thread over its whole worker list. A turn is
 * a ModuleRuntime::RunStep() call that did work. A blocked round ended with an
 * output edge full (the slot is waiting on back-pressure, not idle); an idle
 * round found nothing to do at all. The split is what separates "too many
 * threads" from "producer/consumer out of phase". Every field is a cumulative
 * counter (`*Total`, AGENTS.md section 5), cleared when the next pool is created
 * by Start() or when no pool is used.
 */
struct ThreadPoolSnapshot {
    std::uint64_t roundsTotal = 0;
    std::uint64_t turnsTotal = 0;
    std::uint64_t blockedRoundsTotal = 0;
    std::uint64_t idleRoundsTotal = 0;
};

/**
 * @brief One pipeline at one instant.
 *
 * The snapshot is a plain value: taking it reads a few counters per edge and
 * module and copies strings, so it is cheap enough to take once a second while
 * the pipeline runs. It deliberately holds no percentiles and no derived value
 * (throughput, fill ratio): those are computed from two snapshots.
 *
 * ResetWatermarks() resets only the water marks (`maxSize`) to the current queue
 * depth. The `*Total` fields are cumulative for the life of the pipeline and
 * never go back; that is what makes differencing two snapshots a rate. A restart
 * does not reset them either, so a second Start() continues the same totals. What
 * a restart does clear is the stop timing (`stopPipelineMs` and each module's
 * `exitLoopMs`) together with the per-run execution result (`code` / `msg`).
 */
struct PipelineSnapshot {
    /// Graph name of the pipeline.
    std::string name;
    /// One entry per edge, in the pipeline's edge order.
    std::vector<EdgeSnapshot> edges;
    /// One entry per module, in the pipeline's module order.
    std::vector<ModuleSnapshot> modules;
    /// Wall time of the most recent Stop(), in milliseconds.
    ///
    /// Zero before the first stop and after Start(): a snapshot taken while the
    /// pipeline runs describes this run, not the one that ended before it. This is
    /// the number to look at first when a stop felt slow, then the modules'
    /// exitLoopMs (who was still inside Process()).
    std::uint64_t stopPipelineMs = 0;

    /// Execution result of this run: SUCCESS unless a module invocation failed
    /// while this run was executing. Stop's own return code is the stop
    /// operation's result and is kept separate; a successful Stop does not clear
    /// an execution error already recorded for this run. Reset by Start().
    ErrorCode code = ErrorCode::SUCCESS;
    /// Human-readable description for a failed execution result, including the
    /// module name when one can be located. Empty for SUCCESS.
    std::string msg;

    /// One-line human readable form, for a log record or a CLI dump.
    std::string ToString() const;

    /// Appends the same one line ToString() returns to @p out.
    /// @details ToString() is AppendTo() on a fresh string, so a caller that
    /// already owns a buffer (a log message being assembled) pays no second
    /// allocation and the two forms can never drift apart.
    void AppendTo(std::string& out) const;
};

} // namespace nexusflow

#endif // NEXUSFLOW_STATS_HPP

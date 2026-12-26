#ifndef NEXUSFLOW_PIPELINE_HPP
#define NEXUSFLOW_PIPELINE_HPP

#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Stats.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

// TODO: can this avoid depending on Graph?
// Forward declaration
class Graph;
namespace nexusflow {
class PipelineBuilder;
class PipelineContext;
}

namespace nexusflow {

// There is deliberately no framework-wide default edge capacity. Queue depth is
// a property of the pipeline being built -- a 4K vision stage and a 640-wide
// detector want very different backlogs -- so every pipeline states it:
// PipelineBuilder::Build(int) for code, graph.messageQueueCapacity for yaml.
// A pipeline that arrives without one is refused, not given a guess.

/**
 * @brief Capacity of the shared queue inside a peer-to-peer (join) group.
 *
 * The join wait is meant to hold one sample from each member at most, so this
 * is one member fewer than the join consumes. Must not be < 2.
 */
constexpr int kPeerGroupHeadroom = 1;

/**
 * @brief Outcome of Pipeline::Push() / Pipeline::TryPush().
 */
enum class PushResult {
    kOk = 0,          ///< Every output edge of the source accepted the message.
    kNotRunning,      ///< The pipeline has not been started.
    kUnknownModule,   ///< No module of the pipeline has that name.
    kNotSource,       ///< The named module has inputs: it is not a boundary source.
    kNotPassiveSource,///< The source produces on its own; see Module::IsPassiveSource().
    kQueueFull,       ///< TryPush only: an output edge is full right now.
    kClosed,          ///< An output edge is shut down (the pipeline is stopping).
};

/**
 * @brief Pipeline
 *
 */
class Pipeline {
public:
    /**
     * @brief Builds and initializes a pipeline from a yaml config file.
     * @param configPath Path of the yaml file.
     * @param outCode Optional failure reason. Left untouched on success (a
     *        non-null Pipeline) and written on every nullptr return:
     *        FAILED_TO_OPEN_FILE when the file cannot be opened or read,
     *        UNINITIALIZED_ERROR when the yaml or the graph it declares cannot
     *        be parsed (and when the graph is not built yet), the real code of
     *        the failing build step when initialization fails, and FAILURE for
     *        every other refusal (a missing/zero graph.messageQueueCapacity, an
     *        unknown graph.queueFullPolicy).
     * @return The pipeline, or null on failure; nullptr is always accompanied by
     *         an *outCode when the caller passed one.
     */
    static std::unique_ptr<Pipeline> CreateFromYaml(const std::string& configPath, ErrorCode* outCode = nullptr);

    /**
     * @brief Builds and initializes a pipeline from an in-memory YAML or JSON string.
     * @details YAML 1.2 is a superset of JSON, so valid JSON graphs using the same
     *          schema are accepted directly without writing a temporary file.
     * @param content YAML or JSON document text.
     * @param outCode Optional failure reason, following the same contract as
     *        CreateFromYaml() (left untouched on success).
     * @param sourceLabel Optional label used in log messages (default "<memory>").
     * @return The pipeline, or null on failure.
     */
    static std::unique_ptr<Pipeline> CreateFromYamlString(const std::string& content, ErrorCode* outCode = nullptr,
                                                          const std::string& sourceLabel = "<memory>");

    /**
     * @brief Validates a YAML or JSON pipeline configuration string using the
     *        same C++ parser, policy checks, and Graph construction as
     *        CreateFromYamlString(), without allocating runtime queues or threads.
     * @param content YAML or JSON document text.
     * @param outError Optional human-readable error message populated on failure.
     * @param sourceLabel Optional label used in log messages (default "<memory>").
     * @return ErrorCode::SUCCESS if valid; otherwise the refusal error code.
     */
    static ErrorCode ValidateYamlString(const std::string& content, std::string* outError = nullptr,
                                        const std::string& sourceLabel = "<memory>");

    ErrorCode Init();

    /**
     * @brief Starts every module's worker.
     * @details Idempotent: calling it on a pipeline that is already running does
     * nothing and returns SUCCESS. Fails only when the pipeline is not initialized
     * or a worker cannot start.
     *
     * External Push()/TryPush() is opened only after every actor and worker is
     * ready, as the last visible step of a successful Start(). A failed Start()
     * leaves the entry closed and rolls back through the same worker exit path
     * used by Stop().
     *
     * When PipelineContext::EnableStrictLifecycle() is on, this also refuses a run
     * the strict contract does not cover (a shared thread pool, a join, a fan-out,
     * or a non-blocking queue policy) with FAILED_STRICT_MODE_UNSUPPORTED, before
     * any queue or worker is touched.
     */
    ErrorCode Start();

    /**
     * @brief Stops the pipeline synchronously and discards whatever is still queued.
     *
     * @details This is the single stop API. It closes the external Push entry,
     * shuts every edge queue down to wake blocked Push/Pull calls, waits for
     * already-admitted Push calls to leave the entry, then stops every actor in
     * deterministic Source -> Sink topological order and waits for its worker
     * loop to exit. After all workers have exited the shared thread pool (if
     * any) is stopped and joined, and remaining queue backlog is cleared and
     * counted in EdgeSnapshot::discardedTotal. Join caches owned by a worker are
     * cleared by that worker before it exits (counted in ModuleSnapshot::droppedTotal,
     * not in joinExpiredTotal). No module stop callback is called.
     *
     * Blocking, with no budget: it returns only when every worker loop has exited,
     * its thread or pool slot has been released, and cleanup is complete. A call
     * already inside Module::Process() is allowed to return and is waited for; a
     * module whose Process() never returns therefore hangs Stop() -- the framework
     * does not kill user code and has no fake timeout. Module::Process()/source
     * callback/worker threads must not synchronously call Start(), Stop() or
     * DeInit() (that would wait for their own worker).
     *
     * Stop is idempotent in effect no-op: calling it on a pipeline that is not
     * running (and has no lingering active worker or pool) returns SUCCESS
     * without touching any worker or resource, the same way Start() on a running
     * pipeline is a no-op SUCCESS -- the two symmetric operations share one rule.
     * If a module's Stop() fails, the remaining modules are still stopped and
     * the failure code is returned, while queue clearing and the stopped
     * transition wait until a retry joins every worker.
     * The pipeline stays reusable: Start() runs it again. The next snapshot reports
     * PipelineSnapshot::stopPipelineMs and each ModuleSnapshot::exitLoopMs.
     *
     * The Stop return value reports only whether the stop operation completed.
     * Execution errors of this run stay in PipelineSnapshot::code/msg (controlled
     * by Start()) and are not cleared by a successful Stop; messages discarded by
     * Stop are expected and do not mark the run failed.
     */
    ErrorCode Stop();

    /**
     * @brief De-initializes modules and releases initialization resources.
     * @details Must only be called when the pipeline is not running (never
     * started, or Stop() completed successfully). If it is still running or a
     * previous Stop() did not complete, this returns FAILED_PIPELINE_NOT_STOPPED,
     * logs a prompt to Stop() first, and calls no Module::DeInit(). If the pipeline
     * was never initialized (or is already DeInitialized), this is a no-op
     * returning SUCCESS. Otherwise Module::DeInit() runs in reverse topological
     * order (Sink -> Source); a failing Module::DeInit() leaves initialized state
     * intact and completed modules are not re-run on retry. After all modules
     * succeed, graph/actor/dispatcher runtime resources are released.
     */
    ErrorCode DeInit();

    /**
     * @brief Returns edge and module counters. Safe to call while the pipeline runs.
     * @details The modules are read before the edges, so a reader taking a module
     * and then the edge it writes into never sees a message that left the module
     * but has not reached the edge yet.
     */
    PipelineSnapshot GetSnapshot() const;

    /// Pool counters of the most recent run; all zero without WithThreadPoolSize().
    /// @details Survivors of the last run: captured by Stop() before it releases
    /// the pool and cleared by Start(), so a stopped pipeline still reports how
    /// its pool behaved instead of always reading zero.
    ThreadPoolSnapshot GetThreadPoolStats() const;

    /**
     * @brief Clears the per-edge water marks (EdgeSnapshot::maxSize).
     * @details The cumulative counters keep growing: they are what two snapshots
     * are subtracted for, so resetting them would break that. Only the water
     * marks restart. Not to be confused with Metrics::Reset(), which clears a
     * Metrics instance; this one never touches a counter.
     *
     * Call this while the pipeline is stopped, or accept that an edge being
     * filled right now may record a depth from the previous window.
     */
    void ResetWatermarks();

    /**
     * @brief Capacity the built pipeline used for every edge queue.
     * @details PipelineBuilder::Build(capacity) or a yaml config decides it; a
     * queue depth is a property of the pipeline, not of the framework, so it is
     * always stated by whoever builds it. 0 before Init().
     */
    int GetEdgeCapacity() const;

    /**
     * @brief Hands one message to a passive source module, as if that module had
     *        produced it itself.
     *
     * @details The message is copied to every edge leaving `sourceName`, which
     * is exactly what Module::Broadcast() does from inside Process(). The target
     * must be a source (no input edges) and must report
     * Module::IsPassiveSource(), so the caller is the only producer those edges
     * ever see.
     *
     * The call blocks while an output edge is full, which is how the pipeline's
     * backpressure reaches the caller: while the queue is full the caller waits
     * in the same place the source's Broadcast() would. It returns as soon as
     * the pipeline is not running any more. Stop() closes the entry and shuts
     * the edges down to wake a blocked Push; Stop() waits for admitted Push calls
     * to leave before completing.
     *
     * Fan-out is not an atomic broadcast across edges: with more than one output
     * edge, a Stop() racing with this call can let some earlier edges accept the
     * message while a later edge is closed and refuses it. The call then returns
     * failure as a whole; already-delivered copies are not rolled back and are
     * cleaned up as normal Stop discards. A failed Push must not be interpreted
     * as "no output received the message". QueueFullPolicy still governs each
     * individual edge and does not change this non-transactional contract.
     *
     * Contract: only one thread may call Push()/TryPush() at a time, while other
     * threads may call Stop()/Start()/DeInit(). The edge queues are single-producer,
     * so concurrent producers would be a data race -- a caller that needs several
     * producers must feed a lock-protected queue of its own and inject from one
     * thread.
     *
     * @param sourceName Name of the passive source module (GetModuleName()).
     * @param msg Message to hand downstream. A copy is made per output edge.
     * @return kOk when every edge accepted it; kNotRunning before Start() and
     * after Stop() has finished; kClosed when the entry is closed or an edge is
     * shut down (including a Stop in progress); kUnknownModule / kNotSource /
     * kNotPassiveSource when the target is not an injectable boundary;
     * kQueueFull only from TryPush (and kDropCurrent).
     */
    PushResult Push(const std::string& sourceName, const Message& msg);

    /**
     * @brief Non-blocking variant of Push(): never waits for room.
     * @details Returns kQueueFull instead of waiting when an output edge is
     * full. With more than one output edge a failure can leave the message
     * delivered to the edges visited before it, so treat a multi-output source
     * as best-effort under full backpressure or a concurrent Stop; see Push().
     * @param sourceName Name of the passive source module.
     * @param msg Message to hand downstream.
     * @return Same values as Push(), plus kQueueFull.
     */
    PushResult TryPush(const std::string& sourceName, const Message& msg);

    /**
     * @brief Returns this pipeline's context: per-pipeline log sink, Metrics,
     * timing switches and message metrics available once the
     * pipeline is built; null after DeInit() released runtime resources.
     */
    std::shared_ptr<PipelineContext> GetContext() const;

    ~Pipeline();

private:
    friend PipelineBuilder;

    Pipeline();

    ErrorCode InitWithGraph(std::unique_ptr<Graph> graph);

    class Impl;
    std::unique_ptr<Impl> m_pImpl;
};

} // namespace nexusflow

#endif
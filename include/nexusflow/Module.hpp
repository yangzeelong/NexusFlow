#ifndef NEXUSFLOW_MODULE_HPP
#define NEXUSFLOW_MODULE_HPP

#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/ModuleTypes.hpp>
#include <nexusflow/TypeTraits.hpp>
#include <nexusflow/common/Timer.hpp>

#include <memory>
#include <map>
#include <vector>
#include <unordered_map>

// --- Forward Declarations ---
// Forward-declare internal and framework classes to keep this header clean.
namespace nexusflow { namespace dispatcher {
class Dispatcher;
}} // namespace nexusflow::dispatcher

namespace nexusflow {
class Pipeline;
class PipelineContext;
namespace core { class Worker; }
}

namespace nexusflow {

/**
 * @class Module
 * @brief An abstract base class for a processing unit within a data pipeline.
 *
 * A Module focuses exclusively on the business logic of "what to do with data."
 * It passively receives data through its `process` methods and sends results
 * via protected APIs. All threading, data I/O, and lifecycle management are
 * handled прозрачно by the framework.
 */
class Module {
public:
    /**
     * @brief Constructs a Module with a given name.
     * @param name A unique identifier for this module instance.
     */
    explicit Module(std::string name);

    /**
     * @brief Virtual destructor to ensure proper cleanup of derived classes.
     */
    virtual ~Module();

    // Modules are unique components and should not be copied or moved.
    Module(const Module&) = delete;
    Module& operator=(const Module&) = delete;

    // --- Lifecycle ---
    virtual ErrorCode Configure(const Config& config);

    /**
     * @brief User-defined initialization logic.
     * Called by the framework once before the pipeline starts.
     * @return An ErrorCode indicating success or failure.
     */
    virtual ErrorCode Init();

    /**
     * @brief User-defined resource cleanup logic.
     * Called by the framework once after the pipeline has stopped.
     * @return An ErrorCode indicating success or failure.
     */
    virtual ErrorCode DeInit();

    /**
     * @brief Drops outputs that a previous run queued but never dispatched.
     * @details The framework calls this before it starts a module again. Outputs
     * queued during Process() are handed over only when it returns; a run that
     * was interrupted leaves them behind, and delivering them in the middle of
     * the next run would emit a message to a pipeline that never asked for it.
     */
    void DiscardPendingOutputs();

    /**
     * @brief Whether this module is a passive source: a boundary module whose
     *        messages are supplied from outside the graph by Pipeline::Push().
     * @details A passive source has no input edge and never broadcasts on its
     * own; its worker therefore only idles. Pipeline::Push() accepts no other
     * module, because an externally written edge would otherwise have two
     * producers and break the single-producer contract of the edge queues.
     *
     * A module that owns its own wait (a decoder blocking on the next frame)
     * is *not* passive: it produces from its own Process(), and should call
     * NoteBlockedWait() instead.
     * @return false by default.
     */
    virtual bool IsPassiveSource() const { return false; }

    // --- Processing ---

    /**
     * @brief The core processing logic for a single message.
     * @note Derived classes MUST implement this method.
     * @details One invocation may emit zero or one logical output. Calling
     * Broadcast()/SendTo() twice in one call marks the invocation invalid and
     * throws a contract error; the staged output is never committed.
     * @param inputMessage The message to be processed, passed in by the framework.
     */
    virtual void Process(Message& inputMessage) = 0;

    // --- Getter and Setter ---

    /**
     * @brief Gets the unique name of the module.
     * @return A const reference to the module's name.
     */
    const std::string& GetModuleName() const;

    /**
     * @brief Attaches the pipeline context this module belongs to.
     * Called by the framework before Init(); a module normally only reads it.
     * Passing nullptr detaches the module (used by standalone tests).
     */
    void AttachContext(std::shared_ptr<PipelineContext> context);

    /**
     * @brief Enables or disables the per-hop timing chain for this module.
     *
     * When enabled, every message this module dispatches carries the accumulated
     * per-stage elapsed times (`MessageMeta::GetModuleTimings()`), and the worker
     * copies the upstream map on every hop. That copy is not free: measured on a
     * 3-stage linear pipeline it costs roughly 2x the end-to-end throughput, so
     * the chain is off unless the pipeline asks for it
     * (`PipelineContext::EnableModuleTimings()`) or a single module opts in here.
     * This setter is the per-module override for a pipeline-wide switch.
     */
    void SetModuleTimingsEnabled(bool enabled);

    /**
     * @brief Returns whether this module records and propagates per-stage timings.
     */
    bool ModuleTimingsEnabled() const;

    /**
     * @brief True when per-hop timings should be recorded for this module.
     * @details Either the owning pipeline's context asked for them
     * (PipelineContext::EnableModuleTimings) or this single module opted in via
     * SetModuleTimingsEnabled(). Off by default in both places, because the chain
     * deep-copies a map on every hop.
     */
    bool CapturesModuleTimings() const;

    /**
     * @brief Returns the context attached by the framework, or nullptr when the
     * module does not belong to a pipeline (e.g. a unit test constructing it).
     */
    std::shared_ptr<PipelineContext> GetContext() const;

protected:
    // --- Protected API for Derived Classes ---

    /**
     * @brief Broadcasts a message to all connected downstream outputs.
     * @param msg The message to be sent.
     */
    void Broadcast(const Message& msg);

    /**
     * @brief Broadcasts a message, moving it into the last downstream queue.
     * @details Equivalent to Broadcast(const Message&) but avoids one copy for
     * the last subscriber. After the call the message is in a moved-from state.
     * @param msg The message to be sent.
     */
    void Broadcast(Message&& msg);

    /**
     * @brief Sends a message to a specific downstream output.
     * @param outputName The name of the output port to send the message to.
     * @param msg The message to be sent.
     * @return true when the message was handed to the output port (or queued for
     * dispatch); false when the port is unknown or its queue is shut down.
     */
    bool SendTo(const std::string& outputName, const Message& msg);

    // --- Lifecycle hooks -----------------------------------------------------

    /**
     * @brief Final callback of a run: flush (kNormal) or discard (kCancelled).
     * @details Called at most once per run on this module's worker thread, after
     * the loop stopped and before the outputs close, and only when
     * HasStopWork() returns true.
     *
     * Under kNormal every upstream write end is closed, this module's inputs are
     * drained and the current Process() has returned; outputs are still open, so
     * one tail message may be sent under the same single-output contract as
     * Process(). Under kCancelled the queues are already closed: sending is a
     * contract violation and throws. A module that buffers business work should
     * flush on kNormal and release it on kCancelled.
     */
    virtual void OnStop(ModuleStopKind kind) { (void)kind; }

    /**
     * @brief Called immediately after Process()/OnStop() throws.
     * @details Same worker thread, once per failed invocation. Sending from this
     * hook is a contract violation and throws; an exception thrown by the hook
     * itself is logged and does not recurse.
     */
    virtual void OnError(const ModuleError& error) { (void)error; }

    /**
     * @brief Opt-in notification for messages that were dropped.
     * @details Default off. When off the hot drop path does no virtual call and
     * no string construction. When on, the framework batches: a queue refusal is
     * reported once per invocation, a join pass once per iteration with count > 1.
     * Sending from this hook is a contract violation and throws.
     */
    virtual void OnDropped(const DropInfo& info) { (void)info; }

    /// Whether this module wants OnStop() at all (default off). A pooled start
    /// with this returning true is rejected: a shared-thread worker has no
    /// per-run exit point to deliver the callback.
    virtual bool HasStopWork() const { return false; }

    /// Whether this module wants OnDropped notifications (default off).
    virtual bool HasDropEvents() const { return false; }

    /**
     * @brief Marks this invocation as "I waited, and nothing came out".
     * @details A source module that owns its own wait — a decoder blocking on the
     * next frame, a reader blocking on a socket — calls this when that wait ended
     * without work. The worker then skips its idle backoff once, because the wait
     * the module just performed is the backoff. Without this the pipeline would
     * wait twice per empty turn, and a source that blocks until the pipeline
     * stops would spend the whole timeout in the backoff.
     *
     * Has no effect for a module that does not look at its input: every
     * non-source module pulls through the worker, and that pull already says it.
     */
    void NoteBlockedWait();

private:
    friend class ModuleActor;
    friend class core::Worker;

    /**
     * @brief Framework-internal entry that measures one module invocation.
     *
     * Only the Worker calls this: it resets the single output slot, runs
     * Process(), stamps the elapsed time, rejects an invalid invocation and
     * commits the staged output. Keeping it private is what stops a module from
     * bypassing the single-output contract by calling Process() directly.
     * @return true if the invocation emitted an output message.
     */
    bool ProcessTimed(Message& inputMessage);

    /// Runs OnStop(kind) under the same single-output machinery. kNormal may
    /// stage one tail output (committed when this returns); kCancelled forbids
    /// sending and discards anything staged. Throws only if the hook throws.
    void RunOnStop(ModuleStopKind kind);

    /// Invokes OnError(), swallowing an exception thrown by the hook itself.
    void NotifyError(ErrorCode code, const std::string& message);

    /// Invokes OnDropped() with sending forbidden; no-op unless HasDropEvents().
    void NotifyDropped(const DropInfo& info);

    /// Flushes a drop recorded by the dispatcher during the last invocation.
    void FlushDroppedEvents();

    struct PendingOutput {
        bool named = false;
        std::string outputName;
        Message message;
    };

    void DispatchOutput(PendingOutput& output, double elapsedMs);

    /// Stages an unnamed output without building a temporary PendingOutput.
    /// The hot path (Broadcast) would otherwise construct and destroy a
    /// std::string and a Message on every message.
    void StageUnnamedOutput(const Message& message);
    void StageUnnamedOutput(Message&& message);

    /// Stages this invocation's single output. A second call marks the invocation
    /// invalid (so a business catch cannot commit the first output) and throws.
    void StageOutput(PendingOutput&& output);

    /// Drops the staged output and the per-invocation bookkeeping.
    void ClearPendingOutput();

    // A private setter for the internal handle, callable only by the Pipeline.
    void SetDispatcher(const std::shared_ptr<dispatcher::Dispatcher>& dispatcher);

    std::string m_moduleName;

    // Set by ModuleActor from the owning pipeline; null for standalone modules.
    std::shared_ptr<PipelineContext> m_context;
    /// Raw view of m_context for the hot path: CapturesModuleTimings() must not
    /// pay a shared_ptr refcount round trip per message.
    PipelineContext* m_contextRaw = nullptr;

    // The internal dispatcher handle.
    std::shared_ptr<dispatcher::Dispatcher> m_dispatcherPtr;

    // Set by the worker for this module; see NoteBlockedWait().
    core::Worker* m_worker = nullptr;

    bool m_processing = false;
    bool m_moduleTimingsEnabled = false;  ///< Off by default: see SetModuleTimingsEnabled().
    /// The invocation's one output slot; see StageOutput().
    bool m_hasPendingOutput = false;
    PendingOutput m_pendingOutput;
    /// Set when a second Broadcast/SendTo happens in one invocation. Even if the
    /// module catches the contract error, ProcessTimed refuses to commit.
    bool m_invocationInvalid = false;
    /// True inside OnStop(kCancelled)/OnError/OnDropped: sending is a contract violation.
    bool m_callbackForbidsSend = false;
    /// Cached HasDropEvents(): the drop path must not pay a virtual call per
    /// message when the module never asked for drop notices. Set by the Worker.
    bool m_dropEventsEnabled = false;
    /// Start of the current invocation, for the per-message elapsed time.
    time::TimePoint m_activeStart;
    std::map<std::string, double> m_activeInputTimingMs;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_HPP

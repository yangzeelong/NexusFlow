#ifndef NEXUSFLOW_MODULE_HPP
#define NEXUSFLOW_MODULE_HPP

#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/ModuleTypes.hpp>

#include <memory>
#include <string>

// --- Forward Declarations ---
// Forward-declare internal and framework classes to keep this header clean.
namespace nexusflow { namespace dispatcher {
class Dispatcher;
}} // namespace nexusflow::dispatcher

namespace nexusflow {
class Pipeline;
class PipelineContext;
class ModuleRuntime;
class MessageProfiler;
}

namespace nexusflow {

/**
 * @class Module
 * @brief An abstract base class for a processing unit within a data pipeline.
 *
 * A Module focuses on the business logic of one message. It passively receives
 * data through Process() and emits at most one logical output through
 * Broadcast()/SendTo(). Threading, queue I/O and execution are owned by the
 * framework; the module only hosts its profile-timing helpers.
 */
class Module {
public:
    explicit Module(std::string name);
    virtual ~Module();

    Module(const Module&) = delete;
    Module& operator=(const Module&) = delete;

    // --- Lifecycle ---
    virtual ErrorCode Configure(const Config& config);
    virtual ErrorCode Init();
    virtual ErrorCode DeInit();

    /**
     * @brief Drops outputs that a previous run queued but never dispatched.
     * @details The framework calls this before it starts a module again. Outputs
     * queued during Process() are handed over only when it returns; a run that
     * was interrupted leaves them behind, and delivering them in the middle of
     * the next run would emit a message to a pipeline that never asked for it.
     */
    void ResetInterruptedInvocation();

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
     * ReportBlockedWaitEnded() instead.
     */
    virtual bool IsPassiveSource() const { return false; }

    // --- Processing ---

    /**
     * @brief The core processing logic for a single message.
     * @note Derived classes MUST implement this method.
     * @details One invocation may emit zero or one logical output. Calling
     * Broadcast()/SendTo() twice in one call marks the invocation invalid and
     * throws a contract error; the staged output is never committed.
     */
    virtual void Process(Message& inputMessage) = 0;

    // --- Getter and Setter ---
    const std::string& GetModuleName() const;

    /**
     * @brief Attaches the pipeline context this module belongs to.
     * Called by the framework before Init(); a module normally only reads it.
     * Passing nullptr detaches the module (used by standalone tests).
     */
    void AttachContext(std::shared_ptr<PipelineContext> context);

    /**
     * @brief Enables or disables per-message timing for this module.
     *
     * When enabled, every committed output message carries the accumulated
     * per-stage elapsed times (`MessageMeta::GetMessageTimings()`), and the
     * worker copies the upstream map on every hop. That copy is not free, so
     * the chain is off unless the pipeline asks for it
     * (`PipelineContext::EnableMessageProfiler()`) or a module opts in here.
     */
    void SetMessageProfilerEnabled(bool enabled);

    /**
     * @brief Returns whether this module itself opted into per-message timing.
     */
    bool MessageProfilerEnabled() const;

    /**
     * @brief True when per-message timings should be recorded for this module.
     * @details Either the owning pipeline's context asked for them
     * (PipelineContext::EnableMessageProfiler()) or this module opted in via
     * SetMessageProfilerEnabled(). Off by default in both places.
     */
    bool CapturesMessageProfiler() const;

    /**
     * @brief Returns the context attached by the framework, or nullptr when the
     * module does not belong to a pipeline (e.g. a unit test constructing it).
     */
    std::shared_ptr<PipelineContext> GetContext() const;

protected:
    // --- Protected API for Derived Classes ---

    /**
     * @brief Broadcasts a message to all connected downstream outputs.
     */
    void Broadcast(const Message& msg);

    /**
     * @brief Broadcasts a message, moving it into the last downstream queue.
     * @details Equivalent to Broadcast(const Message&) but avoids one copy for
     * the last subscriber. After the call the message is in a moved-from state.
     */
    void Broadcast(Message&& msg);

    /**
     * @brief Sends a message to a specific downstream output.
     * @return true when the message was handed to the output port (or staged);
     * false when the port is unknown or its queue is shut down.
     */
    bool SendTo(const std::string& outputName, const Message& msg);

    // --- Lifecycle hooks -----------------------------------------------------

    /**
     * @brief Called immediately after Process() throws.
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

    /// Whether this module wants OnDropped notifications (default off).
    virtual bool HasDropEvents() const { return false; }

    /**
     * @brief Marks this invocation as "I waited, and nothing came out".
     * @details A source module that owns its own wait — a decoder blocking on the
     * next frame, a reader blocking on a socket — calls this when that wait ended
     * without work. The worker then skips its idle backoff once, because the wait
     * the module just performed is the backoff.
     */
    void ReportBlockedWaitEnded();

private:
    friend class ModuleRuntime;
    friend class ModuleExecutor;

    struct StagedOutput {
        bool named = false;
        std::string outputName;
        Message message;
    };

    /**
     * @brief Framework-internal entry that runs one module invocation.
     * @return true if the invocation emitted an output message.
     */
    bool InvokeProcess(Message& inputMessage);

    /// Invokes OnError(), swallowing an exception thrown by the hook itself.
    void NotifyError(ErrorCode code, const std::string& message);

    /// Invokes OnDropped() with sending forbidden; no-op unless OnDropped is opted in.
    void NotifyDropped(const DropInfo& info);

    /// Flushes a drop recorded by the dispatcher during the last invocation.
    void EmitPendingDropNotice();

    void CommitStagedOutput(StagedOutput& output, bool captureTiming);
    void StageBroadcast(const Message& message);
    void StageBroadcast(Message&& message);
    void StageSendTo(StagedOutput&& output);
    void ClearStagedOutput();

    void SetDispatcher(const std::shared_ptr<dispatcher::Dispatcher>& dispatcher);

    std::string m_moduleName;
    /// Per-message timing helper; owned here because the map travels with the
    /// committed output message. Incomplete type in this header.
    std::unique_ptr<MessageProfiler> m_messageProfiler;

    // Set by the owning pipeline; null for standalone modules.
    std::shared_ptr<PipelineContext> m_context;
    /// Raw view of m_context for the hot path.
    PipelineContext* m_contextRaw = nullptr;

    // The internal dispatcher handle.
    std::shared_ptr<dispatcher::Dispatcher> m_dispatcherPtr;

    // Set by the runtime for this module; see ReportBlockedWaitEnded().
    ModuleRuntime* m_runtime = nullptr;

    bool m_inProcess = false;
    bool m_messageProfilerEnabled = false;
    /// The invocation's one output slot.
    bool m_hasStagedOutput = false;
    StagedOutput m_stagedOutput;
    /// Set when a second Broadcast/SendTo happens in one invocation.
    bool m_contractViolated = false;
    /// True inside OnError/OnDropped: sending is a contract violation.
    bool m_inHookCallback = false;
    /// Cached HasDropEvents(): the drop path must not pay a virtual call per
    /// message when the module never asked for drop notices.
    bool m_dropNoticesEnabled = false;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_HPP

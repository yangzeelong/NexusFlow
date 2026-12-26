#include "nexusflow/Module.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "module/ModuleRuntime.hpp"
#include "nexusflow/Config.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Logging.hpp"
#include "nexusflow/Message.hpp"
#include "nexusflow/PipelineContext.hpp"

#include <chrono>
#include <stdexcept>
#include <string>
#include <utility>

namespace nexusflow {

Module::Module(std::string name) : m_moduleName(std::move(name)) {
    LOG_TRACE("Module '{}' created.", m_moduleName);
}

Module::~Module() {
    LOG_TRACE("Module '{}' destroying...", m_moduleName);
}

ErrorCode Module::Configure(const Config& config) {
    (void)config; // the base implementation does not need any settings
    LOG_TRACE("Module '{}' configuring...", m_moduleName);
    return ErrorCode::SUCCESS;
}

ErrorCode Module::Init() {
    LOG_TRACE("Module '{}' initializing...", m_moduleName);
    return ErrorCode::SUCCESS;
}

ErrorCode Module::DeInit() {
    LOG_TRACE("Module '{}' de-initializing...", m_moduleName);
    return ErrorCode::SUCCESS;
}

void Module::ResetInterruptedInvocation() {
    if (m_hasStagedOutput) {
        LOG_WARN("Module '{}' discards an output that a stopped run never dispatched.", m_moduleName);
    }
    ClearStagedOutput();
    m_inProcess = false;
    DiscardMessageTiming();
}

bool Module::InvokeProcess(Message& inputMessage) {
    // One invocation, one output slot. A previous call that was abandoned must not
    // leak its output into this one; normal completions already cleared it, so
    // skip the reset on the common path.
    if (m_hasStagedOutput || m_contractViolated) {
        ClearStagedOutput();
    }

    // Copying the upstream timing map on every message is the single largest cost
    // of the framework hot path, so it only happens when someone opted in.
    const bool captureTiming = m_contextRaw != nullptr && m_contextRaw->MessageMetricsEnabled();
    if (captureTiming) {
        BeginMessageTiming(inputMessage.GetMetaData());
    }

    m_inProcess = true;
    try {
        Process(inputMessage);
    } catch (...) {
        m_inProcess = false;
        ClearStagedOutput();
        if (captureTiming) {
            DiscardMessageTiming();
        }
        throw;
    }

    const double elapsedMs = captureTiming ? EndMessageTiming() : 0.0;
    m_inProcess = false;

    if (m_contractViolated) {
        // The module caught the contract error from its second send. The first
        // output is still staged, but committing it would let a violation look
        // successful: drop it and report the invocation as failed.
        ClearStagedOutput();
        if (captureTiming) {
            DiscardMessageTiming();
        }
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }

    const bool produced = m_hasStagedOutput;
    if (m_hasStagedOutput) {
        CommitStagedOutput(m_stagedOutput, captureTiming);
        // Reset in place: assigning a temporary StagedOutput would construct and
        // destroy a std::string and a Message on every message.
        ClearStagedOutput();
    }
    if (captureTiming) {
        DiscardMessageTiming();
    }
    EmitPendingDropNotice();

    LOG_TRACE("ModuleTiming: module='{}' elapsed_ms={:.3f}", m_moduleName, elapsedMs);
    return produced;
}

bool Module::InvokeIdleTimeout() {
    if (m_hasStagedOutput || m_contractViolated) {
        ClearStagedOutput();
    }

    m_inProcess = true;
    try {
        OnIdleTimeout();
    } catch (...) {
        m_inProcess = false;
        ClearStagedOutput();
        throw;
    }

    m_inProcess = false;

    if (m_contractViolated) {
        ClearStagedOutput();
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single OnIdleTimeout(); "
                               "one invocation yields at most one logical output.");
    }

    const bool produced = m_hasStagedOutput;
    if (m_hasStagedOutput) {
        CommitStagedOutput(m_stagedOutput, false);
        ClearStagedOutput();
    }
    EmitPendingDropNotice();
    return produced;
}

void Module::CommitStagedOutput(StagedOutput& output, bool captureTiming) {
    // Move, do not copy: the staged message is reset right after this call, and
    // a copy would pay one shared_ptr refcount round trip per hop.
    Message routed = std::move(output.message);
    if (captureTiming) {
        CommitMessageTiming(routed.MetaData());
    }

    if (output.named) {
        if (m_dispatcherPtr != nullptr) {
            LOG_TRACE("Module '{}' sending message to '{}'.", m_moduleName, output.outputName);
            const SendResult sent = m_dispatcherPtr->SendTo(output.outputName, routed);
            if (sent == SendResult::kUnknownPort) {
                LOG_WARN("Module '{}' has no output named '{}': the connection is missing from the graph.",
                         m_moduleName, output.outputName);
            }
            // kQueueFull and kClosed are high-frequency drop/stop events: the
            // dispatcher already counted them and recorded the OnDropped notice,
            // so logging per message here would violate HARNESS.md §2.3.
        }
    } else if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' broadcasting message.", m_moduleName);
        m_dispatcherPtr->Broadcast(std::move(routed));
    }
}

void Module::BeginMessageTiming(const MessageMeta& inputMeta) {
    m_messageTimingCapturing = true;
    m_messageTimingInput = inputMeta.messageTimingMs;
    m_messageTimingStart = time::Now();
}

double Module::EndMessageTiming() {
    if (!m_messageTimingCapturing) {
        return 0.0;
    }
    m_messageTimingElapsedMs =
        std::chrono::duration<double, std::milli>(time::Now() - m_messageTimingStart).count();
    return m_messageTimingElapsedMs;
}

void Module::CommitMessageTiming(MessageMeta& outputMeta) const {
    if (!m_messageTimingCapturing) {
        return;
    }
    auto& timings = outputMeta.MutableMessageTimings();
    if (m_messageTimingInput) {
        for (const auto& entry : *m_messageTimingInput) {
            if (timings.find(entry.first) == timings.end()) {
                timings[entry.first] = entry.second;
            }
        }
    }
    timings[m_moduleName] = m_messageTimingElapsedMs;
}

void Module::DiscardMessageTiming() {
    m_messageTimingCapturing = false;
    m_messageTimingElapsedMs = 0.0;
    m_messageTimingInput.reset();
}

void Module::StageBroadcast(const Message& message) {
    if (m_hasStagedOutput) {
        m_contractViolated = true;
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }
    m_stagedOutput.named = false;
    m_stagedOutput.outputName.clear();
    m_stagedOutput.message = message;
    m_hasStagedOutput = true;
}

void Module::StageBroadcast(Message&& message) {
    if (m_hasStagedOutput) {
        m_contractViolated = true;
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }
    m_stagedOutput.named = false;
    m_stagedOutput.outputName.clear();
    m_stagedOutput.message = std::move(message);
    m_hasStagedOutput = true;
}

void Module::Broadcast(const Message& message) {
    if (m_inHookCallback) {
        throw std::logic_error("Module '" + m_moduleName + "' cannot send from this lifecycle callback.");
    }
    if (m_inProcess) {
        StageBroadcast(message);
        return;
    }
    if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' broadcasting message.", m_moduleName);
        m_dispatcherPtr->Broadcast(message);
    } else {
        LOG_WARN("Module '{}' has no handle, cannot broadcast message.", m_moduleName);
    }
}

void Module::Broadcast(Message&& message) {
    if (m_inHookCallback) {
        throw std::logic_error("Module '" + m_moduleName + "' cannot send from this lifecycle callback.");
    }
    if (m_inProcess) {
        StageBroadcast(std::move(message));
        return;
    }
    if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' broadcasting message.", m_moduleName);
        m_dispatcherPtr->Broadcast(std::move(message));
    } else {
        LOG_WARN("Module '{}' has no handle, cannot broadcast message.", m_moduleName);
    }
}

SendResult Module::SendTo(const std::string& outputName, const Message& msg) {
    if (m_inHookCallback) {
        throw std::logic_error("Module '" + m_moduleName + "' cannot send from this lifecycle callback.");
    }
    if (m_inProcess) {
        if (m_hasStagedOutput) {
            // Let StageSendTo report the single-output contract violation.
            StageSendTo(StagedOutput{true, outputName, msg});
            return SendResult::kOk;
        }
        if (m_dispatcherPtr == nullptr || !m_dispatcherPtr->HasOutput(outputName)) {
            return SendResult::kUnknownPort;
        }
        StageSendTo(StagedOutput{true, outputName, msg});
        return SendResult::kOk;
    }
    if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' sending message to '{}'.", m_moduleName, outputName);
        return m_dispatcherPtr->SendTo(outputName, msg);
    }
    LOG_WARN("Module '{}' has no handle, cannot send message.", m_moduleName);
    return SendResult::kClosed;
}

const std::string& Module::GetModuleName() const { return m_moduleName; }

void Module::AttachContext(std::shared_ptr<PipelineContext> context) {
    m_context = std::move(context);
    m_contextRaw = m_context.get();
}

std::shared_ptr<PipelineContext> Module::GetContext() const { return m_context; }

void Module::SetDispatcher(const std::shared_ptr<dispatcher::Dispatcher>& dispatcher) { m_dispatcherPtr = dispatcher; }

void Module::StageSendTo(StagedOutput&& output) {
    if (m_hasStagedOutput) {
        // Mark first, throw second: a business catch that swallows this must not
        // turn a violation into a successful single-output invocation.
        m_contractViolated = true;
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }
    m_stagedOutput = std::move(output);
    m_hasStagedOutput = true;
}

void Module::ClearStagedOutput() {
    m_hasStagedOutput = false;
    m_contractViolated = false;
    // Reset in place: assigning a temporary StagedOutput would construct and
    // destroy a std::string and a Message on every message.
    m_stagedOutput.named = false;
    m_stagedOutput.outputName.clear();
    m_stagedOutput.message = Message();
}

void Module::NotifyError(ErrorCode code, const std::string& message) {
    m_inHookCallback = true;
    try {
        OnError(ModuleError{code, message});
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw from OnError: {}", m_moduleName, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception from OnError.", m_moduleName);
    }
    m_inHookCallback = false;
}

void Module::NotifyDropped(const DropInfo& info) {
    if (!m_dropNoticesEnabled) {
        return;
    }
    m_inHookCallback = true;
    try {
        OnDropped(info);
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw from OnDropped: {}", m_moduleName, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception from OnDropped.", m_moduleName);
    }
    m_inHookCallback = false;
}

void Module::EmitPendingDropNotice() {
    if (!m_dropNoticesEnabled || m_dispatcherPtr == nullptr) {
        return;
    }
    dispatcher::Dispatcher::DropEvent event;
    if (!m_dispatcherPtr->TakeDropEvent(event)) {
        return;
    }
    DropInfo info;
    info.from = m_moduleName;
    if (event.to != nullptr) {
        info.to = *event.to;
    }
    info.reason = event.reason;
    info.count = event.count;
    NotifyDropped(info);
}

void Module::ReportBlockedWaitEnded() {
    if (m_runtime) {
        m_runtime->ReportBlockedWaitEnded();
    }
}

} // namespace nexusflow

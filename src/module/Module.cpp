#include "nexusflow/Module.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "nexusflow/Config.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include "nexusflow/Logging.hpp"
#include "nexusflow/PipelineContext.hpp"
#include "core/Worker.hpp"

#include <chrono>
#include <stdexcept>
#include <string>
#include <utility>

namespace nexusflow {

Module::Module(std::string name) : m_moduleName(std::move(name)) {
    // Initialize the module with the given name.
    LOG_TRACE("Module '{}' created.", m_moduleName);
}

Module::~Module() {
    // Ensure the module is stopped before destruction.
    LOG_TRACE("Module '{}' destroying...", m_moduleName);
};

ErrorCode Module::Configure(const Config& config) {
    (void)config; // the base implementation does not need any settings
    // Initialize the module.
    LOG_TRACE("Module '{}' initializing...", m_moduleName);
    return ErrorCode::SUCCESS;
}

ErrorCode Module::Init() {
    // Initialize the module.
    LOG_TRACE("Module '{}' initializing...", m_moduleName);
    return ErrorCode::SUCCESS;
}

ErrorCode Module::DeInit() {
    // De-initialize the module.
    LOG_TRACE("Module '{}' de-initializing...", m_moduleName);
    return ErrorCode::SUCCESS;
}

void Module::DiscardPendingOutputs() {
    if (!m_hasPendingOutput && !m_processing && !m_invocationInvalid) {
        return;
    }
    if (m_hasPendingOutput) {
        LOG_WARN("Module '{}' discards an output that a stopped run never dispatched.", m_moduleName);
    }
    ClearPendingOutput();
    m_activeInputTimingMs.clear();
    m_processing = false;
}

bool Module::ProcessTimed(Message& inputMessage) {
    // One invocation, one output slot. A previous call that was abandoned must not
    // leak its output into this one.
    ClearPendingOutput();
    // Copying the upstream timing map on every message is the single largest cost
    // of the framework hot path (measured at ~2x throughput on a 3-stage
    // pipeline), so it only happens when someone opted in.
    const bool captureTiming = CapturesModuleTimings();
    if (captureTiming) {
        m_activeInputTimingMs = inputMessage.GetMetaData().GetModuleTimings();
    }
    // No else-clear: the map is emptied at the end of every invocation (and on
    // the exception path), so it is already empty when timing is off.
    m_processing = true;
    if (captureTiming) {
        m_activeStart = time::Now();
    }

    try {
        Process(inputMessage);
    } catch (...) {
        m_processing = false;
        ClearPendingOutput();
        m_activeInputTimingMs.clear();
        throw;
    }

    const double elapsedMs = captureTiming
                                 ? std::chrono::duration<double, std::milli>(time::Now() - m_activeStart).count()
                                 : 0.0;
    m_processing = false;

    if (m_invocationInvalid) {
        // The module caught the contract error from its second send. The first
        // output is still staged, but committing it would let a violation look
        // successful: drop it and report the invocation as failed.
        ClearPendingOutput();
        m_activeInputTimingMs.clear();
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }

    const bool produced = m_hasPendingOutput;
    if (m_hasPendingOutput) {
        DispatchOutput(m_pendingOutput, elapsedMs);
        // Reset in place: assigning a temporary PendingOutput would construct and
        // destroy a std::string and a Message on every message.
        ClearPendingOutput();
    }
    m_activeInputTimingMs.clear();
    FlushDroppedEvents();

    LOG_TRACE("ModuleTiming: module='{}' elapsed_ms={:.3f}", m_moduleName, elapsedMs);
    return produced;
}

void Module::DispatchOutput(PendingOutput& output, double elapsedMs) {
    // Move, do not copy: the staged message is reset right after this call, and
    // a copy would pay one shared_ptr refcount round trip per hop.
    Message routed = std::move(output.message);
    if (CapturesModuleTimings()) {
        auto& timings = routed.MetaData().MutableModuleTimings();
        for (const auto& entry : m_activeInputTimingMs) {
            if (timings.find(entry.first) == timings.end()) {
                timings[entry.first] = entry.second;
            }
        }
        timings[m_moduleName] = elapsedMs;
    }

    if (output.named) {
        if (m_dispatcherPtr != nullptr) {
            LOG_TRACE("Module '{}' sending message to '{}'.", m_moduleName, output.outputName);
            if (!m_dispatcherPtr->SendTo(output.outputName, routed)) {
                LOG_WARN("Module '{}' could not send message to '{}': the output is missing or shut down.",
                         m_moduleName, output.outputName);
            }
        }
    } else if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' broadcasting message.", m_moduleName);
        m_dispatcherPtr->Broadcast(std::move(routed));
    }
}

void Module::StageUnnamedOutput(const Message& message) {
    if (m_hasPendingOutput) {
        m_invocationInvalid = true;
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }
    m_pendingOutput.named = false;
    m_pendingOutput.outputName.clear();
    m_pendingOutput.message = message;
    m_hasPendingOutput = true;
}

void Module::StageUnnamedOutput(Message&& message) {
    if (m_hasPendingOutput) {
        m_invocationInvalid = true;
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }
    m_pendingOutput.named = false;
    m_pendingOutput.outputName.clear();
    m_pendingOutput.message = std::move(message);
    m_hasPendingOutput = true;
}

void Module::Broadcast(const Message& message) {
    if (m_callbackForbidsSend) {
        throw std::logic_error("Module '" + m_moduleName + "' cannot send from this lifecycle callback.");
    }
    if (m_processing) {
        StageUnnamedOutput(message);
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
    if (m_callbackForbidsSend) {
        throw std::logic_error("Module '" + m_moduleName + "' cannot send from this lifecycle callback.");
    }
    if (m_processing) {
        StageUnnamedOutput(std::move(message));
        return;
    }
    if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' broadcasting message.", m_moduleName);
        m_dispatcherPtr->Broadcast(std::move(message));
    } else {
        LOG_WARN("Module '{}' has no handle, cannot broadcast message.", m_moduleName);
    }
}

bool Module::SendTo(const std::string& outputName, const Message& msg) {
    if (m_callbackForbidsSend) {
        throw std::logic_error("Module '" + m_moduleName + "' cannot send from this lifecycle callback.");
    }
    if (m_processing) {
        StageOutput(PendingOutput{true, outputName, msg});
        return true;
    }
    if (m_dispatcherPtr != nullptr) {
        LOG_TRACE("Module '{}' sending message to '{}'.", m_moduleName, outputName);
        return m_dispatcherPtr->SendTo(outputName, msg);
    }
    LOG_WARN("Module '{}' has no handle, cannot send message.", m_moduleName);
    return false;
}

const std::string& Module::GetModuleName() const { return m_moduleName; }

void Module::AttachContext(std::shared_ptr<PipelineContext> context) {
    m_context = std::move(context);
    m_contextRaw = m_context.get();
}

std::shared_ptr<PipelineContext> Module::GetContext() const { return m_context; }

void Module::SetModuleTimingsEnabled(bool enabled) { m_moduleTimingsEnabled = enabled; }

bool Module::ModuleTimingsEnabled() const { return m_moduleTimingsEnabled; }

bool Module::CapturesModuleTimings() const {
    if (m_moduleTimingsEnabled) {
        return true;
    }
    return m_contextRaw != nullptr && m_contextRaw->ModuleTimingsEnabled();
}

void Module::SetDispatcher(const std::shared_ptr<dispatcher::Dispatcher>& dispatcher) { m_dispatcherPtr = dispatcher; }

void Module::StageOutput(PendingOutput&& output) {
    if (m_hasPendingOutput) {
        // Mark first, throw second: a business catch that swallows this must not
        // turn a violation into a successful single-output invocation.
        m_invocationInvalid = true;
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in a single Process(); "
                               "one input yields at most one logical output.");
    }
    m_pendingOutput = std::move(output);
    m_hasPendingOutput = true;
}

void Module::ClearPendingOutput() {
    m_hasPendingOutput = false;
    m_invocationInvalid = false;
    // Reset in place: assigning a temporary PendingOutput would construct and
    // destroy a std::string and a Message on every message.
    m_pendingOutput.named = false;
    m_pendingOutput.outputName.clear();
    m_pendingOutput.message = Message();
}

void Module::RunOnStop(ModuleStopKind kind) {
    ClearPendingOutput();
    const bool allowSend = kind == ModuleStopKind::kNormal;
    const bool captureTiming = allowSend && CapturesModuleTimings();
    m_activeInputTimingMs.clear();
    m_processing = allowSend;
    m_callbackForbidsSend = !allowSend;
    if (captureTiming) {
        m_activeStart = time::Now();
    }

    try {
        OnStop(kind);
    } catch (...) {
        m_processing = false;
        m_callbackForbidsSend = false;
        ClearPendingOutput();
        throw;
    }

    m_processing = false;
    m_callbackForbidsSend = false;
    if (!allowSend) {
        // The queues are already closed on cancel; nothing staged now could be
        // delivered, so drop it instead of dispatching into a shut-down edge.
        ClearPendingOutput();
        return;
    }

    const double elapsedMs = captureTiming
                                 ? std::chrono::duration<double, std::milli>(time::Now() - m_activeStart).count()
                                 : 0.0;
    if (m_invocationInvalid) {
        ClearPendingOutput();
        throw std::logic_error("Module '" + m_moduleName +
                               "' emitted more than one output in OnStop(kNormal); one tail flush yields at most one output.");
    }
    if (m_hasPendingOutput) {
        DispatchOutput(m_pendingOutput, elapsedMs);
        m_hasPendingOutput = false;
        m_pendingOutput = PendingOutput();
    }
    FlushDroppedEvents();
}

void Module::NotifyError(ErrorCode code, const std::string& message) {
    m_callbackForbidsSend = true;
    try {
        OnError(ModuleError{code, message});
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw from OnError: {}", m_moduleName, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception from OnError.", m_moduleName);
    }
    m_callbackForbidsSend = false;
}

void Module::NotifyDropped(const DropInfo& info) {
    if (!m_dropEventsEnabled) {
        return;
    }
    m_callbackForbidsSend = true;
    try {
        OnDropped(info);
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw from OnDropped: {}", m_moduleName, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception from OnDropped.", m_moduleName);
    }
    m_callbackForbidsSend = false;
}

void Module::FlushDroppedEvents() {
    if (!m_dropEventsEnabled || m_dispatcherPtr == nullptr) {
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

void Module::NoteBlockedWait() {
    if (m_worker) {
        m_worker->NoteBlockedWait();
    }
}

} // namespace nexusflow

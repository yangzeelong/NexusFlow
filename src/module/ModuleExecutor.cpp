#include "ModuleExecutor.hpp"

#include "ModuleRuntime.hpp"
#include "base/Define.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Logging.hpp"
#include "nexusflow/Message.hpp"
#include "nexusflow/PipelineContext.hpp"
#include "nexusflow/QueueFullPolicy.hpp"
#include "nexusflow/common/Timer.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <exception>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nexusflow {

namespace {

/// Messages one RunStep() turn may move before it hands the slot back.
constexpr int kStepTurns = 16;

} // namespace

ModuleExecutor::ModuleExecutor(ModuleRuntime& runtime) : m_runtime(runtime) {}

ModuleExecutor::InvocationResult ModuleExecutor::InvokeOnce(Message& message, ModuleMetrics::ProcessScope* processScope,
                                                            bool joined) {
    Module& module = *m_runtime.m_module;
    try {
        const bool produced = module.InvokeProcess(message);
        m_runtime.m_counters.AddProcessCall();
        return InvocationResult{true, produced};
    } catch (const std::exception& e) {
        // On the source loop the process timer originally ended while the
        // exception unwound, before this catch body ran. End it here before
        // recording the failure to keep that boundary intact.
        if (processScope != nullptr) {
            processScope->End();
        }
        if (joined) {
            LOG_ERROR("Module '{}' threw while processing a joined message: {}", module.GetModuleName(), e.what());
        } else {
            LOG_ERROR("Module '{}' threw while processing: {}", module.GetModuleName(), e.what());
        }
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.AddFailed();
        m_runtime.m_moduleMetrics.RecordFailed();
        RecordExecutionError(e.what());
        module.NotifyError(ErrorCode::FAILURE, e.what());
    } catch (...) {
        if (processScope != nullptr) {
            processScope->End();
        }
        if (joined) {
            LOG_ERROR("Module '{}' threw an unknown exception while processing a joined message.",
                      module.GetModuleName());
        } else {
            LOG_ERROR("Module '{}' threw an unknown exception while processing.", module.GetModuleName());
        }
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.AddFailed();
        m_runtime.m_moduleMetrics.RecordFailed();
        RecordExecutionError("unknown exception");
        module.NotifyError(ErrorCode::FAILURE, "unknown exception");
    }
    return InvocationResult{false, false};
}

bool ModuleExecutor::QueryIdleDeadline(std::chrono::steady_clock::time_point& outDeadline) {
    Module& module = *m_runtime.m_module;
    try {
        return module.GetNextIdleDeadline(outDeadline);
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw in GetNextIdleDeadline: {}", module.GetModuleName(), e.what());
        // Preserve Stats.hpp invariant: failedTotal is a subset of processTotal
        // so SucceededTotal() never sees failedTotal > processTotal on quiesce.
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.AddFailed();
        m_runtime.m_moduleMetrics.RecordFailed();
        RecordExecutionError(e.what());
        module.NotifyError(ErrorCode::FAILURE, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception in GetNextIdleDeadline.", module.GetModuleName());
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.AddFailed();
        m_runtime.m_moduleMetrics.RecordFailed();
        RecordExecutionError("unknown exception");
        module.NotifyError(ErrorCode::FAILURE, "unknown exception");
    }
    m_runtime.m_counters.PublishCounters();
    return false;
}

ModuleExecutor::InvocationResult ModuleExecutor::InvokeIdleTimeoutOnce() {
    Module& module = *m_runtime.m_module;
    try {
        const bool produced = module.InvokeIdleTimeout();
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.PublishCounters();
        return InvocationResult{true, produced};
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw in OnIdleTimeout: {}", module.GetModuleName(), e.what());
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.AddFailed();
        m_runtime.m_moduleMetrics.RecordFailed();
        RecordExecutionError(e.what());
        module.NotifyError(ErrorCode::FAILURE, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception in OnIdleTimeout.", module.GetModuleName());
        m_runtime.m_counters.AddProcessCall();
        m_runtime.m_counters.AddFailed();
        m_runtime.m_moduleMetrics.RecordFailed();
        RecordExecutionError("unknown exception");
        module.NotifyError(ErrorCode::FAILURE, "unknown exception");
    }
    m_runtime.m_counters.PublishCounters();
    return InvocationResult{false, false};
}

void ModuleExecutor::RunLoop() {
    ModuleRuntime& runtime = m_runtime;
    Module& module = *runtime.m_module;
    const bool isSourceModule = runtime.m_inputQueueMap.empty();

    LOG_DEBUG("ModuleRuntime for module '{}' is running. Is source module: {}. Is sync inputs: {}.",
              module.GetModuleName(), isSourceModule, runtime.m_options.syncInputs);

    if (runtime.m_options.syncInputs) {
        assert(!isSourceModule);
        RunJoin();
    } else {
        const std::string moduleName = module.GetModuleName();
        // Both scratch messages live outside the loop: PullMessage() overwrites
        // the input one and a source ignores the empty one, so constructing them
        // per iteration would only zero bytes that the next call replaces.
        Message emptyMessage;
        Message inputMessage;

        while (!StopObserved()) {
            // Queue plumbing sits outside the module calls; a stray exception here
            // must not take the loop thread down.
            try {
                if (isSourceModule) {
                    bool produced = false;
                    {
                        ModuleMetrics::ProcessScope processScope =
                            runtime.m_moduleMetrics.BeginProcess(false, __FILE__, __LINE__);
                        InvocationResult invocation = InvokeOnce(emptyMessage, &processScope);
                        produced = invocation.produced;
                        // Hand the counters to snapshot readers once per iteration.
                        if (invocation.succeeded) {
                            runtime.m_counters.PublishCounters();
                        }
                    }
                    if (!produced) {
                        // An empty invocation either produced nothing to hand over
                        // yet, or it waited for that something and the wait ended
                        // because the run stopped. The first case may be handled
                        // by a source that wants backpressure; the second is busy
                        // waiting already and backpressure there would be a third
                        // wait for nothing.
                        const bool blocked = ConsumeBlockedFlag();
                        if (!blocked) {
                            IdleAfterEmptyOutput();
                        }
                    }
                } else {
                    // Sink or Filter/Transformer Module Loop: one input message,
                    // one invocation.
                    std::chrono::steady_clock::time_point idleDeadline;
                    const bool hasIdleDeadline = QueryIdleDeadline(idleDeadline);
                    bool hasMessage = false;
                    {
                        ModuleMetrics::WaitScope waitScope =
                            runtime.m_moduleMetrics.BeginWait(__FILE__, __LINE__);
                        if (!hasIdleDeadline) {
                            hasMessage = PullMessage(inputMessage, runtime.m_options.inputWait);
                        } else {
                            hasMessage = PullMessageUntil(inputMessage, idleDeadline);
                        }
                    }
                    if (!hasMessage) {
                        if (StopObserved()) {
                            break;
                        }
                        if (hasIdleDeadline) {
                            InvokeIdleTimeoutOnce();
                        }
                        continue;
                    }
                    if (DropPulledMessageIfStopping()) {
                        inputMessage = Message();
                        break;
                    }

                    ModuleMetrics::ProcessScope processScope =
                        runtime.m_moduleMetrics.BeginProcess(true, __FILE__, __LINE__);
                    // InvokeOnce owns the exception/counter/OnError protocol; the
                    // scope stays open until after the failure handling, exactly
                    // as the original stage timer did.
                    InvokeOnce(inputMessage);
                    processScope.End();
                    // A timed-out PullMessage() leaves the scratch untouched; clear
                    // it now so the last payload is not retained until the next
                    // message arrives.
                    inputMessage = Message();
                }
            } catch (const std::exception& e) {
                LOG_ERROR("ModuleRuntime for module '{}' caught an unexpected exception: {}", moduleName, e.what());
            } catch (...) {
                LOG_ERROR("ModuleRuntime for module '{}' caught an unknown unexpected exception.", moduleName);
            }
        }
    }
}

void ModuleExecutor::RunJoin() {
    ModuleRuntime& runtime = m_runtime;
    Module& module = *runtime.m_module;

    struct JoinInput {
        std::string name;
        ViewPtr<MessageQueue> queue;
    };
    struct JoinPart {
        std::size_t input;
        Message message;
    };
    struct JoinGroup {
        uint64_t arrivalMs;
        std::vector<JoinPart> parts;
    };

    std::vector<JoinInput> inputs;
    inputs.reserve(runtime.m_inputQueueMap.size());
    for (const auto& queuePair : runtime.m_inputQueueMap) {
        inputs.push_back(JoinInput{queuePair.first, queuePair.second});
    }
    const std::size_t expectedInputCount = inputs.size();

    // Groups still waiting for inputs, indexed by the full 64-bit message id.
    std::unordered_map<uint64_t, JoinGroup> groups;
    groups.reserve(std::max<std::size_t>(expectedInputCount, 8));

    // Partial joined messages are dropped after this many milliseconds.
    const uint64_t timeoutMs = static_cast<uint64_t>(runtime.m_options.joinTimeout.count());

    while (!StopObserved()) {
        uint64_t currentTimeMs = static_cast<uint64_t>(
            std::chrono::duration_cast<time::Ms>(time::Now().time_since_epoch()).count());
        // A join pass can abandon several groups; OnDropped() is opt-in and the
        // pass reports them as one notification instead of one call per group.
        std::uint64_t joinDroppedThisPass = 0;

        // collect message from all inputs
        for (std::size_t inputIndex = 0; inputIndex < inputs.size(); ++inputIndex) {
            Message message;
            if (!inputs[inputIndex].queue->tryPop(message)) {
                continue;
            }
            const uint64_t messageId = message.GetMetaData().messageId;
            LOG_TRACE("Message with ID: {} received on input edge: {}", messageId, inputs[inputIndex].name);

            auto groupIt = groups.find(messageId);
            if (groupIt == groups.end()) {
                JoinGroup created;
                created.arrivalMs = currentTimeMs; // Keeps the first-seen time.
                created.parts.reserve(expectedInputCount);
                created.parts.push_back(JoinPart{inputIndex, std::move(message)});
                groups.emplace(messageId, std::move(created));
                continue;
            }
            bool replaced = false;
            for (auto& part : groupIt->second.parts) {
                if (part.input == inputIndex) {
                    part.message = std::move(message);
                    replaced = true;
                    break;
                }
            }
            if (!replaced) {
                groupIt->second.parts.push_back(JoinPart{inputIndex, std::move(message)});
            }
        }

        // A stop request or closed inputs mean no new work unit may start.
        if (StopObserved()) {
            runtime.m_counters.PublishCounters();
            break;
        }

        bool stopDuringPass = false;
        for (auto it = groups.begin(); it != groups.end();) {
            if (StopObserved()) {
                stopDuringPass = true;
                break;
            }
            const uint64_t messageId = it->first;
            JoinGroup& group = it->second;
            LOG_TRACE("Checking message with ID: {}", messageId);
            LOG_TRACE("Number of inputs received: {}, Expected inputs: {}, module name: {}", group.parts.size(),
                      expectedInputCount, module.GetModuleName());
            if (group.parts.size() == expectedInputCount) {
                // One joined group is one Message and one invocation.
                std::unordered_map<std::string, Message> joinedParts;
                joinedParts.reserve(expectedInputCount);
                for (auto& part : group.parts) {
                    joinedParts.emplace(inputs[part.input].name, std::move(part.message));
                }
                Message joinedMessage = MakeMessage(std::move(joinedParts));
                InvokeOnce(joinedMessage, nullptr, true);
                it = groups.erase(it);
            } else if (currentTimeMs - group.arrivalMs >= timeoutMs) {
                // A timeout is a high-frequency event under overload: count it,
                // do not log one WARN per message. Every partial in the cache is
                // one joined message that never reaches the module, so it counts
                // as dropped output and join expiry.
                const std::size_t present = group.parts.size();
                runtime.m_counters.AddDropped(present);
                runtime.m_counters.AddJoinExpired(present);
                runtime.m_moduleMetrics.RecordDropped(present);
                runtime.m_moduleMetrics.RecordJoinExpired(present);
                joinDroppedThisPass += present;
                it = groups.erase(it);
            } else {
                ++it;
            }
        }

        if (joinDroppedThisPass > 0 && module.m_dropNoticesEnabled) {
            DropInfo info;
            info.from = module.GetModuleName();
            // No single target edge: the group as a whole was abandoned.
            info.reason = DropReason::kJoinTimeout;
            info.count = joinDroppedThisPass;
            module.NotifyDropped(info);
        }

        if (!stopDuringPass && !StopObserved()) {
            std::chrono::steady_clock::time_point idleDeadline;
            if (QueryIdleDeadline(idleDeadline) &&
                std::chrono::steady_clock::now() >= idleDeadline) {
                InvokeIdleTimeoutOnce();
            }
        }

        // One iteration is one snapshot boundary.
        runtime.m_counters.PublishCounters();
        if (stopDuringPass) {
            break;
        }
    }

    // Stop cleanup: private cached messages are discarded by their owner before
    // the runtime exits. They are counted by message count under droppedTotal and
    // are NOT join expiries; no incomplete group is flushed or processed.
    std::uint64_t cachedMessages = 0;
    for (const auto& entry : groups) {
        cachedMessages += entry.second.parts.size();
    }
    if (cachedMessages > 0) {
        runtime.m_counters.AddDropped(cachedMessages);
        runtime.m_moduleMetrics.RecordDropped(cachedMessages);
    }
    groups.clear();
    runtime.m_counters.PublishCounters();
}

std::size_t ModuleExecutor::OutputRoom() const {
    ModuleRuntime& runtime = m_runtime;
    // Neither drop policy blocks on a full edge: kDropOldest evicts the oldest
    // message, kDropCurrent refuses the new one at the dispatcher. There is no
    // room to wait for, so the pooled runtime must not throttle itself to the
    // edge depth.
    if (runtime.m_context) {
        const QueueFullPolicy policy = runtime.QueueFullPolicyForRun();
        if (policy == QueueFullPolicy::kDropOldest || policy == QueueFullPolicy::kDropCurrent) {
            return std::numeric_limits<std::size_t>::max();
        }
    }
    std::size_t room = std::numeric_limits<std::size_t>::max();
    for (const auto& queue : runtime.m_outputQueues) {
        if (!queue) {
            continue;
        }
        const int edgeCapacity = queue->capacity();
        if (edgeCapacity <= 0) {
            continue;
        }
        const std::size_t size = queue->getSize();
        const std::size_t available = size >= static_cast<std::size_t>(edgeCapacity)
                                          ? 0
                                          : static_cast<std::size_t>(edgeCapacity) - size;
        if (available < room) {
            room = available;
        }
    }
    return room;
}

PoolStepResult ModuleExecutor::RunStep() {
    ModuleRuntime& runtime = m_runtime;
    if (StopObserved()) {
        runtime.MarkExited();
        return PoolStepResult{};
    }
    if (!runtime.m_module) {
        return PoolStepResult{};
    }
    // A join runtime parks on inputs that may never arrive, so it never runs
    // on a shared thread; the pipeline keeps it on its own.
    if (runtime.m_options.syncInputs) {
        return PoolStepResult{};
    }
    // A shared slot amortises the scheduling round over a few invocations; the
    // turn count stays bounded so a busy module hands its slot back promptly.
    bool didWork = false;
    // Room is measured once per call, not once per turn: OutputRoom() walks
    // every output edge and is the single most expensive line in the pooled
    // hot path. Every edge has exactly one producer (this runtime), and one
    // Process() emits at most one logical output, so counting the room down by
    // one per invocation is exact.
    std::size_t room = OutputRoom();
    bool stopDuringStep = false;
    for (int turn = 0; turn < kStepTurns && room > 0; ++turn) {
        if (StopObserved()) {
            stopDuringStep = true;
            break;
        }
        if (runtime.m_inputQueuesFlat.empty()) {
            Message emptyMessage;
            InvocationResult invocation = InvokeOnce(emptyMessage);
            if (!invocation.succeeded) {
                break;
            }
            if (!invocation.produced) {
                break;
            }
            --room;
            didWork = true;
            continue;
        }
        Message inputMessage;
        if (!TryPullMessage(inputMessage)) {
            if (!StopObserved()) {
                std::chrono::steady_clock::time_point idleDeadline;
                if (QueryIdleDeadline(idleDeadline) &&
                    std::chrono::steady_clock::now() >= idleDeadline) {
                    const InvocationResult invocation = InvokeIdleTimeoutOnce();
                    if (invocation.produced) {
                        --room;
                        didWork = true;
                    }
                }
            }
            break;
        }
        if (DropPulledMessageIfStopping()) {
            stopDuringStep = true;
            break;
        }
        InvocationResult invocation = InvokeOnce(inputMessage);
        if (!invocation.succeeded) {
            break;
        }
        --room;
        didWork = true;
    }
    if (didWork) {
        runtime.m_counters.PublishCounters();
    }
    if (stopDuringStep) {
        runtime.MarkExited();
    }
    return PoolStepResult{didWork, room == 0};
}

void ModuleExecutor::ReportBlockedWaitEnded() {
    std::lock_guard<std::mutex> lock(m_blockedMutex);
    m_sourceBlocked = true;
}

bool ModuleExecutor::ConsumeBlockedFlag() {
    std::lock_guard<std::mutex> lock(m_blockedMutex);
    const bool blocked = m_sourceBlocked;
    m_sourceBlocked = false;
    return blocked;
}

bool ModuleExecutor::DropPulledMessageIfStopping() {
    ModuleRuntime& runtime = m_runtime;
    if (!StopObserved()) {
        return false;
    }
    // A message pulled concurrently with Stop() must be accounted as dropped,
    // not started in a new Process() call after stopping was observed.
    runtime.m_counters.AddDropped(1);
    runtime.m_moduleMetrics.RecordDropped(1);
    runtime.m_counters.PublishCounters();
    return true;
}

bool ModuleExecutor::TryPullMessage(Message& out) {
    ModuleRuntime& runtime = m_runtime;
    const std::size_t n = runtime.m_inputQueuesFlat.size();
    if (n == 0) {
        return false;
    }
    if (n == 1) {
        return runtime.m_inputQueuesFlat[0]->tryPop(out);
    }
    for (std::size_t i = 0; i < n; ++i) {
        const std::size_t index = (m_pullCursor + i) % n;
        if (runtime.m_inputQueuesFlat[index]->tryPop(out)) {
            m_pullCursor = (index + 1) % n;
            return true;
        }
    }
    m_pullCursor = (m_pullCursor + 1) % n;
    return false;
}

bool ModuleExecutor::PullMessageUntil(Message& out, const std::chrono::steady_clock::time_point& deadline) {
    if (TryPullMessage(out)) {
        return true;
    }
    ModuleRuntime& runtime = m_runtime;
    const std::size_t n = runtime.m_inputQueuesFlat.size();
    if (n == 0) {
        return false;
    }
    if (n == 1) {
        return runtime.m_inputQueuesFlat[0]->PopUntil(out, deadline);
    }
    while (!StopObserved()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            return false;
        }
        for (std::size_t i = 0; i < n; ++i) {
            if (StopObserved()) {
                return false;
            }
            const auto sliceNow = std::chrono::steady_clock::now();
            if (sliceNow >= deadline) {
                return false;
            }
            const auto oneMsLater = sliceNow + std::chrono::milliseconds(1);
            const auto sliceDeadline = deadline < oneMsLater ? deadline : oneMsLater;
            const std::size_t index = (m_pullCursor + i) % n;
            Message message;
            if (runtime.m_inputQueuesFlat[index]->PopUntil(message, sliceDeadline)) {
                out = std::move(message);
                m_pullCursor = (index + 1) % n;
                return true;
            }
        }
        m_pullCursor = (m_pullCursor + 1) % n;
    }
    return false;
}

bool ModuleExecutor::PullMessage(Message& out, std::chrono::milliseconds timeout) {
    ModuleRuntime& runtime = m_runtime;
    if (TryPullMessage(out)) {
        return true;
    }
    const std::size_t n = runtime.m_inputQueuesFlat.size();
    if (n == 0) {
        return false;
    }
    const auto startTime = time::Now();
    const auto deadline = startTime + timeout;
    while (!StopObserved()) {
        const auto now = time::Now();
        if (now >= deadline) {
            return false;
        }
        if (n == 1) {
            // Single-input stages are the common linear case. Wait out the
            // remaining budget instead of polling in 1 ms slices; queue
            // shutdown wakes this wait immediately on Pipeline::Stop().
            Message message;
            if (runtime.m_inputQueuesFlat[0]->waitAndPopFor(message, deadline - now)) {
                out = std::move(message);
                return true;
            }
            continue;
        }
        // A short wait per input keeps the thread off the CPU while staying
        // responsive to whichever edge produces next.
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t index = (m_pullCursor + i) % n;
            Message message;
            if (runtime.m_inputQueuesFlat[index]->waitAndPopFor(message, std::chrono::milliseconds(1))) {
                out = std::move(message);
                m_pullCursor = (index + 1) % n;
                return true;
            }
        }
    }
    return false;
}

void ModuleExecutor::IdleAfterEmptyOutput() {
    ModuleRuntime& runtime = m_runtime;
    const auto idleBudget = std::chrono::milliseconds(runtime.m_options.sourceIdleMs);
    if (runtime.m_externalProducer) {
        // Pipeline::Push() fills this source's output edges from the caller's
        // thread. The runtime must not touch those queues' producer side: pace
        // by the idle budget instead.
        if (idleBudget.count() > 0) {
            std::this_thread::sleep_for(idleBudget);
        } else {
            std::this_thread::yield();
        }
        return;
    }
    if (runtime.m_outputQueues.empty()) {
        return;
    }
    ViewPtr<MessageQueue> fullEdge;
    for (const auto& queue : runtime.m_outputQueues) {
        const int capacity = queue->capacity();
        if (capacity > 0 && queue->getSize() >= static_cast<std::size_t>(capacity)) {
            fullEdge = queue;
            break;
        }
    }
    if (!fullEdge) {
        if (idleBudget.count() > 0) {
            std::this_thread::sleep_for(idleBudget);
        }
        return;
    }
    if (idleBudget.count() > 0) {
        fullEdge->waitForRoom(idleBudget);
    } else {
        std::this_thread::yield();
    }
}

bool ModuleExecutor::StopObserved() const {
    ModuleRuntime& runtime = m_runtime;
    if (runtime.m_stopFlag.load(std::memory_order_acquire)) {
        return true;
    }
    if (runtime.m_inputQueuesFlat.empty()) {
        return AllOutputsShutdown();
    }
    return AllInputsShutdown();
}

bool ModuleExecutor::AllInputsShutdown() const {
    const ModuleRuntime& runtime = m_runtime;
    if (runtime.m_inputQueuesFlat.empty()) {
        return false;
    }
    for (const auto& queue : runtime.m_inputQueuesFlat) {
        if (queue && !queue->isShutdown()) {
            return false;
        }
    }
    return true;
}

bool ModuleExecutor::AllOutputsShutdown() const {
    const ModuleRuntime& runtime = m_runtime;
    if (runtime.m_outputQueues.empty()) {
        return false;
    }
    for (const auto& queue : runtime.m_outputQueues) {
        if (queue && !queue->isShutdown()) {
            return false;
        }
    }
    return true;
}

void ModuleExecutor::RecordExecutionError(const std::string& message) {
    if (m_runtime.m_context && m_runtime.m_module) {
        m_runtime.m_context->RecordRunError(m_runtime.m_module->GetModuleName(), message);
    }
}

} // namespace nexusflow

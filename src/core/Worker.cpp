#include "Worker.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include "nexusflow/Logging.hpp"
#include "nexusflow/PipelineContext.hpp"
#include "nexusflow/MetricsCollector.hpp"
#include <algorithm>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>

namespace nexusflow { namespace core {

/// Messages (or batches) one StepOnce() turn may move before it hands the
/// slot back. Bounded so a busy module cannot starve its slot mates.
constexpr int kStepTurns = 16;

namespace {

// A profiled loop iteration measures through a timer handle interned once, so
// enabling "profileTimers: true" costs the clock and a registry lock per
// measurement rather than a name copy and a hash. When profiling is off the
// scope holds no timer at all and touches nothing.
class OptionalScopeTimer {
public:
    OptionalScopeTimer(bool enabled, ::nexusflow::profiling::MetricsCollector& registry,
                       ::nexusflow::profiling::MetricsCollector::TimerHandle handle,
                       uint64_t windowMs, const char* file, int line)
        : m_registry(enabled ? &registry : nullptr), m_handle(handle) {
        if (m_registry != nullptr && m_handle != 0) {
            m_registry->StartAverage(
                m_handle, ::nexusflow::profiling::TimerPrintPolicy::EveryMs(windowMs),
                file, line);
        }
    }

    ~OptionalScopeTimer() {
        if (m_registry != nullptr && m_handle != 0) {
            m_registry->EndAverage(m_handle);
        }
    }

    OptionalScopeTimer(const OptionalScopeTimer&) = delete;
    OptionalScopeTimer& operator=(const OptionalScopeTimer&) = delete;

private:
    ::nexusflow::profiling::MetricsCollector* m_registry = nullptr;
    ::nexusflow::profiling::MetricsCollector::TimerHandle m_handle = 0;
};

}  // namespace


Worker::Worker(const std::shared_ptr<Module>& modulePtr, const ViewPtr<Config>& configPtr,
               const std::shared_ptr<PipelineContext>& context) {
    m_modulePtr = modulePtr;
    m_configPtr = configPtr;
    m_context = context;
    m_stopFlag = false;
    if (m_modulePtr) {
        // Back channel for NoteBlockedWait(): the module cannot reach the worker
        // through the public API, and the worker already reaches into the module.
        m_modulePtr->m_worker = this;
        // Resolve the opt-in once: the drop path then reads a bool instead of
        // paying a virtual call per message.
        m_modulePtr->m_dropEventsEnabled = m_modulePtr->HasDropEvents();
    }
    LoadConfig();
}

profiling::MetricsCollector& Worker::Profiler() {
    return m_context ? m_context->Profiler() : ::nexusflow::profiling::MetricsCollector::Instance();
}

Worker::~Worker() {
    // Signal the worker to stop. Joining the thread is ModuleActor's job; this
    // only guarantees the loop is asked to exit before the Worker is freed.
    LOG_TRACE("Destroying worker for module: {}", m_modulePtr->GetModuleName());
    if (IsRunning()) {
        LOG_WARN("Worker for module '{}' is still running when destroyed, requesting stop.", m_modulePtr->GetModuleName());
        Stop();
    }
}

ErrorCode Worker::ValidateStart() const {
    if (!m_configError.empty()) {
        LOG_ERROR("{}", m_configError);
        return ErrorCode::FAILURE;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode Worker::Start() {
    const ErrorCode validation = ValidateStart();
    if (validation != ErrorCode::SUCCESS) {
        return validation;
    }
    m_stopFlag.store(false);
    if (!m_modulePtr) {
        return ErrorCode::SUCCESS;
    }
    // Queued outputs are handed to the dispatcher only when Process() returns,
    // so a run that ended mid-call left them in the module. They would be
    // broadcast in the middle of the next run, to a pipeline that may already
    // be somewhere else entirely.
    m_modulePtr->DiscardPendingOutputs();
    return ErrorCode::SUCCESS;
}

bool Worker::IsRunning() const {
    std::lock_guard<std::mutex> lock(m_loopMutex);
    return !m_loopExited;
}

void Worker::IdleAfterEmptyOutput() {
    const auto idleBudget = std::chrono::milliseconds(m_sourceIdleMs);
    if (m_externalProducer) {
        // Pipeline::Push() fills this source's output edges from the caller's
        // thread. The worker must not touch those queues' producer side:
        // waitForRoom() shares the adaptive spin budget and the producer-waiting
        // flag with the real producer, so calling it here is a data race on the
        // budget and can swallow a wake-up. Pace by the idle budget instead; the
        // input wait inside Process() wakes this worker when work arrives.
        if (idleBudget.count() > 0) {
            std::this_thread::sleep_for(idleBudget);
        } else {
            std::this_thread::yield();
        }
        return;
    }
    if (m_outputQueues.empty()) {
        // Nothing to watch: no edge of ours can be full, and the next invocation
        // is the only thing that can tell us otherwise. Come back immediately;
        // a source that keeps producing nothing and has no output is idle by
        // definition, and Module::Process() is the place that decides its pace.
        return;
    }
    ViewPtr<MessageQueue> fullEdge;
    for (const auto& queue : m_outputQueues) {
        // capacity() <= 0 means unbounded, and an unbounded edge is never full.
        const int capacity = queue->capacity();
        if (capacity > 0 && queue->getSize() >= static_cast<std::size_t>(capacity)) {
            fullEdge = queue;
            break;
        }
    }
    if (!fullEdge) {
        // Every edge we write to has room. That is the normal shape of a source
        // whose module is waiting on its own device: the empty turn already cost
        // the module a real wait, so come back at once and let its wait set the
        // pace. A module that returns instantly with nothing (no device to wait
        // on) has to be paced by the configured budget instead, or the loop would
        // spin at full speed.
        if (idleBudget.count() > 0) {
            std::this_thread::sleep_for(idleBudget);
        }
        return;
    }
    if (idleBudget.count() > 0) {
        // A source's backpressure is its full output edge. Waiting on that edge
        // wakes this thread the moment the consumer takes an item -- the same
        // mechanism a producer inside push() uses -- so it does not add a fixed
        // millisecond of latency to every refill.
        fullEdge->waitForRoom(idleBudget);
    } else {
        // sourceIdleMs == 0 means "never sleep", which only makes sense for a
        // module that paces itself; still yield the CPU so the consumer can run.
        std::this_thread::yield();
    }
}

void Worker::LoadConfig() {
    if (!m_modulePtr) {
        return;
    }
    const std::string moduleName = m_modulePtr->GetModuleName();

    // The framework no longer collects batches: one message per Process call.
    // The old batch knobs must not be silently ignored by a pipeline that still
    // configures them, so Start() refuses the run with a migration hint.
    const auto& configMap = m_configPtr->GetConfigMap();
    if (configMap.find("maxBatchSize") != configMap.end() || configMap.find("batchTimeoutMs") != configMap.end()) {
        m_configError = "Module '" + moduleName +
                        "' still configures maxBatchSize/batchTimeoutMs, which this version no longer supports: "
                        "one message is processed per Process() call. Express a business batch as a payload "
                        "message instead.";
    }

    int joinTimeoutMs = m_configPtr->GetValueOrDefault<int>("joinTimeoutMs", -1);
    if (joinTimeoutMs < 0) {
        // v1.0 compatibility: this key was named "fusionTimeoutMs" before the
        // fusion -> join rename. Keep reading the old spelling for one release.
        joinTimeoutMs = m_configPtr->GetValueOrDefault<int>(
            "fusionTimeoutMs", static_cast<int>(m_joinTimeout.count()));
    }
    if (joinTimeoutMs < 0) {
        joinTimeoutMs = 0;
    }
    m_joinTimeout = std::chrono::milliseconds(joinTimeoutMs);

    int sourceIdleMs = m_configPtr->GetValueOrDefault<int>("sourceIdleMs", m_sourceIdleMs);
    if (sourceIdleMs < 0) {
        sourceIdleMs = 0;
    }
    m_sourceIdleMs = sourceIdleMs;

    m_syncInputs = m_configPtr->GetValueOrDefault<bool>("syncInputs", m_syncInputs);
    m_profileTimers = m_configPtr->GetValueOrDefault<bool>("profileTimers", m_profileTimers);

    // Timer labels are built once here instead of on every loop iteration.
    m_processTimerName = "Worker.Process." + moduleName;
    m_waitTimerName = "Worker.Wait." + moduleName;
    // Interning resolves each label to a handle once, so a profiled iteration
    // only touches the clock and the aggregate, never the name.
    if (m_profileTimers) {
        m_processTimer = Profiler().Intern(m_processTimerName);
        m_waitTimer = Profiler().Intern(m_waitTimerName);
    }
}

ErrorCode Worker::Stop() {
    // Idempotent by design: the pipeline and the owning ModuleActor can both
    // request a stop (for example from ~Pipeline after an explicit Stop).
    LOG_TRACE("Stopping worker for module: {}", m_modulePtr->GetModuleName());
    m_stopFlag.store(true);
    return ErrorCode::SUCCESS;
}

void Worker::WorkLoop() {
    LOG_DEBUG("Worker for module '{}' started", m_modulePtr->GetModuleName());

    // Route this worker's records to the pipeline's sink when it installed one;
    // the thread-local override keeps the hot macro path free of plumbing.
    if (m_context && m_context->HasOwnSink()) {
        ::nexusflow::log::detail::SetThreadSink(m_context->GetSink());
    }

    bool isSourceModule = m_inputQueueMap.empty(); // Check if this is a source module.

    LOG_DEBUG("Worker for module '{}' is running. Is source module: {}. Is sync inputs: {}.", m_modulePtr->GetModuleName(),
              isSourceModule, m_syncInputs);

    if (m_syncInputs) {
        assert(!isSourceModule);
        RunJoin(); // Run the join module.
    } else {
        // Per-module timing splits each loop iteration into the time spent
        // waiting for work and the time spent processing it. The difference
        // tells a starved stage (waiting on upstream) from a bottleneck stage
        // (busy), which is what pipeline-level throughput tuning needs.
        // Labels carry the driven module so the profile reads
        // "Worker.Wait.<Module>" / "Worker.Process.<Module>".
        const std::string moduleName = m_modulePtr->GetModuleName();
        // A source module never blocks on an input queue. When an invocation
        // produced no output, yield briefly instead of spinning a core at 100%.
        //
        // Both scratch messages live outside the loop: PullMessage() overwrites
        // the input one and a source ignores the empty one, so constructing them
        // per iteration would only zero 64 bytes that the next call replaces.
        // The input scratch is cleared after every invocation so an idle stage
        // does not pin the previous payload while it waits for the next message.
        Message emptyMessage;
        Message inputMessage;

        while (!m_stopFlag.load()) {
            // Queue plumbing sits outside the module calls; a stray exception here
            // must not take the worker thread (and with it the process) down.
            try {
                if (isSourceModule) {
                    // Source Module Loop
                    bool produced = false;
                    try {
                        OptionalScopeTimer processTimer(m_profileTimers, Profiler(), m_processTimer, 5000,
                                                        __FILE__, __LINE__);
                        produced = m_modulePtr->ProcessTimed(emptyMessage);
                        if (produced) {
                            AddProcessed(1);
                        }
                        // Hand the counters to snapshot readers once per iteration.
                        PublishCounters();
                    } catch (const std::exception& e) {
                        LOG_ERROR("Module '{}' threw while processing: {}", moduleName, e.what());
                        AddFailed();
                        m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
                    } catch (...) {
                        LOG_ERROR("Module '{}' threw an unknown exception while processing.", moduleName);
                        AddFailed();
                        m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
                    }
                    if (!produced) {
                        // An empty invocation either produced nothing to hand over
                        // yet, or it waited for that something and the wait ended
                        // because the run stopped. The first case may be handled
                        // by a source that wants backpressure; the second is busy
                        // waiting already, and backpressure there would be a third
                        // wait for nothing.
                        bool blocked = false;
                        {
                            std::lock_guard<std::mutex> lock(m_blockedMutex);
                            blocked = m_sourceBlocked;
                            m_sourceBlocked = false;
                        }
                        if (!blocked) {
                            IdleAfterEmptyOutput();
                        }
                    }
                } else {
                    // Sink or Filter/Transformer Module Loop: one input message,
                    // one invocation. There is no framework batched call.
                    bool hasMessage = false;
                    {
                        OptionalScopeTimer waitTimer(m_profileTimers, Profiler(), m_waitTimer, 5000,
                                                     __FILE__, __LINE__);
                        hasMessage = PullMessage(inputMessage, m_inputWait);
                    }
                    if (!hasMessage) continue;
                    // An Abort may have set the stop mode while this worker was
                    // parked in the pull; do not start a new Process after it. A
                    // graceful Stop still processes the message it already pulled
                    // (that is finishing the current work). The message an abort
                    // drops was taken from the edge but not processed, so charge it
                    // to this module's droppedTotal.
                    if (m_stopMode.load(std::memory_order_relaxed) == static_cast<int>(StopMode::kAbort)) {
                        AddDropped(1);
                        PublishCounters();
                        break;
                    }

                    if (m_profileTimers) {
                        Profiler().StartAverage(m_processTimer,
                                                ::nexusflow::profiling::TimerPrintPolicy::EveryMs(5000),
                                                __FILE__, __LINE__);
                        Profiler().IncrementAverage(m_processTimer, 1);
                    }
                    try {
                        m_modulePtr->ProcessTimed(inputMessage);
                        AddProcessed(1);
                    } catch (const std::exception& e) {
                        LOG_ERROR("Module '{}' threw while processing: {}", moduleName, e.what());
                        AddFailed();
                        m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
                    } catch (...) {
                        LOG_ERROR("Module '{}' threw an unknown exception while processing.", moduleName);
                        AddFailed();
                        m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
                    }
                    if (m_profileTimers) {
                        Profiler().EndAverage(m_processTimer);
                    }
                    // A timed-out PullMessage() leaves the scratch untouched; clear
                    // it now so the last payload is not retained until the next
                    // message arrives.
                    inputMessage = Message();
                }
            } catch (const std::exception& e) {
                LOG_ERROR("Worker for module '{}' caught an unexpected exception: {}", moduleName, e.what());
            } catch (...) {
                LOG_ERROR("Worker for module '{}' caught an unknown unexpected exception.", moduleName);
            }
        }
    }

    // One final callback on the worker thread. Stop() joins before it closes the
    // outputs, so a tail message staged by OnStop(kNormal) still reaches a live edge.
    RunFinalCallback();

    ::nexusflow::log::detail::ResetThreadSink();
    // The loop is done writing, so a snapshot taken while we join still sees
    // every message this run recorded.
    PublishCounters();
    // Published last: a joiner that sees this true also sees everything above.
    {
        std::lock_guard<std::mutex> lock(m_loopMutex);
        m_loopExited = true;
    }
    LOG_DEBUG("Worker for module '{}' finished.", m_modulePtr->GetModuleName());
}

void Worker::RunFinalCallback() {
    if (!m_modulePtr) {
        return;
    }
    const StopMode mode = static_cast<StopMode>(m_stopMode.load(std::memory_order_relaxed));
    if (mode == StopMode::kNone) {
        return;
    }
    // One opt-in for the whole callback: a module that does not declare stop
    // work is never called, whether the run ended normally or was aborted.
    if (!m_modulePtr->HasStopWork()) {
        return;
    }
    try {
        m_modulePtr->RunOnStop(mode);
    } catch (const std::exception& e) {
        LOG_ERROR("Module '{}' threw from its OnStop callback: {}", m_modulePtr->GetModuleName(), e.what());
        AddFailed();
        m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
    } catch (...) {
        LOG_ERROR("Module '{}' threw an unknown exception from its OnStop callback.", m_modulePtr->GetModuleName());
        AddFailed();
        m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
    }
}

void Worker::RunJoin() {
    // TODO: 如何优化呢，现在只有单Batch, 并且需要测试下内存占用.

    // Key: message id, value: map of source module name and message.
    // Keyed by the full 64-bit message id (this used to be int and truncated it).
    std::unordered_map<uint64_t, std::unordered_map<std::string, Message>> messageCache;
    // First-seen time per message id, in steady-clock milliseconds. Keep this
    // clock separate from any application wall-clock value carried in the payload.
    std::unordered_map<uint64_t, uint64_t> cacheArrivalMs;
    const std::size_t expectedInputCount = m_inputQueueMap.size(); // Expected number of inputs.

    // Partial joined messages are dropped after this many milliseconds.
    const uint64_t timeoutMs = static_cast<uint64_t>(m_joinTimeout.count());

    // One message id is in flight per input at most, so the cache stays close to
    // this size; reserving keeps the per-message inserts off the rehash path.
    messageCache.reserve(std::max<std::size_t>(expectedInputCount, 8));
    cacheArrivalMs.reserve(std::max<std::size_t>(expectedInputCount, 8));

    while (!m_stopFlag.load()) {
        uint64_t currentTimeMs = static_cast<uint64_t>(
            std::chrono::duration_cast<time::Ms>(time::Now().time_since_epoch()).count());
        // A join pass can abandon several groups; OnDropped() is opt-in and the
        // pass reports them as one notification instead of one call per group.
        std::uint64_t joinDroppedThisPass = 0;

        // collect message from all inputs
        for (auto& queuePair : m_inputQueueMap) {
            auto& queue = queuePair.second;

            Message message;
            if (queue->tryPop(message)) {
                auto messageMeta = message.GetMetaData();
                auto messageId = messageMeta.messageId;
                // Group by the *input edge*, not by the message's sourceName. The
                // framework never stamps sourceName -- Message's constructor
                // defaults it to an empty string and the dispatcher does not touch
                // it -- so two inputs carrying the same message id both landed
                // under "" and the group could only ever hold one entry. It never
                // reached expectedInputCount, so every such group was dropped
                // silently at the join timeout (60 s by default).
                const std::string& inputEdge = queuePair.first;
                cacheArrivalMs.emplace(messageId, currentTimeMs); // Keeps the first-seen time.
                messageCache[messageId][inputEdge] = message;
                LOG_TRACE("Message with ID: {} received on input edge: {}", messageId, inputEdge);
            }
        }

        // check message is already in cache
        for (auto it = messageCache.begin(); it != messageCache.end();) {
            auto messageId = it->first;
            auto& messageMap = it->second;

            LOG_TRACE("Checking message with ID: {}", messageId);
            LOG_TRACE("Number of inputs received: {}, Expected inputs: {}, module name: {}", messageMap.size(), expectedInputCount,
                      m_modulePtr->GetModuleName());
            if (messageMap.size() == expectedInputCount) {
                // One joined group is one Message and one invocation.
                Message joinedMessage = MakeMessage(std::move(messageMap));
                try {
                    m_modulePtr->ProcessTimed(joinedMessage);
                    AddProcessed(1);
                } catch (const std::exception& e) {
                    LOG_ERROR("Module '{}' threw while processing a joined message: {}",
                              m_modulePtr->GetModuleName(), e.what());
                    AddFailed();
                    m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
                } catch (...) {
                    LOG_ERROR("Module '{}' threw an unknown exception while processing a joined message.",
                              m_modulePtr->GetModuleName());
                    AddFailed();
                    m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
                }
                cacheArrivalMs.erase(messageId);
                it = messageCache.erase(it); // remove the message from cache
            } else {
                const auto arrivalIt = cacheArrivalMs.find(messageId);
                const bool joinTimedOut = arrivalIt != cacheArrivalMs.end() && currentTimeMs - arrivalIt->second >= timeoutMs;
                // A drain only means "stop waiting for inputs that cannot arrive".
                // As long as this stage reads from an open input it keeps converting
                // them, so the decision to forward an incomplete join group belongs
                // to the iteration that sees every input closed, not to every
                // iteration while draining. Deciding earlier counts the missing side
                // as dropped on each pass and leaves the producer's messages unread
                // for the whole stop timeout.
                bool nextIterationPlanned = false;
                for (auto& queuePair : m_inputQueueMap) {
                    if (!queuePair.second->isShutdown()) {
                        nextIterationPlanned = true;
                        break;
                    }
                }
                // An abort that upgraded this drain discards the group instead of
                // forwarding it: Abort() must not call Process() on a partial join.
                // The group stays cached and the exit path below drops it.
                const bool drainGaveUp =
                    m_drainRequested.load() && !nextIterationPlanned && !IsAbortRequested();
                const bool timedOut = joinTimedOut || drainGaveUp;
                if (timedOut) {
                    if (drainGaveUp && !joinTimedOut) {
                        LOG_DEBUG("Drain requested; forwarding incomplete message {} without waiting for the missing inputs",
                                  messageId);
                        // Count the members before the move: a moved-from map is
                        // empty, so reading its size afterwards would report every
                        // input as missing instead of only the absent ones.
                        const std::size_t present = messageMap.size();
                        Message joinedMessage = MakeMessage(std::move(messageMap));
                        const std::size_t missing = expectedInputCount > present ? expectedInputCount - present : 0;
                        try {
                            m_modulePtr->ProcessTimed(joinedMessage);
                            AddProcessed(1);
                        } catch (const std::exception& e) {
                            LOG_ERROR("Module '{}' threw while processing a partially joined batch: {}",
                                      m_modulePtr->GetModuleName(), e.what());
                            AddFailed();
                            m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
                        } catch (...) {
                            LOG_ERROR("Module '{}' threw an unknown exception while processing a partially joined batch.",
                                      m_modulePtr->GetModuleName());
                            AddFailed();
                            m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
                        }
                        AddDropped(missing);
                        AddJoinExpired(missing);
                        joinDroppedThisPass += missing;
                    } else {
                        // A timeout is a high-frequency event under overload: count
                        // it, do not log one WARN per message (a log flood would
                        // itself throttle the loop). Every partial in the cache is
                        // one joined message that never reaches the module, so it
                        // counts as dropped output.
                        AddDropped(messageMap.size());
                        AddJoinExpired(messageMap.size());
                        joinDroppedThisPass += messageMap.size();
                    }
                    cacheArrivalMs.erase(arrivalIt);
                    it = messageCache.erase(it);
                } else {
                    ++it;
                }
            }
        }

        if (joinDroppedThisPass > 0 && m_modulePtr->m_dropEventsEnabled) {
            DropInfo info;
            info.from = m_modulePtr->GetModuleName();
            // No single target edge: the group as a whole was abandoned.
            info.reason = DropReason::kJoinTimeout;
            info.count = joinDroppedThisPass;
            m_modulePtr->NotifyDropped(info);
        }

#if 0
        // Print the current state of the message cache.
        LOG_TRACE("Message cache state:");
        for (auto& pair : messageCache) {
            LOG_TRACE("Message ID: {}", pair.first);
            for (auto& innerPair : pair.second) {
                LOG_TRACE("Source module: {}", innerPair.first);
            }
        }
#endif

        // One iteration is one snapshot boundary. RunJoin() reaches here
        // once per pass whatever happened inside it, including the paths that
        // only drop or only forward, so readers see every recorded number.
        PublishCounters();
    }

    // The loop returns as soon as the stop flag is set, which can happen before
    // the pass that would have seen every input closed. A normal drain must not
    // lose a cached incomplete group just because the worker was between passes
    // at that moment, so flush whatever is left here. A plain stop leaves the
    // cache alone: only a drain forwards partial groups.
    if (m_drainRequested.load() || IsAbortRequested()) {
        // A drain that was upgraded to an abort discards the cached groups
        // instead of forwarding them: Abort() must not call Process() on a
        // partial join. They are still charged to this module, because they were
        // popped from an edge and will never be processed.
        const bool forwardPartials = !IsAbortRequested();
        std::uint64_t joinDroppedAtExit = 0;
        for (auto it = messageCache.begin(); it != messageCache.end();) {
            auto& messageMap = it->second;
            const std::size_t present = messageMap.size();
            const std::size_t missing = expectedInputCount > present ? expectedInputCount - present : 0;
            if (forwardPartials) {
                Message joinedMessage = MakeMessage(std::move(messageMap));
                try {
                    m_modulePtr->ProcessTimed(joinedMessage);
                    AddProcessed(1);
                } catch (const std::exception& e) {
                    LOG_ERROR("Module '{}' threw while processing a partially joined batch: {}",
                              m_modulePtr->GetModuleName(), e.what());
                    AddFailed();
                    m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
                } catch (...) {
                    LOG_ERROR("Module '{}' threw an unknown exception while processing a partially joined batch.",
                              m_modulePtr->GetModuleName());
                    AddFailed();
                    m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
                }
                AddDropped(missing);
                AddJoinExpired(missing);
                joinDroppedAtExit += missing;
            } else {
                // Aborted: nothing expired, the group was discarded. Only the
                // messages it actually held are charged, and they are not
                // join-expired because no timeout decided anything here.
                AddDropped(present);
                joinDroppedAtExit += present;
            }
            it = messageCache.erase(it);
        }
        cacheArrivalMs.clear();
        if (joinDroppedAtExit > 0 && m_modulePtr->m_dropEventsEnabled) {
            DropInfo info;
            info.from = m_modulePtr->GetModuleName();
            // No single target edge: the group as a whole was abandoned. The
            // reason has to match what actually happened: a graceful drain
            // abandoned the group because its missing input can no longer
            // arrive, an abort discarded it without any timeout.
            info.reason = forwardPartials ? DropReason::kJoinTimeout : DropReason::kAborted;
            info.count = joinDroppedAtExit;
            m_modulePtr->NotifyDropped(info);
        }
        PublishCounters();
    }
}

std::size_t Worker::OutputRoom() const {
    // Neither drop policy blocks on a full edge: kDropOldest evicts the oldest
    // message, kDropCurrent refuses the new one at the dispatcher. There is no room to
    // wait for, so the pooled worker must not throttle itself to the edge depth.
    if (m_context) {
        const QueueFullPolicy policy = m_context->GetQueueFullPolicy();
        if (policy == QueueFullPolicy::kDropOldest || policy == QueueFullPolicy::kDropCurrent) {
            return std::numeric_limits<std::size_t>::max();
        }
    }
    std::size_t room = std::numeric_limits<std::size_t>::max();
    for (const auto& queue : m_outputQueues) {
        if (!queue) {
            continue;
        }
        const int edgeCapacity = queue->capacity();
        if (edgeCapacity <= 0) {
            // Unbounded edge: it never back-pressures.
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

bool Worker::OutputsHaveRoom() const {
    if (m_context) {
        const QueueFullPolicy policy = m_context->GetQueueFullPolicy();
        if (policy == QueueFullPolicy::kDropOldest || policy == QueueFullPolicy::kDropCurrent) {
            return true;    // a full edge evicts or refuses instead of blocking, see OutputRoom()
        }
    }
    for (const auto& queue : m_outputQueues) {
        if (!queue) {
            continue;
        }
        const int edgeCapacity = queue->capacity();
        if (edgeCapacity > 0 && queue->getSize() >= static_cast<std::size_t>(edgeCapacity)) {
            return false;
        }
    }
    return true;
}

bool Worker::StepOnce() {
    if (m_stopFlag.load(std::memory_order_relaxed)) {
        MarkExited();
        return false;
    }
    if (!m_modulePtr) {
        return false;
    }
    // A join worker parks on inputs that may never arrive, so it never runs
    // on a shared thread; ModuleActor keeps it on its own.
    if (m_syncInputs) {
        return false;
    }
    // A shared slot amortises the scheduling round over a few invocations; the
    // turn count stays bounded so a busy module hands its slot back promptly.
    // Each turn is exactly one message and one Process() call.
    bool didWork = false;
    // Room is measured once per call, not once per turn: OutputRoom() walks
    // every output edge and is the single most expensive line in the pooled
    // hot path. Every edge has exactly one producer (this worker), and one
    // Process() emits at most one logical output, so counting the room down by
    // one per invocation is exact.
    std::size_t room = OutputRoom();
    for (int turn = 0; turn < kStepTurns && room > 0; ++turn) {
        if (m_inputQueueMap.empty()) {
            Message emptyMessage;
            bool produced = false;
            try {
                produced = m_modulePtr->ProcessTimed(emptyMessage);
                if (produced) {
                    AddProcessed(1);
                }
            } catch (const std::exception& e) {
                LOG_ERROR("Module '{}' threw while processing: {}", m_modulePtr->GetModuleName(), e.what());
                AddFailed();
                m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
                break;
            } catch (...) {
                LOG_ERROR("Module '{}' threw an unknown exception while processing.", m_modulePtr->GetModuleName());
                AddFailed();
                m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
                break;
            }
            if (!produced) {
                break;
            }
            --room;
            didWork = true;
            continue;
        }
        Message inputMessage;
        if (!TryPullMessage(inputMessage)) {
            break;
        }
        try {
            m_modulePtr->ProcessTimed(inputMessage);
            AddProcessed(1);
        } catch (const std::exception& e) {
            LOG_ERROR("Module '{}' threw while processing: {}", m_modulePtr->GetModuleName(), e.what());
            AddFailed();
            m_modulePtr->NotifyError(ErrorCode::FAILURE, e.what());
            break;
        } catch (...) {
            LOG_ERROR("Module '{}' threw an unknown exception while processing.", m_modulePtr->GetModuleName());
            AddFailed();
            m_modulePtr->NotifyError(ErrorCode::FAILURE, "unknown exception");
            break;
        }
        --room;
        didWork = true;
    }
    // Remembered for the pool loop: it used to re-scan every edge after the
    // turn loop to decide whether the slot was blocked, duplicating the scan
    // StepOnce had already paid for.
    m_outputsBlocked = (room == 0);
    if (didWork) {
        PublishCounters();
    }
    return didWork;
}

void Worker::MarkExited() {
    std::lock_guard<std::mutex> lock(m_loopMutex);
    m_loopExited = true;
}

bool Worker::TryPullMessage(Message& out) {
    // Start at the rotating cursor and wrap, so successive pulls serve different
    // inputs instead of always draining the first one before touching the rest.
    const std::size_t n = m_inputQueuesFlat.size();
    if (n == 0) {
        return false;
    }
    // The overwhelmingly common case in a linear pipeline is exactly one input
    // edge. Bypass the modulo scan: n==1 means cursor is always 0, so the scan
    // was one redundant modulo, one branch, and an extra increment of cursor
    // every single message.
    if (n == 1) {
        return m_inputQueuesFlat[0]->tryPop(out);
    }
    for (std::size_t i = 0; i < n; ++i) {
        const std::size_t index = (m_pullCursor + i) % n;
        if (m_inputQueuesFlat[index]->tryPop(out)) {
            m_pullCursor = (index + 1) % n;
            return true;
        }
    }
    m_pullCursor = (m_pullCursor + 1) % n;
    return false;
}

bool Worker::PullMessage(Message& out, std::chrono::milliseconds timeout) {
    if (TryPullMessage(out)) {
        return true;
    }
    const std::size_t n = m_inputQueuesFlat.size();
    if (n == 0) {
        return false;
    }
    const auto startTime = time::Now();
    while (!m_stopFlag.load()) {
        // Every input edge is closed, so nothing can arrive again: a stage with
        // nothing left to receive returns immediately instead of idling out the
        // whole wait.
        if (AllInputsShutdown()) {
            return false;
        }
        if (time::Now() - startTime >= timeout) {
            return false;
        }
        // A short wait per input keeps the thread off the CPU while staying
        // responsive to whichever edge produces next.
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t index = (m_pullCursor + i) % n;
            Message message;
            if (m_inputQueuesFlat[index]->waitAndPopFor(message, std::chrono::milliseconds(1))) {
                out = std::move(message);
                m_pullCursor = (index + 1) % n;
                return true;
            }
        }
    }
    return false;
}

}} // namespace nexusflow::core

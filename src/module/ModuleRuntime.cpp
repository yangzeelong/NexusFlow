#include "ModuleRuntime.hpp"

#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include "nexusflow/Logging.hpp"
#include "nexusflow/PipelineContext.hpp"
#include "nexusflow/MetricsCollector.hpp"
#include "nexusflow/QueueFullPolicy.hpp"
#include "core/ThreadPool.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nexusflow {

/// Messages one RunStep() turn may move before it hands the slot back.
/// Bounded so a busy module cannot starve its slot mates.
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

/**
 * @brief Bytes of the UTF-8 sequence that starts at `index`.
 * @details Returns 1 for an ASCII byte, for a malformed lead byte and for a
 * sequence the string cuts short, so the caller always advances and a corrupt
 * name can never loop forever. A truncated or invalid sequence therefore
 * consumes one byte and becomes one '_'.
 */
std::size_t Utf8SequenceLength(const std::string& text, std::size_t index) {
    const unsigned char lead = static_cast<unsigned char>(text[index]);
    if (lead < 0x80U) {
        return 1;
    }
    std::size_t length = 1;
    if ((lead & 0xE0U) == 0xC0U) {
        length = 2;
    } else if ((lead & 0xF0U) == 0xE0U) {
        length = 3;
    } else if ((lead & 0xF8U) == 0xF0U) {
        length = 4;
    } else {
        return 1;  // A continuation byte or an invalid lead byte on its own.
    }
    if (index + length > text.size()) {
        return 1;
    }
    for (std::size_t offset = 1; offset < length; ++offset) {
        if ((static_cast<unsigned char>(text[index + offset]) & 0xC0U) != 0x80U) {
            return 1;
        }
    }
    return length;
}

}  // namespace

ModuleRuntime::ModuleRuntime(const std::shared_ptr<Module>& module, const Config& config,
                             const std::shared_ptr<PipelineContext>& context)
    : m_module(module),
      m_config(std::make_unique<Config>(config)),
      m_context(context) {
    m_stopFlag.store(false);
    if (m_module) {
        m_module->AttachContext(context);
        // Back channel for NoteBlockedWait(): the module cannot reach the runtime
        // through the public API, and the runtime already reaches into the module.
        m_module->m_runtime = this;
        // Resolve the opt-in once: the drop path then reads a bool instead of
        // paying a virtual call per message.
        m_module->m_dropEventsEnabled = m_module->HasDropEvents();
    }

    m_dispatcher = std::make_shared<dispatcher::Dispatcher>();
    if (m_module) {
        m_module->SetDispatcher(m_dispatcher);
    }

    LoadConfig();
}

ModuleRuntime::~ModuleRuntime() {
    // RAII safety net: this runtime owns a joinable std::thread. Destroying it
    // without Stop() would call std::terminate from ~std::thread, which is
    // exactly what happens when a Pipeline is dropped while running.
    //
    // The destructor waits rather than detaching: a detached loop would keep
    // touching this module (and its queues) after the owner is gone, and a hang
    // here is attributable to the module that caused it rather than looking like
    // a framework deadlock.
    LOG_TRACE("Destroying runtime for module: {}", m_module ? m_module->GetModuleName() : std::string("<null>"));
    if (m_workThread.joinable()) {
        LOG_WARN("ModuleRuntime '{}' destroyed while its worker thread was still running; stopping it.",
                 GetModuleName());
        Stop();
    }
}

void ModuleRuntime::AddInputQueue(const std::string& name, ViewPtr<MessageQueue> queue) {
    if (m_inputQueueMap.find(name) != m_inputQueueMap.end()) {
        LOG_ERROR("Input queue with name {} already exists", name);
        throw std::invalid_argument("Input queue with name " + name + " already exists");
    }
    m_inputQueueMap[name] = std::move(queue);
    m_inputQueuesFlat.push_back(m_inputQueueMap[name]);
}

void ModuleRuntime::AddOutputQueue(const std::string& name, ViewPtr<MessageQueue> queue) {
    m_dispatcher->AddSubscriber(name, queue);
}

ErrorCode ModuleRuntime::Init() {
    const ErrorCode code = m_module->Init();
    if (code == ErrorCode::SUCCESS) {
        m_deinitialized = false;
    }
    return code;
}

ErrorCode ModuleRuntime::DeInit() {
    if (m_deinitialized) {
        return ErrorCode::SUCCESS;
    }
    const ErrorCode code = m_module->DeInit();
    if (code == ErrorCode::SUCCESS) {
        m_deinitialized = true;
    }
    return code;
}

ErrorCode ModuleRuntime::ValidateStart() const {
    if (m_workThread.joinable() || m_poolStarted) {
        LOG_WARN("ModuleRuntime '{}' is already started.", GetModuleName());
        return ErrorCode::FAILED_ALREADY_START;
    }
    // A run whose loop has not returned yet must not be started again: two loops
    // over the same runtime state would interleave in one thread-local pipeline.
    if (IsWorkerRunning()) {
        LOG_ERROR("Module '{}' cannot start again while its previous worker loop is still running.", GetModuleName());
        return ErrorCode::FAILED_ALREADY_START;
    }
    if (!m_configError.empty()) {
        LOG_ERROR("{}", m_configError);
        return ErrorCode::FAILURE;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode ModuleRuntime::Start() {
    const ErrorCode validation = ValidateStart();
    if (validation != ErrorCode::SUCCESS) {
        return validation;
    }
    if (!m_module) {
        return ErrorCode::SUCCESS;
    }
    // A source cannot be slowed down by an input queue, so it parks on the edges
    // it fills instead (see IdleAfterEmptyOutput).
    SetOutputQueues(GetOutputQueues());
    // A passive source is fed by Pipeline::Push() from the caller's thread, not
    // by this runtime, so its output edges must keep blocking.
    SetExternalProducer(m_module->IsPassiveSource());

    m_stopFlag.store(false);
    // Queued outputs are handed to the dispatcher only when Process() returns,
    // so a run that ended mid-call left them in the module. They would be
    // broadcast in the middle of the next run, to a pipeline that may already be
    // somewhere else entirely.
    m_module->DiscardPendingOutputs();
    PrepareForStart();

    // The drop policy lives on the pipeline context so one switch covers every
    // module; the dispatcher is the place where a blocked push would happen.
    if (m_dispatcher) {
        m_dispatcher->SetQueueFullPolicy(m_context ? m_context->GetQueueFullPolicy() : QueueFullPolicy::kBlock);
    }
    // Sharing a thread only works for a runtime that returns after one unit of
    // work. A join runtime waits for a whole group, so it keeps its own thread.
    if (m_pool && !HasJoinInputs()) {
        m_pool->AddWorker(shared_from_this());
        m_poolStarted = true;
        return ErrorCode::SUCCESS;
    }
    m_workThread = std::thread([this]() { RunLoop(); });

    return ErrorCode::SUCCESS;
}

ErrorCode ModuleRuntime::Stop() {
    if (!m_workThread.joinable() && !m_poolStarted) {
        LOG_TRACE("ModuleRuntime '{}' is already stopped.", GetModuleName());
        return ErrorCode::SUCCESS;
    }
    const auto stopStart = time::Now();
    m_stopFlag.store(true, std::memory_order_release);
    ErrorCode result = ErrorCode::SUCCESS;
    if (m_poolStarted) {
        if (m_pool && m_pool->IsStarted()) {
            // The pool thread finishes the step it is in and then publishes the
            // exit; wait synchronously for that, never join the pool's thread.
            WaitUntilExited();
        } else {
            // The pool never started (a failed Start() rollback), so nothing
            // else will ever publish the exit. Mark it exited and publish that
            // state so the wait is satisfied and the next Start() can run.
            MarkExited();
            WaitUntilExited();
        }
        m_poolStarted = false;
    } else {
        try {
            m_workThread.join();
        } catch (const std::system_error& e) {
            LOG_ERROR("ModuleRuntime '{}' failed to join its worker thread: {}", GetModuleName(), e.what());
            result = ErrorCode::FAILED_TO_STOP_WORKER;
        }
    }
    const std::uint64_t exitLoopMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - stopStart).count());
    m_lastExitLoopMs.store(exitLoopMs, std::memory_order_relaxed);
    return result;
}

profiling::MetricsCollector& ModuleRuntime::Profiler() {
    return m_context ? m_context->Profiler() : ::nexusflow::profiling::MetricsCollector::Instance();
}

bool ModuleRuntime::IsWorkerRunning() const {
    std::lock_guard<std::mutex> lock(m_loopMutex);
    return !m_loopExited;
}

void ModuleRuntime::PrepareForStart() {
    m_stopFlag.store(false);
    {
        std::lock_guard<std::mutex> lock(m_loopMutex);
        m_loopExited = false;
    }
}

void ModuleRuntime::PublishExit() {
    std::lock_guard<std::mutex> lock(m_loopMutex);
    if (!m_loopExited) {
        m_loopExited = true;
        m_loopCv.notify_all();
    }
}

void ModuleRuntime::WaitUntilExited() {
    std::unique_lock<std::mutex> lock(m_loopMutex);
    m_loopCv.wait(lock, [this] { return m_loopExited; });
}

void ModuleRuntime::MarkExited() { PublishExit(); }

void ModuleRuntime::IdleAfterEmptyOutput() {
    const auto idleBudget = std::chrono::milliseconds(m_sourceIdleMs);
    if (m_externalProducer) {
        // Pipeline::Push() fills this source's output edges from the caller's
        // thread. The runtime must not touch those queues' producer side:
        // waitForRoom() shares the adaptive spin budget and the producer-waiting
        // flag with the real producer, so calling it here is a data race on the
        // budget and can swallow a wake-up. Pace by the idle budget instead; the
        // input wait inside Process() wakes this loop when work arrives.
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

std::string ModuleRuntime::NormalizeProfilingLabel(const std::string& moduleName) {
    std::string label;
    label.reserve(moduleName.size() + 1U);
    std::size_t index = 0;
    while (index < moduleName.size()) {
        const unsigned char value = static_cast<unsigned char>(moduleName[index]);
        if (value < 0x80U) {
            if (value >= 'a' && value <= 'z') {
                label.push_back(static_cast<char>(value - 'a' + 'A'));
            } else if ((value >= 'A' && value <= 'Z') || (value >= '0' && value <= '9') || value == '_') {
                label.push_back(static_cast<char>(value));
            } else {
                label.push_back('_');
            }
            ++index;
            continue;
        }
        // One non-ASCII code point becomes exactly one '_'. Replacing per byte
        // would give a multibyte character several underscores, which both
        // breaks the one-character-one-underscore rule and lets a name collide
        // with a literal run of underscores.
        label.push_back('_');
        index += Utf8SequenceLength(moduleName, index);
    }
    // An identifier may not start with a digit, and the timer suffix goes after
    // the name, so the leading character has to be fixed here.
    if (!label.empty() && label[0] >= '0' && label[0] <= '9') {
        label.insert(label.begin(), '_');
    }
    return label;
}

void ModuleRuntime::LoadConfig() {
    if (!m_module) {
        return;
    }
    const std::string moduleName = m_module->GetModuleName();

    // The framework no longer collects batches: one message per Process call.
    // The old batch knobs must not be silently ignored by a pipeline that still
    // configures them, so Start() refuses the run with a migration hint.
    const auto& configMap = m_config->GetConfigMap();
    if (configMap.find("maxBatchSize") != configMap.end() || configMap.find("batchTimeoutMs") != configMap.end()) {
        m_configError = "Module '" + moduleName +
                        "' still configures maxBatchSize/batchTimeoutMs, which this version no longer supports: "
                        "one message is processed per Process() call. Express a business batch as a payload "
                        "message instead.";
    }

    int joinTimeoutMs = m_config->GetValueOrDefault<int>("joinTimeoutMs", -1);
    if (joinTimeoutMs < 0) {
        // v1.0 compatibility: this key was named "fusionTimeoutMs" before the
        // fusion -> join rename. Keep reading the old spelling for one release.
        joinTimeoutMs = m_config->GetValueOrDefault<int>(
            "fusionTimeoutMs", static_cast<int>(m_joinTimeout.count()));
    }
    if (joinTimeoutMs < 0) {
        joinTimeoutMs = 0;
    }
    m_joinTimeout = std::chrono::milliseconds(joinTimeoutMs);

    int sourceIdleMs = m_config->GetValueOrDefault<int>("sourceIdleMs", m_sourceIdleMs);
    if (sourceIdleMs < 0) {
        sourceIdleMs = 0;
    }
    m_sourceIdleMs = sourceIdleMs;

    m_syncInputs = m_config->GetValueOrDefault<bool>("syncInputs", m_syncInputs);
    m_profileTimers = m_config->GetValueOrDefault<bool>("profileTimers", m_profileTimers);

    // Interning resolves each label to a handle once, so a profiled iteration
    // only touches the clock and the aggregate, never the name. The label is
    // module-first and normalized; Pipeline::Init() rejects two profiled modules
    // whose labels collide, because they would write into one aggregate.
    if (m_profileTimers) {
        const std::string labelName = NormalizeProfilingLabel(moduleName);
        m_processLabel = labelName + "_PROCESS";
        m_waitLabel = labelName + "_WAIT";
        m_processTimer = Profiler().Intern(m_processLabel);
        m_waitTimer = Profiler().Intern(m_waitLabel);
    }
}

void ModuleRuntime::RecordExecutionError(const std::string& message) {
    if (m_context && m_module) {
        m_context->RecordRunError(m_module->GetModuleName(), message);
    }
}

void ModuleRuntime::RunLoop() {
    LOG_DEBUG("ModuleRuntime for module '{}' started", m_module->GetModuleName());

    // Route this runtime's records to the pipeline's sink when it installed one;
    // the thread-local override keeps the hot macro path free of plumbing.
    if (m_context && m_context->HasOwnSink()) {
        ::nexusflow::log::detail::SetThreadSink(m_context->GetSink());
    }

    bool isSourceModule = m_inputQueueMap.empty(); // Check if this is a source module.

    LOG_DEBUG("ModuleRuntime for module '{}' is running. Is source module: {}. Is sync inputs: {}.",
              m_module->GetModuleName(), isSourceModule, m_syncInputs);

    if (m_syncInputs) {
        assert(!isSourceModule);
        RunJoin(); // Run the join module.
    } else {
        // Per-module timing splits each loop iteration into the time spent
        // waiting for work and the time spent processing it. The difference
        // tells a starved stage (waiting on upstream) from a bottleneck stage
        // (busy), which is what pipeline-level throughput tuning needs.
        // Labels carry the driven module so the profile reads
        // "<MODULE>_WAIT" / "<MODULE>_PROCESS".
        const std::string moduleName = m_module->GetModuleName();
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

        while (!StopObserved()) {
            // Queue plumbing sits outside the module calls; a stray exception here
            // must not take the loop thread (and with it the process) down.
            try {
                if (isSourceModule) {
                    // Source Module Loop
                    bool produced = false;
                    try {
                        OptionalScopeTimer processTimer(m_profileTimers, Profiler(), m_processTimer, 5000,
                                                        __FILE__, __LINE__);
                        produced = m_module->ProcessTimed(emptyMessage);
                        // One invocation is one Process call, output or not.
                        AddProcessCall();
                        // Hand the counters to snapshot readers once per iteration.
                        PublishCounters();
                    } catch (const std::exception& e) {
                        LOG_ERROR("Module '{}' threw while processing: {}", moduleName, e.what());
                        AddProcessCall();
                        AddFailed();
                        RecordExecutionError(e.what());
                        m_module->NotifyError(ErrorCode::FAILURE, e.what());
                    } catch (...) {
                        LOG_ERROR("Module '{}' threw an unknown exception while processing.", moduleName);
                        AddProcessCall();
                        AddFailed();
                        RecordExecutionError("unknown exception");
                        m_module->NotifyError(ErrorCode::FAILURE, "unknown exception");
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
                    if (!hasMessage) {
                        if (StopObserved()) {
                            break;
                        }
                        continue;
                    }
                    if (DropPulledMessageIfStopping()) {
                        inputMessage = Message();
                        break;
                    }

                    if (m_profileTimers) {
                        Profiler().StartAverage(m_processTimer,
                                                ::nexusflow::profiling::TimerPrintPolicy::EveryMs(5000),
                                                __FILE__, __LINE__);
                        Profiler().IncrementAverage(m_processTimer, 1);
                    }
                    try {
                        m_module->ProcessTimed(inputMessage);
                        AddProcessCall();
                    } catch (const std::exception& e) {
                        LOG_ERROR("Module '{}' threw while processing: {}", moduleName, e.what());
                        AddProcessCall();
                        AddFailed();
                        RecordExecutionError(e.what());
                        m_module->NotifyError(ErrorCode::FAILURE, e.what());
                    } catch (...) {
                        LOG_ERROR("Module '{}' threw an unknown exception while processing.", moduleName);
                        AddProcessCall();
                        AddFailed();
                        RecordExecutionError("unknown exception");
                        m_module->NotifyError(ErrorCode::FAILURE, "unknown exception");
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
                LOG_ERROR("ModuleRuntime for module '{}' caught an unexpected exception: {}", moduleName, e.what());
            } catch (...) {
                LOG_ERROR("ModuleRuntime for module '{}' caught an unknown unexpected exception.", moduleName);
            }
        }
    }

    ::nexusflow::log::detail::ResetThreadSink();
    // The loop is done writing, so a snapshot taken while we join still sees
    // every message this run recorded.
    PublishCounters();
    // Published last: a waiter that sees this true also sees everything above.
    PublishExit();
    LOG_DEBUG("ModuleRuntime for module '{}' finished.", m_module->GetModuleName());
}

void ModuleRuntime::RunJoin() {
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
    inputs.reserve(m_inputQueueMap.size());
    for (const auto& queuePair : m_inputQueueMap) {
        inputs.push_back(JoinInput{queuePair.first, queuePair.second});
    }
    const std::size_t expectedInputCount = inputs.size(); // Expected number of inputs.

    // Groups still waiting for inputs, indexed by the full 64-bit message id:
    // lookup and erase stay O(1) under a partial-group backlog. Each group's
    // parts grow with the inputs actually received instead of reserving a full
    // input slot row per partial group; the payload map is built on completion.
    std::unordered_map<uint64_t, JoinGroup> groups;
    groups.reserve(std::max<std::size_t>(expectedInputCount, 8));

    // Partial joined messages are dropped after this many milliseconds.
    const uint64_t timeoutMs = static_cast<uint64_t>(m_joinTimeout.count());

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

        // A stop request or closed inputs mean no new work unit may start: leave
        // the cache for the stop cleanup below instead of invoking Process().
        if (StopObserved()) {
            PublishCounters();
            break;
        }

        // check message is already in cache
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
                      expectedInputCount, m_module->GetModuleName());
            if (group.parts.size() == expectedInputCount) {
                // One joined group is one Message and one invocation. The public
                // payload shape stays: input edge name -> Message.
                std::unordered_map<std::string, Message> joinedParts;
                joinedParts.reserve(expectedInputCount);
                for (auto& part : group.parts) {
                    joinedParts.emplace(inputs[part.input].name, std::move(part.message));
                }
                Message joinedMessage = MakeMessage(std::move(joinedParts));
                try {
                    m_module->ProcessTimed(joinedMessage);
                    AddProcessCall();
                } catch (const std::exception& e) {
                    LOG_ERROR("Module '{}' threw while processing a joined message: {}",
                              m_module->GetModuleName(), e.what());
                    AddProcessCall();
                    AddFailed();
                    RecordExecutionError(e.what());
                    m_module->NotifyError(ErrorCode::FAILURE, e.what());
                } catch (...) {
                    LOG_ERROR("Module '{}' threw an unknown exception while processing a joined message.",
                              m_module->GetModuleName());
                    AddProcessCall();
                    AddFailed();
                    RecordExecutionError("unknown exception");
                    m_module->NotifyError(ErrorCode::FAILURE, "unknown exception");
                }
                it = groups.erase(it);
            } else if (currentTimeMs - group.arrivalMs >= timeoutMs) {
                // A timeout is a high-frequency event under overload: count it,
                // do not log one WARN per message. Every partial in the cache is
                // one joined message that never reaches the module, so it counts
                // as dropped output and join expiry.
                const std::size_t present = group.parts.size();
                AddDropped(present);
                AddJoinExpired(present);
                joinDroppedThisPass += present;
                it = groups.erase(it);
            } else {
                ++it;
            }
        }

        if (joinDroppedThisPass > 0 && m_module->m_dropEventsEnabled) {
            DropInfo info;
            info.from = m_module->GetModuleName();
            // No single target edge: the group as a whole was abandoned.
            info.reason = DropReason::kJoinTimeout;
            info.count = joinDroppedThisPass;
            m_module->NotifyDropped(info);
        }

        // One iteration is one snapshot boundary. RunJoin() reaches here
        // once per pass whatever happened inside it, including the paths that
        // only drop or only forward, so readers see every recorded number.
        PublishCounters();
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
        AddDropped(cachedMessages);
    }
    groups.clear();
    PublishCounters();
}

std::size_t ModuleRuntime::OutputRoom() const {
    // Neither drop policy blocks on a full edge: kDropOldest evicts the oldest
    // message, kDropCurrent refuses the new one at the dispatcher. There is no room to
    // wait for, so the pooled runtime must not throttle itself to the edge depth.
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

bool ModuleRuntime::RunStep() {
    if (StopObserved()) {
        MarkExited();
        return false;
    }
    if (!m_module) {
        return false;
    }
    // A join runtime parks on inputs that may never arrive, so it never runs
    // on a shared thread; the pipeline keeps it on its own.
    if (m_syncInputs) {
        return false;
    }
    // A shared slot amortises the scheduling round over a few invocations; the
    // turn count stays bounded so a busy module hands its slot back promptly.
    // Each turn is exactly one message and one Process() call.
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
        if (m_inputQueuesFlat.empty()) {
            Message emptyMessage;
            bool produced = false;
            try {
                produced = m_module->ProcessTimed(emptyMessage);
                AddProcessCall();
            } catch (const std::exception& e) {
                LOG_ERROR("Module '{}' threw while processing: {}", m_module->GetModuleName(), e.what());
                AddProcessCall();
                AddFailed();
                RecordExecutionError(e.what());
                m_module->NotifyError(ErrorCode::FAILURE, e.what());
                break;
            } catch (...) {
                LOG_ERROR("Module '{}' threw an unknown exception while processing.", m_module->GetModuleName());
                AddProcessCall();
                AddFailed();
                RecordExecutionError("unknown exception");
                m_module->NotifyError(ErrorCode::FAILURE, "unknown exception");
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
        if (DropPulledMessageIfStopping()) {
            stopDuringStep = true;
            break;
        }
        try {
            m_module->ProcessTimed(inputMessage);
            AddProcessCall();
        } catch (const std::exception& e) {
            LOG_ERROR("Module '{}' threw while processing: {}", m_module->GetModuleName(), e.what());
            AddProcessCall();
            AddFailed();
            RecordExecutionError(e.what());
            m_module->NotifyError(ErrorCode::FAILURE, e.what());
            break;
        } catch (...) {
            LOG_ERROR("Module '{}' threw an unknown exception while processing.", m_module->GetModuleName());
            AddProcessCall();
            AddFailed();
            RecordExecutionError("unknown exception");
            m_module->NotifyError(ErrorCode::FAILURE, "unknown exception");
            break;
        }
        --room;
        didWork = true;
    }
    // Remembered for the pool loop: it used to re-scan every edge after the
    // turn loop to decide whether the slot was blocked, duplicating the scan
    // RunStep had already paid for.
    m_outputsBlocked = (room == 0);
    if (didWork) {
        PublishCounters();
    }
    if (stopDuringStep) {
        MarkExited();
    }
    return didWork;
}

bool ModuleRuntime::DropPulledMessageIfStopping() {
    if (!StopObserved()) {
        return false;
    }
    // A message pulled concurrently with Stop() must be accounted as dropped,
    // not started in a new Process() call after stopping was observed. This is
    // a re-check only; no Process gate, lock, or extra state is added.
    AddDropped(1);
    PublishCounters();
    return true;
}

bool ModuleRuntime::TryPullMessage(Message& out) {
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

bool ModuleRuntime::PullMessage(Message& out, std::chrono::milliseconds timeout) {
    if (TryPullMessage(out)) {
        return true;
    }
    const std::size_t n = m_inputQueuesFlat.size();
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
            if (m_inputQueuesFlat[0]->waitAndPopFor(message, deadline - now)) {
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
            if (m_inputQueuesFlat[index]->waitAndPopFor(message, std::chrono::milliseconds(1))) {
                out = std::move(message);
                m_pullCursor = (index + 1) % n;
                return true;
            }
        }
    }
    return false;
}

} // namespace nexusflow

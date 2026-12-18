#include "ModuleRuntime.hpp"

#include "core/ThreadPool.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Logging.hpp"
#include "nexusflow/PipelineContext.hpp"
#include "nexusflow/QueueFullPolicy.hpp"
#include "nexusflow/common/Timer.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <system_error>
#include <utility>
#include <vector>

namespace nexusflow {

ModuleRuntime::ModuleRuntime(const std::shared_ptr<Module>& module, const Config& config,
                             const std::shared_ptr<PipelineContext>& context)
    : m_module(module), m_context(context), m_executor(*this) {
    m_stopFlag.store(false);
    if (m_module) {
        m_module->AttachContext(context);
        // Back channel for ReportBlockedWaitEnded(): the module cannot reach the
        // runtime through the public API, and the runtime already reaches into
        // the module.
        m_module->m_runtime = this;
        // Resolve the opt-in once: the drop path then reads a bool instead of
        // paying a virtual call per message.
        m_module->m_dropNoticesEnabled = m_module->HasDropEvents();
    }

    m_dispatcher = std::make_shared<dispatcher::Dispatcher>();
    if (m_module) {
        m_module->SetDispatcher(m_dispatcher);
        m_options = ModuleRunOptions::Load(config, m_module->GetModuleName());
        m_moduleMetrics.Init(m_module->GetModuleName(), m_options.moduleMetrics, MetricsRegistry());
    }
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
    if (m_module && m_module->m_runtime == this) {
        // A user may keep a shared_ptr to the module after the pipeline is
        // de-initialized. Detach every back-pointer owned by this runtime so a
        // later Broadcast()/SendTo()/ReportBlockedWaitEnded() degrades safely
        // instead of touching a destroyed runtime or freed edge queues.
        // The guard matters when an old runtime is released late (for example a
        // SnapshotView still holds it) after the same Module has already been
        // attached to a new runtime: the old destructor must not clear the new
        // pipeline's bindings.
        m_module->m_runtime = nullptr;
        m_module->SetDispatcher(nullptr);
        m_module->AttachContext(nullptr);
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
        return ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE;
    }
    // A run whose loop has not returned yet must not be started again: two loops
    // over the same runtime state would interleave in one thread-local pipeline.
    if (IsWorkerRunning()) {
        LOG_ERROR("Module '{}' cannot start again while its previous worker loop is still running.", GetModuleName());
        return ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE;
    }
    if (!m_options.configError.empty()) {
        LOG_ERROR("{}", m_options.configError);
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
    // by this runtime, so its output edges must keep blocking. Pipeline::Start()
    // freezes this before any worker starts; a standalone runtime evaluates it
    // here once if no freeze happened.
    if (!m_passiveSourceFrozen) {
        FreezePassiveSource();
    }
    SetExternalProducer(FrozenPassiveSource());

    m_stopFlag.store(false);
    // Queued outputs are handed to the dispatcher only when Process() returns,
    // so a run that ended mid-call left them in the module. They would be
    // broadcast in the middle of the next run, to a pipeline that may already be
    // somewhere else entirely.
    m_module->ResetInterruptedInvocation();
    PrepareForStart();

    // The drop policy lives on the pipeline context so one switch covers every
    // module; Pipeline::Start() freezes it once for the whole pipeline, and a
    // standalone runtime evaluates it here once if no freeze happened.
    if (!m_queueFullPolicyFrozen) {
        FreezeQueueFullPolicy(m_context ? m_context->GetQueueFullPolicy() : QueueFullPolicy::kBlock);
    }
    if (m_dispatcher) {
        m_dispatcher->SetQueueFullPolicy(m_queueFullPolicy);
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
        UnfreezePassiveSource();
        UnfreezeQueueFullPolicy();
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
    if (result == ErrorCode::SUCCESS) {
        UnfreezePassiveSource();
        UnfreezeQueueFullPolicy();
    }
    const std::uint64_t exitLoopMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - stopStart).count());
    m_lastExitLoopMs.store(exitLoopMs, std::memory_order_relaxed);
    return result;
}

void ModuleRuntime::RunLoop() {
    LOG_DEBUG("ModuleRuntime for module '{}' started", m_module->GetModuleName());

    // Route this runtime's records to the pipeline's sink when it installed one;
    // the thread-local override keeps the hot macro path free of plumbing.
    if (m_context && m_context->HasOwnSink()) {
        ::nexusflow::log::detail::SetThreadSink(m_context->GetSink());
    }

    m_executor.RunLoop();

    ::nexusflow::log::detail::ResetThreadSink();
    // The loop is done writing, so a snapshot taken while we join still sees
    // every message this run recorded.
    m_counters.PublishCounters();
    // Published last: a waiter that sees this true also sees everything above.
    PublishExit();
    LOG_DEBUG("ModuleRuntime for module '{}' finished.", m_module->GetModuleName());
}

PoolStepResult ModuleRuntime::RunStep() {
    return m_executor.RunStep();
}

Metrics& ModuleRuntime::MetricsRegistry() {
    return m_context ? m_context->GetMetrics() : Metrics::Instance();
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

std::string ModuleRuntime::NormalizeMetricsLabel(const std::string& moduleName) {
    return ModuleMetrics::NormalizeLabel(moduleName);
}

} // namespace nexusflow

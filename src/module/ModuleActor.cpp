#include "ModuleActor.hpp"
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/QueueFullPolicy.hpp>
#include "nexusflow/ErrorCode.hpp"
#include <memory>

namespace nexusflow {

ModuleActor::ModuleActor(const std::shared_ptr<Module>& module, const Config& config,
                         const std::shared_ptr<PipelineContext>& context) {
    m_config = std::make_unique<Config>(config);

    ViewPtr<Config> configView{m_config.get()};

    m_module = module;
    m_module->AttachContext(context);
    m_worker = std::make_shared<core::Worker>(m_module, configView, context);

    ViewPtr<Module> moduleView{m_module.get()};
    m_dispatcher = std::make_shared<dispatcher::Dispatcher>(configView);

    m_module->SetDispatcher(m_dispatcher);
}

ModuleActor::~ModuleActor() {
    // RAII safety net: ModuleActor owns a joinable std::thread. Destroying it
    // without Stop() would call std::terminate from ~std::thread, which is
    // exactly what happens when a Pipeline is dropped while running.
    //
    // The destructor waits rather than detaching: a detached worker would keep
    // touching this module (and its queues) after the owner is gone, and a hang
    // here is attributable to the module that caused it rather than looking like
    // a framework deadlock.
    if (m_workThread.joinable()) {
        LOG_WARN("ModuleActor '{}' destroyed while its worker thread was still running; stopping it.", GetModuleName());
        Stop();
    }
}

ErrorCode ModuleActor::Init() {
    const ErrorCode code = m_module->Init();
    if (code == ErrorCode::SUCCESS) {
        m_deinitialized = false;
    }
    return code;
}

ErrorCode ModuleActor::DeInit() {
    if (m_deinitialized) {
        return ErrorCode::SUCCESS;
    }
    const ErrorCode code = m_module->DeInit();
    if (code == ErrorCode::SUCCESS) {
        m_deinitialized = true;
    }
    return code;
}

ErrorCode ModuleActor::ValidateStart(bool pooled) const {
    (void)pooled;
    if (m_workThread.joinable() || m_poolStarted) {
        LOG_WARN("ModuleActor '{}' is already started.", GetModuleName());
        return ErrorCode::FAILED_ALREADY_START;
    }
    // A run whose worker loop has not returned yet must not be started again:
    // two loops over the same worker state would interleave in one thread-local
    // pipeline.
    if (m_worker && m_worker->IsRunning()) {
        LOG_ERROR("Module '{}' cannot start again while its previous worker loop is still running.", GetModuleName());
        return ErrorCode::FAILED_ALREADY_START;
    }
    return m_worker->ValidateStart();
}

ErrorCode ModuleActor::Start() {
    const ErrorCode validation = ValidateStart(m_pool != nullptr);
    if (validation != ErrorCode::SUCCESS) {
        return validation;
    }
    if (m_worker) {
        // A source cannot be slowed down by an input queue, so it parks on the
        // edges it fills instead (see core::Worker::IdleAfterEmptyOutput).
        m_worker->SetOutputQueues(GetOutputQueues());
        // A passive source is fed by Pipeline::Push() from the caller's thread,
        // not by this worker, so its output edges must keep blocking.
        if (m_module) {
            m_worker->SetExternalProducer(m_module->IsPassiveSource());
        }
    }
    const ErrorCode workerCode = m_worker->Start();
    if (workerCode != ErrorCode::SUCCESS) {
        LOG_ERROR("ModuleActor '{}' failed to start its worker.", GetModuleName());
        return workerCode;
    }
    m_worker->PrepareForStart();
    // The drop policy lives on the pipeline context so one switch covers every
    // module; the dispatcher is the place where a blocked push would happen.
    if (m_dispatcher) {
        const auto context = m_module ? m_module->GetContext() : nullptr;
        m_dispatcher->SetQueueFullPolicy(context ? context->GetQueueFullPolicy()
                                                : QueueFullPolicy::kBlock);
    }
    // Sharing a thread only works for a worker that returns after one unit of
    // work. A join worker waits for a whole group, so it keeps its own thread.
    if (m_pool && m_worker && !m_worker->HasJoinInputs()) {
        m_pool->AddWorker(m_worker);
        m_poolStarted = true;
        return ErrorCode::SUCCESS;
    }
    m_workThread = std::thread([this]() { m_worker->WorkLoop(); });

    return ErrorCode::SUCCESS;
}

ErrorCode ModuleActor::Stop() {
    if (!m_workThread.joinable() && !m_poolStarted) {
        LOG_TRACE("ModuleActor '{}' is already stopped.", GetModuleName());
        return ErrorCode::SUCCESS;
    }
    const auto stopStart = time::Now();
    if (m_worker) {
        m_worker->Stop();
    }
    ErrorCode result = ErrorCode::SUCCESS;
    if (m_poolStarted) {
        if (m_pool && m_pool->IsStarted()) {
            // The pool thread finishes the step it is in and then publishes the
            // exit; wait synchronously for that, never join the pool's thread.
            m_worker->WaitUntilExited();
        } else {
            // The pool never started (a failed Start() rollback), so nothing
            // else will ever publish the exit. Mark it exited and publish that
            // state so the wait is satisfied and the next Start() can run.
            m_worker->MarkExited();
            m_worker->WaitUntilExited();
        }
        m_poolStarted = false;
    } else {
        try {
            m_workThread.join();
        } catch (const std::system_error& e) {
            LOG_ERROR("ModuleActor '{}' failed to join its worker thread: {}", GetModuleName(), e.what());
            result = ErrorCode::FAILED_TO_STOP_WORKER;
        }
    }
    const std::uint64_t exitLoopMs =
        static_cast<std::uint64_t>(std::chrono::duration_cast<time::Ms>(time::Now() - stopStart).count());
    m_lastExitLoopMs.store(exitLoopMs, std::memory_order_relaxed);
    return result;
}

} // namespace nexusflow

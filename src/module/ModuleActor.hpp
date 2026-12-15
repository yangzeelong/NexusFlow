#ifndef NEXUSFLOW_MODULE_ACTOR_HPP
#define NEXUSFLOW_MODULE_ACTOR_HPP

#include "core/ThreadPool.hpp"
#include "core/Worker.hpp"
#include "dispatcher/Dispatcher.hpp"
#include "nexusflow/ErrorCode.hpp"
#include <nexusflow/Module.hpp>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

namespace nexusflow {

class ModuleActor {
public:
    ModuleActor(const std::shared_ptr<Module>& module, const Config& config,
                const std::shared_ptr<PipelineContext>& context = nullptr);

    ~ModuleActor();

    void AddInputQueue(const std::string& name, ViewPtr<MessageQueue> queue) { m_worker->AddQueue(name, queue); }

    void AddOutputQueue(const std::string& name, ViewPtr<MessageQueue> queue) { m_dispatcher->AddSubscriber(name, queue); }

    std::shared_ptr<Module>& GetModule() { return m_module; };

    std::string GetModuleName() const { return m_module->GetModuleName(); }

    std::uint64_t ProcessedCount() const { return m_worker ? m_worker->ProcessedCount() : 0; }

    /// Messages this module lost: its dispatcher could not push them downstream
    /// plus whatever the worker itself dropped (e.g. join timeouts).
    std::uint64_t DroppedCount() const {
        const std::uint64_t dispatcherDrops = m_dispatcher ? m_dispatcher->DroppedCount() : 0;
        // Work discarded by the drop policy never reached a queue, but it is
        // lost work all the same and belongs in the same total.
        const std::uint64_t policyDrops = m_dispatcher ? m_dispatcher->PolicyDroppedCount() : 0;
        const std::uint64_t workerDrops = m_worker ? m_worker->DroppedCount() : 0;
        return dispatcherDrops + policyDrops + workerDrops;
    }

    /// Subset of DroppedCount() that expired in the join group instead of
    /// being refused by a queue.
    std::uint64_t JoinExpiredCount() const { return m_worker ? m_worker->JoinExpiredCount() : 0; }

    /// Invocations that threw, counted per call, not per message: the three totals
    /// are not a per-message conservation identity (see Stats.hpp ModuleSnapshot).
    std::uint64_t FailedCount() const { return m_worker ? m_worker->FailedCount() : 0; }

    ErrorCode Init();

    ErrorCode DeInit();

    ErrorCode Start();

    /// Preflight used by Pipeline before starting any module or attaching a pool.
    ErrorCode ValidateStart(bool pooled) const;

    /**
     * @brief Requests the stop of the worker and synchronously waits for the
     *        worker loop to exit. In independent-thread mode this joins the
     *        actor's own thread; in ThreadPool mode it waits for the worker's
     *        exit state without joining a thread it does not own.
     */
    ErrorCode Stop();

    /**
     * @brief Hands the next Start() to a shared pool instead of a private
     *        thread. Pass nullptr to go back to one thread per module.
     * @details The pool must already be attached when Start() runs: it is
     * told about the worker there, and it is started by the pipeline once
     * every actor has been started. Join workers ignore the pool.
     */
    void AttachThreadPool(core::ThreadPool* pool) { m_pool = pool; }

    /**
     * @brief Closes the edges this module feeds, see Dispatcher::ShutdownOutputs().
     */
    void ShutdownOutputs() {
        if (m_dispatcher) {
            m_dispatcher->ShutdownOutputs();
        }
    }

    /**
     * @brief Whether this actor's worker was started (and is therefore joinable).
     */
    bool IsStarted() const { return m_workThread.joinable() || m_poolStarted; }

    /**
     * @brief Whether the worker of a previous run is still executing.
     * @details A joined worker reports false, which is the state
     * Pipeline::Start() requires before it reopens the edges.
     */
    bool IsWorkerRunning() const { return m_worker && m_worker->IsRunning(); }

    /// Whether this actor's worker drives the loop of a source module.
    bool IsSource() const { return m_worker && m_worker->IsSource(); }

    /**
     * @brief Returns the edges this module writes to.
     */
    std::vector<ViewPtr<MessageQueue>> GetOutputQueues() const {
        if (!m_dispatcher) {
            return std::vector<ViewPtr<MessageQueue>>();
        }
        return m_dispatcher->GetOutputQueues();
    }

    /// Milliseconds the most recent stop spent waiting for this module's worker
    /// loop to return once it had been asked to.
    std::uint64_t LastExitLoopMs() const { return m_lastExitLoopMs.load(std::memory_order_relaxed); }

    /// @brief Forgets the previous stop's timing, so a snapshot taken during the
    /// next run does not report how the previous one ended.
    void ResetStopTiming() {
        m_lastExitLoopMs.store(0, std::memory_order_relaxed);
    }

private:
    std::shared_ptr<core::Worker>& GetWorker() { return m_worker; }
    std::shared_ptr<dispatcher::Dispatcher>& GetDispatcher() { return m_dispatcher; }

    std::shared_ptr<Module> m_module;
    std::shared_ptr<core::Worker> m_worker;
    std::shared_ptr<dispatcher::Dispatcher> m_dispatcher;
    std::unique_ptr<Config> m_config;

    std::thread m_workThread;
    /// Non-null while this actor's worker is hosted by a shared pool.
    core::ThreadPool* m_pool = nullptr;
    /// True between Start() and Stop() while the worker runs on that pool.
    bool m_poolStarted = false;

    /// True when Module::DeInit completed since the last successful Init.
    bool m_deinitialized = false;

    std::atomic<std::uint64_t> m_lastExitLoopMs{0};
};
} // namespace nexusflow

#endif
#include <nexusflow/PipelineContext.hpp>

#include <utility>

namespace nexusflow {

PipelineContext::PipelineContext(std::string name) : m_name(std::move(name)) {}

PipelineContext::~PipelineContext() = default;

const std::string& PipelineContext::GetName() const { return m_name; }

PipelineContext& PipelineContext::SetSink(std::shared_ptr<log::LogSink> sink) {
    std::lock_guard<std::mutex> lock(m_sinkMutex);
    m_sink = std::move(sink);
    return *this;
}

std::shared_ptr<log::LogSink> PipelineContext::GetSink() const {
    std::lock_guard<std::mutex> lock(m_sinkMutex);
    return m_sink;
}

bool PipelineContext::HasOwnSink() const {
    std::lock_guard<std::mutex> lock(m_sinkMutex);
    return static_cast<bool>(m_sink);
}

void PipelineContext::ResetRunError() {
    std::lock_guard<std::mutex> lock(m_runErrorMutex);
    m_runErrorCode = ErrorCode::SUCCESS;
    m_runErrorMessage.clear();
}

void PipelineContext::RecordRunError(const std::string& moduleName, const std::string& message) {
    std::lock_guard<std::mutex> lock(m_runErrorMutex);
    if (m_runErrorCode != ErrorCode::SUCCESS) {
        // Keep the first failure of the run: later failures may be knock-on effects.
        return;
    }
    m_runErrorCode = ErrorCode::FAILURE;
    m_runErrorMessage = "module '" + moduleName + "': " + message;
}

PipelineContext::RunErrorState PipelineContext::GetRunError() const {
    std::lock_guard<std::mutex> lock(m_runErrorMutex);
    RunErrorState state;
    state.code = m_runErrorCode;
    state.message = m_runErrorMessage;
    return state;
}

PipelineContext& PipelineContext::EnableMessageMetrics(bool enabled) {
    m_messageMetricsEnabled.store(enabled, std::memory_order_relaxed);
    return *this;
}

bool PipelineContext::MessageMetricsEnabled() const {
    return m_messageMetricsEnabled.load(std::memory_order_relaxed);
}

PipelineContext& PipelineContext::EnableStrictLifecycle(bool enabled) {
    m_strictLifecycle.store(enabled, std::memory_order_relaxed);
    return *this;
}

bool PipelineContext::StrictLifecycleEnabled() const {
    return m_strictLifecycle.load(std::memory_order_relaxed);
}

PipelineContext& PipelineContext::WithThreadPoolSize(std::size_t threadCount) {
    m_threadPoolSize.store(threadCount, std::memory_order_relaxed);
    return *this;
}

PipelineContext& PipelineContext::WithQueueFullPolicy(QueueFullPolicy policy) {
    m_queueFullPolicy.store(static_cast<int>(policy), std::memory_order_relaxed);
    return *this;
}

QueueFullPolicy PipelineContext::GetQueueFullPolicy() const {
    return static_cast<QueueFullPolicy>(m_queueFullPolicy.load(std::memory_order_relaxed));
}

std::size_t PipelineContext::GetThreadPoolSize() const {
    return m_threadPoolSize.load(std::memory_order_relaxed);
}

PipelineContext& PipelineContext::WithThreadPoolMapping(ThreadPoolMapping mapping) {
    m_threadPoolMapping.store(static_cast<int>(mapping), std::memory_order_relaxed);
    return *this;
}

ThreadPoolMapping PipelineContext::GetThreadPoolMapping() const {
    return static_cast<ThreadPoolMapping>(m_threadPoolMapping.load(std::memory_order_relaxed));
}

} // namespace nexusflow

#include "MessageProfiler.hpp"

#include <chrono>

namespace nexusflow {

void MessageProfiler::Begin(const MessageMeta& inputMeta) {
    m_capturing = true;
    m_inputTimings = inputMeta.GetMessageTimings();
    m_start = time::Now();
}

double MessageProfiler::End() {
    if (!m_capturing) {
        return 0.0;
    }
    m_elapsedMs = std::chrono::duration<double, std::milli>(time::Now() - m_start).count();
    return m_elapsedMs;
}

void MessageProfiler::Commit(MessageMeta& outputMeta) const {
    if (!m_capturing) {
        return;
    }
    auto& timings = outputMeta.MutableMessageTimings();
    for (const auto& entry : m_inputTimings) {
        if (timings.find(entry.first) == timings.end()) {
            timings[entry.first] = entry.second;
        }
    }
    timings[m_moduleName] = m_elapsedMs;
}

void MessageProfiler::Discard() {
    m_capturing = false;
    m_elapsedMs = 0.0;
    if (!m_inputTimings.empty()) {
        m_inputTimings.clear();
    }
}

} // namespace nexusflow

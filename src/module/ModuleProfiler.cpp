#include "ModuleProfiler.hpp"

#include <nexusflow/MetricsCollector.hpp>

#include <cstdint>

namespace nexusflow {

namespace {

constexpr std::uint64_t kProfileWindowMs = 5000;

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
        return 1;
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

} // namespace

std::string ModuleProfiler::NormalizeLabel(const std::string& moduleName) {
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
        label.push_back('_');
        index += Utf8SequenceLength(moduleName, index);
    }
    if (!label.empty() && label[0] >= '0' && label[0] <= '9') {
        label.insert(label.begin(), '_');
    }
    return label;
}

void ModuleProfiler::Init(const std::string& moduleName, bool enabled, profiling::MetricsCollector& registry) {
    m_enabled = false;
    m_registry = nullptr;
    m_processLabel.clear();
    m_waitLabel.clear();
    m_processTimer = 0;
    m_waitTimer = 0;
    m_droppedCounter = 0;
    m_failedCounter = 0;
    m_joinExpiredCounter = 0;
    if (!enabled) {
        return;
    }

    const std::string labelName = NormalizeLabel(moduleName);
    m_processLabel = labelName + "_PROCESS";
    m_waitLabel = labelName + "_WAIT";
    m_processTimer = registry.Intern(m_processLabel);
    m_waitTimer = registry.Intern(m_waitLabel);
    m_droppedCounter = registry.InternCounter(labelName + "_DROPPED");
    m_failedCounter = registry.InternCounter(labelName + "_FAILED");
    m_joinExpiredCounter = registry.InternCounter(labelName + "_JOIN_EXPIRED");
    m_registry = &registry;
    m_enabled = true;
}

ModuleProfiler::ProcessScope ModuleProfiler::BeginProcess(bool countSample, const char* file, int line) {
    if (!m_enabled || m_registry == nullptr || m_processTimer == 0) {
        return ProcessScope();
    }
    ProcessScope scope(this);
    m_registry->StartAverage(m_processTimer, profiling::TimerPrintPolicy::EveryMs(kProfileWindowMs), file, line);
    if (countSample) {
        m_registry->IncrementAverage(m_processTimer, 1);
    }
    return scope;
}

ModuleProfiler::WaitScope ModuleProfiler::BeginWait(const char* file, int line) {
    if (!m_enabled || m_registry == nullptr || m_waitTimer == 0) {
        return WaitScope();
    }
    WaitScope scope(this);
    m_registry->StartAverage(m_waitTimer, profiling::TimerPrintPolicy::EveryMs(kProfileWindowMs), file, line);
    return scope;
}

void ModuleProfiler::EndProcess() {
    if (m_enabled && m_registry != nullptr && m_processTimer != 0) {
        m_registry->EndAverage(m_processTimer);
    }
}

void ModuleProfiler::EndWait() {
    if (m_enabled && m_registry != nullptr && m_waitTimer != 0) {
        m_registry->EndAverage(m_waitTimer);
    }
}

void ModuleProfiler::RecordDropped(std::uint64_t count) {
    if (m_enabled && m_registry != nullptr && m_droppedCounter != 0 && count > 0) {
        m_registry->IncrementCounter(m_droppedCounter, count);
    }
}

void ModuleProfiler::RecordFailed(std::uint64_t count) {
    if (m_enabled && m_registry != nullptr && m_failedCounter != 0 && count > 0) {
        m_registry->IncrementCounter(m_failedCounter, count);
    }
}

void ModuleProfiler::RecordJoinExpired(std::uint64_t count) {
    if (m_enabled && m_registry != nullptr && m_joinExpiredCounter != 0 && count > 0) {
        m_registry->IncrementCounter(m_joinExpiredCounter, count);
    }
}

} // namespace nexusflow

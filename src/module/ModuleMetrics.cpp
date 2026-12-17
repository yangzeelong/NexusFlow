#include "ModuleMetrics.hpp"

#include <nexusflow/Metrics.hpp>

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

std::string ModuleMetrics::NormalizeLabel(const std::string& moduleName) {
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

void ModuleMetrics::Init(const std::string& moduleName, bool enabled, Metrics& metrics) {
    m_enabled = false;
    m_metrics = nullptr;
    m_processLabel.clear();
    m_waitLabel.clear();
    m_droppedLabel.clear();
    m_failedLabel.clear();
    m_joinExpiredLabel.clear();
    if (!enabled) {
        return;
    }

    const std::string labelName = NormalizeLabel(moduleName);
    m_processLabel = labelName + "_PROCESS";
    m_waitLabel = labelName + "_WAIT";
    m_droppedLabel = labelName + "_DROPPED";
    m_failedLabel = labelName + "_FAILED";
    m_joinExpiredLabel = labelName + "_JOIN_EXPIRED";
    m_metrics = &metrics;
    m_enabled = true;
}

ModuleMetrics::ProcessScope ModuleMetrics::BeginProcess(bool countSample, const char* file, int line) {
    if (!m_enabled || m_metrics == nullptr) {
        return ProcessScope();
    }
    ProcessScope scope(this);
    m_metrics->StartTimer(m_processLabel, TimerPrintPolicy::EveryMs(kProfileWindowMs), file, line);
    if (countSample) {
        m_metrics->IncrementTimerItems(m_processLabel, 1);
    }
    return scope;
}

ModuleMetrics::WaitScope ModuleMetrics::BeginWait(const char* file, int line) {
    if (!m_enabled || m_metrics == nullptr) {
        return WaitScope();
    }
    WaitScope scope(this);
    m_metrics->StartTimer(m_waitLabel, TimerPrintPolicy::EveryMs(kProfileWindowMs), file, line);
    return scope;
}

void ModuleMetrics::EndProcess() {
    if (m_enabled && m_metrics != nullptr) {
        m_metrics->EndTimer(m_processLabel);
    }
}

void ModuleMetrics::EndWait() {
    if (m_enabled && m_metrics != nullptr) {
        m_metrics->EndTimer(m_waitLabel);
    }
}

void ModuleMetrics::RecordDropped(std::uint64_t count) {
    if (m_enabled && m_metrics != nullptr && count > 0) {
        m_metrics->IncrementCounter(m_droppedLabel, count);
    }
}

void ModuleMetrics::RecordFailed(std::uint64_t count) {
    if (m_enabled && m_metrics != nullptr && count > 0) {
        m_metrics->IncrementCounter(m_failedLabel, count);
    }
}

void ModuleMetrics::RecordJoinExpired(std::uint64_t count) {
    if (m_enabled && m_metrics != nullptr && count > 0) {
        m_metrics->IncrementCounter(m_joinExpiredLabel, count);
    }
}

} // namespace nexusflow

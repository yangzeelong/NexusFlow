#ifndef NEXUSFLOW_MODULE_MESSAGE_PROFILER_HPP
#define NEXUSFLOW_MODULE_MESSAGE_PROFILER_HPP

#include <nexusflow/Message.hpp>
#include <nexusflow/common/Timer.hpp>

#include <map>
#include <string>

namespace nexusflow {

/**
 * @class MessageProfiler
 * @brief Per-hop timing carried by each message.
 *
 * Internal component owned by one Module. It snapshots the upstream timing
 * map when a message enters Process(), measures the call with one clock pair,
 * and merges the upstream entries plus this module's elapsed time into the
 * committed output message. Disabled means no map copy and no clock read.
 */
class MessageProfiler {
public:
    explicit MessageProfiler(std::string moduleName) : m_moduleName(std::move(moduleName)) {}
    MessageProfiler(const MessageProfiler&) = delete;
    MessageProfiler& operator=(const MessageProfiler&) = delete;

    bool Enabled() const { return m_enabled; }
    void SetEnabled(bool enabled) { m_enabled = enabled; }

    void Begin(const MessageMeta& inputMeta);
    double End();
    void Commit(MessageMeta& outputMeta) const;
    void Discard();

private:
    std::string m_moduleName;
    bool m_enabled = false;
    bool m_capturing = false;
    time::TimePoint m_start;
    double m_elapsedMs = 0.0;
    std::map<std::string, double> m_inputTimings;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MESSAGE_PROFILER_HPP

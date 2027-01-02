#include "ModuleRunOptions.hpp"

#include <nexusflow/Config.hpp>

namespace nexusflow {

ModuleRunOptions ModuleRunOptions::Load(const Config& config, const std::string& moduleName) {
    (void)moduleName;
    ModuleRunOptions options;

    const int defaultJoinTimeoutMs = static_cast<int>(options.joinTimeout.count());
    int joinTimeoutMs = config.GetOr<int>("joinTimeoutMs", defaultJoinTimeoutMs);
    if (joinTimeoutMs < 0) {
        joinTimeoutMs = defaultJoinTimeoutMs;
    }
    options.joinTimeout = std::chrono::milliseconds(joinTimeoutMs);

    int sourceIdleMs = config.GetOr<int>("sourceIdleMs", options.sourceIdleMs);
    if (sourceIdleMs < 0) {
        sourceIdleMs = 0;
    }
    options.sourceIdleMs = sourceIdleMs;

    options.syncInputs = config.GetOr<bool>("syncInputs", options.syncInputs);
    options.moduleMetrics = config.GetOr<bool>("moduleMetrics", options.moduleMetrics);
    return options;
}

} // namespace nexusflow

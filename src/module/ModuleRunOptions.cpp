#include "ModuleRunOptions.hpp"

#include <nexusflow/Config.hpp>

namespace nexusflow {

ModuleRunOptions ModuleRunOptions::Load(const Config& config, const std::string& moduleName) {
    (void)moduleName;
    ModuleRunOptions options;

    int joinTimeoutMs = config.GetValueOrDefault<int>("joinTimeoutMs", -1);
    if (joinTimeoutMs < 0) {
        // v1.0 compatibility: this key was named "fusionTimeoutMs" before the
        // fusion -> join rename. Keep reading the old spelling for one release.
        joinTimeoutMs = config.GetValueOrDefault<int>("fusionTimeoutMs", static_cast<int>(options.joinTimeout.count()));
    }
    if (joinTimeoutMs < 0) {
        joinTimeoutMs = 0;
    }
    options.joinTimeout = std::chrono::milliseconds(joinTimeoutMs);

    int sourceIdleMs = config.GetValueOrDefault<int>("sourceIdleMs", options.sourceIdleMs);
    if (sourceIdleMs < 0) {
        sourceIdleMs = 0;
    }
    options.sourceIdleMs = sourceIdleMs;

    options.syncInputs = config.GetValueOrDefault<bool>("syncInputs", options.syncInputs);
    options.moduleMetrics = config.GetValueOrDefault<bool>("moduleMetrics", options.moduleMetrics);
    return options;
}

} // namespace nexusflow

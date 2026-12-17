#include "ModuleRunOptions.hpp"

#include <nexusflow/Config.hpp>

namespace nexusflow {

ModuleRunOptions ModuleRunOptions::Load(const Config& config, const std::string& moduleName) {
    ModuleRunOptions options;
    const auto& configMap = config.GetConfigMap();

    // The framework no longer collects batches: one message per Process call.
    // The old batch knobs must not be silently ignored by a pipeline that still
    // configures them, so Start() refuses the run with a migration hint.
    if (configMap.find("maxBatchSize") != configMap.end() || configMap.find("batchTimeoutMs") != configMap.end()) {
        options.configError = "Module '" + moduleName +
                              "' still configures maxBatchSize/batchTimeoutMs, which this version no longer supports: "
                              "one message is processed per Process() call. Express a business batch as a payload "
                              "message instead.";
    }

    // Aggregate module metrics switched from profileTimers to moduleMetrics;
    // fail fast instead of silently leaving them disabled.
    if (configMap.find("profileTimers") != configMap.end() && options.configError.empty()) {
        options.configError = "Module '" + moduleName +
                              "' uses the removed key 'profileTimers'; use 'moduleMetrics' instead.";
    }
    if (configMap.find("moduleProfiler") != configMap.end() && options.configError.empty()) {
        options.configError = "Module '" + moduleName +
                              "' uses the removed key 'moduleProfiler'; use 'moduleMetrics' instead.";
    }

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

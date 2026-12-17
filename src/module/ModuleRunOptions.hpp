#ifndef NEXUSFLOW_MODULE_MODULE_RUN_OPTIONS_HPP
#define NEXUSFLOW_MODULE_MODULE_RUN_OPTIONS_HPP

#include <chrono>
#include <string>

namespace nexusflow {

class Config;

/**
 * @class ModuleRunOptions
 * @brief Parsed, read-only tuning values for one module runtime.
 *
 * Parsed once by the ModuleRuntime constructor; the execution path never
 * touches the raw Config map again.
 */
struct ModuleRunOptions {
    std::chrono::milliseconds inputWait{100};
    std::chrono::milliseconds joinTimeout{60000};
    int sourceIdleMs = 1;
    bool syncInputs = false;
    bool moduleProfiler = false;
    std::string configError;

    static ModuleRunOptions Load(const Config& config, const std::string& moduleName);
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_MODULE_RUN_OPTIONS_HPP

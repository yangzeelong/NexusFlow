#include "nexusflow/Config.hpp"
#include "nexusflow/Logging.hpp"
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <unordered_map>

namespace nexusflow {

namespace {

/// Writes the failure reason only when the caller asked for it.
void ReportFailure(ErrorCode* outCode, ErrorCode code) {
    if (outCode != nullptr) {
        *outCode = code;
    }
}

} // namespace

// This is where the singleton instance is actually defined and created.
// It's guaranteed to be created only once in a thread-safe manner (since C++11).
ModuleFactory& ModuleFactory::GetInstance() {
    static ModuleFactory instance;
    return instance;
}

// Implementation of the non-template member function.
std::shared_ptr<Module> ModuleFactory::CreateModule(const std::string& className, const std::string& moduleName,
                                                    const Config& config, ErrorCode* outCode) {
    // Find the creator function associated with the class name.
    auto it = m_creators.find(className);
    if (it == m_creators.end()) {
        // The class name was not found in our map of registered creators.
        LOG_ERROR("ModuleFactory Error: Attempted to create a module of unregistered class '{}'.", className);
        ReportFailure(outCode, ErrorCode::FAILURE);
        return nullptr;
    }

    // Call the stored creator lambda function.
    // The lambda will call the constructor: new T(moduleName)
    std::shared_ptr<Module> moduleInst = it->second(moduleName);

    if (!moduleInst) {
        LOG_ERROR("ModuleFactory Error: the creator of class '{}' returned no instance for '{}'.", className,
                  moduleName);
        ReportFailure(outCode, ErrorCode::FAILURE);
        return nullptr;
    }

    try {
        const ErrorCode configureCode = moduleInst->Configure(config);
        if (configureCode != ErrorCode::SUCCESS) {
            // A module that refuses its configuration must not reach the graph:
            // the pipeline would then start a module with an unknown state.
            LOG_ERROR("Failed to configure module '{}' of class '{}': Configure returned {} ({}).", moduleName, className,
                      static_cast<int>(configureCode), ToString(configureCode));
            ReportFailure(outCode, configureCode);
            return nullptr;
        }
    } catch (const std::exception& e) {
        // A throwing Configure() is a refusal too; there is no code to propagate.
        LOG_ERROR("Failed to configure module '{}' of class '{}': {}", moduleName, className, e.what());
        ReportFailure(outCode, ErrorCode::FAILURE);
        return nullptr;
    }
    return moduleInst;
}

} // namespace nexusflow

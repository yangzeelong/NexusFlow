#include "nexusflow/Config.hpp"
#include "nexusflow/Logging.hpp"
#include <algorithm>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <unordered_map>
#include <utility>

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

void ModuleFactory::RegisterCreator(const std::string& className, CreatorFunc creator) {
    if (className.empty() || !creator) {
        LOG_ERROR("ModuleFactory Error: refusing to register empty className or empty creator for '{}'.", className);
        return;
    }
    // Move any replaced creator out under the lock so its destructor (which may
    // acquire a foreign runtime lock such as the Python GIL) runs outside m_mutex.
    CreatorFunc previous;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        auto it = m_creators.find(className);
        if (it != m_creators.end()) {
            previous = std::move(it->second);
            it->second = std::move(creator);
        } else {
            m_creators.emplace(className, std::move(creator));
        }
    }
}

bool ModuleFactory::Unregister(const std::string& className) {
    CreatorFunc removed;
    bool existed = false;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        auto it = m_creators.find(className);
        if (it != m_creators.end()) {
            removed = std::move(it->second);
            m_creators.erase(it);
            existed = true;
        }
    }
    return existed;
}

std::vector<std::string> ModuleFactory::ListRegisteredClasses() const {
    std::vector<std::string> names;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        names.reserve(m_creators.size());
        for (const auto& entry : m_creators) {
            names.push_back(entry.first);
        }
    }
    std::sort(names.begin(), names.end());
    return names;
}

// Implementation of the non-template member function.
std::shared_ptr<Module> ModuleFactory::CreateModule(const std::string& className, const std::string& moduleName,
                                                    const Config& config, ErrorCode* outCode) {
    // Copy the creator under lock and invoke it outside the lock so a creator
    // or Configure() that queries ModuleFactory cannot deadlock.
    CreatorFunc creator;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        auto it = m_creators.find(className);
        if (it != m_creators.end()) {
            creator = it->second;
            found = true;
        }
    }

    if (!found) {
        LOG_ERROR("ModuleFactory Error: Attempted to create a module of unregistered class '{}'.", className);
        ReportFailure(outCode, ErrorCode::FAILURE);
        return nullptr;
    }

    if (!creator) {
        LOG_ERROR("ModuleFactory Error: registered creator of class '{}' is empty.", className);
        ReportFailure(outCode, ErrorCode::FAILURE);
        return nullptr;
    }

    std::shared_ptr<Module> moduleInst;
    try {
        moduleInst = creator(moduleName);
    } catch (const std::exception& e) {
        LOG_ERROR("ModuleFactory Error: creator of class '{}' threw for '{}': {}", className, moduleName, e.what());
        ReportFailure(outCode, ErrorCode::FAILURE);
        return nullptr;
    }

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

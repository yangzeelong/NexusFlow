#pragma once

// ConfigRegistry.hpp — registry keyed by name, plus BB_CONFIG_REGISTER.

#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "bbcore/config/IConfig.hpp"

namespace bbcore {
namespace config {

// Registry of config implementations keyed by name. The built-in ones register
// as "json" and "yaml"; downstream code can register any other name.
// Both registration and lookup take a mutex, so they are safe to call from
// different threads; the factory itself runs outside the lock.
class ConfigRegistry {
public:
    using Factory = std::unique_ptr<IConfig> (*)();

    static void registerConfig(const std::string& name, Factory factory) {
        std::lock_guard<std::mutex> lock(registryMutex());
        registry()[name] = factory;
    }

    static std::unique_ptr<IConfig> create(const std::string& name) {
        Factory factory = nullptr;
        {
            std::lock_guard<std::mutex> lock(registryMutex());
            std::map<std::string, Factory>::const_iterator found = registry().find(name);
            if (found != registry().end()) {
                factory = found->second;
            }
        }
        if (factory == nullptr) {
            return std::unique_ptr<IConfig>();
        }
        return factory();
    }

private:
    static std::map<std::string, Factory>& registry() {
        static std::map<std::string, Factory> instance;
        return instance;
    }

    static std::mutex& registryMutex() {
        static std::mutex instance;
        return instance;
    }
};

} // namespace config
} // namespace bbcore

// Registers an implementation under a name. The built-in ones use it, and
// downstream code uses it for its own IConfig implementation:
//   BB_CONFIG_REGISTER("toml", MyTomlConfig)
// configType is looked up in the enclosing scope, so a downstream
// implementation does not have to live in bbcore::config.
//
// Note: this relies on a static object, so if the registration lives in a
// static library, the linker may drop that translation unit. Either reference
// it explicitly or list the library with whole-archive in that case. The
// built-in implementations do not have this problem: ConfigParserFactory
// registers them lazily on first use.
#define BB_CONFIG_REGISTER(configName, configType)                                     \
    namespace {                                                                        \
    struct ConfigRegistrar_##configType {                                              \
        ConfigRegistrar_##configType() {                                               \
            ::bbcore::config::ConfigRegistry::registerConfig(                      \
                configName,                                                            \
                []() {                                                                 \
                    return std::unique_ptr<::bbcore::config::IConfig>(             \
                        new configType());                                             \
                });                                                                    \
        }                                                                              \
    };                                                                                 \
    static ConfigRegistrar_##configType g_configRegistrar_##configType;                \
    }

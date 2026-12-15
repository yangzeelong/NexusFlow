#pragma once

// IConfig.hpp — config interface implemented by JsonConfig, YamlConfig and
// custom implementations.

#include <string>
#include <utility>
#include <vector>

#include "bbcore/config/ConfigTypes.hpp"

namespace bbcore {
namespace config {

// Config interface. JsonConfig / YamlConfig implement it, and downstream
// projects can implement it to plug in their own format.
// Operations return ConfigStatus (Ok on success); values are written through
// output parameters so an implementation never has to build a Result.
class IConfig {
public:
    virtual ~IConfig() {}

    virtual ConfigStatus parseFile(const std::string& path) = 0;
    virtual ConfigStatus parseString(const std::string& text) = 0;
    virtual bool has(const std::string& key) const = 0;
    virtual ConfigStatus getString(const std::string& key, std::string& out) const = 0;
    virtual ConfigStatus getArray(const std::string& key, std::vector<std::string>& out) const = 0;
    virtual ConfigStatus setScalar(const std::string& key, ConfigNodeType type,
                                   const std::string& text) = 0;
    virtual ConfigStatus setArray(
        const std::string& key,
        const std::vector<std::pair<ConfigNodeType, std::string>>& items) = 0;
    virtual ConfigStatus save(const std::string& path) const = 0;
};

} // namespace config
} // namespace bbcore

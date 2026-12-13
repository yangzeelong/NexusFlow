#pragma once

// YamlConfig.hpp — yaml-cpp implementation (YamlConfig).

#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <yaml-cpp/yaml.h>

#include "bbcore/config/ConfigTypes.hpp"
#include "bbcore/config/IConfig.hpp"
#include "bbcore/config/detail/KeyPath.hpp"

namespace bbcore {
namespace config {

class YamlConfig : public IConfig {
public:
    ConfigStatus parseFile(const std::string& path) override {
        std::ifstream input(path);
        if (!input.is_open()) {
            return ConfigStatus{ConfigStatus::Code::FileNotFound, "cannot open '" + path + "'"};
        }
        std::ostringstream buffer;
        buffer << input.rdbuf();
        return parseString(buffer.str());
    }

    ConfigStatus parseString(const std::string& text) override {
        try {
            m_root = YAML::Load(text);
        } catch (const YAML::Exception& error) {
            // Drop the previous document so a failed parse cannot leave stale values behind.
            m_root = YAML::Node(YAML::NodeType::Undefined);
            return ConfigStatus{ConfigStatus::Code::ParseError, error.what()};
        }
        return ConfigStatus{};
    }

    bool has(const std::string& key) const override {
        return static_cast<bool>(navigate(m_root, detail::splitKeyPath(key)));
    }

    ConfigStatus getString(const std::string& key, std::string& out) const override {
        YAML::Node node = navigate(m_root, detail::splitKeyPath(key));
        if (!node) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "key not found: '" + key + "'"};
        }
        if (!node.IsScalar()) {
            return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                "key is not a scalar: '" + key + "'"};
        }
        out = node.Scalar();
        return ConfigStatus{};
    }

    ConfigStatus getArray(const std::string& key, std::vector<std::string>& out) const override {
        YAML::Node node = navigate(m_root, detail::splitKeyPath(key));
        if (!node) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "key not found: '" + key + "'"};
        }
        if (!node.IsSequence()) {
            return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                "key is not an array: '" + key + "'"};
        }
        out.clear();
        for (const YAML::Node& item : node) {
            if (!item.IsScalar()) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "array item is not a scalar: '" + key + "'"};
            }
            out.push_back(item.Scalar());
        }
        return ConfigStatus{};
    }

    ConfigStatus setScalar(const std::string& key, ConfigNodeType type,
                           const std::string& text) override {
        const std::vector<std::string> segments = detail::splitKeyPath(key);
        if (segments.empty()) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "cannot set key: '" + key + "'"};
        }
        YAML::Node node = navigateMutable(segments);
        node = makeValue(type, text);
        return ConfigStatus{};
    }

    ConfigStatus setArray(
        const std::string& key,
        const std::vector<std::pair<ConfigNodeType, std::string>>& items) override {
        const std::vector<std::string> segments = detail::splitKeyPath(key);
        if (segments.empty()) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "cannot set key: '" + key + "'"};
        }
        YAML::Node node = navigateMutable(segments);
        YAML::Node array(YAML::NodeType::Sequence);
        for (const auto& item : items) {
            array.push_back(makeValue(item.first, item.second));
        }
        node = array;
        return ConfigStatus{};
    }

    ConfigStatus save(const std::string& path) const override {
        std::ofstream output(path);
        if (!output.is_open()) {
            return ConfigStatus{ConfigStatus::Code::FileNotFound, "cannot write '" + path + "'"};
        }
        output << m_root;
        if (!output) {
            return ConfigStatus{ConfigStatus::Code::WriteError, "cannot write '" + path + "'"};
        }
        return ConfigStatus{};
    }

private:
    static YAML::Node navigate(const YAML::Node& root,
                               const std::vector<std::string>& segments) {
        YAML::Node current = root;
        for (const std::string& segment : segments) {
            const YAML::Node& constCurrent = current;
            if (!constCurrent.IsMap()) {
                return YAML::Node(YAML::NodeType::Undefined);
            }
            YAML::Node child = constCurrent[segment];
            if (!child) {
                return YAML::Node(YAML::NodeType::Undefined);
            }
            current.reset(child);
        }
        return current;
    }

    // Creates missing entries and returns the node addressed by `segments`.
    // A default-constructed YAML::Node is undefined, so the member must be the
    // one that gets the map assignment (assigning to a local copy only rebinds
    // that copy and silently drops the write).
    YAML::Node navigateMutable(const std::vector<std::string>& segments) {
        if (!m_root.IsMap()) {
            m_root = YAML::Node(YAML::NodeType::Map);
        }
        YAML::Node current = m_root;
        for (const std::string& segment : segments) {
            // Setting a nested key creates intermediate maps; an existing
            // scalar at this segment is replaced.
            if (!current.IsMap()) {
                current = YAML::Node(YAML::NodeType::Map);
            }
            current.reset(current[segment]);
        }
        return current;
    }

    static YAML::Node makeValue(ConfigNodeType type, const std::string& text) {
        switch (type) {
            case ConfigNodeType::String:
                return YAML::Node(text);
            case ConfigNodeType::Bool:
                return YAML::Node(text == "true");
            case ConfigNodeType::Int:
                return YAML::Node(static_cast<long long>(std::strtoll(text.c_str(), nullptr, 10)));
            case ConfigNodeType::UInt:
                return YAML::Node(
                    static_cast<unsigned long long>(std::strtoull(text.c_str(), nullptr, 10)));
            case ConfigNodeType::Double:
                // Keep the text produced by ConfigValue<T>::toString: a YAML
                // scalar is untyped text, and yaml-cpp's own double formatting
                // is not guaranteed to be round-trip safe.
                return YAML::Node(text);
            default:
                return YAML::Node();
        }
    }

    YAML::Node m_root;
};

} // namespace config
} // namespace bbcore

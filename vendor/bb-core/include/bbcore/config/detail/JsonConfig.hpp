#pragma once

// JsonConfig.hpp — jsoncpp implementation (JsonConfig).

#include <cstdlib>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <json/json.h>

#include "bbcore/common/StringUtils.hpp"
#include "bbcore/config/ConfigTypes.hpp"
#include "bbcore/config/IConfig.hpp"
#include "bbcore/config/detail/KeyPath.hpp"

namespace bbcore {
namespace config {

class JsonConfig : public IConfig {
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
        Json::CharReaderBuilder builder;
        std::string errors;
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        Json::Value root;
        if (!reader->parse(text.data(), text.data() + text.size(), &root, &errors)) {
            // Drop the previous document so a failed parse cannot leave stale values behind.
            m_root = Json::Value();
            return ConfigStatus{ConfigStatus::Code::ParseError, errors};
        }
        m_root = std::move(root);
        return ConfigStatus{};
    }

    bool has(const std::string& key) const override {
        return navigate(m_root, detail::splitKeyPath(key)) != nullptr;
    }

    ConfigStatus getString(const std::string& key, std::string& out) const override {
        const Json::Value* node = navigate(m_root, detail::splitKeyPath(key));
        if (node == nullptr) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "key not found: '" + key + "'"};
        }
        if (node->isString()) {
            out = node->asString();
            return ConfigStatus{};
        }
        if (node->isBool()) {
            out = node->asBool() ? "true" : "false";
            return ConfigStatus{};
        }
        if (node->isInt()) {
            out = std::to_string(node->asInt());
            return ConfigStatus{};
        }
        if (node->isUInt()) {
            out = std::to_string(node->asUInt());
            return ConfigStatus{};
        }
        if (node->isInt64()) {
            out = std::to_string(node->asInt64());
            return ConfigStatus{};
        }
        if (node->isUInt64()) {
            out = std::to_string(node->asUInt64());
            return ConfigStatus{};
        }
        if (node->isDouble()) {
            out = common::floatToText(node->asDouble());
            return ConfigStatus{};
        }
        return ConfigStatus{ConfigStatus::Code::TypeMismatch, "key is not a scalar: '" + key + "'"};
    }

    ConfigStatus getArray(const std::string& key, std::vector<std::string>& out) const override {
        const Json::Value* node = navigate(m_root, detail::splitKeyPath(key));
        if (node == nullptr) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "key not found: '" + key + "'"};
        }
        if (!node->isArray()) {
            return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                "key is not an array: '" + key + "'"};
        }
        out.clear();
        for (const Json::Value& item : *node) {
            if (item.isString()) {
                out.push_back(item.asString());
            } else if (item.isBool()) {
                out.push_back(item.asBool() ? "true" : "false");
            } else if (item.isInt()) {
                out.push_back(std::to_string(item.asInt()));
            } else if (item.isUInt()) {
                out.push_back(std::to_string(item.asUInt()));
            } else if (item.isInt64()) {
                out.push_back(std::to_string(item.asInt64()));
            } else if (item.isUInt64()) {
                out.push_back(std::to_string(item.asUInt64()));
            } else if (item.isDouble()) {
                out.push_back(common::floatToText(item.asDouble()));
            } else {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "array item is not a scalar: '" + key + "'"};
            }
        }
        return ConfigStatus{};
    }

    ConfigStatus setScalar(const std::string& key, ConfigNodeType type,
                           const std::string& text) override {
        Json::Value* node = navigateMutable(m_root, detail::splitKeyPath(key));
        if (node == nullptr) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "cannot set key: '" + key + "'"};
        }
        *node = makeValue(type, text);
        return ConfigStatus{};
    }

    ConfigStatus setArray(
        const std::string& key,
        const std::vector<std::pair<ConfigNodeType, std::string>>& items) override {
        Json::Value* node = navigateMutable(m_root, detail::splitKeyPath(key));
        if (node == nullptr) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "cannot set key: '" + key + "'"};
        }
        Json::Value array(Json::arrayValue);
        for (const auto& item : items) {
            array.append(makeValue(item.first, item.second));
        }
        *node = array;
        return ConfigStatus{};
    }

    ConfigStatus save(const std::string& path) const override {
        std::ofstream output(path);
        if (!output.is_open()) {
            return ConfigStatus{ConfigStatus::Code::FileNotFound, "cannot write '" + path + "'"};
        }
        Json::StreamWriterBuilder builder;
        builder["indentation"] = "  ";
        std::unique_ptr<Json::StreamWriter> writer(builder.newStreamWriter());
        writer->write(m_root, &output);
        if (!output) {
            return ConfigStatus{ConfigStatus::Code::WriteError, "cannot write '" + path + "'"};
        }
        return ConfigStatus{};
    }

private:
    static const Json::Value* navigate(const Json::Value& root,
                                       const std::vector<std::string>& segments) {
        const Json::Value* current = &root;
        for (const std::string& segment : segments) {
            if (!current->isObject() || !current->isMember(segment)) {
                return nullptr;
            }
            current = &(*current)[segment];
        }
        return current;
    }

    static Json::Value* navigateMutable(Json::Value& root,
                                        const std::vector<std::string>& segments) {
        Json::Value* current = &root;
        for (const std::string& segment : segments) {
            // Setting a nested key creates intermediate objects; an existing
            // scalar at this segment is replaced.
            if (!current->isObject()) {
                *current = Json::Value(Json::objectValue);
            }
            current = &(*current)[segment];
        }
        return current;
    }

    static Json::Value makeValue(ConfigNodeType type, const std::string& text) {
        switch (type) {
            case ConfigNodeType::String:
                return Json::Value(text);
            case ConfigNodeType::Bool:
                return Json::Value(text == "true");
            case ConfigNodeType::Int:
                return Json::Value(
                    static_cast<Json::Int64>(std::strtoll(text.c_str(), nullptr, 10)));
            case ConfigNodeType::UInt:
                return Json::Value(
                    static_cast<Json::UInt64>(std::strtoull(text.c_str(), nullptr, 10)));
            case ConfigNodeType::Double:
                return Json::Value(std::strtod(text.c_str(), nullptr));
            default:
                return Json::Value();
        }
    }

    Json::Value m_root;
};

} // namespace config
} // namespace bbcore

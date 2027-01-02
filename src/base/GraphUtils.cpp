#include "GraphUtils.hpp"
#include "base/Define.hpp"
#include "base/Graph.hpp"
#include "nexusflow/Config.hpp"
#include "nexusflow/Logging.hpp"
#include "yaml-cpp/yaml.h"

#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

namespace graphutils {

namespace detail {

// 判断字符串是否是整数
inline bool isInteger(const std::string& str) {
    if (str.empty()) return false;
    size_t i = (str[0] == '-' || str[0] == '+') ? 1 : 0;
    if (i >= str.size()) return false; // a bare sign is not an integer
    for (; i < str.size(); ++i) {
        if (!std::isdigit(static_cast<unsigned char>(str[i]))) return false;
    }
    return true;
}

// Plain decimal float syntax only: optional sign, digits with an optional
// decimal point, optional exponent. This keeps C99 hex floats (0x10, 0x1p4),
// inf and nan out of the number path so they stay strings.
inline bool isDecimalNumber(const std::string& str) {
    if (str.empty()) return false;
    std::size_t i = (str[0] == '+' || str[0] == '-') ? 1 : 0;
    bool digitsBefore = false;
    while (i < str.size() && std::isdigit(static_cast<unsigned char>(str[i]))) {
        digitsBefore = true;
        ++i;
    }
    bool digitsAfter = false;
    if (i < str.size() && str[i] == '.') {
        ++i;
        while (i < str.size() && std::isdigit(static_cast<unsigned char>(str[i]))) {
            digitsAfter = true;
            ++i;
        }
    }
    if (!digitsBefore && !digitsAfter) return false;
    if (i < str.size() && (str[i] == 'e' || str[i] == 'E')) {
        ++i;
        if (i < str.size() && (str[i] == '+' || str[i] == '-')) ++i;
        bool expDigits = false;
        while (i < str.size() && std::isdigit(static_cast<unsigned char>(str[i]))) {
            expDigits = true;
            ++i;
        }
        if (!expDigits) return false;
    }
    return i == str.size();
}

// Parses a finite decimal floating-point scalar. Rejects NaN/infinity, hex
// floats and values that overflow or underflow double, so they stay strings
// instead of becoming junk numbers.
inline bool parseDouble(const std::string& str, double& out) {
    if (!isDecimalNumber(str)) return false;
    errno = 0;
    char* end = nullptr;
    const double value = std::strtod(str.c_str(), &end);
    if (end == str.c_str() || *end != '\0' || errno == ERANGE) return false;
    if (!std::isfinite(value)) return false;
    out = value;
    return true;
}

// 判断是否是 bool
inline bool isBool(const std::string& str, bool& out) {
    if (str == "true" || str == "True" || str == "yes") {
        out = true;
        return true;
    }
    if (str == "false" || str == "False" || str == "no") {
        out = false;
        return true;
    }
    return false;
}

} // namespace detail

// YAML node -> typed Config tree. Scalars keep their YAML type: quoted scalars
// are always strings, integers up to 64-bit signed/unsigned stay exact, and
// decimals are stored as double (never narrowed to float).
nexusflow::Config convertYamlNodeToConfig(const YAML::Node& node) {
    using nexusflow::Config;
    switch (node.Type()) {
        case YAML::NodeType::Null:
            return Config();

        case YAML::NodeType::Scalar: {
            const std::string val = node.Scalar();
            // yaml-cpp tags quoted/block scalars with the non-specific "!" tag.
            if (node.Tag() == "!") {
                return Config(val);
            }
            bool b = false;
            if (detail::isBool(val, b)) {
                return Config(b);
            }
            if (detail::isInteger(val)) {
                errno = 0;
                char* end = nullptr;
                const long long signedValue = std::strtoll(val.c_str(), &end, 10);
                if (errno != ERANGE && end != val.c_str() && *end == '\0') {
                    return Config(signedValue);
                }
                if (val[0] != '-') {
                    errno = 0;
                    end = nullptr;
                    const unsigned long long unsignedValue = std::strtoull(val.c_str(), &end, 10);
                    if (errno != ERANGE && end != val.c_str() && *end == '\0') {
                        return Config(unsignedValue);
                    }
                }
                return Config(val); // beyond 64-bit range: keep the raw text
            }
            double number = 0.0;
            if (detail::parseDouble(val, number)) {
                return Config(number);
            }
            return Config(val); // fallback: string
        }

        case YAML::NodeType::Sequence: {
            Config::Array array;
            array.reserve(node.size());
            for (const auto& item : node) {
                array.push_back(convertYamlNodeToConfig(item));
            }
            return Config(std::move(array));
        }

        case YAML::NodeType::Map: {
            Config::Map map;
            for (const auto& kv : node) {
                if (!kv.first.IsScalar()) {
                    throw std::runtime_error("YAML map keys must be scalars.");
                }
                map[kv.first.as<std::string>()] = convertYamlNodeToConfig(kv.second);
            }
            return Config(std::move(map));
        }

        case YAML::NodeType::Undefined:
        default: throw std::runtime_error("Unsupported or undefined YAML node type.");
    }
}

std::unique_ptr<Graph> CreateGraphFromYaml(const YAML::Node& root, const std::string& configPath) {
    try {
        const YAML::Node& graph_yaml = root["graph"];
        if (!graph_yaml) {
            LOG_ERROR("YAML configuration must contain a 'graph' root node in '{}'", configPath);
            return nullptr;
        }

        auto graph = std::make_unique<Graph>();

        // 1. 设置图的名称
        if (!graph_yaml["name"]) {
            LOG_ERROR("Graph configuration must have a 'name' under 'graph' section in '{}'", configPath);
            return nullptr;
        }
        graph->setName(graph_yaml["name"].as<std::string>());
        LOG_INFO("Start creating graph '{}' from config: {}", graph->getName(), configPath);

        // 2. 创建所有节点
        std::unordered_map<std::string, std::shared_ptr<Node>> tempNodeMap;
        const YAML::Node& modules_yaml = graph_yaml["modules"];
        if (!modules_yaml || !modules_yaml.IsSequence()) {
            LOG_ERROR("'modules' section is missing or not a sequence in '{}'", configPath);
            return nullptr;
        }

        for (const auto& module_item : modules_yaml) {
            const YAML::Node& moduleNameNode = module_item["name"];
            const YAML::Node& moduleClassNode = module_item["class"];
            if (!moduleNameNode || !moduleNameNode.IsScalar() || !moduleClassNode || !moduleClassNode.IsScalar()) {
                LOG_ERROR("Every entry in 'modules' needs scalar 'name' and 'class' fields in '{}'", configPath);
                return nullptr;
            }
            std::string nodeName = moduleNameNode.as<std::string>();
            std::string moduleClassName = moduleClassNode.as<std::string>();

            // parse custom config.
            nexusflow::Config config;
            const YAML::Node& configsNode = module_item["config"];
            if (configsNode && configsNode.IsMap()) {
                config = convertYamlNodeToConfig(configsNode);
            }

            auto node = std::make_shared<NodeWithModuleClassName>(nodeName, moduleClassName, std::move(config));

            auto item = tempNodeMap.emplace(nodeName, node);
            if (!item.second) {
                LOG_ERROR("Duplicate module name found: {} in '{}'", nodeName, configPath);
                return nullptr;
            }

            LOG_INFO("Created node '{}' with class name '{}'.", nodeName, moduleClassName);
        }
        LOG_INFO("Final Created {} nodes from 'modules' section.", tempNodeMap.size());

        // 3. 创建边，并计算度
        std::unordered_map<std::string, int> inDegree;
        std::unordered_map<std::string, int> outDegree;
        for (const auto& pair : tempNodeMap) {
            inDegree[pair.first] = 0;
            outDegree[pair.first] = 0;
        }

        const YAML::Node& connections_yaml = graph_yaml["connections"];
        if (connections_yaml && connections_yaml.IsSequence()) {
            for (const auto& connection_item : connections_yaml) {
                std::string fromName = connection_item["from"].as<std::string>();
                std::string toName = connection_item["to"].as<std::string>();

                auto srcIt = tempNodeMap.find(fromName);
                auto dstIt = tempNodeMap.find(toName);
                if (srcIt == tempNodeMap.end() || dstIt == tempNodeMap.end()) {
                    LOG_ERROR("Connection '{} -> {}' refers to a non-existent module.", fromName, toName);
                    return nullptr;
                }

                LOG_INFO("Creating connection from '{}' to '{}'.", fromName, toName);

                // 假设 addEdge 会将节点添加到 Graph 的内部 m_nodeMap 中
                graph->addEdge(srcIt->second, dstIt->second);
                outDegree[fromName]++;
                inDegree[toName]++;
            }
            LOG_INFO("Final Created {} connections.", connections_yaml.size());
        }

        // Every module needs at least one edge. Actors are derived from the edge
        // list, so a module that is declared but connected to nothing never gets a
        // worker: the graph would load successfully and silently run without it.
        for (const auto& pair : tempNodeMap) {
            if (inDegree[pair.first] == 0 && outDegree[pair.first] == 0) {
                LOG_ERROR("Module '{}' is connected to nothing; every module in a pipeline needs at least one edge.",
                          pair.first);
                return nullptr;
            }
        }

        // 5. 最终校验
        if (graph->hasCycle()) {
            LOG_ERROR("The constructed graph '{}' has a cycle.", graph->getName());
            return nullptr;
        }
        if (graph->isEmpty()) {
            LOG_ERROR("The constructed graph '{}' is empty or incomplete.", graph->getName());
            return nullptr;
        }

        LOG_INFO("Successfully created and validated graph '{}'.", graph->getName());
        return graph;

    } catch (const YAML::Exception& e) {
        LOG_ERROR("Failed to process YAML file '{}' due to a parsing error: {}", configPath, e.what());
        return nullptr;
    } catch (const std::exception& e) {
        // convertYamlNodeToConfig() throws std::runtime_error for unsupported
        // node types, and value conversion can throw too. A bad config file
        // must not propagate an exception to the caller.
        LOG_ERROR("Failed to build a graph from '{}': {}", configPath, e.what());
        return nullptr;
    }
}

std::unique_ptr<Graph> CreateGraphFromYaml(const std::string& configPath) {
    try {
        return CreateGraphFromYaml(YAML::LoadFile(configPath), configPath);
    } catch (const YAML::Exception& e) {
        LOG_ERROR("Failed to process YAML file '{}' due to a parsing error: {}", configPath, e.what());
        return nullptr;
    } catch (const std::exception& e) {
        LOG_ERROR("Failed to build a graph from '{}': {}", configPath, e.what());
        return nullptr;
    }
}

} // namespace graphutils

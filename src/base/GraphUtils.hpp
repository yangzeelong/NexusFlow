
#pragma once

#include "base/Graph.hpp"
#include <nexusflow/Config.hpp>
#include <yaml-cpp/yaml.h>

namespace graphutils {

nexusflow::Config convertYamlNodeToConfig(const YAML::Node& node);
std::unique_ptr<Graph> CreateGraphFromYaml(const YAML::Node& root, const std::string& configPath);
std::unique_ptr<Graph> CreateGraphFromYaml(const std::string& configPath);

}

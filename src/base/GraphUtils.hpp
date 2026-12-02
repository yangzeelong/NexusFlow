
#pragma once

#include "base/Graph.hpp"
#include <csflow/common/Any.hpp>
#include <yaml-cpp/yaml.h>

namespace graphutils {

csflow::Any convertYamlNodeToAny(const YAML::Node& node);
std::unique_ptr<Graph> CreateGraphFromYaml(const std::string& configPath);

}

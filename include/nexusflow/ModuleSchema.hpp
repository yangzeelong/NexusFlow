#ifndef NEXUSFLOW_MODULE_SCHEMA_HPP
#define NEXUSFLOW_MODULE_SCHEMA_HPP

#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace nexusflow {

/// Scalar parameter type for language-agnostic C++ module configuration schemas.
enum class ParamType {
    kInt = 0,
    kFloat,
    kBool,
    kString,
};

/// Describes one configuration key accepted by a registered module.
struct ParamSchema {
    std::string name;
    ParamType type = ParamType::kString;
    std::string defaultValue;
    std::string description;
    bool required = false;
};

/// Language-agnostic metadata schema for a Module registered with ModuleFactory.
/// C++ core and extension modules (e.g., NexusFlow-GPU) register their schemas
/// here; Python SDK and Web Editor consume them read-only without requiring
/// reverse Python bindings.
struct ModuleSchema {
    std::string typeName;
    std::string category = "cpp";
    std::string description;
    bool isPassiveSource = false;
    std::vector<ParamSchema> params;
};

/// Thread-safe singleton registry of C++ module schemas (zero Python/GPU deps).
class ModuleSchemaRegistry {
public:
    static ModuleSchemaRegistry& GetInstance();

    void Register(ModuleSchema schema);
    bool Unregister(const std::string& typeName);
    bool Find(const std::string& typeName, ModuleSchema& outSchema) const;
    std::vector<ModuleSchema> ListAll() const;

private:
    ModuleSchemaRegistry() = default;
    mutable std::mutex m_mutex;
    std::unordered_map<std::string, ModuleSchema> m_schemas;
};

} // namespace nexusflow

#endif // NEXUSFLOW_MODULE_SCHEMA_HPP

#include <nexusflow/ModuleSchema.hpp>

#include <algorithm>
#include <utility>

namespace nexusflow {

ModuleSchemaRegistry& ModuleSchemaRegistry::GetInstance() {
    static ModuleSchemaRegistry instance;
    return instance;
}

void ModuleSchemaRegistry::Register(ModuleSchema schema) {
    if (schema.typeName.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(m_mutex);
    m_schemas[schema.typeName] = std::move(schema);
}

bool ModuleSchemaRegistry::Unregister(const std::string& typeName) {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_schemas.erase(typeName) > 0;
}

bool ModuleSchemaRegistry::Find(const std::string& typeName, ModuleSchema& outSchema) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    const auto it = m_schemas.find(typeName);
    if (it == m_schemas.end()) {
        return false;
    }
    outSchema = it->second;
    return true;
}

std::vector<ModuleSchema> ModuleSchemaRegistry::ListAll() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    std::vector<ModuleSchema> out;
    out.reserve(m_schemas.size());
    for (const auto& entry : m_schemas) {
        out.push_back(entry.second);
    }
    std::sort(out.begin(), out.end(),
              [](const ModuleSchema& a, const ModuleSchema& b) { return a.typeName < b.typeName; });
    return out;
}

} // namespace nexusflow

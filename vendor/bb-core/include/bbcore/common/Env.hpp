#pragma once

// Env.hpp — getEnv(name, value).

#include <cstdlib>
#include <string>

namespace bbcore {
namespace common {

inline bool getEnv(const std::string& name, std::string& value) {
#ifdef _WIN32
    char* buffer = nullptr;
    std::size_t size = 0;
    if (_dupenv_s(&buffer, &size, name.c_str()) != 0 || buffer == nullptr) {
        return false;
    }
    value.assign(buffer);
    std::free(buffer);
    return true;
#else
    const char* env = std::getenv(name.c_str());
    if (env == nullptr) {
        return false;
    }
    value = env;
    return true;
#endif
}

} // namespace common
} // namespace bbcore

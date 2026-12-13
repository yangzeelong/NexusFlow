#pragma once

// KeyPath.hpp — splits dotted key paths ("a.b.c") into segments.

#include <string>
#include <vector>

namespace bbcore {
namespace config {
namespace detail {

// Splits a dotted key path ("a.b.c") into segments. Array elements are not
// addressed here; use ConfigParser::get<T>(key, index) instead.
inline std::vector<std::string> splitKeyPath(const std::string& key) {
    std::vector<std::string> segments;
    std::size_t start = 0;
    while (start <= key.size()) {
        const std::size_t dot = key.find('.', start);
        const std::string part =
            key.substr(start, dot == std::string::npos ? std::string::npos : dot - start);
        if (!part.empty()) {
            segments.push_back(part);
        }
        if (dot == std::string::npos) {
            break;
        }
        start = dot + 1;
    }
    return segments;
}

} // namespace detail
} // namespace config
} // namespace bbcore

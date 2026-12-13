#pragma once

// StringUtils.hpp — toLower / trim / IntegerParser<T>.

#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <iomanip>
#include <limits>
#include <sstream>
#include <string>
#include <type_traits>

namespace bbcore {
namespace common {

inline std::string toLower(std::string text) {
    for (char& ch : text) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    return text;
}

inline std::string trim(const std::string& text) {    std::size_t begin = 0;
    std::size_t end = text.size();
    while (begin < end && std::isspace(static_cast<unsigned char>(text[begin]))) {
        ++begin;
    }
    while (end > begin && std::isspace(static_cast<unsigned char>(text[end - 1]))) {
        --end;
    }
    return text.substr(begin, end - begin);
}

// Round-trip-safe text form for a floating-point value: max_digits10 digits
// guarantee that parsing the result back yields the same value.
template <typename T>
inline std::string floatToText(T value) {
    static_assert(std::is_floating_point<T>::value, "floatToText requires a floating-point type");
    std::ostringstream out;
    out << std::setprecision(std::numeric_limits<T>::max_digits10) << value;
    return out.str();
}

// Parses an integer into `out`. Returns false and fills `error` on failure, so
// this header stays free of any dependency on stdx/Result.
template <typename T, bool Signed = std::is_signed<T>::value>
struct IntegerParser;

template <typename T>
struct IntegerParser<T, true> {
    static bool parse(const std::string& text, T& out, std::string& error) {
        errno = 0;
        char* end = nullptr;
        const long long value = std::strtoll(text.c_str(), &end, 10);
        if (end == text.c_str() || *end != '\0') {
            error = "expected an integer, got '" + text + "'";
            return false;
        }
        if (errno == ERANGE || value < static_cast<long long>(std::numeric_limits<T>::min()) ||
            value > static_cast<long long>(std::numeric_limits<T>::max())) {
            error = "integer out of range: '" + text + "'";
            return false;
        }
        out = static_cast<T>(value);
        return true;
    }
};

template <typename T>
struct IntegerParser<T, false> {
    static bool parse(const std::string& text, T& out, std::string& error) {
        if (text.empty() || text[0] == '-') {
            error = "expected a non-negative integer, got '" + text + "'";
            return false;
        }
        errno = 0;
        char* end = nullptr;
        const unsigned long long value = std::strtoull(text.c_str(), &end, 10);
        if (end == text.c_str() || *end != '\0') {
            error = "expected a non-negative integer, got '" + text + "'";
            return false;
        }
        if (errno == ERANGE ||
            value > static_cast<unsigned long long>(std::numeric_limits<T>::max())) {
            error = "integer out of range: '" + text + "'";
            return false;
        }
        out = static_cast<T>(value);
        return true;
    }
};

} // namespace common
} // namespace bbcore

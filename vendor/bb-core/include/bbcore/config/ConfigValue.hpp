#pragma once

// ConfigValue.hpp — single-value conversion customization point (string <-> T).

#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "bbcore/common/StringUtils.hpp"
#include "bbcore/config/ConfigTypes.hpp"
#include "bbcore/stdx/Result.hpp"

namespace bbcore {
namespace config {

using bbcore::Result;

namespace detail {

// Write-path validation hook. The default accepts every value; floating-point
// types reject NaN and infinity so `set` cannot store a value that `parse`
// would refuse to read back.
template <typename T, typename Enable = void>
struct ConfigValueValidator {
    static bool validate(const T&, std::string&) { return true; }
};

template <typename T>
struct ConfigValueValidator<
    T, typename std::enable_if<std::is_floating_point<T>::value>::type> {
    static bool validate(const T& value, std::string& error) {
        if (!std::isfinite(value)) {
            error = "non-finite number is not allowed";
            return false;
        }
        return true;
    }
};

} // namespace detail

// Conversion customization point: specialize `ConfigValue<T>` to teach the
// parser about a new type. `parse` returns the value or a human-readable error;
// `toString` is used for write-back; `type` labels the node type.
template <typename T, typename Enable = void>
struct ConfigValue {
    static_assert(!std::is_same<T, T>::value,
                  "ConfigValue<T> is not specialized; provide a bbcore::config::ConfigValue<T> "
                  "specialization");
};

template <>
struct ConfigValue<std::string> {
    static Result<std::string, std::string> parse(const std::string& text) {
        return Result<std::string, std::string>::Ok(text);
    }
    static std::string toString(const std::string& value) { return value; }
    static ConfigNodeType type() { return ConfigNodeType::String; }
};

template <>
struct ConfigValue<bool> {
    static Result<bool, std::string> parse(const std::string& text) {
        const std::string lower = common::toLower(text);
        if (lower == "true" || lower == "1" || lower == "yes" || lower == "on") {
            return Result<bool, std::string>::Ok(true);
        }
        if (lower == "false" || lower == "0" || lower == "no" || lower == "off") {
            return Result<bool, std::string>::Ok(false);
        }
        return Result<bool, std::string>::Err("expected a boolean, got '" + text + "'");
    }
    static std::string toString(bool value) { return value ? "true" : "false"; }
    static ConfigNodeType type() { return ConfigNodeType::Bool; }
};

template <typename T>
struct ConfigValue<T, typename std::enable_if<
    std::is_integral<T>::value && !std::is_same<T, bool>::value>::type> {
    static Result<T, std::string> parse(const std::string& text) {
        if (text.empty() || std::isspace(static_cast<unsigned char>(text[0]))) {
            return Result<T, std::string>::Err("expected an integer, got '" + text + "'");
        }
        T value;
        std::string error;
        if (!common::IntegerParser<T>::parse(text, value, error)) {
            return Result<T, std::string>::Err(error);
        }
        return Result<T, std::string>::Ok(value);
    }
    static std::string toString(T value) { return std::to_string(value); }
    static ConfigNodeType type() {
        return std::is_signed<T>::value ? ConfigNodeType::Int : ConfigNodeType::UInt;
    }
};

template <typename T>
struct ConfigValue<T, typename std::enable_if<std::is_floating_point<T>::value>::type> {
    static Result<T, std::string> parse(const std::string& text) {
        if (text.empty() || std::isspace(static_cast<unsigned char>(text[0]))) {
            return Result<T, std::string>::Err("expected a number, got '" + text + "'");
        }
        errno = 0;
        char* end = nullptr;
        const long double value = std::strtold(text.c_str(), &end);
        if (end == text.c_str() || *end != '\0') {
            return Result<T, std::string>::Err("expected a number, got '" + text + "'");
        }
        // NaN and infinity are rejected. A value can fit in long double yet
        // overflow the target type, so check T's range before the cast.
        const long double limit = static_cast<long double>(std::numeric_limits<T>::max());
        if (errno == ERANGE || !std::isfinite(value) || value > limit || value < -limit) {
            return Result<T, std::string>::Err("number out of range: '" + text + "'");
        }
        const T converted = static_cast<T>(value);
        // A nonzero value that rounds to zero is below the target type's range.
        if (value != 0 && converted == 0) {
            return Result<T, std::string>::Err("number underflows: '" + text + "'");
        }
        return Result<T, std::string>::Ok(converted);
    }
    static std::string toString(T value) { return common::floatToText(value); }
    static ConfigNodeType type() { return ConfigNodeType::Double; }
};

template <typename T>
struct ConfigValue<std::vector<T>, void> {
    static Result<std::vector<T>, std::string> parse(const std::string& text) {
        std::vector<T> values;
        std::size_t start = 0;
        while (!text.empty()) {
            const std::size_t comma = text.find(',', start);
            const std::string item = common::trim(
                text.substr(start, comma == std::string::npos ? std::string::npos : comma - start));
            Result<T, std::string> parsed = ConfigValue<T>::parse(item);
            if (parsed.isErr()) {
                return Result<std::vector<T>, std::string>::Err(parsed.error());
            }
            values.push_back(std::move(parsed.value()));
            if (comma == std::string::npos) {
                break;
            }
            start = comma + 1;
        }
        return Result<std::vector<T>, std::string>::Ok(std::move(values));
    }
    // Part of the public customization point; the parser writes vectors element
    // by element, so this is only used by callers that format a vector directly.
    static std::string toString(const std::vector<T>& values) {
        std::string result;
        for (std::size_t index = 0; index < values.size(); ++index) {
            if (index != 0) {
                result += ",";
            }
            result += ConfigValue<T>::toString(values[index]);
        }
        return result;
    }
    static ConfigNodeType type() { return ConfigNodeType::Array; }
};

} // namespace config
} // namespace bbcore

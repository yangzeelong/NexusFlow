#ifndef NEXUSFLOW_CONFIG_HPP
#define NEXUSFLOW_CONFIG_HPP

#include <cmath>
#include <cstddef>
#include <limits>
#include <map>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace nexusflow {

/// Kind of a node in the typed configuration tree.
enum class ConfigValueType { kNull, kBool, kInt, kUInt, kDouble, kString, kArray, kMap };

inline const char* ConfigValueTypeName(ConfigValueType type) {
    switch (type) {
        case ConfigValueType::kNull:
            return "null";
        case ConfigValueType::kBool:
            return "boolean";
        case ConfigValueType::kInt:
            return "integer";
        case ConfigValueType::kUInt:
            return "unsigned integer";
        case ConfigValueType::kDouble:
            return "number";
        case ConfigValueType::kString:
            return "string";
        case ConfigValueType::kArray:
            return "array";
        case ConfigValueType::kMap:
            return "object";
    }
    return "unknown";
}

class Config;

/// Specialize ConfigSerde<T> (see NEXUSFLOW_SERDE in ConfigSerde.hpp) to let
/// Config::Get<T>() parse a struct field by field. The primary template is
/// empty, so unregistered struct types are rejected with a clear error.
template <typename T>
struct ConfigSerde {};

namespace detail {

inline std::vector<std::string> SplitConfigPath(const std::string& path) {
    std::vector<std::string> segments;
    std::size_t start = 0;
    while (start <= path.size()) {
        const std::size_t dot = path.find('.', start);
        const std::string segment =
            path.substr(start, dot == std::string::npos ? std::string::npos : dot - start);
        if (!segment.empty()) {
            segments.push_back(segment);
        }
        if (dot == std::string::npos) {
            break;
        }
        start = dot + 1;
    }
    return segments;
}

template <typename T>
struct IsStdVector : std::false_type {};
template <typename T, typename Alloc>
struct IsStdVector<std::vector<T, Alloc>> : std::true_type {};

template <typename T>
struct AlwaysFalse : std::false_type {};

template <typename T, typename = void>
struct HasConfigSerde : std::false_type {};
template <typename T>
struct HasConfigSerde<T,
                       decltype((void)ConfigSerde<T>::parse(std::declval<const Config&>(),
                                                            std::declval<T&>()),
                                void())> : std::true_type {};

template <typename T, typename Enable = void>
struct ConfigAccess;

} // namespace detail

/// Typed configuration tree.
///
/// A Config is one node: Null, Bool, Int (64-bit signed), UInt (64-bit
/// unsigned), Double, String, Array (vector<Config>) or Map (ordered map of
/// child configs). Dotted paths address nested map nodes ("preprocess.width");
/// dotted segments always mean nesting, so a literal key containing '.' cannot
/// be addressed. Empty segments (leading/trailing or repeated dots) are
/// ignored, so "a..b" is the same path as "a.b".
///
/// Reads use out parameters: Get() returns true and assigns @p out on success;
/// it returns false (leaving @p out untouched) when the key is missing, null,
/// of another type, or out of range for T.
class Config {
public:
    using Array = std::vector<Config>;
    using Map = std::map<std::string, Config>;

    Config() noexcept : m_type(ConfigValueType::kNull) {}
    Config(std::nullptr_t) noexcept : m_type(ConfigValueType::kNull) {}
    Config(bool value) : m_type(ConfigValueType::kBool), m_bool(value) {}
    Config(int value) : m_type(ConfigValueType::kInt), m_int(value) {}
    Config(long value) : m_type(ConfigValueType::kInt), m_int(static_cast<long long>(value)) {}
    Config(long long value) : m_type(ConfigValueType::kInt), m_int(value) {}
    Config(unsigned int value)
        : m_type(ConfigValueType::kUInt), m_uint(static_cast<unsigned long long>(value)) {}
    Config(unsigned long value)
        : m_type(ConfigValueType::kUInt), m_uint(static_cast<unsigned long long>(value)) {}
    Config(unsigned long long value) : m_type(ConfigValueType::kUInt), m_uint(value) {}
    Config(double value) : m_type(ConfigValueType::kDouble), m_double(value) {}
    Config(const char* value) : m_type(ConfigValueType::kString), m_string(value != nullptr ? value : "") {}
    Config(std::string value) : m_type(ConfigValueType::kString), m_string(std::move(value)) {}

    explicit Config(Array value) : m_type(ConfigValueType::kArray), m_array(std::move(value)) {}
    explicit Config(Map value) : m_type(ConfigValueType::kMap), m_map(std::move(value)) {}

    /// Builds an Array from a vector of scalar elements.
    template <typename T, typename Alloc,
              typename = typename std::enable_if<!std::is_same<T, Config>::value>::type>
    Config(const std::vector<T, Alloc>& values) : m_type(ConfigValueType::kArray) {
        m_array.reserve(values.size());
        for (const T& value : values) {
            m_array.push_back(Config(value));
        }
    }

    ConfigValueType Type() const { return m_type; }
    bool IsNull() const { return m_type == ConfigValueType::kNull; }
    /// True when this node is a map.
    bool IsMap() const { return m_type == ConfigValueType::kMap; }
    bool IsSequence() const { return m_type == ConfigValueType::kArray; }

    /// True when @p path addresses an existing node (any type). The empty path
    /// addresses the root and is always present.
    bool Has(const std::string& path) const { return Locate(path) != nullptr; }

    /// True when @p path exists and is a map.
    bool IsMap(const std::string& path) const {
        const Config* node = Locate(path);
        return node != nullptr && node->m_type == ConfigValueType::kMap;
    }

    /// Returns a copy of the node at @p path, or a Null Config when missing.
    Config Section(const std::string& path = "") const {
        if (path.empty()) {
            return *this;
        }
        const Config* node = Locate(path);
        return node != nullptr ? *node : Config();
    }

    /// Direct child names of the map at @p path, in ascending key order. Returns
    /// an empty vector when @p path is missing or not a map.
    std::vector<std::string> Keys(const std::string& path = "") const {
        const Config* node = Locate(path);
        if (node == nullptr || node->m_type != ConfigValueType::kMap) {
            return std::vector<std::string>();
        }
        std::vector<std::string> keys;
        keys.reserve(node->m_map.size());
        for (const auto& entry : node->m_map) {
            keys.push_back(entry.first);
        }
        return keys;
    }

    /// Writes @p value at @p path, creating intermediate maps as needed. An
    /// existing node at @p path is replaced. The empty path replaces the root.
    void Set(const std::string& path, const Config& value) {
        if (path.empty()) {
            *this = value;
            return;
        }
        SetAt(*this, detail::SplitConfigPath(path), 0, value);
    }

    template <typename T>
    void Set(const std::string& path, const T& value) {
        Set(path, Config(value));
    }

    /// Reads the node at @p path as T. Supported target types:
    ///   - bool, signed/unsigned integers, float/double, std::string
    ///   - std::vector<T> (from an Array node, elements read recursively)
    ///   - structs registered through NEXUSFLOW_SERDE
    /// Integer nodes widen to floating-point targets; floating-point nodes do
    /// not narrow to integers. Returns false and leaves @p out untouched when
    /// the path is missing, the node type does not match, a value is out of
    /// range, or a required serde field is missing.
    template <typename T>
    bool Get(const std::string& path, T& out) const {
        const Config* node = Locate(path);
        if (node == nullptr) {
            return false;
        }
        return detail::ConfigAccess<T>::Read(*node, out);
    }

    /// Returns @p fallback when Get() cannot read @p path as T, otherwise the
    /// stored value. Convenience wrapper around Get(path, fallback).
    template <typename T>
    T GetOr(const std::string& path, T fallback) const {
        Get(path, fallback);
        return fallback;
    }

    /// Convenience overload so GetOr("key", "literal") works without spelling
    /// out the template argument.
    std::string GetOr(const std::string& path, const char* fallback) const {
        std::string value = fallback != nullptr ? fallback : "";
        Get(path, value);
        return value;
    }

private:
    const Config* Locate(const std::string& path) const;

    static void SetAt(Config& node, const std::vector<std::string>& segments, std::size_t index,
                      const Config& value);

    template <typename T, typename Enable>
    friend struct detail::ConfigAccess;

    ConfigValueType m_type = ConfigValueType::kNull;
    bool m_bool = false;
    long long m_int = 0;
    unsigned long long m_uint = 0;
    double m_double = 0.0;
    std::string m_string;
    Array m_array;
    Map m_map;
};

namespace detail {

template <typename T, typename Enable>
struct ConfigAccess {
    static bool Read(const Config&, T&) {
        static_assert(AlwaysFalse<T>::value,
                      "Config::Get<T>: unsupported type. Use a scalar, std::vector<T>, "
                      "or register the struct with NEXUSFLOW_SERDE (include <nexusflow/ConfigSerde.hpp>).");
        return false;
    }
};

template <>
struct ConfigAccess<bool> {
    static bool Read(const Config& node, bool& out) {
        if (node.m_type != ConfigValueType::kBool) {
            return false;
        }
        out = node.m_bool;
        return true;
    }
};

template <>
struct ConfigAccess<std::string> {
    static bool Read(const Config& node, std::string& out) {
        if (node.m_type != ConfigValueType::kString) {
            return false;
        }
        out = node.m_string;
        return true;
    }
};

template <typename T>
struct ConfigAccess<T, typename std::enable_if<std::is_integral<T>::value &&
                                               !std::is_same<T, bool>::value>::type> {
    static bool Read(const Config& node, T& out) {
        if (node.m_type == ConfigValueType::kInt) {
            const long long value = node.m_int;
            if (std::is_signed<T>::value) {
                if (value < static_cast<long long>(std::numeric_limits<T>::min()) ||
                    value > static_cast<long long>(std::numeric_limits<T>::max())) {
                    return false;
                }
                out = static_cast<T>(value);
                return true;
            }
            if (value < 0 ||
                static_cast<unsigned long long>(value) >
                    static_cast<unsigned long long>(std::numeric_limits<T>::max())) {
                return false;
            }
            out = static_cast<T>(value);
            return true;
        }
        if (node.m_type == ConfigValueType::kUInt) {
            const unsigned long long value = node.m_uint;
            if (std::is_signed<T>::value) {
                if (value > static_cast<unsigned long long>(std::numeric_limits<T>::max())) {
                    return false;
                }
                out = static_cast<T>(value);
                return true;
            }
            if (value > static_cast<unsigned long long>(std::numeric_limits<T>::max())) {
                return false;
            }
            out = static_cast<T>(value);
            return true;
        }
        return false;
    }
};

template <typename T>
struct ConfigAccess<T, typename std::enable_if<std::is_floating_point<T>::value>::type> {
    static bool Read(const Config& node, T& out) {
        double value = 0.0;
        if (node.m_type == ConfigValueType::kDouble) {
            value = node.m_double;
        } else if (node.m_type == ConfigValueType::kInt) {
            value = static_cast<double>(node.m_int);
        } else if (node.m_type == ConfigValueType::kUInt) {
            value = static_cast<double>(node.m_uint);
        } else {
            return false;
        }
        if (!std::isfinite(value) ||
            std::fabs(value) > static_cast<double>(std::numeric_limits<T>::max())) {
            return false;
        }
        out = static_cast<T>(value);
        return true;
    }
};

template <typename T>
struct ConfigAccess<T, typename std::enable_if<IsStdVector<T>::value>::type> {
    static bool Read(const Config& node, T& out) {
        using U = typename T::value_type;
        if (node.m_type != ConfigValueType::kArray) {
            return false;
        }
        T values;
        values.reserve(node.m_array.size());
        for (std::size_t index = 0; index < node.m_array.size(); ++index) {
            U item{};
            if (!ConfigAccess<U>::Read(node.m_array[index], item)) {
                return false;
            }
            values.push_back(std::move(item));
        }
        out = std::move(values);
        return true;
    }
};

template <typename T>
struct ConfigAccess<T, typename std::enable_if<HasConfigSerde<T>::value>::type> {
    static bool Read(const Config& node, T& out) {
        if (node.m_type != ConfigValueType::kMap) {
            return false;
        }
        return ConfigSerde<T>::parse(node, out);
    }
};

} // namespace detail

inline const Config* Config::Locate(const std::string& path) const {
    if (path.empty()) {
        return this;
    }
    const std::vector<std::string> segments = detail::SplitConfigPath(path);
    if (segments.empty()) {
        return this;
    }
    // A default-constructed (Null) Config is an empty configuration: any key
    // lookup on it is simply missing.
    if (m_type == ConfigValueType::kNull) {
        return nullptr;
    }
    const Config* current = this;
    for (std::size_t index = 0; index < segments.size(); ++index) {
        if (current->m_type != ConfigValueType::kMap) {
            return nullptr;
        }
        const auto it = current->m_map.find(segments[index]);
        if (it == current->m_map.end()) {
            return nullptr;
        }
        current = &it->second;
    }
    return current;
}

inline void Config::SetAt(Config& node, const std::vector<std::string>& segments, std::size_t index,
                          const Config& value) {
    if (index >= segments.size()) {
        node = value;
        return;
    }
    if (node.m_type != ConfigValueType::kMap) {
        node = Config(Map());
    }
    auto it = node.m_map.find(segments[index]);
    if (it == node.m_map.end()) {
        it = node.m_map.emplace(segments[index], Config()).first;
    }
    SetAt(it->second, segments, index + 1, value);
}

} // namespace nexusflow

#endif // NEXUSFLOW_CONFIG_HPP

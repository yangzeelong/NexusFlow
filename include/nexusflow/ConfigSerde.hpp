#ifndef NEXUSFLOW_CONFIG_SERDE_HPP
#define NEXUSFLOW_CONFIG_SERDE_HPP

// ConfigSerde.hpp — struct field-by-field parsing via NEXUSFLOW_SERDE.
//
// Usage:
//   struct ServerConfig {
//       std::string host;
//       int port = 8080;          // absent keeps the member default
//   };
//   NEXUSFLOW_SERDE(ServerConfig, host, port);
//
// Fields are optional by default: a missing key keeps the member's default
// initializer, while a present key that cannot be read as the field type makes
// the whole Get<T>() return false. Use NEXUSFLOW_SERDE_REQUIRED(...) when every
// listed field key must be present. Up to 32 fields can be listed.
//
// The macro must be expanded at global scope after the struct is defined (the
// struct name may be qualified or visible from the global namespace). Fields
// are read through Config::Get<T>() under the same dotted path rules, so
// nested structs registered the same way, std::vector<T> and scalars all work.

#include <nexusflow/Config.hpp>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

// =========================================================
// Field processors
// =========================================================

#define NF_PARSE_FIELD(x)                                                                          \
    {                                                                                              \
        if (section.Has(#x) && !section.Get(#x, obj.x)) {                                          \
            return false;                                                                          \
        }                                                                                          \
    }

#define NF_REQUIRE_FIELD(x)                                                                        \
    {                                                                                              \
        if (!section.Has(#x) || !section.Get(#x, obj.x)) {                                         \
            return false;                                                                          \
        }                                                                                          \
    }

#define NF_COLLECT_FIELD_NAME(x) out.push_back(#x);

// =========================================================
// Variadic macro expansion: NF_PASTE(f, a, b, c) expands to
// f(a) f(b) f(c). Supports up to 32 arguments.
// =========================================================

#define NF_EXPAND(x) x
// Placeholder keeps the variadic tail non-empty for single-field structs
// (C++14 requires at least one argument for "..."). It is never expanded.
#define NF_UNUSED 0

#define NF_GET_MACRO(_1, _2, _3, _4, _5, _6, _7, _8, _9, _10, _11, _12, _13, _14, _15, _16, _17, \
                     _18, _19, _20, _21, _22, _23, _24, _25, _26, _27, _28, _29, _30, _31, _32, \
                     M, ...) M

// NF_EXPAND around the selected macro invocation is required for the legacy
// MSVC preprocessor, which otherwise forwards __VA_ARGS__ as a single token.
#define NF_PASTE(f, ...)                                                                           \
    NF_EXPAND(NF_GET_MACRO(__VA_ARGS__, NF_P32, NF_P31, NF_P30, NF_P29, NF_P28, NF_P27, NF_P26,    \
                           NF_P25, NF_P24, NF_P23, NF_P22, NF_P21, NF_P20, NF_P19, NF_P18,         \
                           NF_P17, NF_P16, NF_P15, NF_P14, NF_P13, NF_P12, NF_P11, NF_P10,         \
                           NF_P9, NF_P8, NF_P7, NF_P6, NF_P5, NF_P4, NF_P3, NF_P2, NF_P1, NF_UNUSED)( \
                           f, __VA_ARGS__))

#define NF_P1(f, v0) f(v0)
#define NF_P2(f, v0, v1) NF_P1(f, v0) NF_P1(f, v1)
#define NF_P3(f, v0, v1, v2) NF_P1(f, v0) NF_P2(f, v1, v2)
#define NF_P4(f, v0, v1, v2, v3) NF_P1(f, v0) NF_P3(f, v1, v2, v3)
#define NF_P5(f, v0, v1, v2, v3, v4) NF_P1(f, v0) NF_P4(f, v1, v2, v3, v4)
#define NF_P6(f, v0, v1, v2, v3, v4, v5) NF_P1(f, v0) NF_P5(f, v1, v2, v3, v4, v5)
#define NF_P7(f, v0, v1, v2, v3, v4, v5, v6) NF_P1(f, v0) NF_P6(f, v1, v2, v3, v4, v5, v6)
#define NF_P8(f, v0, v1, v2, v3, v4, v5, v6, v7) NF_P1(f, v0) NF_P7(f, v1, v2, v3, v4, v5, v6, v7)
#define NF_P9(f, v0, v1, v2, v3, v4, v5, v6, v7, v8) \
    NF_P1(f, v0) NF_P8(f, v1, v2, v3, v4, v5, v6, v7, v8)
#define NF_P10(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9) \
    NF_P1(f, v0) NF_P9(f, v1, v2, v3, v4, v5, v6, v7, v8, v9)
#define NF_P11(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10) \
    NF_P1(f, v0) NF_P10(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10)
#define NF_P12(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11) \
    NF_P1(f, v0) NF_P11(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11)
#define NF_P13(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12) \
    NF_P1(f, v0) NF_P12(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12)
#define NF_P14(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13) \
    NF_P1(f, v0) NF_P13(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13)
#define NF_P15(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14) \
    NF_P1(f, v0) NF_P14(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14)
#define NF_P16(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15) \
    NF_P1(f, v0) NF_P15(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15)
#define NF_P17(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16) \
    NF_P1(f, v0) NF_P16(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16)
#define NF_P18(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17) \
    NF_P1(f, v0) NF_P17(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17)
#define NF_P19(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18) \
    NF_P1(f, v0) NF_P18(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18)
#define NF_P20(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19) \
    NF_P1(f, v0) NF_P19(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19)
#define NF_P21(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20) \
    NF_P1(f, v0) NF_P20(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20)
#define NF_P22(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21) \
    NF_P1(f, v0) NF_P21(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21)
#define NF_P23(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22) \
    NF_P1(f, v0) NF_P22(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22)
#define NF_P24(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23) \
    NF_P1(f, v0) NF_P23(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23)
#define NF_P25(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24) \
    NF_P1(f, v0) NF_P24(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24)
#define NF_P26(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25) \
    NF_P1(f, v0) NF_P25(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25)
#define NF_P27(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26) \
    NF_P1(f, v0) NF_P26(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26)
#define NF_P28(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27) \
    NF_P1(f, v0) NF_P27(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27)
#define NF_P29(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28) \
    NF_P1(f, v0) NF_P28(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28)
#define NF_P30(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29) \
    NF_P1(f, v0) NF_P29(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29)
#define NF_P31(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30) \
    NF_P1(f, v0) NF_P30(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30)
#define NF_P32(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30, v31) \
    NF_P1(f, v0) NF_P31(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30, v31)

// =========================================================
// Registration macros
// =========================================================

// Registers a struct for field-by-field parsing. Missing fields keep the
// member default initializers; a present field that cannot be read makes
// Get<T>() return false.
#define NEXUSFLOW_SERDE(Type, ...)                                                                 \
    namespace nexusflow {                                                                          \
    template <>                                                                                    \
    struct ConfigSerde<Type> {                                                                     \
        static bool parse(const ::nexusflow::Config& section, Type& out) {                         \
            Type obj{};                                                                            \
            NF_PASTE(NF_PARSE_FIELD, __VA_ARGS__)                                                  \
            out = std::move(obj);                                                                  \
            return true;                                                                           \
        }                                                                                          \
        static std::vector<std::string> fieldNames() {                                             \
            std::vector<std::string> out;                                                          \
            NF_PASTE(NF_COLLECT_FIELD_NAME, __VA_ARGS__)                                           \
            return out;                                                                            \
        }                                                                                          \
    };                                                                                             \
    }

// Like NEXUSFLOW_SERDE, but every listed field key must be present.
#define NEXUSFLOW_SERDE_REQUIRED(Type, ...)                                                        \
    namespace nexusflow {                                                                          \
    template <>                                                                                    \
    struct ConfigSerde<Type> {                                                                     \
        static bool parse(const ::nexusflow::Config& section, Type& out) {                         \
            Type obj{};                                                                            \
            NF_PASTE(NF_REQUIRE_FIELD, __VA_ARGS__)                                                \
            out = std::move(obj);                                                                  \
            return true;                                                                           \
        }                                                                                          \
        static std::vector<std::string> fieldNames() {                                             \
            std::vector<std::string> out;                                                          \
            NF_PASTE(NF_COLLECT_FIELD_NAME, __VA_ARGS__)                                           \
            return out;                                                                            \
        }                                                                                          \
    };                                                                                             \
    }

namespace nexusflow {

/// Returns the child keys of the section at @p path that are not declared on
/// struct @p T (through NEXUSFLOW_SERDE). Returns an empty vector when @p path
/// is not a section or when @p T has no serde registration. Only direct
/// children are inspected; nested sections are checked by recursing with the
/// nested struct and path.
template <typename T>
std::vector<std::string> FindUnknownKeys(const Config& config, const std::string& path = "");

namespace detail {

template <typename T, typename = void>
struct HasConfigFieldNames : std::false_type {};
template <typename T>
struct HasConfigFieldNames<T, decltype((void)ConfigSerde<T>::fieldNames(), void())> : std::true_type {};

template <typename T>
std::vector<std::string> FindUnknownKeysImpl(const Config& config, const std::string& path,
                                             std::true_type) {
    std::vector<std::string> unknown;
    if (!config.IsMap(path)) {
        return unknown;
    }
    const std::vector<std::string> keys = config.Keys(path);
    const std::vector<std::string> known = ConfigSerde<T>::fieldNames();
    for (const std::string& key : keys) {
        if (std::find(known.begin(), known.end(), key) == known.end()) {
            unknown.push_back(key);
        }
    }
    return unknown;
}

template <typename T>
std::vector<std::string> FindUnknownKeysImpl(const Config&, const std::string&, std::false_type) {
    return std::vector<std::string>();
}

} // namespace detail

template <typename T>
inline std::vector<std::string> FindUnknownKeys(const Config& config, const std::string& path) {
    return detail::FindUnknownKeysImpl<T>(config, path, detail::HasConfigFieldNames<T>());
}

} // namespace nexusflow

#endif // NEXUSFLOW_CONFIG_SERDE_HPP

#pragma once

// ConfigSerde.hpp — struct field-by-field parsing via BB_CONFIG_SERDE.

#include <string>
#include <type_traits>
#include <utility>

#include "bbcore/common/MacroExpand.hpp"
#include "bbcore/config/ConfigTypes.hpp"
#include "bbcore/stdx/Result.hpp"

namespace bbcore {
namespace config {

class ConfigParser;

// Specialize ConfigSerde<T> (via BB_CONFIG_SERDE) to let ConfigParser::get<T>/
// set<T> read and write a struct field by field. The primary template is empty,
// so HasConfigSerde<T> is false for types that were not registered.
template <typename T>
struct ConfigSerde {
    // Not specialized: no parse/write.
};

} // namespace config
} // namespace bbcore

// =========================================================
// Field markers
// =========================================================

// Fields are required by default; wrap optional fields with BB_OPT.
#define BB_REQ(x) (x, true)
#define BB_OPT(x) (x, false)

// =========================================================
// Paren detection (bare field name vs BB_OPT(x) tuple)
// =========================================================

#define BB_EXPAND(x) x
#define BB_IS_PAREN(x) BB_IS_PAREN_CHECK(BB_IS_PAREN_PROBE x)
#define BB_IS_PAREN_PROBE(...) ~, 1
#define BB_IS_PAREN_CHECK(...) BB_IS_PAREN_CHECK_N(__VA_ARGS__, 0)
#define BB_IS_PAREN_CHECK_N(x, n, ...) n

#define BB_IF(cond) BB_IF_IMPL(cond)
#define BB_IF_IMPL(cond) BB_IF_IMPL2(cond)
#define BB_IF_IMPL2(cond) BB_IF_##cond
#define BB_IF_1(t, f) t
#define BB_IF_0(t, f) f

// =========================================================
// Field accessors
// =========================================================

#define BB_FIELD_NAME(x) BB_IF(BB_IS_PAREN(x))(BB_FIELD_NAME_TUPLE, BB_FIELD_NAME_BARE)(x)
#define BB_FIELD_NAME_TUPLE(x) BB_FIELD_NAME_TUPLE_IMPL x
#define BB_FIELD_NAME_TUPLE_IMPL(var, required) #var
#define BB_FIELD_NAME_BARE(x) #x

#define BB_FIELD_VAR(x) BB_IF(BB_IS_PAREN(x))(BB_FIELD_VAR_TUPLE, BB_FIELD_VAR_BARE)(x)
#define BB_FIELD_VAR_TUPLE(x) BB_FIELD_VAR_TUPLE_IMPL x
#define BB_FIELD_VAR_TUPLE_IMPL(var, required) var
#define BB_FIELD_VAR_BARE(x) x

#define BB_FIELD_REQUIRED(x) \
    BB_IF(BB_IS_PAREN(x))(BB_FIELD_REQUIRED_TUPLE, BB_FIELD_REQUIRED_BARE)(x)
#define BB_FIELD_REQUIRED_TUPLE(x) BB_FIELD_REQUIRED_TUPLE_IMPL x
#define BB_FIELD_REQUIRED_TUPLE_IMPL(var, required) required
#define BB_FIELD_REQUIRED_BARE(x) true

// =========================================================
// Field processors
// =========================================================

#define BB_PARSE_FIELD(x)                                                                         \
    {                                                                                             \
        const std::string csFieldName = BB_FIELD_NAME(x);                                         \
        const std::string csFieldPath = prefix.empty() ? csFieldName : prefix + "." + csFieldName; \
        auto csFieldResult = parser.get<decltype(obj.BB_FIELD_VAR(x))>(csFieldPath);              \
        if (csFieldResult.isOk()) {                                                               \
            obj.BB_FIELD_VAR(x) = csFieldResult.value();                                          \
        } else if (BB_FIELD_REQUIRED(x) ||                                                        \
                   csFieldResult.error().code !=                                                 \
                       ::bbcore::config::ConfigStatus::Code::KeyNotFound) {                    \
            return ::bbcore::Result<decltype(obj),                                               \
                                        ::bbcore::config::ConfigStatus>::Err(                    \
                csFieldResult.error());                                                           \
        }                                                                                         \
    }

#define BB_WRITE_FIELD(x)                                                                         \
    {                                                                                             \
        const std::string csFieldName = BB_FIELD_NAME(x);                                         \
        const std::string csFieldPath = prefix.empty() ? csFieldName : prefix + "." + csFieldName; \
        auto csFieldResult = parser.set<std::decay<decltype(obj.BB_FIELD_VAR(x))>::type>(         \
            csFieldPath, obj.BB_FIELD_VAR(x));                                                    \
        if (!csFieldResult.isOk()) {                                                              \
            return ::bbcore::Result<void, ::bbcore::config::ConfigStatus>::Err(           \
                csFieldResult.error());                                                           \
        }                                                                                         \
    }

// =========================================================
// Registration macro
// =========================================================

// Registers a struct for field-by-field config parsing. Fields are required by
// default; wrap optional fields with BB_OPT.
//   BB_CONFIG_SERDE(ServerConfig, host, port, BB_OPT(tls))
#define BB_CONFIG_SERDE(Type, ...)                                                                \
    template <>                                                                                   \
    struct ::bbcore::config::ConfigSerde<Type> {                                              \
        static ::bbcore::Result<Type, ::bbcore::config::ConfigStatus> parse(              \
            const ::bbcore::config::ConfigParser& parser, const std::string& prefix) {        \
            Type obj{};                                                                           \
            BB_PASTE(BB_PARSE_FIELD, __VA_ARGS__)                                                 \
            return ::bbcore::Result<Type, ::bbcore::config::ConfigStatus>::Ok(            \
                std::move(obj));                                                                  \
        }                                                                                         \
        static ::bbcore::Result<void, ::bbcore::config::ConfigStatus> write(              \
            ::bbcore::config::ConfigParser& parser, const std::string& prefix,                \
            const Type& obj) {                                                                    \
            BB_PASTE(BB_WRITE_FIELD, __VA_ARGS__)                                                 \
            return ::bbcore::Result<void, ::bbcore::config::ConfigStatus>::Ok();         \
        }                                                                                         \
    };

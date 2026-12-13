#pragma once

// ConfigParser.hpp — internal facade; users get one from ConfigParserFactory.

#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "bbcore/common/Env.hpp"
#include "bbcore/config/IConfig.hpp"
#include "bbcore/config/ConfigSerde.hpp"
#include "bbcore/config/ConfigTypes.hpp"
#include "bbcore/config/ConfigValue.hpp"

namespace bbcore {
namespace config {

class ConfigParserFactory;

namespace detail {

template <typename T>
struct IsVector : std::false_type {};

template <typename T>
struct IsVector<std::vector<T>> : std::true_type {};

// True when ConfigSerde<T> was specialized by BB_CONFIG_SERDE.
template <typename T, typename = void>
struct HasConfigSerde : std::false_type {};

template <typename T>
struct HasConfigSerde<
    T, decltype((void)ConfigSerde<T>::parse(std::declval<const ConfigParser&>(),
                                            std::declval<const std::string&>()),
                void())> : std::true_type {};

} // namespace detail

// Internal facade. Users get one from ConfigParserFactory::create and call
// get<T>/set<T>; they do not include this header directly.
class ConfigParser {
public:
    Result<void, ConfigStatus> parseFile(const std::string& path) {
        ConfigStatus status = m_config->parseFile(path);
        if (!status.isOk()) {
            return Result<void, ConfigStatus>::Err(status);
        }
        return Result<void, ConfigStatus>::Ok();
    }

    Result<void, ConfigStatus> parseString(const std::string& text) {
        ConfigStatus status = m_config->parseString(text);
        if (!status.isOk()) {
            return Result<void, ConfigStatus>::Err(status);
        }
        return Result<void, ConfigStatus>::Ok();
    }

    bool has(const std::string& key) const { return m_config->has(key); }

    template <typename T>
    Result<T, ConfigStatus> get(const std::string& key) const {
        return getImpl<T>(key, detail::IsVector<T>(), detail::HasConfigSerde<T>());
    }

    // Array element access: reads element `index` of the array at `key` and
    // converts it to T, e.g. get<Clazz>("list", 1).
    template <typename T>
    Result<T, ConfigStatus> get(const std::string& key, std::size_t index) const {
        std::vector<std::string> items;
        ConfigStatus status = m_config->getArray(key, items);
        if (!status.isOk()) {
            return Result<T, ConfigStatus>::Err(status);
        }
        if (index >= items.size()) {
            return Result<T, ConfigStatus>::Err(
                ConfigStatus{ConfigStatus::Code::KeyNotFound,
                             "index out of range: '" + key + "[" + std::to_string(index) + "]'"});
        }
        Result<T, std::string> parsed = ConfigValue<T>::parse(items[index]);
        if (parsed.isErr()) {
            return Result<T, ConfigStatus>::Err(
                ConfigStatus{ConfigStatus::Code::TypeMismatch, parsed.error()});
        }
        return Result<T, ConfigStatus>::Ok(parsed.value());
    }

    // Environment variable wins over the file value when it is set.
    template <typename T>
    Result<T, ConfigStatus> getEnvFirst(const std::string& envKey, const std::string& key) const {
        if (!envKey.empty()) {
            std::string envValue;
            if (common::getEnv(envKey, envValue)) {
                Result<T, std::string> parsed = ConfigValue<T>::parse(envValue);
                if (parsed.isErr()) {
                    return Result<T, ConfigStatus>::Err(
                        ConfigStatus{ConfigStatus::Code::TypeMismatch, parsed.error()});
                }
                return Result<T, ConfigStatus>::Ok(parsed.value());
            }
        }
        return get<T>(key);
    }

    template <typename T>
    T getOr(const std::string& key, T defaultValue) const {
        Result<T, ConfigStatus> result = get<T>(key);
        return result.isOk() ? result.value() : std::move(defaultValue);
    }

    template <typename T>
    Result<void, ConfigStatus> set(const std::string& key, const T& value) {
        return setImpl(key, value, detail::IsVector<T>(), detail::HasConfigSerde<T>());
    }

    Result<void, ConfigStatus> save(const std::string& path) const {
        ConfigStatus status = m_config->save(path);
        if (!status.isOk()) {
            return Result<void, ConfigStatus>::Err(status);
        }
        return Result<void, ConfigStatus>::Ok();
    }

private:
    // Only ConfigParserFactory may build a parser, so a nullptr backend cannot
    // be handed in from outside.
    friend class ConfigParserFactory;

    explicit ConfigParser(std::unique_ptr<IConfig> config) : m_config(std::move(config)) {}

    template <typename T>
    Result<T, ConfigStatus> getImpl(const std::string& key, std::false_type,
                                    std::false_type) const {
        std::string text;
        ConfigStatus status = m_config->getString(key, text);
        if (!status.isOk()) {
            return Result<T, ConfigStatus>::Err(status);
        }
        Result<T, std::string> parsed = ConfigValue<T>::parse(text);
        if (parsed.isErr()) {
            return Result<T, ConfigStatus>::Err(
                ConfigStatus{ConfigStatus::Code::TypeMismatch, parsed.error()});
        }
        return Result<T, ConfigStatus>::Ok(parsed.value());
    }

    template <typename T>
    Result<T, ConfigStatus> getImpl(const std::string& key, std::true_type,
                                    std::false_type) const {
        using U = typename T::value_type;
        std::vector<std::string> items;
        ConfigStatus status = m_config->getArray(key, items);
        if (!status.isOk()) {
            return Result<T, ConfigStatus>::Err(status);
        }
        T values;
        for (const std::string& item : items) {
            Result<U, std::string> parsed = ConfigValue<U>::parse(item);
            if (parsed.isErr()) {
                return Result<T, ConfigStatus>::Err(
                    ConfigStatus{ConfigStatus::Code::TypeMismatch, parsed.error()});
            }
            values.push_back(std::move(parsed.value()));
        }
        return Result<T, ConfigStatus>::Ok(std::move(values));
    }

    template <typename T>
    Result<T, ConfigStatus> getImpl(const std::string& key, std::false_type,
                                    std::true_type) const {
        return ConfigSerde<T>::parse(*this, key);
    }

    template <typename T>
    Result<void, ConfigStatus> setImpl(const std::string& key, const T& value, std::false_type,
                                       std::false_type) {
        std::string error;
        if (!detail::ConfigValueValidator<T>::validate(value, error)) {
            return Result<void, ConfigStatus>::Err(
                ConfigStatus{ConfigStatus::Code::TypeMismatch, error});
        }
        ConfigStatus status =
            m_config->setScalar(key, ConfigValue<T>::type(), ConfigValue<T>::toString(value));
        if (!status.isOk()) {
            return Result<void, ConfigStatus>::Err(status);
        }
        return Result<void, ConfigStatus>::Ok();
    }

    template <typename T>
    Result<void, ConfigStatus> setImpl(const std::string& key, const T& value, std::true_type,
                                       std::false_type) {
        using U = typename T::value_type;
        std::vector<std::pair<ConfigNodeType, std::string>> items;
        for (const U& item : value) {
            std::string error;
            if (!detail::ConfigValueValidator<U>::validate(item, error)) {
                return Result<void, ConfigStatus>::Err(
                    ConfigStatus{ConfigStatus::Code::TypeMismatch, error});
            }
            items.push_back(std::make_pair(ConfigValue<U>::type(), ConfigValue<U>::toString(item)));
        }
        ConfigStatus status = m_config->setArray(key, items);
        if (!status.isOk()) {
            return Result<void, ConfigStatus>::Err(status);
        }
        return Result<void, ConfigStatus>::Ok();
    }

    template <typename T>
    Result<void, ConfigStatus> setImpl(const std::string& key, const T& value, std::false_type,
                                       std::true_type) {
        return ConfigSerde<T>::write(*this, key, value);
    }

    std::unique_ptr<IConfig> m_config;
};

} // namespace config
} // namespace bbcore

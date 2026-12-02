#pragma once

#include <cctype>
#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <functional>
#include <limits>
#include <memory>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "containers/Config.hpp"
#include "containers/stdx/Any.hpp"
#include "containers/stdx/Result.hpp"

namespace containers {

// Command-line parsing for C++14, Python-argparse style:
//
//   containers::CommandParser parser("demo", "demo program");
//   parser.addArgument<int>("--port", "-p").defaultValue(8080).help("listen port");
//   parser.addArgument<std::string>("input").help("input file");
//   parser.addFlag("--verbose", "-v").help("verbose output");
//
//   auto parsed = parser.parseArgs(argc, argv);
//   if (parsed.isErr()) { ... }
//   if (parsed.value().helpRequested()) { ... }
//   int port = parsed.value().get<int>("port");
//
// Names are inferred from their spelling: `--name` is a long option, `-n` is a
// short option, anything else is positional. Supported syntax: `--name value`,
// `--name=value`, `-n value`, `-nvalue`, `-n=value`, combined short flags
// (`-vq`), `--` to stop option parsing, and an automatic `--help`.

namespace detail {

enum class CommandParseStatus { Parsed, HelpRequested };

using CommandParseResult = Result<CommandParseStatus, std::string>;

inline std::string toLower(const std::string& text) {
    std::string result = text;
    for (std::size_t index = 0; index < result.size(); ++index) {
        result[index] = static_cast<char>(std::tolower(static_cast<unsigned char>(result[index])));
    }
    return result;
}

inline std::string trim(const std::string& text) {
    std::size_t begin = 0;
    while (begin < text.size() && std::isspace(static_cast<unsigned char>(text[begin]))) {
        ++begin;
    }
    std::size_t end = text.size();
    while (end > begin && std::isspace(static_cast<unsigned char>(text[end - 1]))) {
        --end;
    }
    return text.substr(begin, end - begin);
}

template <typename T, bool Signed = std::is_signed<T>::value>
struct IntegerParser;

template <typename T>
struct IntegerParser<T, true> {
    static Result<T, std::string> parse(const std::string& text) {
        if (text.empty()) {
            return Result<T, std::string>::Err("expected an integer, got an empty value");
        }
        errno = 0;
        char* end = nullptr;
        const long long value = std::strtoll(text.c_str(), &end, 10);
        if (end == text.c_str() || *end != '\0') {
            return Result<T, std::string>::Err("expected an integer, got '" + text + "'");
        }
        if (errno == ERANGE || value < static_cast<long long>(std::numeric_limits<T>::min()) ||
            value > static_cast<long long>(std::numeric_limits<T>::max())) {
            return Result<T, std::string>::Err("integer out of range: '" + text + "'");
        }
        return Result<T, std::string>::Ok(static_cast<T>(value));
    }
};

template <typename T>
struct IntegerParser<T, false> {
    static Result<T, std::string> parse(const std::string& text) {
        if (text.empty()) {
            return Result<T, std::string>::Err(
                "expected a non-negative integer, got an empty value");
        }
        if (text[0] == '-') {
            return Result<T, std::string>::Err("expected a non-negative integer, got '" + text +
                                               "'");
        }
        errno = 0;
        char* end = nullptr;
        const unsigned long long value = std::strtoull(text.c_str(), &end, 10);
        if (end == text.c_str() || *end != '\0') {
            return Result<T, std::string>::Err("expected a non-negative integer, got '" + text +
                                               "'");
        }
        if (errno == ERANGE ||
            value > static_cast<unsigned long long>(std::numeric_limits<T>::max())) {
            return Result<T, std::string>::Err("integer out of range: '" + text + "'");
        }
        return Result<T, std::string>::Ok(static_cast<T>(value));
    }
};

} // namespace detail

// Conversion customization point: specialize `CommandValue<T>` to teach the
// parser about a new type. `parse` returns the value or a human-readable error;
// `toString` is used for help output; `typeName` labels the value in usage.
template <typename T, typename Enable = void>
struct CommandValue {
    static_assert(!std::is_same<T, T>::value,
                  "CommandValue<T> is not specialized; provide a containers::CommandValue<T> "
                  "specialization");
};

template <>
struct CommandValue<std::string> {
    static Result<std::string, std::string> parse(const std::string& text) {
        return Result<std::string, std::string>::Ok(text);
    }

    static std::string toString(const std::string& value) { return value; }
    static const char* typeName() { return "string"; }
};

template <>
struct CommandValue<bool> {
    static Result<bool, std::string> parse(const std::string& text) {
        const std::string lower = detail::toLower(text);
        if (lower == "true" || lower == "1" || lower == "yes" || lower == "on") {
            return Result<bool, std::string>::Ok(true);
        }
        if (lower == "false" || lower == "0" || lower == "no" || lower == "off") {
            return Result<bool, std::string>::Ok(false);
        }
        return Result<bool, std::string>::Err(
            "expected a boolean (true/false, 1/0, yes/no, on/off), got '" + text + "'");
    }

    static std::string toString(bool value) { return value ? "true" : "false"; }
    static const char* typeName() { return "bool"; }
};

template <typename T>
struct CommandValue<T, typename std::enable_if<
    std::is_integral<T>::value && !std::is_same<T, bool>::value>::type> {
    static Result<T, std::string> parse(const std::string& text) {
        if (text.empty()) {
            return Result<T, std::string>::Err("expected an integer, got an empty value");
        }
        if (std::isspace(static_cast<unsigned char>(text[0]))) {
            return Result<T, std::string>::Err("expected an integer, got '" + text + "'");
        }
        return detail::IntegerParser<T>::parse(text);
    }

    static std::string toString(T value) { return std::to_string(value); }
    static const char* typeName() { return "integer"; }
};

template <typename T>
struct CommandValue<T, typename std::enable_if<std::is_floating_point<T>::value>::type> {
    static Result<T, std::string> parse(const std::string& text) {
        if (text.empty()) {
            return Result<T, std::string>::Err("expected a number, got an empty value");
        }
        if (std::isspace(static_cast<unsigned char>(text[0]))) {
            return Result<T, std::string>::Err("expected a number, got '" + text + "'");
        }
        errno = 0;
        char* end = nullptr;
        const long double value = std::strtold(text.c_str(), &end);
        if (end == text.c_str() || *end != '\0') {
            return Result<T, std::string>::Err("expected a number, got '" + text + "'");
        }
        if (errno == ERANGE) {
            return Result<T, std::string>::Err("number out of range: '" + text + "'");
        }
        return Result<T, std::string>::Ok(static_cast<T>(value));
    }

    static std::string toString(T value) { return std::to_string(value); }
    static const char* typeName() { return "number"; }
};

template <typename T>
struct CommandValue<std::vector<T>, void> {
    static Result<std::vector<T>, std::string> parse(const std::string& text) {
        std::vector<T> values;
        if (text.empty()) {
            return Result<std::vector<T>, std::string>::Ok(std::move(values));
        }
        std::size_t start = 0;
        while (true) {
            const std::size_t comma = text.find(',', start);
            const std::string item = detail::trim(
                text.substr(start, comma == std::string::npos ? std::string::npos : comma - start));
            Result<T, std::string> parsed = CommandValue<T>::parse(item);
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

    static std::string toString(const std::vector<T>& values) {
        std::string result;
        for (std::size_t index = 0; index < values.size(); ++index) {
            if (index != 0) {
                result += ",";
            }
            result += CommandValue<T>::toString(values[index]);
        }
        return result;
    }

    static const char* typeName() { return "list"; }
};

namespace detail {

class CommandOptionBase {
public:
    CommandOptionBase(std::string optionName, char shortName, std::string optionHelp, bool isFlag)
        : m_name(std::move(optionName)),
          m_shortName(shortName),
          m_help(std::move(optionHelp)),
          m_isFlag(isFlag) {}

    virtual ~CommandOptionBase() {}

    const std::string& name() const noexcept { return m_name; }
    char shortName() const noexcept { return m_shortName; }
    const std::string& help() const noexcept { return m_help; }
    bool isFlag() const noexcept { return m_isFlag; }
    bool isPositional() const noexcept { return m_positional; }
    bool isRequired() const noexcept { return m_required; }
    bool isSet() const noexcept { return m_set; }

    void markPositional() noexcept { m_positional = true; }
    void setRequired(bool required) noexcept { m_required = required; }
    void setHelp(std::string text) { m_help = std::move(text); }

    virtual bool assign(const std::string& text, std::string& error) = 0;
    virtual void setFlag() {}
    virtual void reset() = 0;
    virtual std::string defaultValueText() const = 0;
    virtual const char* typeName() const = 0;

protected:
    std::string m_name;
    char m_shortName;
    std::string m_help;
    bool m_isFlag;
    bool m_positional = false;
    bool m_required = false;
    bool m_set = false;
};

class CommandFlag : public CommandOptionBase {
public:
    CommandFlag(std::string optionName, char shortName, std::string optionHelp)
        : CommandOptionBase(std::move(optionName), shortName, std::move(optionHelp), true) {}

    bool value() const noexcept { return m_value; }

    bool assign(const std::string&, std::string& error) override {
        error = "flag '--" + m_name + "' does not take a value";
        return false;
    }

    void setFlag() override {
        m_value = true;
        m_set = true;
    }

    void reset() override {
        m_value = false;
        m_set = false;
    }

    std::string defaultValueText() const override { return "false"; }
    const char* typeName() const override { return "flag"; }

private:
    bool m_value = false;
};

template <typename T>
class CommandOption : public CommandOptionBase {
    static_assert(std::is_copy_constructible<T>::value,
                  "CommandOption<T> requires a copy-constructible T");
    static_assert(std::is_copy_assignable<T>::value,
                  "CommandOption<T> requires a copy-assignable T");
    static_assert(std::is_move_assignable<T>::value,
                  "CommandOption<T> requires a move-assignable T");

public:
    CommandOption(std::string optionName, char shortName, std::string optionHelp, T initialValue)
        : CommandOptionBase(std::move(optionName), shortName, std::move(optionHelp), false),
          m_value(std::move(initialValue)),
          m_defaultValue(m_value) {}

    const T& value() const noexcept { return m_value; }

    CommandOption& defaultValue(T newDefault) {
        m_defaultValue = std::move(newDefault);
        if (!m_set) {
            m_value = m_defaultValue;
        }
        return *this;
    }

    bool assign(const std::string& text, std::string& error) override {
        Result<T, std::string> parsed = CommandValue<T>::parse(text);
        if (parsed.isErr()) {
            error = (m_positional ? "<" + m_name + ">" : "--" + m_name) + ": " + parsed.error();
            return false;
        }
        m_value = std::move(parsed.value());
        m_set = true;
        return true;
    }

    void reset() override {
        m_value = m_defaultValue;
        m_set = false;
    }

    std::string defaultValueText() const override {
        return CommandValue<T>::toString(m_defaultValue);
    }

    const char* typeName() const override { return CommandValue<T>::typeName(); }

private:
    T m_value;
    T m_defaultValue;
};

} // namespace detail

// Python-argparse-style namespace: the result of `CommandParser::parseArgs`.
class CommandArgs {
public:
    CommandArgs() = default;

    bool helpRequested() const noexcept { return m_helpRequested; }
    bool has(const std::string& name) const { return m_values.find(name) != m_values.end(); }
    bool isSet(const std::string& name) const { return m_provided.find(name) != m_provided.end(); }

    template <typename T>
    T get(const std::string& name) const {
        const T* value = find<T>(name);
        if (value == nullptr) {
            throw std::invalid_argument("argument '" + name +
                                        "' is missing or has a different type");
        }
        return *value;
    }

    template <typename T>
    Result<T, std::string> tryGet(const std::string& name) const {
        const T* value = find<T>(name);
        if (value == nullptr) {
            return Result<T, std::string>::Err("argument '" + name +
                                               "' is missing or has a different type");
        }
        return Result<T, std::string>::Ok(*value);
    }

private:
    friend class CommandParser;

    template <typename T>
    const T* find(const std::string& name) const {
        std::unordered_map<std::string, Any>::const_iterator found = m_values.find(name);
        if (found == m_values.end()) {
            return nullptr;
        }
        return found->second.get<T>();
    }

    std::unordered_map<std::string, Any> m_values;
    std::unordered_set<std::string> m_provided;
    bool m_helpRequested = false;
};

template <typename T>
class ArgumentBuilder {
public:
    explicit ArgumentBuilder(detail::CommandOption<T>& option) : m_option(&option) {}

    ArgumentBuilder& defaultValue(T value) {
        m_option->defaultValue(std::move(value));
        if (m_option->isPositional()) {
            m_option->setRequired(false);
        }
        return *this;
    }

    ArgumentBuilder& help(std::string text) {
        m_option->setHelp(std::move(text));
        return *this;
    }

    ArgumentBuilder& required(bool required = true) {
        m_option->setRequired(required);
        return *this;
    }

private:
    detail::CommandOption<T>* m_option;
};

class FlagBuilder {
public:
    explicit FlagBuilder(detail::CommandFlag& flag) : m_flag(&flag) {}

    FlagBuilder& help(std::string text) {
        m_flag->setHelp(std::move(text));
        return *this;
    }

    FlagBuilder& required(bool required = true) {
        m_flag->setRequired(required);
        return *this;
    }

private:
    detail::CommandFlag* m_flag;
};

class CommandParser {
public:
    explicit CommandParser(std::string program, std::string description = std::string())
        : m_program(std::move(program)), m_description(std::move(description)) {
        std::unique_ptr<detail::CommandFlag> helpFlag(
            new detail::CommandFlag("help", '\0', "show this help message and exit"));
        m_helpFlag = helpFlag.get();
        registerOption(std::move(helpFlag));
    }

    template <typename T, typename... Names>
    ArgumentBuilder<T> addArgument(Names&&... names) {
        static_assert(std::is_default_constructible<T>::value,
                      "addArgument<T> requires a default-constructible T");
        std::vector<std::string> nameList;
        collectNames(nameList, std::forward<Names>(names)...);
        ParsedNames parsed = parseNames(nameList);
        if (parsed.hasPositional) {
            detail::CommandOption<T>& created =
                addPositional<T>(parsed.positionalName, std::string(), T(), true);
            registerArgument(parsed.positionalName, created);
            return ArgumentBuilder<T>(created);
        }
        const std::string longName =
            parsed.hasLong ? parsed.longName : std::string(1, parsed.shortName);
        detail::CommandOption<T>& created =
            addOption<T>(longName, parsed.shortName, std::string(), T());
        registerArgument(longName, created);
        return ArgumentBuilder<T>(created);
    }

    template <typename... Names>
    FlagBuilder addFlag(Names&&... names) {
        std::vector<std::string> nameList;
        collectNames(nameList, std::forward<Names>(names)...);
        ParsedNames parsed = parseNames(nameList);
        if (parsed.hasPositional) {
            throw std::invalid_argument("flags cannot be positional");
        }
        const std::string longName =
            parsed.hasLong ? parsed.longName : std::string(1, parsed.shortName);
        std::unique_ptr<detail::CommandFlag> created(
            new detail::CommandFlag(longName, parsed.shortName, std::string()));
        detail::CommandFlag* raw = created.get();
        registerOption(std::move(created));
        registerFlag(longName, *raw);
        return FlagBuilder(*raw);
    }

    CS_NODISCARD Result<CommandArgs, std::string> parseArgs(int argc,
                                                            const char* const* argv) {
        std::vector<std::string> args;
        for (int index = 1; index < argc; ++index) {
            args.emplace_back(argv[index]);
        }
        return parseArgs(args);
    }

    CS_NODISCARD Result<CommandArgs, std::string> parseArgs(
        const std::vector<std::string>& args) {
        detail::CommandParseResult result = parse(args);
        if (result.isErr()) {
            return Result<CommandArgs, std::string>::Err(result.error());
        }

        CommandArgs parsed;
        if (result.value() == detail::CommandParseStatus::HelpRequested) {
            parsed.m_helpRequested = true;
            return Result<CommandArgs, std::string>::Ok(std::move(parsed));
        }

        for (const auto& entry : m_arguments) {
            parsed.m_values[entry.name] = entry.value();
            if (entry.option->isSet()) {
                parsed.m_provided.insert(entry.name);
            }
        }
        return Result<CommandArgs, std::string>::Ok(std::move(parsed));
    }

    std::string usage() const {
        std::string result = "Usage: " + m_program;
        bool hasOptions = false;
        for (const auto& current : m_options) {
            if (!current->isPositional()) {
                hasOptions = true;
                break;
            }
        }
        if (hasOptions) {
            result += " [options]";
        }
        for (const auto* current : m_positionals) {
            result += current->isRequired() ? " <" + current->name() + ">"
                                            : " [<" + current->name() + ">]";
        }
        return result;
    }

    std::string help() const {
        std::ostringstream out;
        out << usage() << "\n";
        if (!m_description.empty()) {
            out << "\n" << m_description << "\n";
        }

        std::vector<std::pair<std::string, std::string>> optionRows;
        for (const auto& current : m_options) {
            if (current->isPositional()) {
                continue;
            }
            optionRows.push_back(
                std::make_pair(optionLabel(*current), optionDescription(*current)));
        }
        if (!optionRows.empty()) {
            out << "\nOptions:\n";
            writeRows(out, optionRows);
        }

        std::vector<std::pair<std::string, std::string>> argumentRows;
        for (const auto* current : m_positionals) {
            argumentRows.push_back(
                std::make_pair(positionalLabel(*current), optionDescription(*current)));
        }
        if (!argumentRows.empty()) {
            out << "\nArguments:\n";
            writeRows(out, argumentRows);
        }

        return out.str();
    }

private:
    struct ParsedNames {
        std::string longName;
        std::string positionalName;
        char shortName = '\0';
        bool hasLong = false;
        bool hasShort = false;
        bool hasPositional = false;
    };

    struct RegisteredArgument {
        std::string name;
        detail::CommandOptionBase* option = nullptr;
        std::function<Any()> value;
    };

    static void collectNames(std::vector<std::string>&) {}

    template <typename First, typename... Rest>
    static void collectNames(std::vector<std::string>& out, First&& first, Rest&&... rest) {
        out.emplace_back(std::forward<First>(first));
        collectNames(out, std::forward<Rest>(rest)...);
    }

    static ParsedNames parseNames(const std::vector<std::string>& names) {
        ParsedNames parsed;
        for (const std::string& name : names) {
            if (name.empty()) {
                throw std::invalid_argument("argument name must not be empty");
            }
            if (name[0] == '-') {
                if (name.size() == 2) {
                    if (name[1] == '-' || name[1] == '=') {
                        throw std::invalid_argument("invalid option name '" + name + "'");
                    }
                    if (parsed.hasShort) {
                        throw std::invalid_argument("multiple short names for one argument");
                    }
                    parsed.shortName = name[1];
                    parsed.hasShort = true;
                } else if (name.size() > 2 && name[1] == '-') {
                    const std::string longName = name.substr(2);
                    if (longName.empty() || longName[0] == '-' ||
                        longName.find('=') != std::string::npos) {
                        throw std::invalid_argument("invalid option name '" + name + "'");
                    }
                    if (parsed.hasLong) {
                        throw std::invalid_argument("multiple long names for one argument");
                    }
                    parsed.longName = longName;
                    parsed.hasLong = true;
                } else {
                    throw std::invalid_argument("invalid option name '" + name + "'");
                }
            } else {
                if (parsed.hasPositional) {
                    throw std::invalid_argument("multiple positional names for one argument");
                }
                parsed.positionalName = name;
                parsed.hasPositional = true;
            }
        }
        if (parsed.hasPositional && (parsed.hasLong || parsed.hasShort)) {
            throw std::invalid_argument("cannot mix positional and option names");
        }
        if (!parsed.hasPositional && !parsed.hasLong && !parsed.hasShort) {
            throw std::invalid_argument("argument needs at least one name");
        }
        return parsed;
    }

    void registerOption(std::unique_ptr<detail::CommandOptionBase> created) {
        if (created->name().empty()) {
            throw std::invalid_argument("option name must not be empty");
        }
        if (m_longIndex.find(created->name()) != m_longIndex.end()) {
            throw std::invalid_argument("duplicate option '--" + created->name() + "'");
        }
        if (created->shortName() != '\0' &&
            m_shortIndex.find(created->shortName()) != m_shortIndex.end()) {
            throw std::invalid_argument(std::string("duplicate short option '-") +
                                        created->shortName() + "'");
        }

        detail::CommandOptionBase* raw = created.get();
        m_longIndex[raw->name()] = raw;
        if (raw->shortName() != '\0') {
            m_shortIndex[raw->shortName()] = raw;
        }
        m_options.push_back(std::move(created));
    }

    template <typename T>
    detail::CommandOption<T>& addOption(const std::string& name, char shortName,
                                        const std::string& optionHelp, T defaultValue) {
        std::unique_ptr<detail::CommandOption<T>> created(
            new detail::CommandOption<T>(name, shortName, optionHelp, std::move(defaultValue)));
        detail::CommandOption<T>* raw = created.get();
        registerOption(std::move(created));
        return *raw;
    }

    template <typename T>
    detail::CommandOption<T>& addPositional(std::string name, std::string optionHelp,
                                            T defaultValue, bool required) {
        std::unique_ptr<detail::CommandOption<T>> created(
            new detail::CommandOption<T>(std::move(name), '\0', std::move(optionHelp),
                                         std::move(defaultValue)));
        created->markPositional();
        created->setRequired(required);
        detail::CommandOption<T>* raw = created.get();
        m_positionals.push_back(raw);
        m_options.push_back(std::move(created));
        return *raw;
    }

    template <typename T>
    void registerArgument(const std::string& name, detail::CommandOption<T>& created) {
        RegisteredArgument entry;
        entry.name = name;
        entry.option = &created;
        entry.value = [&created]() { return Any(created.value()); };
        m_arguments.push_back(std::move(entry));
    }

    void registerFlag(const std::string& name, detail::CommandFlag& created) {
        RegisteredArgument entry;
        entry.name = name;
        entry.option = &created;
        entry.value = [&created]() { return Any(created.value()); };
        m_arguments.push_back(std::move(entry));
    }

    detail::CommandParseResult parse(const std::vector<std::string>& args) {
        resetAll();

        std::size_t positionalIndex = 0;
        bool afterTerminator = false;
        std::string error;

        for (std::size_t index = 0; index < args.size(); ++index) {
            const std::string& token = args[index];

            if (afterTerminator) {
                if (!assignPositional(token, positionalIndex, error)) {
                    return detail::CommandParseResult::Err(error);
                }
                continue;
            }

            if (token == "--") {
                afterTerminator = true;
                continue;
            }

            if (token.size() > 2 && token[0] == '-' && token[1] == '-') {
                const std::string body = token.substr(2);
                const std::size_t equals = body.find('=');
                const std::string name = equals == std::string::npos ? body : body.substr(0, equals);
                const bool hasInlineValue = equals != std::string::npos;

                std::unordered_map<std::string, detail::CommandOptionBase*>::const_iterator found =
                    m_longIndex.find(name);
                if (found == m_longIndex.end()) {
                    return detail::CommandParseResult::Err("unknown option '--" + name + "'");
                }

                detail::CommandOptionBase* current = found->second;
                if (current->isFlag()) {
                    if (hasInlineValue) {
                        return detail::CommandParseResult::Err("option '--" + name +
                                                               "' does not take a value");
                    }
                    current->setFlag();
                    continue;
                }

                if (hasInlineValue) {
                    if (!current->assign(body.substr(equals + 1), error)) {
                        return detail::CommandParseResult::Err(error);
                    }
                    continue;
                }

                if (index + 1 >= args.size()) {
                    return detail::CommandParseResult::Err("option '--" + name +
                                                           "' requires a value");
                }
                if (!current->assign(args[++index], error)) {
                    return detail::CommandParseResult::Err(error);
                }
                continue;
            }

            if (token.size() > 1 && token[0] == '-') {
                for (std::size_t offset = 1; offset < token.size(); ++offset) {
                    const char shortName = token[offset];
                    std::unordered_map<char, detail::CommandOptionBase*>::const_iterator found =
                        m_shortIndex.find(shortName);
                    if (found == m_shortIndex.end()) {
                        return detail::CommandParseResult::Err(std::string("unknown option '-") +
                                                               shortName + "'");
                    }

                    detail::CommandOptionBase* current = found->second;
                    if (current->isFlag()) {
                        current->setFlag();
                        continue;
                    }

                    std::string attached = token.substr(offset + 1);
                    bool hadEquals = false;
                    if (!attached.empty() && attached[0] == '=') {
                        attached.erase(0, 1);
                        hadEquals = true;
                    }

                    if (!attached.empty() || hadEquals) {
                        if (!current->assign(attached, error)) {
                            return detail::CommandParseResult::Err(error);
                        }
                    } else {
                        if (index + 1 >= args.size()) {
                            return detail::CommandParseResult::Err(std::string("option '-") +
                                                                   shortName +
                                                                   "' requires a value");
                        }
                        if (!current->assign(args[++index], error)) {
                            return detail::CommandParseResult::Err(error);
                        }
                    }
                    break;
                }
                continue;
            }

            if (!assignPositional(token, positionalIndex, error)) {
                return detail::CommandParseResult::Err(error);
            }
        }

        if (m_helpFlag->isSet()) {
            return detail::CommandParseResult::Ok(detail::CommandParseStatus::HelpRequested);
        }

        for (const auto& current : m_options) {
            if (!current->isRequired() || current->isSet()) {
                continue;
            }
            if (current->isPositional()) {
                return detail::CommandParseResult::Err("missing required argument '<" +
                                                       current->name() + ">'");
            }
            return detail::CommandParseResult::Err("missing required option '--" +
                                                   current->name() + "'");
        }

        return detail::CommandParseResult::Ok(detail::CommandParseStatus::Parsed);
    }

    bool assignPositional(const std::string& token, std::size_t& index, std::string& error) {
        if (index >= m_positionals.size()) {
            error = "unexpected argument '" + token + "'";
            return false;
        }
        detail::CommandOptionBase* current = m_positionals[index++];
        return current->assign(token, error);
    }

    void resetAll() {
        for (auto& current : m_options) {
            current->reset();
        }
    }

    static std::string optionLabel(const detail::CommandOptionBase& current) {
        std::string label;
        if (current.shortName() != '\0') {
            label = std::string("  -") + current.shortName() + ", --" + current.name();
        } else {
            label = "      --" + current.name();
        }
        if (!current.isFlag()) {
            label += " <";
            label += current.typeName();
            label += ">";
        }
        return label;
    }

    static std::string positionalLabel(const detail::CommandOptionBase& current) {
        return current.isRequired() ? "  <" + current.name() + ">"
                                    : "  [<" + current.name() + ">]";
    }

    static std::string optionDescription(const detail::CommandOptionBase& current) {
        std::string description = current.help();
        if (current.isRequired()) {
            if (!description.empty()) {
                description += " ";
            }
            description += "(required)";
        } else if (!current.isFlag()) {
            if (!description.empty()) {
                description += " ";
            }
            description += "(default: " + current.defaultValueText() + ")";
        }
        return description;
    }

    static void writeRows(std::ostream& out,
                          const std::vector<std::pair<std::string, std::string>>& rows) {
        std::size_t width = 0;
        for (const auto& row : rows) {
            if (row.first.size() > width) {
                width = row.first.size();
            }
        }
        for (const auto& row : rows) {
            out << row.first;
            if (!row.second.empty()) {
                out << std::string(width - row.first.size() + 2, ' ') << row.second;
            }
            out << "\n";
        }
    }

    std::string m_program;
    std::string m_description;
    std::vector<std::unique_ptr<detail::CommandOptionBase>> m_options;
    std::vector<detail::CommandOptionBase*> m_positionals;
    std::unordered_map<std::string, detail::CommandOptionBase*> m_longIndex;
    std::unordered_map<char, detail::CommandOptionBase*> m_shortIndex;
    detail::CommandFlag* m_helpFlag = nullptr;
    std::vector<RegisteredArgument> m_arguments;
};

} // namespace containers

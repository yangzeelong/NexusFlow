#pragma once

// IniConfig.hpp - built-in INI implementation (IniConfig), no third-party
// dependency.
//
// Syntax:
//   - `[section]` starts a section; keys inside it are addressed as
//     "section.key". A section name may contain dots, so `[a.b]` + `c=1`
//     addresses "a.b.c".
//   - `key = value` and `key: value` are both accepted; the first `=` or `:`
//     splits the line. Keys and values are trimmed.
//   - A line whose first non-whitespace character is `#` is a comment.
//     Consecutive `#` lines form a multi-line comment block. There are no
//     inline comments: `#` and `;` inside a value are kept as-is.
//   - A value wrapped in matching `"` or `'` quotes is unquoted on read; the
//     content is kept verbatim (no escape processing).
//   - Duplicate keys: the last value wins. Duplicate sections are merged.
//   - Arrays are comma-separated plain text: `ports = 8001, 8002, 8003`.
//     Items are trimmed; an empty value is an empty array. An item may not be
//     empty and may not contain a comma, so the only comma in an array value is
//     a separator. Quotes are not an array escape mechanism: a `"` inside an
//     array value is an ordinary character, so `a = "x,y"` is three items
//     (`"x`, `y"`) rather than one. Arrays are written back as plain text.
//   - Keys and section names are case-sensitive.
//
// Values are untyped text; ConfigParser::get<T> converts them through
// ConfigValue<T>. Write-back keeps the insertion order: top-level keys first,
// then sections in first-appearance order.

#include <cctype>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "bbcore/common/StringUtils.hpp"
#include "bbcore/config/ConfigTypes.hpp"
#include "bbcore/config/IConfig.hpp"
#include "bbcore/config/detail/KeyPath.hpp"

namespace bbcore {
namespace config {

class IniConfig : public IConfig {
public:
    ConfigStatus parseFile(const std::string& path) override {
        std::ifstream input(path);
        if (!input.is_open()) {
            return ConfigStatus{ConfigStatus::Code::FileNotFound, "cannot open '" + path + "'"};
        }
        std::ostringstream buffer;
        buffer << input.rdbuf();
        return parseString(buffer.str());
    }

    ConfigStatus parseString(const std::string& text) override {
        std::string content = text;
        // Drop a UTF-8 BOM so the first key is not prefixed with it.
        if (content.size() >= 3 && static_cast<unsigned char>(content[0]) == 0xEF &&
            static_cast<unsigned char>(content[1]) == 0xBB &&
            static_cast<unsigned char>(content[2]) == 0xBF) {
            content.erase(0, 3);
        }

        std::vector<Entry> entries;
        std::map<std::string, std::size_t> index;
        std::string section;
        std::istringstream input(content);
        std::string rawLine;
        std::size_t lineNumber = 0;
        while (std::getline(input, rawLine)) {
            ++lineNumber;
            const std::string line = common::trim(rawLine);
            if (line.empty() || line[0] == '#') {
                continue;
            }
            if (line[0] == '[') {
                const std::size_t close = line.find(']');
                if (close == std::string::npos) {
                    return failParse("line " + std::to_string(lineNumber) +
                                     ": unterminated section header");
                }
                if (!common::trim(line.substr(close + 1)).empty()) {
                    return failParse("line " + std::to_string(lineNumber) +
                                     ": unexpected text after section header");
                }
                section = common::trim(line.substr(1, close - 1));
                if (section.empty()) {
                    return failParse("line " + std::to_string(lineNumber) +
                                     ": empty section name");
                }
                continue;
            }

            const std::size_t equals = line.find('=');
            const std::size_t colon = line.find(':');
            std::size_t separator = std::string::npos;
            if (equals != std::string::npos && colon != std::string::npos) {
                separator = equals < colon ? equals : colon;
            } else if (equals != std::string::npos) {
                separator = equals;
            } else {
                separator = colon;
            }
            if (separator == std::string::npos) {
                return failParse("line " + std::to_string(lineNumber) +
                                 ": expected 'key=value' or '[section]'");
            }

            const std::string key = common::trim(line.substr(0, separator));
            if (key.empty()) {
                return failParse("line " + std::to_string(lineNumber) + ": empty key");
            }
            const std::string value = common::trim(line.substr(separator + 1));
            const std::string path = fullPath(section, key);
            std::map<std::string, std::size_t>::const_iterator found = index.find(path);
            if (found != index.end()) {
                entries[found->second].value = value;
            } else {
                index[path] = entries.size();
                entries.push_back(Entry{section, key, value});
            }
        }

        m_entries.swap(entries);
        m_index.swap(index);
        return ConfigStatus{};
    }

    bool has(const std::string& key) const override {
        return m_index.find(normalizePath(key)) != m_index.end();
    }

    ConfigStatus getString(const std::string& key, std::string& out) const override {
        const Entry* entry = find(key);
        if (entry == nullptr) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "key not found: '" + key + "'"};
        }
        out = unquote(entry->value);
        return ConfigStatus{};
    }

    ConfigStatus getArray(const std::string& key, std::vector<std::string>& out) const override {
        const Entry* entry = find(key);
        if (entry == nullptr) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "key not found: '" + key + "'"};
        }
        out.clear();
        if (entry->value.empty()) {
            return ConfigStatus{};
        }
        std::size_t start = 0;
        while (true) {
            const std::size_t comma = entry->value.find(',', start);
            const std::string item = common::trim(entry->value.substr(
                start, comma == std::string::npos ? std::string::npos : comma - start));
            // Mirrors setArray: an empty item is rejected instead of being
            // read back as a value no writer could have produced.
            if (item.empty()) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "array item is empty: '" + key + "'"};
            }
            out.push_back(item);
            if (comma == std::string::npos) {
                break;
            }
            start = comma + 1;
        }
        return ConfigStatus{};
    }

    ConfigStatus setScalar(const std::string& key, ConfigNodeType type,
                           const std::string& text) override {
        if (type == ConfigNodeType::Array) {
            return ConfigStatus{ConfigStatus::Code::Unsupported,
                                "use setArray for array values: '" + key + "'"};
        }
        if (text.find('\n') != std::string::npos || text.find('\r') != std::string::npos) {
            return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                "newline is not allowed in INI values: '" + key + "'"};
        }
        return store(key, formatValue(text));
    }

    ConfigStatus setArray(
        const std::string& key,
        const std::vector<std::pair<ConfigNodeType, std::string>>& items) override {
        std::string joined;
        for (std::size_t i = 0; i < items.size(); ++i) {
            // Items are trimmed so that what is written is exactly what
            // getArray reads back; quoting is not available for arrays.
            const std::string item = common::trim(items[i].second);
            if (item.empty()) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "array item cannot be empty: '" + key + "'"};
            }
            if (item.find(',') != std::string::npos) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "array item cannot contain ',': '" + key + "'"};
            }
            if (item.find('\n') != std::string::npos || item.find('\r') != std::string::npos) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "newline is not allowed in INI values: '" + key + "'"};
            }
            if (i != 0) {
                joined += ',';
            }
            joined += item;
        }
        return store(key, joined);
    }

    ConfigStatus save(const std::string& path) const override {
        std::ofstream output(path);
        if (!output.is_open()) {
            return ConfigStatus{ConfigStatus::Code::FileNotFound, "cannot write '" + path + "'"};
        }

        // Group entries by section while keeping first-appearance order.
        std::vector<std::string> sectionOrder;
        std::map<std::string, std::vector<const Entry*>> grouped;
        for (const Entry& entry : m_entries) {
            if (grouped.find(entry.section) == grouped.end()) {
                sectionOrder.push_back(entry.section);
            }
            grouped[entry.section].push_back(&entry);
        }

        std::vector<std::string> order;
        if (grouped.find(std::string()) != grouped.end()) {
            order.push_back(std::string());
        }
        for (const std::string& name : sectionOrder) {
            if (!name.empty()) {
                order.push_back(name);
            }
        }

        bool wroteBlock = false;
        for (const std::string& name : order) {
            if (wroteBlock) {
                output << '\n';
            }
            if (!name.empty()) {
                output << '[' << name << "]\n";
            }
            for (const Entry* entry : grouped[name]) {
                output << entry->key << '=' << entry->value << '\n';
            }
            wroteBlock = true;
        }

        if (!output) {
            return ConfigStatus{ConfigStatus::Code::WriteError, "cannot write '" + path + "'"};
        }
        return ConfigStatus{};
    }

private:
    struct Entry {
        std::string section;
        std::string key;
        std::string value;
    };

    static std::vector<std::string> splitTrimmedPath(const std::string& path) {
        const std::vector<std::string> raw = detail::splitKeyPath(path);
        std::vector<std::string> segments;
        for (const std::string& segment : raw) {
            const std::string trimmed = common::trim(segment);
            if (!trimmed.empty()) {
                segments.push_back(trimmed);
            }
        }
        return segments;
    }

    static std::string normalizePath(const std::string& path) {
        const std::vector<std::string> segments = splitTrimmedPath(path);
        std::string result;
        for (std::size_t i = 0; i < segments.size(); ++i) {
            if (i != 0) {
                result += '.';
            }
            result += segments[i];
        }
        return result;
    }

    static std::string fullPath(const std::string& section, const std::string& key) {
        return normalizePath(section.empty() ? key : section + "." + key);
    }

    static std::string unquote(const std::string& value) {
        if (value.size() >= 2 && (value.front() == '"' || value.front() == '\'') &&
            value.back() == value.front()) {
            return value.substr(1, value.size() - 2);
        }
        return value;
    }

    static bool needsQuoting(const std::string& value) {
        if (value.empty()) {
            return false;
        }
        if (std::isspace(static_cast<unsigned char>(value.front())) ||
            std::isspace(static_cast<unsigned char>(value.back()))) {
            return true;
        }
        return value.size() >= 2 && value.front() == value.back() &&
               (value.front() == '"' || value.front() == '\'');
    }

    static std::string formatValue(const std::string& value) {
        if (!needsQuoting(value)) {
            return value;
        }
        return '"' + value + '"';
    }

    // Rejects keys that would not survive a write/parse round-trip.
    static ConfigStatus validatePath(const std::string& path) {
        const std::vector<std::string> segments = splitTrimmedPath(path);
        for (std::size_t i = 0; i < segments.size(); ++i) {
            const std::string& segment = segments[i];
            if (segment.find('\n') != std::string::npos ||
                segment.find('\r') != std::string::npos) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "newline is not allowed in INI keys: '" + path + "'"};
            }
            if (i + 1 == segments.size()) {
                if (segment.find('=') != std::string::npos ||
                    segment.find(':') != std::string::npos) {
                    return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                        "key cannot contain '=' or ':': '" + path + "'"};
                }
                if (segment[0] == '#' || segment[0] == '[') {
                    return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                        "key cannot start with '#' or '[': '" + path + "'"};
                }
            } else if (segment.find(']') != std::string::npos) {
                return ConfigStatus{ConfigStatus::Code::TypeMismatch,
                                    "section name cannot contain ']': '" + path + "'"};
            }
        }
        return ConfigStatus{};
    }

    const Entry* find(const std::string& key) const {
        const std::map<std::string, std::size_t>::const_iterator found =
            m_index.find(normalizePath(key));
        if (found == m_index.end()) {
            return nullptr;
        }
        return &m_entries[found->second];
    }

    ConfigStatus store(const std::string& key, const std::string& value) {
        const std::string path = normalizePath(key);
        if (path.empty()) {
            return ConfigStatus{ConfigStatus::Code::KeyNotFound, "cannot set key: '" + key + "'"};
        }
        const ConfigStatus validation = validatePath(path);
        if (!validation.isOk()) {
            return validation;
        }
        std::map<std::string, std::size_t>::const_iterator found = m_index.find(path);
        if (found != m_index.end()) {
            m_entries[found->second].value = value;
            return ConfigStatus{};
        }
        const std::size_t dot = path.rfind('.');
        const std::string section = dot == std::string::npos ? std::string() : path.substr(0, dot);
        const std::string leaf = dot == std::string::npos ? path : path.substr(dot + 1);
        m_index[path] = m_entries.size();
        m_entries.push_back(Entry{section, leaf, value});
        return ConfigStatus{};
    }

    ConfigStatus failParse(const std::string& message) {
        m_entries.clear();
        m_index.clear();
        return ConfigStatus{ConfigStatus::Code::ParseError, message};
    }

    std::vector<Entry> m_entries;
    std::map<std::string, std::size_t> m_index;
};

} // namespace config
} // namespace bbcore

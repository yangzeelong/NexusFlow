#ifndef NEXUSFLOW_TESTS_TEST_SUPPORT_HPP
#define NEXUSFLOW_TESTS_TEST_SUPPORT_HPP

// Helpers shared by several unit-test translation units. Keeping one definition
// here avoids the per-file copies that used to drift apart (a TempYamlFile with
// three different name prefixes, three MemorySink variants, two ScopedGlobalSink
// variants).

#include <nexusflow/Logging.hpp>

#include <cstdio>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace nexusflow_test {

/// Writes a temporary YAML file next to gtest's working directory and removes it
/// on destruction, so tests need no fixtures directory. The name is unique per
/// program (the counter lives in one inline member function).
class TempYamlFile {
public:
    explicit TempYamlFile(const std::string& content) {
        static int counter = 0;
        m_path = "nexusflow_test_" + std::to_string(counter++) + ".yaml";
        std::ofstream out(m_path);
        out << content;
    }

    ~TempYamlFile() { std::remove(m_path.c_str()); }

    TempYamlFile(const TempYamlFile&) = delete;
    TempYamlFile& operator=(const TempYamlFile&) = delete;

    const std::string& Path() const { return m_path; }

private:
    std::string m_path;
};

/// Collects the records a log sink receives so a test can inspect them.
class MemorySink final : public nexusflow::log::LogSink {
public:
    void Write(const nexusflow::log::LogRecord& record) override {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_records.push_back(record);
    }

    std::size_t Size() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_records.size();
    }

    std::vector<nexusflow::log::LogRecord> Records() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_records;
    }

private:
    mutable std::mutex m_mutex;
    std::vector<nexusflow::log::LogRecord> m_records;
};

/// Installs a sink for the duration of a test and restores the previous one.
class ScopedGlobalSink {
public:
    explicit ScopedGlobalSink(std::shared_ptr<nexusflow::log::LogSink> sink)
        : m_previous(nexusflow::log::GetSink()) {
        nexusflow::log::SetSink(std::move(sink));
    }
    ~ScopedGlobalSink() { nexusflow::log::SetSink(m_previous); }

    ScopedGlobalSink(const ScopedGlobalSink&) = delete;
    ScopedGlobalSink& operator=(const ScopedGlobalSink&) = delete;

private:
    std::shared_ptr<nexusflow::log::LogSink> m_previous;
};

} // namespace nexusflow_test

#endif // NEXUSFLOW_TESTS_TEST_SUPPORT_HPP

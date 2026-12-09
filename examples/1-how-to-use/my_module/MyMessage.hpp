#ifndef MY_MESSAGE_HPP
#define MY_MESSAGE_HPP

#include <nexusflow/Message.hpp>

#include <mutex>
#include <sstream>
#include <string>
#include <vector>

// SeqMessage 有值(m_dataVec)以及资源(m_mutex)
struct SeqMessage {
    SeqMessage() = default;

    // Copying the *value* is explicit: the mutex is not copied, and the elements
    // are. Message no longer copies a shared payload on write (ADR-005), so a
    // branch that needs its own SeqMessage has to ask for one.
    SeqMessage(const SeqMessage& other) {
        std::lock_guard<std::mutex> lock(other.m_mutex);
        m_dataVec = other.m_dataVec;
    }

    SeqMessage& operator=(const SeqMessage& other) {
        if (this != &other) {
            // Lock both sides deadlock-safely: taking them in a fixed this-then-other
            // order would hang when two threads assign the same pair in opposite
            // directions (a = b and b = a).
            std::unique_lock<std::mutex> lhsLock(m_mutex, std::defer_lock);
            std::unique_lock<std::mutex> rhsLock(other.m_mutex, std::defer_lock);
            std::lock(lhsLock, rhsLock);
            m_dataVec = other.m_dataVec;
        }
        return *this;
    }

    void addData(const std::string& data) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_dataVec.push_back(data);
    }

    std::string toString() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        std::ostringstream oss;
        oss << "SeqMessage: {size=" << m_dataVec.size() << ", elements=[";
        for (size_t idx = 0; idx < m_dataVec.size(); ++idx) {
            oss << m_dataVec[idx];
            if (idx < m_dataVec.size() - 1) {
                oss << ", ";
            }
        }
        oss << "]}";
        return oss.str();
    }

    ~SeqMessage() = default;

private:
    mutable std::mutex m_mutex;
    std::vector<std::string> m_dataVec;
};

#endif
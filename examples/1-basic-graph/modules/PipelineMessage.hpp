#ifndef PIPELINE_MESSAGE_HPP
#define PIPELINE_MESSAGE_HPP

#include <nexusflow/Message.hpp>

#include <sstream>
#include <string>
#include <vector>

// A plain value payload. Copying it copies the elements, because a Message copy
// shares the payload holder and only an explicit Message::Clone() (or a payload
// copy, as the branching modules below do) produces an independent object.
struct PipelineMessage {
    void addData(const std::string& data) { m_dataVec.push_back(data); }

    std::string toString() const {
        std::ostringstream oss;
        oss << "PipelineMessage: {size=" << m_dataVec.size() << ", elements=[";
        for (size_t idx = 0; idx < m_dataVec.size(); ++idx) {
            oss << m_dataVec[idx];
            if (idx < m_dataVec.size() - 1) {
                oss << ", ";
            }
        }
        oss << "]}";
        return oss.str();
    }

private:
    std::vector<std::string> m_dataVec;
};

#endif

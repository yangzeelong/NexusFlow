#include <nexusflow/Stats.hpp>

#include <sstream>

namespace nexusflow {

std::string PipelineSnapshot::ToString() const {
    std::string out;
    AppendTo(out);
    return out;
}

void PipelineSnapshot::AppendTo(std::string& out) const {
    std::ostringstream line;
    line << "pipeline '" << name << "' edges: [";
    for (std::size_t i = 0; i < edges.size(); ++i) {
        const EdgeSnapshot& edge = edges[i];
        if (i > 0) {
            line << ' ';
        }
        line << edge.from << "->" << edge.to << " size=" << edge.size << '/'
             << (edge.capacity == 0 ? std::string("inf") : std::to_string(edge.capacity)) << " max=" << edge.maxSize
             << " pushed=" << edge.pushedTotal << " popped=" << edge.poppedTotal
             << " dropped=" << edge.droppedTotal << " discarded=" << edge.discardedTotal;
    }
    line << "] modules: [";
    for (std::size_t i = 0; i < modules.size(); ++i) {
        const ModuleSnapshot& module = modules[i];
        if (i > 0) {
            line << ' ' << '|' << ' ';
        }
        line << module.name << " process=" << module.processTotal << " dropped=" << module.droppedTotal
             << " joinExpired=" << module.joinExpiredTotal << " failed=" << module.failedTotal;
    }
    line << "] stop: stopPipelineMs=" << stopPipelineMs << " execution=";
    if (code == ErrorCode::SUCCESS) {
        line << "ok";
    } else {
        line << static_cast<int>(code) << " msg=\"" << msg << '"';
    }
    out += line.str();
}

} // namespace nexusflow

#include <nexusflow/Stats.hpp>

#include <cstdio>

namespace nexusflow {
namespace {

void AppendUnsigned(std::string& out, std::uint64_t value) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%llu", static_cast<unsigned long long>(value));
    if (n > 0) {
        out.append(buf, static_cast<std::size_t>(n));
    }
}

void AppendInt(std::string& out, int value) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%d", value);
    if (n > 0) {
        out.append(buf, static_cast<std::size_t>(n));
    }
}

} // namespace

std::string PipelineSnapshot::ToString() const {
    std::string out;
    AppendTo(out);
    return out;
}

void PipelineSnapshot::AppendTo(std::string& out) const {
    // Pre-size the caller's buffer once so AppendTo() avoids intermediate
    // ostringstream / per-field string allocations.
    const std::size_t estimated =
        64 + name.size() + msg.size() + edges.size() * 96 + modules.size() * 72;
    out.reserve(out.size() + estimated);

    out.append("pipeline '");
    out.append(name);
    out.append("' edges: [");
    for (std::size_t i = 0; i < edges.size(); ++i) {
        const EdgeSnapshot& edge = edges[i];
        if (i > 0) {
            out.push_back(' ');
        }
        out.append(edge.from);
        out.append("->");
        out.append(edge.to);
        out.append(" size=");
        AppendUnsigned(out, static_cast<std::uint64_t>(edge.size));
        out.push_back('/');
        if (edge.capacity == 0) {
            out.append("inf");
        } else {
            AppendUnsigned(out, static_cast<std::uint64_t>(edge.capacity));
        }
        out.append(" max=");
        AppendUnsigned(out, static_cast<std::uint64_t>(edge.maxSize));
        out.append(" pushed=");
        AppendUnsigned(out, edge.pushedTotal);
        out.append(" popped=");
        AppendUnsigned(out, edge.poppedTotal);
        out.append(" dropped=");
        AppendUnsigned(out, edge.droppedTotal);
        out.append(" discarded=");
        AppendUnsigned(out, edge.discardedTotal);
    }
    out.append("] modules: [");
    for (std::size_t i = 0; i < modules.size(); ++i) {
        const ModuleSnapshot& module = modules[i];
        if (i > 0) {
            out.append(" | ");
        }
        out.append(module.name);
        out.append(" process=");
        AppendUnsigned(out, module.processTotal);
        out.append(" dropped=");
        AppendUnsigned(out, module.droppedTotal);
        out.append(" joinExpired=");
        AppendUnsigned(out, module.joinExpiredTotal);
        out.append(" failed=");
        AppendUnsigned(out, module.failedTotal);
    }
    out.append("] stop: stopPipelineMs=");
    AppendUnsigned(out, stopPipelineMs);
    out.append(" execution=");
    if (code == ErrorCode::SUCCESS) {
        out.append("ok");
    } else {
        AppendInt(out, static_cast<int>(code));
        out.append(" msg=\"");
        out.append(msg);
        out.push_back('"');
    }
}

} // namespace nexusflow

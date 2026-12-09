// Demonstrates the module lifecycle hooks:
//   OnStop(kNormal)     - Stop() drained the inputs; one tail message may be sent
//   OnStop(kCancelled)  - Cancel() discarded the backlog; sending throws
//   OnError             - Process() threw; the worker keeps running
//   OnDropped           - a message never reached its consumer (queue full here)
//
// Run:   nexusflow_lifecycle_hooks [--cancel] [--queue-full block|drop|drop-oldest]
//
// --queue-full selects what a stage does when its output queue is full:
//   block        wait for room (the default; no message is lost)
//   drop         discard the message being sent -> OnDropped(reason=queue-full)
//   drop-oldest  evict the oldest queued message -> OnDropped(reason=evicted),
//                counted in EdgeSnapshot::discardedTotal rather than droppedTotal

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>
#include <nexusflow/QueueFullPolicy.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

using namespace nexusflow;

namespace {

// A source that produces one message every 10 ms. It owns its own wait, so it
// does not need NoteBlockedWait(): every Process() call produces work.
class SourceModule : public Module {
public:
    explicit SourceModule(const std::string& name) : Module(name) {}

    bool HasStopWork() const override { return true; }

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            LOG_WARN("[{}] source received an unexpected input", GetModuleName());
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        Broadcast(MakeMessage(m_next++));
    }

    void OnStop(ModuleStopKind kind) override {
        if (kind == ModuleStopKind::kNormal) {
            // Outputs are still open under kNormal, so one tail message is allowed.
            LOG_INFO("[{}] OnStop(kNormal): flushing one tail message", GetModuleName());
            Broadcast(MakeMessage(-1));
        } else {
            LOG_INFO("[{}] OnStop(kCancelled): discarding buffered work", GetModuleName());
        }
    }

private:
    int m_next = 0;
};

// Throws every 5th message (OnError) and reports drops when its output queue is
// full (OnDropped).
class FlakyModule : public Module {
public:
    explicit FlakyModule(const std::string& name) : Module(name) {}

    bool HasStopWork() const override { return true; }
    bool HasDropEvents() const override { return true; }

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        const int value = inputMessage.Borrow<int>();
        ++m_seen;
        if (m_seen % 5 == 0) {
            throw std::runtime_error("FlakyModule: simulated processing failure");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        Broadcast(MakeMessage(value));
    }

    void OnError(const ModuleError& error) override {
        LOG_WARN("[{}] OnError: code={}, message={}", GetModuleName(), error.code, error.message);
    }

    void OnDropped(const DropInfo& info) override {
        LOG_WARN("[{}] OnDropped: from={} to={} reason={} count={}", GetModuleName(), info.from, info.to,
                 info.ReasonName(), info.count);
    }

    void OnStop(ModuleStopKind kind) override {
        LOG_INFO("[{}] OnStop({})", GetModuleName(), kind == ModuleStopKind::kNormal ? "kNormal" : "kCancelled");
    }

private:
    int m_seen = 0;
};

// Slow consumer: 50 ms per message, which is what makes the middle stage's
// output queue fill and drop under kDropCurrent.
class SlowSinkModule : public Module {
public:
    explicit SlowSinkModule(const std::string& name) : Module(name) {}

    bool HasStopWork() const override { return true; }

protected:
    void Process(Message& inputMessage) override {
        if (!inputMessage.HasData()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        ++m_count;
        LOG_EVERY_N(INFO, 10, "[{}] consumed {} messages", GetModuleName(), m_count);
    }

    void OnStop(ModuleStopKind kind) override {
        LOG_INFO("[{}] OnStop({}): consumed {} messages", GetModuleName(),
                 kind == ModuleStopKind::kNormal ? "kNormal" : "kCancelled", m_count);
    }

private:
    int m_count = 0;
};

const char* PolicyName(QueueFullPolicy policy) {
    switch (policy) {
    case QueueFullPolicy::kBlock:
        return "block";
    case QueueFullPolicy::kDropCurrent:
        return "drop";
    case QueueFullPolicy::kDropOldest:
        return "drop-oldest";
    }
    return "unknown";
}

bool ParsePolicy(const std::string& value, QueueFullPolicy& policy) {
    if (value == "block") {
        policy = QueueFullPolicy::kBlock;
        return true;
    }
    if (value == "drop") {
        policy = QueueFullPolicy::kDropCurrent;
        return true;
    }
    if (value == "drop-oldest") {
        policy = QueueFullPolicy::kDropOldest;
        return true;
    }
    return false;
}

void PrintUsage(const char* program) {
    LOG_ERROR("Usage: {} [--cancel] [--queue-full block|drop|drop-oldest]", program);
}

} // namespace

int main(int argc, char* argv[]) {
    example::InitLogging();

    bool cancel = false;
    // Match the historical default: dropping is what makes OnDropped observable.
    QueueFullPolicy policy = QueueFullPolicy::kDropCurrent;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--cancel") {
            cancel = true;
        } else if (arg == "--queue-full") {
            if (i + 1 >= argc || !ParsePolicy(argv[++i], policy)) {
                PrintUsage(argv[0]);
                return -1;
            }
        } else if (arg.rfind("--queue-full=", 0) == 0) {
            if (!ParsePolicy(arg.substr(std::string("--queue-full=").size()), policy)) {
                PrintUsage(argv[0]);
                return -1;
            }
        } else {
            PrintUsage(argv[0]);
            return -1;
        }
    }

    try {
        auto pipeline = PipelineBuilder()
                            .AddModule(std::make_shared<SourceModule>("Source"))
                            .AddModule(std::make_shared<FlakyModule>("Flaky"))
                            .AddModule(std::make_shared<SlowSinkModule>("SlowSink"))
                            .Connect("Source", "Flaky")
                            .Connect("Flaky", "SlowSink")
                            .Build(2);

        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to build pipeline.");
        }

        example::InitOrThrow(*pipeline);

        // A full output queue drops the message instead of blocking, which is
        // what makes OnDropped fire on the middle stage. kDropOldest keeps the
        // newest frame instead: OnDropped still fires with reason=evicted, but
        // the count is charged to the edge (EdgeSnapshot::discardedTotal), not
        // to droppedTotal -- the producer already counted the message as
        // processed and pushed.
        pipeline->GetContext()->WithQueueFullPolicy(policy);
        LOG_INFO("Queue-full policy: {}", PolicyName(policy));

        example::StartOrThrow(*pipeline);
        example::RunFor(cancel ? 1 : 3);

        if (cancel) {
            LOG_INFO("Cancelling the pipeline (OnStop(kCancelled))...");
            pipeline->Cancel();
        } else {
            LOG_INFO("Stopping the pipeline (OnStop(kNormal))...");
            pipeline->Stop();
        }

        LOG_INFO("Snapshot: {}", pipeline->GetSnapshot().ToString());
        pipeline->DeInit();
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

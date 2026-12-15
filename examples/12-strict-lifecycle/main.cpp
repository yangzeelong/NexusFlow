// The strict lifecycle preflight checks the topology and queue policy before
// Start() touches any queue or worker: one thread per module, a linear graph
// with one output per stage, and QueueFullPolicy::kBlock. Anything else is
// refused with FAILED_STRICT_MODE_UNSUPPORTED. Stop() itself is the same single
// immediate stop operation regardless of strict mode.
//
// Run:   nexusflow_strict_lifecycle

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>
#include <nexusflow/QueueFullPolicy.hpp>

#include "../common/ExampleRunner.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <thread>

using namespace nexusflow;

namespace {

class StageModule : public Module {
public:
    explicit StageModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (!inputMessage.HasData()) {
            Broadcast(MakeMessage(m_next++));
            return;
        }
        Broadcast(MakeMessage(inputMessage.Borrow<int>()));
    }

private:
    int m_next = 0;
};

std::unique_ptr<Pipeline> BuildLinear() {
    return PipelineBuilder()
        .AddModule(std::make_shared<StageModule>("Source"))
        .AddModule(std::make_shared<StageModule>("Middle"))
        .AddModule(std::make_shared<StageModule>("Sink"))
        .Connect("Source", "Middle")
        .Connect("Middle", "Sink")
        .Build(4);
}

// One producer, two consumers: a fan-out, which strict mode does not certify.
std::unique_ptr<Pipeline> BuildFanOut() {
    return PipelineBuilder()
        .AddModule(std::make_shared<StageModule>("Source"))
        .AddModule(std::make_shared<StageModule>("Left"))
        .AddModule(std::make_shared<StageModule>("Right"))
        .Connect("Source", "Left")
        .Connect("Source", "Right")
        .Build(4);
}

const char* ErrorName(ErrorCode code) {
    switch (code) {
    case ErrorCode::SUCCESS:
        return "SUCCESS";
    case ErrorCode::FAILURE:
        return "FAILURE";
    case ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED:
        return "FAILED_STRICT_MODE_UNSUPPORTED";
    case ErrorCode::UNINITIALIZED_ERROR:
        return "UNINITIALIZED_ERROR";
    default:
        return "other";
    }
}

bool ExpectStart(ErrorCode actual, ErrorCode expected, const char* label) {
    LOG_INFO("{}: Start() -> {} ({})", label, static_cast<int>(actual), ErrorName(actual));
    if (actual != expected) {
        LOG_ERROR("{}: expected {} ({})", label, static_cast<int>(expected), ErrorName(expected));
        return false;
    }
    return true;
}

} // namespace

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        {
            LOG_INFO("--- certified: linear graph + kBlock ---");
            auto pipeline = BuildLinear();
            example::InitOrThrow(*pipeline);
            pipeline->GetContext()->EnableStrictLifecycle(true).WithQueueFullPolicy(QueueFullPolicy::kBlock);

            if (!ExpectStart(pipeline->Start(), ErrorCode::SUCCESS, "linear")) {
                exitCode = 1;
            } else {
                example::RunFor(1);
                pipeline->Stop();
                LOG_INFO("Snapshot: {}", pipeline->GetSnapshot().ToString());
            }
            pipeline->DeInit();
        }

        {
            LOG_INFO("--- refused: fan-out ---");
            auto pipeline = BuildFanOut();
            example::InitOrThrow(*pipeline);
            pipeline->GetContext()->EnableStrictLifecycle(true);

            if (!ExpectStart(pipeline->Start(), ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED, "fan-out")) {
                exitCode = 1;
            }
            pipeline->DeInit();
        }

        {
            LOG_INFO("--- refused: kDropCurrent ---");
            auto pipeline = BuildLinear();
            example::InitOrThrow(*pipeline);
            pipeline->GetContext()->EnableStrictLifecycle(true).WithQueueFullPolicy(QueueFullPolicy::kDropCurrent);

            if (!ExpectStart(pipeline->Start(), ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED, "drop policy")) {
                exitCode = 1;
            }
            pipeline->DeInit();
        }

        if (exitCode == 0) {
            LOG_INFO("Strict lifecycle certified the linear run and refused the other two.");
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    return exitCode;
}

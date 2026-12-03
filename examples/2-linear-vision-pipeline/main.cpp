#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "module/MyAlarmPusherModule.hpp"
#include "module/MyBehaviorAnalyzerModule.hpp"
#include "module/MyDecoderModule.hpp"
#include "module/MyPersonDetectorModule.hpp"
#include "module/MyStreamPullerModule.hpp"

#include "../common/ExampleRunner.hpp"

#include <stdexcept>
#include <string>

using namespace nexusflow;

int main(int argc, char* argv[]) {
    example::InitLogging();

    if (argc < 2) {
        LOG_ERROR("Usage: {} <config.yaml>", argv[0]);
        return -1;
    }

    try {
        auto pipeline = Pipeline::CreateFromYaml(argv[1]);
        if (pipeline == nullptr) {
            throw std::runtime_error("Failed to create pipeline from YAML config.");
        }
        example::RunPipeline(*pipeline);
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

#include <csflow/Logging.hpp>
#include <chrono>
#include <iostream>

#include "module/module.hpp"

#include <csflow/CSFlow.hpp>
#include <thread>

using namespace csflow;

// --- Helper Functions ---

void waitFor(const std::chrono::seconds& duration) { std::this_thread::sleep_for(duration); }

void registerAllModules() {
    CSFLOW_REGISTER_MODULE(MyStreamPullerModule);
    CSFLOW_REGISTER_MODULE(MyDecoderModule);
    CSFLOW_REGISTER_MODULE(MyHeadDetectorModule);
    CSFLOW_REGISTER_MODULE(MyPersonDetectorModule);
    CSFLOW_REGISTER_MODULE(MyHeadPersonFusionModule);
    CSFLOW_REGISTER_MODULE(MyBehaviorAnalyzerModule);
    CSFLOW_REGISTER_MODULE(MyAlarmPusherModule);
}

void executePipeline(Pipeline& pipeline) {
    LOG_INFO("Initializing pipeline...");
    if (pipeline.Init() != ErrorCode::SUCCESS) {
        throw std::runtime_error("Pipeline initialization failed.");
    }

    LOG_INFO("Pipeline starting...");
    pipeline.Start();

    LOG_INFO("Pipeline running for 10 seconds...");
    std::this_thread::sleep_for(std::chrono::seconds(10));

    LOG_INFO("Pipeline stopping...");
    pipeline.Stop();

    LOG_INFO("De-initializing pipeline...");
    pipeline.DeInit();
}

void runWithYamlConfig(const std::string& configPath) {
    LOG_INFO("--- Running in Declarative Mode (from YAML) ---");
    registerAllModules();
    auto pipeline = Pipeline::CreateFromYaml(configPath);
    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to create pipeline from YAML config.");
    }
    executePipeline(*pipeline);
}

int main(int argc, char* argv[]) {
    logger::LoggerParam params;
    // params.logLevel = logger::LogLevel::DEBUG;
    params.logLevel = logger::LogLevel::INFO;
    logger::InitializeGlobalLogger(params);

    if (argc < 2) {
        LOG_ERROR("Usage: {} <config.yaml>", argv[0]);
        return -1;
    }

    auto yamlConfigPath = argv[1];
    runWithYamlConfig(yamlConfigPath);

    LOG_INFO("Execution finished successfully.");

    return 0;
}
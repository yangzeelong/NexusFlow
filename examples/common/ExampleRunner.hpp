#ifndef NEXUSFLOW_EXAMPLES_COMMON_EXAMPLE_RUNNER_HPP
#define NEXUSFLOW_EXAMPLES_COMMON_EXAMPLE_RUNNER_HPP

// Small helpers shared by every example. Header-only on purpose: an example is
// a single executable, so there is nothing to link and nothing to install.

#include <nexusflow/Logging.hpp>
#include <nexusflow/Pipeline.hpp>

#include <chrono>
#include <stdexcept>
#include <thread>

namespace example {

/// Installs the process-wide logger. Every example calls this once in main().
inline void InitLogging(nexusflow::log::Level level = nexusflow::log::Level::INFO) {
    nexusflow::logger::LoggerParam params;
    params.logLevel = level;
    nexusflow::logger::InitializeGlobalLogger(params);
}

/// Pipeline::Init(), throwing instead of returning a code the caller forgets.
inline void InitOrThrow(nexusflow::Pipeline& pipeline) {
    LOG_INFO("Initializing pipeline...");
    if (pipeline.Init() != nexusflow::ErrorCode::SUCCESS) {
        throw std::runtime_error("Pipeline initialization failed.");
    }
}

/// Pipeline::Start(), throwing on failure.
inline void StartOrThrow(nexusflow::Pipeline& pipeline) {
    LOG_INFO("Pipeline starting...");
    if (pipeline.Start() != nexusflow::ErrorCode::SUCCESS) {
        throw std::runtime_error("Pipeline start failed.");
    }
}

/// Sleeps for `seconds` while the pipeline runs.
inline void RunFor(int seconds) {
    LOG_INFO("Pipeline running for {} seconds...", seconds);
    std::this_thread::sleep_for(std::chrono::seconds(seconds));
}

/// Pipeline::Stop() then Pipeline::DeInit().
inline void StopAndDeInit(nexusflow::Pipeline& pipeline) {
    LOG_INFO("Pipeline stopping...");
    pipeline.Stop();
    LOG_INFO("De-initializing pipeline...");
    pipeline.DeInit();
}

/// The common shape: Init -> Start -> run -> Stop -> DeInit.
inline void RunPipeline(nexusflow::Pipeline& pipeline, int seconds = 10) {
    InitOrThrow(pipeline);
    StartOrThrow(pipeline);
    RunFor(seconds);
    StopAndDeInit(pipeline);
}

} // namespace example

#endif // NEXUSFLOW_EXAMPLES_COMMON_EXAMPLE_RUNNER_HPP

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "my_module/MockInputModule.hpp"
#include "my_module/MockOutputModule.hpp"
#include "my_module/MockProcessModule.hpp"

#include "../common/ExampleRunner.hpp"

#include <memory>
#include <stdexcept>
#include <string>

using namespace nexusflow;

namespace {

// Programmatic mode: the graph is built in code with PipelineBuilder.
void RunWithBuilder() {
    LOG_INFO("--- Running in Programmatic Mode (PipelineBuilder) ---");

    // Edge depth: how many messages may sit between two stages before the producer
    // waits. The graph below fans out and back in, so a handful of slots per edge
    // is plenty for an example.
    constexpr int kEdgeCapacity = 8;

    auto inputModule = std::make_shared<MockInputModule>("InputNode");
    auto process1Module = std::make_shared<MockProcessModule>("ProcessNode1");
    auto process2Module = std::make_shared<MockProcessModule>("ProcessNode2");
    auto outputModule = std::make_shared<MockOutputModule>("OutputNode");

    auto pipeline = PipelineBuilder()
                        .AddModules(inputModule, process1Module, process2Module, outputModule)
                        .Connect(inputModule, process1Module)
                        .Connect(inputModule, process2Module)
                        .Connect(process1Module, outputModule)
                        .Connect(process2Module, outputModule)
                        .Build(kEdgeCapacity);

    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to build pipeline.");
    }

    example::RunPipeline(*pipeline);
}

// Declarative mode: the same graph comes from a YAML file.
void RunWithYaml(const std::string& configPath) {
    LOG_INFO("--- Running in Declarative Mode (from YAML) ---");
    auto pipeline = Pipeline::CreateFromYaml(configPath);
    if (pipeline == nullptr) {
        throw std::runtime_error("Failed to create pipeline from YAML config.");
    }
    example::RunPipeline(*pipeline);
}

} // namespace

int main(int argc, char* argv[]) {
    example::InitLogging();

    try {
        if (argc < 2) {
            RunWithBuilder();
        } else {
            RunWithYaml(argv[1]);
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}

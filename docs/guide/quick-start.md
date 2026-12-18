# Quick Start

> Part of the [NexusFlow README](../../README.md).


The following example demonstrates how to build a pipeline with four modules: one input node distributes data to two parallel processing nodes, and one output node gathers the results.

### Option 1: Declarative Build via YAML (Recommended)

This is the most powerful and recommended way to use NexusFlow. It allows you to define your entire system through a configuration file, providing maximum flexibility.

#### 1. Create a Configuration File (`graph.yaml`)

```yaml
graph:
  name: "VideoAnalyticsPipeline"

  # Maximum in-flight messages per edge. Required: the builder never guesses one.
  messageQueueCapacity: 64

  # 1. Define all module instances
  modules:
    - name: "InputNode"          # A unique instance name for the module
      class: "InputModule"   # The class name registered in the ModuleFactory

    - name: "ProcessNode1"
      class: "ProcessModule"

    - name: "ProcessNode2"
      class: "ProcessModule"

    - name: "OutputNode"
      class: "OutputModule"

  # 2. Define the connections (the dataflow topology)
  connections:
    - from: "InputNode"
      to: "ProcessNode1"
    - from: "InputNode"
      to: "ProcessNode2"
    - from: "ProcessNode1"
      to: "OutputNode"
    - from: "ProcessNode2"
      to: "OutputNode"
```

#### 2. Write the C++ Entry Point (`example.cpp`)

```cpp
#include "nexusflow/Pipeline.hpp"
#include "nexusflow/ModuleFactory.hpp"
#include "modules/InputModule.hpp"    // Include your custom module headers
#include "modules/ProcessModule.hpp"
#include "modules/OutputModule.hpp"
#include "nexusflow/Logging.hpp"               // Your logging utility

#include <iostream>
#include <chrono>
#include <thread>
#include <stdexcept>
#include <memory>

using namespace nexusflow;

// Each module header registers its class with the factory through
// NEXUSFLOW_REGISTER_MODULE(...), so including the header is enough for
// Pipeline::CreateFromYaml() to resolve the class name.

// A helper function to encapsulate the pipeline execution and teardown logic.
void executePipeline(Pipeline& pipeline) {
    if (pipeline.Init() != ErrorCode::SUCCESS) {
        throw std::runtime_error("Pipeline initialization failed.");
    }

    pipeline.Start();
    LOG_INFO("Pipeline running for 10 seconds...");
    std::this_thread::sleep_for(std::chrono::seconds(10));
    const nexusflow::ErrorCode stopCode = pipeline.Stop();
    if (stopCode != nexusflow::ErrorCode::SUCCESS) {
        throw std::runtime_error("Pipeline stop failed.");
    }
    pipeline.DeInit();
}

int main(int argc, char* argv[]) {
    // ... Initialize logger ...

    if (argc < 2) {
        LOG_ERROR("Usage: {} <path_to_graph_yaml>", argv[0]);
        return 1;
    }

    try {
        std::string configPath = argv[1];
        
        // The Pipeline class provides a static factory method.
        auto pipeline = Pipeline::CreateFromYaml(configPath);
        if (!pipeline) {
            throw std::runtime_error("Failed to create pipeline from YAML config.");
        }

        executePipeline(*pipeline);

    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}
```

### Option 2: Programmatic Build via `PipelineBuilder`

This approach is suitable for simple applications, unit tests, or scenarios where the topology needs to be generated dynamically in code.

```cpp
#include "nexusflow/Pipeline.hpp"
#include "nexusflow/PipelineBuilder.hpp"
// ... other necessary headers ...

void runWithBuilder() {
    auto inputModule    = std::make_shared<InputModule>("InputNode");
    auto process1Module = std::make_shared<ProcessModule>("ProcessNode1");
    auto process2Module = std::make_shared<ProcessModule>("ProcessNode2");
    auto outputModule   = std::make_shared<OutputModule>("OutputNode");

    auto pipeline = PipelineBuilder()
                        .AddModules(inputModule, process1Module, process2Module, outputModule)
                        .Connect(inputModule, process1Module)
                        .Connect(inputModule, process2Module)
                        .Connect(process1Module, outputModule)
                        .Connect(process2Module, outputModule)
                        .Build(64);   // required: the builder will not guess an edge capacity
    if (!pipeline) {
        throw std::runtime_error("Failed to build pipeline.");
    }
    
    executePipeline(*pipeline);
}
```

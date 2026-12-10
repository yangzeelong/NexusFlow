// The failure paths of the public API:
//   Pipeline::Init()   fails when a module refuses to initialize, and rolls
//                      back the modules that already ran Init();
//   Pipeline::Start()  refuses a pipeline that was never initialized;
//   CreateFromYaml()   returns nullptr for a missing file or a cyclic graph.
//
// Run:   nexusflow_error_paths

#include <nexusflow/Logging.hpp>
#include <nexusflow/Nexusflow.hpp>

#include "../common/ExampleRunner.hpp"

#include <atomic>
#include <cstdio>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>

using namespace nexusflow;

namespace {

std::atomic<int> g_rollbackDeInit{0};

// Used by the generated YAML below. It only has to exist as a registered class.
class ErrorPathModule : public Module {
public:
    explicit ErrorPathModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            Broadcast(MakeMessage(inputMessage.Borrow<int>()));
        }
    }
};

class GoodModule : public Module {
public:
    explicit GoodModule(const std::string& name) : Module(name) {}

    ErrorCode DeInit() override {
        ++g_rollbackDeInit;
        LOG_INFO("[{}] DeInit after a failed Init() of a later module", GetModuleName());
        return ErrorCode::SUCCESS;
    }

protected:
    void Process(Message&) override {}
};

class FailingInitModule : public Module {
public:
    explicit FailingInitModule(const std::string& name) : Module(name) {}

    ErrorCode Init() override {
        LOG_ERROR("[{}] Init() returns FAILURE on purpose", GetModuleName());
        return ErrorCode::FAILURE;
    }

protected:
    void Process(Message&) override {}
};

bool Check(bool condition, const char* what) {
    if (!condition) {
        LOG_ERROR("expectation failed: {}", what);
        return false;
    }
    return true;
}

} // namespace

// Registered with the factory so the generated YAML could instantiate it.
NEXUSFLOW_REGISTER_MODULE(ErrorPathModule);

int main() {
    example::InitLogging();

    int exitCode = 0;
    try {
        {
            LOG_INFO("--- Init() failure rolls back the earlier modules ---");
            auto pipeline = PipelineBuilder()
                                .AddModule(std::make_shared<GoodModule>("Good"))
                                .AddModule(std::make_shared<FailingInitModule>("Failing"))
                                .Connect("Good", "Failing")
                                .Build(2);

            if (pipeline == nullptr) {
                throw std::runtime_error("Failed to build pipeline.");
            }

            const ErrorCode init = pipeline->Init();
            LOG_INFO("Init() -> {} (expected non-zero)", static_cast<int>(init));
            if (!Check(init != ErrorCode::SUCCESS, "Init() reports the module failure")) {
                exitCode = 1;
            }
            if (!Check(g_rollbackDeInit.load() == 1, "the initialized module was de-initialized once")) {
                exitCode = 1;
            }

            const ErrorCode start = pipeline->Start();
            LOG_INFO("Start() after a failed Init() -> {} (UNINITIALIZED_ERROR={})", static_cast<int>(start),
                     static_cast<int>(ErrorCode::UNINITIALIZED_ERROR));
            if (!Check(start == ErrorCode::UNINITIALIZED_ERROR, "Start() refuses an uninitialized pipeline")) {
                exitCode = 1;
            }
            pipeline->DeInit();
        }

        {
            LOG_INFO("--- Start() on a fresh pipeline without Init() ---");
            auto pipeline = PipelineBuilder()
                                .AddModule(std::make_shared<GoodModule>("Source"))
                                .AddModule(std::make_shared<GoodModule>("Sink"))
                                .Connect("Source", "Sink")
                                .Build(2);
            const ErrorCode start = pipeline->Start();
            LOG_INFO("Start() -> {} (expected UNINITIALIZED_ERROR)", static_cast<int>(start));
            if (!Check(start == ErrorCode::UNINITIALIZED_ERROR, "Start() requires Init()")) {
                exitCode = 1;
            }
            pipeline->DeInit();
        }

        {
            LOG_INFO("--- CreateFromYaml() with a missing file ---");
            auto pipeline = Pipeline::CreateFromYaml("examples/16-error-paths/does-not-exist.yaml");
            if (!Check(pipeline == nullptr, "a missing YAML file returns nullptr")) {
                exitCode = 1;
            }
        }

        {
            LOG_INFO("--- CreateFromYaml() with a cyclic graph ---");
            const std::string path = "nexusflow_error_paths_cycle.yaml";
            {
                std::ofstream out(path);
                out << R"(graph:
  messageQueueCapacity: 2
  name: CycleGraph
  modules:
    - name: A
      class: ErrorPathModule
    - name: B
      class: ErrorPathModule
  connections:
    - from: A
      to: B
    - from: B
      to: A
)";
            }
            auto pipeline = Pipeline::CreateFromYaml(path);
            std::remove(path.c_str());
            if (!Check(pipeline == nullptr, "a cyclic graph returns nullptr")) {
                exitCode = 1;
            }
        }

        if (exitCode == 0) {
            LOG_INFO("All error paths behaved as documented.");
        }
    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    return exitCode;
}

#include <gtest/gtest.h>

#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace nexusflow;

class PassiveTestSource : public Module {
public:
    explicit PassiveTestSource(std::string name) : Module(std::move(name)) {}
    bool IsPassiveSource() const override { return true; }
    void Process(Message& /*inputMessage*/) override {}
};

class ScaleIntModule : public Module {
public:
    explicit ScaleIntModule(std::string name, int defaultFactor = 1)
        : Module(std::move(name)), m_factor(defaultFactor) {}

    ErrorCode Configure(const Config& config) override {
        m_factor = config.GetValueOrDefault<int>("factor", m_factor);
        return ErrorCode::SUCCESS;
    }

    void Process(Message& inputMessage) override {
        const int v = inputMessage.Borrow<int>();
        Broadcast(Message(v * m_factor, GetModuleName()));
    }

private:
    int m_factor = 1;
};

struct CollectorState {
    std::mutex mu;
    std::condition_variable cv;
    std::vector<int> values;
};

class CollectorSink : public Module {
public:
    CollectorSink(std::string name, std::shared_ptr<CollectorState> state)
        : Module(std::move(name)), m_state(std::move(state)) {}

    void Process(Message& inputMessage) override {
        const int v = inputMessage.Borrow<int>();
        {
            std::lock_guard<std::mutex> lock(m_state->mu);
            m_state->values.push_back(v);
        }
        m_state->cv.notify_all();
    }

private:
    std::shared_ptr<CollectorState> m_state;
};

struct ScopedFactoryCleanup {
    std::vector<std::string> names;
    ~ScopedFactoryCleanup() {
        auto& factory = ModuleFactory::GetInstance();
        for (const auto& name : names) {
            factory.Unregister(name);
        }
    }
};

TEST(PipelineStringFactoryTest, RegisterCreatorListOverwriteAndUnregister) {
    auto& factory = ModuleFactory::GetInstance();
    const std::string classB = "DynamicTest_B_ScaleModule_v3";
    const std::string classA = "DynamicTest_A_ScaleModule_v3";
    ScopedFactoryCleanup cleanup{{classB, classA}};

    // Empty className or empty creator is rejected without inserting.
    factory.RegisterCreator("", [](const std::string& name) { return std::make_shared<ScaleIntModule>(name); });
    factory.RegisterCreator(classA, ModuleFactory::CreatorFunc());
    EXPECT_FALSE(factory.Unregister(classA));

    factory.RegisterCreator(classB, [](const std::string& instanceName) {
        return std::make_shared<ScaleIntModule>(instanceName, 2);
    });
    factory.RegisterCreator(classA, [](const std::string& instanceName) {
        return std::make_shared<ScaleIntModule>(instanceName, 3);
    });

    const auto classes = factory.ListRegisteredClasses();
    EXPECT_TRUE(std::is_sorted(classes.begin(), classes.end()));
    EXPECT_NE(std::find(classes.begin(), classes.end(), classA), classes.end());
    EXPECT_NE(std::find(classes.begin(), classes.end(), classB), classes.end());

    // Overwriting destroys the previous creator outside the mutex (re-entrant safe).
    bool oldDestroyed = false;
    struct TrackedDestroy {
        bool* flag;
        ModuleFactory* factoryPtr;
        TrackedDestroy(bool* f, ModuleFactory* fp) : flag(f), factoryPtr(fp) {}
        TrackedDestroy(const TrackedDestroy&) = delete;
        ~TrackedDestroy() {
            if (flag) {
                *flag = true;
                // Re-entering ModuleFactory during destructor must not deadlock.
                (void)factoryPtr->ListRegisteredClasses();
            }
        }
    };
    auto tracker = std::make_shared<TrackedDestroy>(&oldDestroyed, &factory);
    factory.RegisterCreator(classA, [tracker](const std::string& name) {
        return std::make_shared<ScaleIntModule>(name, 5);
    });
    tracker.reset();
    EXPECT_FALSE(oldDestroyed);

    factory.RegisterCreator(classA, [](const std::string& name) {
        return std::make_shared<ScaleIntModule>(name, 7);
    });
    EXPECT_TRUE(oldDestroyed);

    Config cfg;
    ErrorCode sentinel = ErrorCode::FAILURE;
    auto mod = factory.CreateModule(classA, "scale_1", cfg, &sentinel);
    ASSERT_NE(mod, nullptr);
    EXPECT_EQ(sentinel, ErrorCode::FAILURE); // untouched on success
    EXPECT_EQ(mod->GetModuleName(), "scale_1");

    EXPECT_TRUE(factory.Unregister(classA));
    EXPECT_FALSE(factory.Unregister(classA));
}

TEST(PipelineStringFactoryTest, ThrowingCreatorIsCaughtAndReported) {
    auto& factory = ModuleFactory::GetInstance();
    const std::string throwingClass = "DynamicTest_ThrowingCreator_v3";
    ScopedFactoryCleanup cleanup{{throwingClass}};

    factory.RegisterCreator(throwingClass, [](const std::string& /*name*/) -> std::shared_ptr<Module> {
        // Re-entering ModuleFactory inside creator must not deadlock either.
        (void)ModuleFactory::GetInstance().ListRegisteredClasses();
        throw std::runtime_error("creator boom");
    });

    Config cfg;
    ErrorCode code = ErrorCode::SUCCESS;
    auto mod = factory.CreateModule(throwingClass, "bad_inst", cfg, &code);
    EXPECT_EQ(mod, nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);
}

TEST(PipelineStringFactoryTest, CreateFromYamlStringSupportsJsonWithUiMetadata) {
    auto& factory = ModuleFactory::GetInstance();
    auto state = std::make_shared<CollectorState>();

    const std::string srcClass = "JsonTestPassiveSource_v3";
    const std::string scaleClass = "JsonTestScaleInt_v3";
    const std::string sinkClass = "JsonTestCollectorSink_v3";
    ScopedFactoryCleanup cleanup{{srcClass, scaleClass, sinkClass}};

    factory.RegisterCreator(srcClass, [](const std::string& name) {
        return std::make_shared<PassiveTestSource>(name);
    });
    factory.RegisterCreator(scaleClass, [](const std::string& name) {
        return std::make_shared<ScaleIntModule>(name);
    });
    factory.RegisterCreator(sinkClass, [state](const std::string& name) {
        return std::make_shared<CollectorSink>(name, state);
    });

    const std::string jsonGraph = R"({
      "graph": {
        "name": "json_pipeline_demo",
        "messageQueueCapacity": 8,
        "queueFullPolicy": "block",
        "modules": [
          { "name": "src", "class": "JsonTestPassiveSource_v3", "config": {}, "ui": { "x": 10, "y": 20 } },
          { "name": "scale", "class": "JsonTestScaleInt_v3", "config": { "factor": 4 }, "ui": { "x": 200, "y": 20 } },
          { "name": "sink", "class": "JsonTestCollectorSink_v3", "config": {}, "ui": { "x": 400, "y": 20 } }
        ],
        "connections": [
          { "from": "src", "to": "scale" },
          { "from": "scale", "to": "sink" }
        ]
      }
    })";

    // Sentinel value must stay untouched on success.
    ErrorCode code = ErrorCode::FAILURE;
    auto pipeline = Pipeline::CreateFromYamlString(jsonGraph, &code, "<json-test>");
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);
    EXPECT_EQ(pipeline->GetEdgeCapacity(), 8);

    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    ASSERT_EQ(pipeline->Push("src", Message(5, "test")), PushResult::kOk);
    ASSERT_EQ(pipeline->Push("src", Message(7, "test")), PushResult::kOk);

    {
        std::unique_lock<std::mutex> lock(state->mu);
        ASSERT_TRUE(state->cv.wait_for(lock, std::chrono::seconds(3),
                                       [&state]() { return state->values.size() >= 2; }));
        EXPECT_EQ(state->values[0], 20);
        EXPECT_EQ(state->values[1], 28);
    }

    EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStringFactoryTest, CreateFromYamlStringSupportsYamlAndQueuePolicy) {
    auto& factory = ModuleFactory::GetInstance();
    auto state = std::make_shared<CollectorState>();

    const std::string srcClass = "YamlStrPassiveSource_v3";
    const std::string sinkClass = "YamlStrCollectorSink_v3";
    ScopedFactoryCleanup cleanup{{srcClass, sinkClass}};

    factory.RegisterCreator(srcClass, [](const std::string& name) {
        return std::make_shared<PassiveTestSource>(name);
    });
    factory.RegisterCreator(sinkClass, [state](const std::string& name) {
        return std::make_shared<CollectorSink>(name, state);
    });

    const std::string yamlGraph =
        "graph:\n"
        "  name: yaml_string_demo\n"
        "  messageQueueCapacity: 4\n"
        "  queueFullPolicy: dropOldest\n"
        "  modules:\n"
        "    - name: src\n"
        "      class: YamlStrPassiveSource_v3\n"
        "    - name: sink\n"
        "      class: YamlStrCollectorSink_v3\n"
        "  connections:\n"
        "    - from: src\n"
        "      to: sink\n";

    ErrorCode sentinel = ErrorCode::UNINITIALIZED_ERROR;
    auto pipeline = Pipeline::CreateFromYamlString(yamlGraph, &sentinel, "<yaml-test>");
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(sentinel, ErrorCode::UNINITIALIZED_ERROR);
    ASSERT_NE(pipeline->GetContext(), nullptr);
    EXPECT_EQ(pipeline->GetContext()->GetQueueFullPolicy(), QueueFullPolicy::kDropOldest);
    EXPECT_EQ(pipeline->GetEdgeCapacity(), 4);
    EXPECT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineStringFactoryTest, CreateFromYamlStringReportsErrors) {
    ErrorCode code = ErrorCode::SUCCESS;
    EXPECT_EQ(Pipeline::CreateFromYamlString("", &code), nullptr);
    EXPECT_EQ(code, ErrorCode::UNINITIALIZED_ERROR);

    code = ErrorCode::SUCCESS;
    EXPECT_EQ(Pipeline::CreateFromYamlString("{ graph: [unterminated", &code), nullptr);
    EXPECT_EQ(code, ErrorCode::UNINITIALIZED_ERROR);

    code = ErrorCode::SUCCESS;
    const std::string missingCap = R"({
      "graph": {
        "name": "no_cap",
        "modules": [
          { "name": "a", "class": "NoSuchA" },
          { "name": "b", "class": "NoSuchB" }
        ],
        "connections": [{ "from": "a", "to": "b" }]
      }
    })";
    EXPECT_EQ(Pipeline::CreateFromYamlString(missingCap, &code), nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);

    code = ErrorCode::SUCCESS;
    const std::string badCap = R"({
      "graph": {
        "name": "bad_cap",
        "messageQueueCapacity": 0,
        "modules": [
          { "name": "a", "class": "NoSuchA" },
          { "name": "b", "class": "NoSuchB" }
        ],
        "connections": [{ "from": "a", "to": "b" }]
      }
    })";
    EXPECT_EQ(Pipeline::CreateFromYamlString(badCap, &code), nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);

    code = ErrorCode::SUCCESS;
    const std::string badPolicy = R"({
      "graph": {
        "name": "bad_policy",
        "messageQueueCapacity": 4,
        "queueFullPolicy": "bogus",
        "modules": [
          { "name": "a", "class": "NoSuchA" },
          { "name": "b", "class": "NoSuchB" }
        ],
        "connections": [{ "from": "a", "to": "b" }]
      }
    })";
    EXPECT_EQ(Pipeline::CreateFromYamlString(badPolicy, &code), nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);
}

} // namespace

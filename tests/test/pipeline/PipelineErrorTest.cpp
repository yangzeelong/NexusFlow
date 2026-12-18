#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <gtest/gtest.h>

#include "../TestSupport.hpp"

#include <cstdio>
#include <fstream>
#include <memory>
#include <string>

namespace {

using namespace nexusflow;

using namespace nexusflow_test;

// Modules used by the builder-based error tests. They are passed to the builder
// as instances, so no factory registration is required.
class NoOpSourceModule : public Module {
public:
    explicit NoOpSourceModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {}
};

class NoOpSinkModule : public Module {
public:
    explicit NoOpSinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {}
};

TEST(PipelineErrorTest, CreateFromYamlReturnsNullForMissingFile) {
    std::unique_ptr<Pipeline> pipeline =
        Pipeline::CreateFromYaml("this_config_does_not_exist_pipeline_error_test.yaml");
    EXPECT_EQ(pipeline, nullptr);
}

TEST(PipelineErrorTest, CreateFromYamlReturnsNullWithoutGraphSection) {
    TempYamlFile yaml("not_the_graph_root:\n  name: nope\n");
    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

TEST(PipelineErrorTest, CreateFromYamlReturnsNullWhenModuleLacksClass) {
    TempYamlFile yaml(
        "graph:\n"
        "  name: missing_class\n"
        "  modules:\n"
        "    - name: only_a_name\n");
    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

TEST(PipelineErrorTest, CreateFromYamlReturnsNullForUnknownConnection) {
    TempYamlFile yaml(
        "graph:\n"
        "  name: unknown_connection\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: NoOpSourceModule\n"
        "  connections:\n"
        "    - from: a\n"
        "      to: b\n");
    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

TEST(PipelineErrorTest, CreateFromYamlReturnsNullForCycle) {
    TempYamlFile yaml(
        "graph:\n"
        "  name: cyclic\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: NoOpSourceModule\n"
        "    - name: b\n"
        "      class: NoOpSinkModule\n"
        "  connections:\n"
        "    - from: a\n"
        "      to: b\n"
        "    - from: b\n"
        "      to: a\n");
    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

TEST(PipelineErrorTest, CreateFromYamlReturnsNullForUnregisteredModuleClass) {
    // A graph that parses fine but cannot be instantiated: the class names are
    // not registered in the factory for this test binary.
    TempYamlFile yaml(
        "graph:\n"
        "  name: unregistered\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: ThisClassIsNotRegistered\n"
        "    - name: b\n"
        "      class: ThisClassIsAlsoNotRegistered\n"
        "  connections:\n"
        "    - from: a\n"
        "      to: b\n");
    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

TEST(PipelineErrorTest, BuilderRejectsEmptyConfigurations) {
    auto source = std::make_shared<NoOpSourceModule>("source");
    auto sink = std::make_shared<NoOpSinkModule>("sink");

    EXPECT_EQ(PipelineBuilder().Build(8), nullptr);
    EXPECT_EQ(PipelineBuilder().AddModule(source).AddModule(sink).Build(8), nullptr);
}

TEST(PipelineErrorTest, InvalidDownstreamBatchConfigLeavesPipelineNotRunning) {
    for (const std::string key : {"maxBatchSize", "batchTimeoutMs"}) {
        SCOPED_TRACE(key);
        auto source = std::make_shared<NoOpSourceModule>("source");
        auto sink = std::make_shared<NoOpSinkModule>("sink");
        Config config;
        config.Add(key, 1);
        auto pipeline = PipelineBuilder().AddModule(source).AddModule(sink)
                            .SetModuleConfig("sink", config).Connect("source", "sink").Build(1);
        ASSERT_NE(pipeline, nullptr);
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

        // Preflight failure must leave no workers running and the Push gate
        // closed; Stop() is an idempotent no-op SUCCESS and a retry reports the
        // same validation error.
        EXPECT_EQ(pipeline->Start(), ErrorCode::FAILURE);
        EXPECT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
        EXPECT_EQ(pipeline->TryPush("source", MakeMessage(1)), PushResult::kNotRunning);
        EXPECT_EQ(pipeline->Start(), ErrorCode::FAILURE);
        EXPECT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
    }
}

TEST(PipelineErrorTest, BuilderRejectsUnknownConnection) {
    auto source = std::make_shared<NoOpSourceModule>("source");
    auto sink = std::make_shared<NoOpSinkModule>("sink");

    std::unique_ptr<Pipeline> pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("source", "sink").Connect(sink->GetModuleName(), "ghost").Build(8);
    EXPECT_EQ(pipeline, nullptr);
}

// Every module needs at least one edge: actors are derived from the edge list, so
// a module with no edge would never get a worker while Build() still succeeded.
TEST(PipelineErrorTest, BuilderRejectsAModuleWithNoEdge) {
    auto lone = std::make_shared<NoOpSourceModule>("lone");

    // A single module has no edges at all, so it would run nothing.
    EXPECT_EQ(PipelineBuilder().AddModule(lone).Build(8), nullptr);
}

TEST(PipelineErrorTest, BuilderRejectsAModuleNothingConnectsTo) {
    auto source = std::make_shared<NoOpSourceModule>("source");
    auto sink = std::make_shared<NoOpSinkModule>("sink");
    auto stray = std::make_shared<NoOpSinkModule>("stray");

    // The connected pair is fine on its own; the third module is the one that must
    // be refused, which is why the check cannot be "connections are empty".
    EXPECT_EQ(PipelineBuilder()
                  .AddModule(source)
                  .AddModule(sink)
                  .AddModule(stray)
                  .Connect("source", "sink")
                  .Build(8),
              nullptr);
}


TEST(PipelineErrorTest, BuilderRejectsCycle) {
    auto source = std::make_shared<NoOpSourceModule>("source");
    auto sink = std::make_shared<NoOpSinkModule>("sink");

    std::unique_ptr<Pipeline> pipeline = PipelineBuilder()
                                             .AddModule(source)
                                             .AddModule(sink)
                                             .Connect(source->GetModuleName(), sink->GetModuleName())
                                             .Connect(sink->GetModuleName(), source->GetModuleName())
                                             .Build(8);
    EXPECT_EQ(pipeline, nullptr);
}

// Queue depth belongs to the pipeline, not to the framework: a caller that
// forgets to state it gets a refusal, not someone else's default. The forgetting
// itself is a compile error now -- Build() without a capacity is deleted.
TEST(PipelineErrorTest, BuilderRefusesToGuessAnEdgeCapacity) {
    auto source = std::make_shared<NoOpSourceModule>("source");
    auto sink = std::make_shared<NoOpSinkModule>("sink");

    EXPECT_EQ(PipelineBuilder().AddModule(source).AddModule(sink).Connect("source", "sink").Build(0), nullptr);
    EXPECT_EQ(PipelineBuilder().AddModule(source).AddModule(sink).Connect("source", "sink").Build(-4), nullptr);
}

TEST(PipelineErrorTest, YamlPipelineWithoutACapacityIsRefused) {
    TempYamlFile yaml(
        "graph:\n"
        "  name: NoCapacityGraph\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: NoOpSourceModule\n"
        "  connections: []\n");
    EXPECT_EQ(Pipeline::CreateFromYaml(yaml.Path()), nullptr);
}

TEST(PipelineErrorTest, BuilderStillBuildsAValidPipeline) {
    auto source = std::make_shared<NoOpSourceModule>("source");
    auto sink = std::make_shared<NoOpSinkModule>("sink");

    std::unique_ptr<Pipeline> pipeline = PipelineBuilder()
                                             .AddModule(source)
                                             .AddModule(sink)
                                             .Connect(source->GetModuleName(), sink->GetModuleName())
                                             .Build(8);
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
}

namespace {

class RejectingConfigModule : public Module {
public:
    explicit RejectingConfigModule(const std::string& name) : Module(name) {}

    ErrorCode Configure(const Config& config) override {
        if (config.GetValueOrDefault<bool>("reject", false)) {
            return ErrorCode::UNINITIALIZED_ERROR;
        }
        return ErrorCode::SUCCESS;
    }

protected:
    void Process(Message&) override {}
};

} // namespace

TEST(PipelineErrorTest, FactoriesReportFailureCodesAndLeaveOutCodeUntouchedOnSuccess) {
    // 1. Pipeline::CreateFromYaml
    ErrorCode code = ErrorCode::SUCCESS;
    EXPECT_EQ(Pipeline::CreateFromYaml("missing_factory_outcode_test.yaml", &code), nullptr);
    EXPECT_EQ(code, ErrorCode::FAILED_TO_OPEN_FILE);

    TempYamlFile badYaml("graph: [unterminated");
    code = ErrorCode::SUCCESS;
    EXPECT_EQ(Pipeline::CreateFromYaml(badYaml.Path(), &code), nullptr);
    EXPECT_EQ(code, ErrorCode::UNINITIALIZED_ERROR);

    TempYamlFile noCapYaml(
        "graph:\n"
        "  name: NoCap\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: NoOpSourceModule\n"
        "    - name: b\n"
        "      class: NoOpSinkModule\n"
        "  connections:\n"
        "    - from: a\n"
        "      to: b\n");
    code = ErrorCode::SUCCESS;
    EXPECT_EQ(Pipeline::CreateFromYaml(noCapYaml.Path(), &code), nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);

    // 2. PipelineBuilder::Build
    auto source = std::make_shared<NoOpSourceModule>("outcode-src");
    auto sink = std::make_shared<NoOpSinkModule>("outcode-sink");
    code = ErrorCode::SUCCESS;
    EXPECT_EQ(PipelineBuilder().AddModule(source).AddModule(sink).Connect("outcode-src", "outcode-sink").Build(0, &code),
              nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);

    ErrorCode sentinel = ErrorCode::FAILED_TO_OPEN_FILE;
    auto okPipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("outcode-src", "outcode-sink").Build(8, &sentinel);
    ASSERT_NE(okPipeline, nullptr);
    EXPECT_EQ(sentinel, ErrorCode::FAILED_TO_OPEN_FILE) << "successful Build() must leave *outCode untouched";

    // 3. ModuleFactory::CreateModule
    auto& factory = ModuleFactory::GetInstance();
    factory.Register<RejectingConfigModule>("RejectingConfigModuleForOutCodeTest");

    code = ErrorCode::SUCCESS;
    EXPECT_EQ(factory.CreateModule("UnknownClassForOutCodeTest", "u", Config(), &code), nullptr);
    EXPECT_EQ(code, ErrorCode::FAILURE);

    Config rejectCfg;
    rejectCfg.Add<bool>("reject", true);
    code = ErrorCode::SUCCESS;
    EXPECT_EQ(factory.CreateModule("RejectingConfigModuleForOutCodeTest", "r", rejectCfg, &code), nullptr);
    EXPECT_EQ(code, ErrorCode::UNINITIALIZED_ERROR) << "Configure() failure code must propagate";

    sentinel = ErrorCode::FAILED_TO_OPEN_FILE;
    auto okMod = factory.CreateModule("RejectingConfigModuleForOutCodeTest", "ok", Config(), &sentinel);
    ASSERT_NE(okMod, nullptr);
    EXPECT_EQ(sentinel, ErrorCode::FAILED_TO_OPEN_FILE) << "successful CreateModule() must leave *outCode untouched";

    // 4. Pipeline::CreateFromYaml propagates a module's Configure() ErrorCode.
    TempYamlFile configureRejectYaml(
        "graph:\n"
        "  name: ConfigureReject\n"
        "  messageQueueCapacity: 4\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: RejectingConfigModuleForOutCodeTest\n"
        "      config:\n"
        "        reject: true\n"
        "    - name: b\n"
        "      class: RejectingConfigModuleForOutCodeTest\n"
        "  connections:\n"
        "    - from: a\n"
        "      to: b\n");
    code = ErrorCode::SUCCESS;
    EXPECT_EQ(Pipeline::CreateFromYaml(configureRejectYaml.Path(), &code), nullptr);
    EXPECT_EQ(code, ErrorCode::UNINITIALIZED_ERROR)
        << "CreateFromYaml() must propagate the failing module's Configure() ErrorCode";

    TempYamlFile validYaml(
        "graph:\n"
        "  name: ValidYamlOutCode\n"
        "  messageQueueCapacity: 4\n"
        "  modules:\n"
        "    - name: a\n"
        "      class: RejectingConfigModuleForOutCodeTest\n"
        "    - name: b\n"
        "      class: RejectingConfigModuleForOutCodeTest\n"
        "  connections:\n"
        "    - from: a\n"
        "      to: b\n");
    sentinel = ErrorCode::FAILED_TO_OPEN_FILE;
    auto okYaml = Pipeline::CreateFromYaml(validYaml.Path(), &sentinel);
    ASSERT_NE(okYaml, nullptr);
    EXPECT_EQ(sentinel, ErrorCode::FAILED_TO_OPEN_FILE) << "successful CreateFromYaml() must leave *outCode untouched";
}

} // namespace

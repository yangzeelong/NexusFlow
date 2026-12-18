#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/common/ViewPtr.hpp>

#include "base/Define.hpp"
#include "module/ModuleRuntime.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

namespace {

using namespace nexusflow;

class CountingStartStopModule : public Module {
public:
    explicit CountingStartStopModule(const std::string& name) : Module(name) {}

    std::atomic<int> calls{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        calls.fetch_add(1, std::memory_order_relaxed);
    }
};

} // namespace

TEST(WorkerStartTest, StartAndStopCanBeRepeated) {
    auto module = std::make_shared<CountingStartStopModule>("start_stop");
    Config config;
    ModuleRuntime runtime(module, config);

    EXPECT_EQ(runtime.Start(), ErrorCode::SUCCESS);
    EXPECT_EQ(runtime.Stop(), ErrorCode::SUCCESS);
    EXPECT_EQ(runtime.Start(), ErrorCode::SUCCESS);
    EXPECT_EQ(runtime.Stop(), ErrorCode::SUCCESS);
}

TEST(WorkerStartTest, OldRuntimeDestructionKeepsNewRuntimeBindings) {
    auto module = std::make_shared<CountingStartStopModule>("rebind");
    Config config;
    auto context = std::make_shared<PipelineContext>("rebind-context");
    auto first = std::make_unique<ModuleRuntime>(module, config, context);
    auto second = std::make_unique<ModuleRuntime>(module, config, context);
    ASSERT_EQ(module->GetContext(), context);

    // Releasing an older runtime late must not clear bindings now owned by the
    // newer runtime attached to the same Module.
    first.reset();
    EXPECT_EQ(module->GetContext(), context);
    ASSERT_EQ(second->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(second->Start(), ErrorCode::SUCCESS);
    ASSERT_EQ(second->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(second->DeInit(), ErrorCode::SUCCESS);
}

TEST(WorkerStartTest, StartWhileAlreadyRunningReturnsPreviousRunActive) {
    auto module = std::make_shared<CountingStartStopModule>("double_start");
    Config config;
    ModuleRuntime runtime(module, config);

    ASSERT_EQ(runtime.Start(), ErrorCode::SUCCESS);
    EXPECT_EQ(runtime.Start(), ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE);
    EXPECT_EQ(runtime.Stop(), ErrorCode::SUCCESS);
}

TEST(WorkerStartTest, InvalidConfigDoesNotLeaveAnActorMarkedRunning) {
    auto module = std::make_shared<CountingStartStopModule>("invalid_config");
    Config config;
    config.Add("maxBatchSize", 1);
    ModuleRuntime runtime(module, config);
    EXPECT_EQ(runtime.Start(), ErrorCode::FAILURE);
    // No thread was created: retry must still report the configuration error,
    // not FAILED_PREVIOUS_RUN_ACTIVE from a prematurely published running state.
    EXPECT_EQ(runtime.Start(), ErrorCode::FAILURE);
    EXPECT_EQ(module->calls.load(), 0);
}

TEST(WorkerStartTest, RestartRunsTheLoopAgain) {
    auto module = std::make_shared<CountingStartStopModule>("restart");
    Config config;
    MessageQueue queue(16);
    ModuleRuntime runtime(module, config);
    runtime.AddInputQueue("in", ViewPtr<MessageQueue>{&queue});

    ASSERT_EQ(runtime.Start(), ErrorCode::SUCCESS);
    queue.push(MakeMessage(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_EQ(runtime.Stop(), ErrorCode::SUCCESS);
    ASSERT_GE(module->calls.load(), 1);

    // Start() must clear the stop flag, otherwise the second run would exit
    // immediately and process nothing.
    ASSERT_EQ(runtime.Start(), ErrorCode::SUCCESS);
    queue.push(MakeMessage(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_EQ(runtime.Stop(), ErrorCode::SUCCESS);

    EXPECT_GE(module->calls.load(), 2);
}

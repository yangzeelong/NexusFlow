#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/common/ViewPtr.hpp>

#include "../../src/base/Define.hpp"
#include "../../src/module/ModuleRuntime.hpp"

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

TEST(WorkerStartTest, InvalidConfigDoesNotLeaveAnActorMarkedRunning) {
    auto module = std::make_shared<CountingStartStopModule>("invalid_config");
    Config config;
    config.Add("maxBatchSize", 1);
    ModuleRuntime runtime(module, config);
    EXPECT_EQ(runtime.Start(), ErrorCode::FAILURE);
    // No thread was created: retry must still report the configuration error,
    // not FAILED_ALREADY_START from a prematurely published running state.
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

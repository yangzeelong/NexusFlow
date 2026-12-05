#include <nexusflow/Config.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/common/ViewPtr.hpp>

#include "../../src/base/Define.hpp"
#include "../../src/dispatcher/Dispatcher.hpp"

#include <gtest/gtest.h>

namespace {

using namespace nexusflow;

} // namespace

TEST(DispatcherTest, SendToReportsUnknownOutput) {
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    EXPECT_FALSE(dispatcher.SendTo("missing", MakeMessage(1)));
}

TEST(DispatcherTest, BroadcastWithNoSubscribersIsANoOp) {
    // A module can broadcast without having a downstream edge. The cached
    // single-subscriber iterator must compare against end() even when no
    // AddSubscriber() ever ran; a default-constructed (singular) iterator would
    // be undefined behaviour in that comparison.
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    dispatcher.Broadcast(MakeMessage(1));

    EXPECT_EQ(dispatcher.DroppedCount(), static_cast<std::uint64_t>(0));
}

TEST(DispatcherTest, SendToReportsDeliveredMessage) {
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    MessageQueue queue;
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});

    EXPECT_TRUE(dispatcher.SendTo("out", MakeMessage(7)));
    EXPECT_FALSE(queue.isEmpty());
    EXPECT_EQ(queue.getSize(), static_cast<std::size_t>(1));
}

TEST(DispatcherTest, SendToReportsShutDownQueue) {
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    MessageQueue queue;
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});
    queue.shutdown();

    EXPECT_FALSE(dispatcher.SendTo("out", MakeMessage(7)));
}

TEST(DispatcherTest, BroadcastCopiesToEverySubscriber) {
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    MessageQueue first;
    MessageQueue second;
    dispatcher.AddSubscriber("first", ViewPtr<MessageQueue>{&first});
    dispatcher.AddSubscriber("second", ViewPtr<MessageQueue>{&second});

    dispatcher.Broadcast(MakeMessage(3));

    EXPECT_EQ(first.getSize(), static_cast<std::size_t>(1));
    EXPECT_EQ(second.getSize(), static_cast<std::size_t>(1));
}

TEST(DispatcherTest, DropCurrentNamesTheFullOutput) {
    // With several subscribers, OutputsHaveRoom() refuses the whole message as
    // soon as any one edge is full. The drop notice must name that edge, not an
    // arbitrary subscriber that still has room.
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    MessageQueue roomy(4);
    MessageQueue full(1);
    dispatcher.AddSubscriber("roomy", ViewPtr<MessageQueue>{&roomy});
    dispatcher.AddSubscriber("full", ViewPtr<MessageQueue>{&full});
    dispatcher.SetQueueFullPolicy(QueueFullPolicy::kDropCurrent);

    ASSERT_TRUE(full.push(MakeMessage(1)));  // fill only the "full" edge

    dispatcher.Broadcast(MakeMessage(2));

    dispatcher::Dispatcher::DropEvent event;
    ASSERT_TRUE(dispatcher.TakeDropEvent(event));
    ASSERT_NE(event.to, nullptr);
    EXPECT_EQ(*event.to, "full");
    EXPECT_EQ(roomy.getSize(), static_cast<std::size_t>(0));
    EXPECT_EQ(dispatcher.PolicyDroppedCount(), static_cast<std::uint64_t>(1));
}

TEST(DispatcherTest, SendToKeepsQueueFullReasonWhileShuttingDown) {
    // During a drain the queue may be full but not yet closed. With kDropCurrent
    // the refusal must stay a kQueueFull policy drop, not become kQueueClosed.
    Config config;
    ViewPtr<Config> configView{&config};
    dispatcher::Dispatcher dispatcher(configView);

    MessageQueue queue(1);
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});
    dispatcher.SetQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    std::atomic<bool> shuttingDown{true};
    dispatcher.SetShuttingDown(&shuttingDown);
    ASSERT_TRUE(queue.push(MakeMessage(1)));

    EXPECT_FALSE(dispatcher.SendTo("out", MakeMessage(2)));
    dispatcher::Dispatcher::DropEvent event;
    ASSERT_TRUE(dispatcher.TakeDropEvent(event));
    EXPECT_EQ(event.reason, DropReason::kQueueFull);
    EXPECT_EQ(dispatcher.PolicyDroppedCount(), static_cast<std::uint64_t>(1));
}

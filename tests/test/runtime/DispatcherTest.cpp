#include <nexusflow/Message.hpp>
#include <nexusflow/common/ViewPtr.hpp>

#include "base/Define.hpp"
#include "dispatcher/Dispatcher.hpp"

#include <gtest/gtest.h>

namespace {

using namespace nexusflow;

} // namespace

TEST(DispatcherTest, SendToReportsUnknownOutput) {
    dispatcher::Dispatcher dispatcher;

    EXPECT_EQ(dispatcher.SendTo("missing", MakeMessage(1)), SendResult::kUnknownPort);
}

TEST(DispatcherTest, BroadcastWithNoSubscribersIsANoOp) {
    // A module can broadcast without having a downstream edge. The cached
    // single-subscriber iterator must compare against end() even when no
    // AddSubscriber() ever ran; a default-constructed (singular) iterator would
    // be undefined behaviour in that comparison.
    dispatcher::Dispatcher dispatcher;

    dispatcher.Broadcast(MakeMessage(1));

    std::unordered_map<const MessageQueue*, std::uint64_t> drops;
    dispatcher.CollectEdgeDropCounts(drops);
    EXPECT_TRUE(drops.empty()) << "a dispatcher without edges has nothing to charge";
}

TEST(DispatcherTest, SendToReportsDeliveredMessage) {
    dispatcher::Dispatcher dispatcher;

    MessageQueue queue;
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});

    EXPECT_EQ(dispatcher.SendTo("out", MakeMessage(7)), SendResult::kOk);
    EXPECT_FALSE(queue.isEmpty());
    EXPECT_EQ(queue.getSize(), static_cast<std::size_t>(1));
}

TEST(DispatcherTest, SendToReportsShutDownQueue) {
    dispatcher::Dispatcher dispatcher;

    MessageQueue queue;
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});
    queue.shutdown();

    EXPECT_EQ(dispatcher.SendTo("out", MakeMessage(7)), SendResult::kClosed);
}

TEST(DispatcherTest, BroadcastCopiesToEverySubscriber) {
    dispatcher::Dispatcher dispatcher;

    MessageQueue first;
    MessageQueue second;
    dispatcher.AddSubscriber("first", ViewPtr<MessageQueue>{&first});
    dispatcher.AddSubscriber("second", ViewPtr<MessageQueue>{&second});

    dispatcher.Broadcast(MakeMessage(3));

    EXPECT_EQ(first.getSize(), static_cast<std::size_t>(1));
    EXPECT_EQ(second.getSize(), static_cast<std::size_t>(1));
}

TEST(DispatcherTest, DropCurrentRefusesOnlyTheFullEdge) {
    // Each edge is decided on its own: the full one refuses its copy and is
    // charged for it, the roomy one still receives the broadcast.
    dispatcher::Dispatcher dispatcher;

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
    EXPECT_EQ(event.reason, DropReason::kQueueFull);
    EXPECT_EQ(roomy.getSize(), static_cast<std::size_t>(1))
        << "a refusal on one edge must not swallow the other edges' copies";

    std::unordered_map<const MessageQueue*, std::uint64_t> drops;
    dispatcher.CollectEdgeDropCounts(drops);
    EXPECT_EQ(drops[&full], static_cast<std::uint64_t>(1));
    EXPECT_EQ(drops[&roomy], static_cast<std::uint64_t>(0));
}

// Fan-out under kDropCurrent: every full edge refuses and is charged on its own,
// the edge with room still receives the copy, and OnDropped still reports once per
// invocation with the count of what this call actually refused.
TEST(DispatcherTest, DropCurrentChargesEachFullEdgeSeparately) {
    dispatcher::Dispatcher dispatcher;

    MessageQueue first(1);
    MessageQueue second(1);
    MessageQueue roomy(4);
    dispatcher.AddSubscriber("first", ViewPtr<MessageQueue>{&first});
    dispatcher.AddSubscriber("second", ViewPtr<MessageQueue>{&second});
    dispatcher.AddSubscriber("roomy", ViewPtr<MessageQueue>{&roomy});
    dispatcher.SetQueueFullPolicy(QueueFullPolicy::kDropCurrent);

    ASSERT_TRUE(first.push(MakeMessage(1)));
    ASSERT_TRUE(second.push(MakeMessage(2)));

    dispatcher.Broadcast(MakeMessage(3));

    std::unordered_map<const MessageQueue*, std::uint64_t> drops;
    dispatcher.CollectEdgeDropCounts(drops);
    EXPECT_EQ(drops[&first], static_cast<std::uint64_t>(1));
    EXPECT_EQ(drops[&second], static_cast<std::uint64_t>(1));
    EXPECT_EQ(drops[&roomy], static_cast<std::uint64_t>(0));
    EXPECT_EQ(roomy.getSize(), static_cast<std::size_t>(1));

    // One notice for the invocation, with the number of refused edges.
    dispatcher::Dispatcher::DropEvent event;
    ASSERT_TRUE(dispatcher.TakeDropEvent(event));
    EXPECT_EQ(event.count, static_cast<std::uint64_t>(2));
    EXPECT_FALSE(dispatcher.TakeDropEvent(event)) << "only one notice per invocation";
}

TEST(DispatcherTest, SendToKeepsQueueFullReasonWhileShuttingDown) {
    // During a drain the queue may be full but not yet closed. With kDropCurrent
    // the refusal must stay a kQueueFull policy drop, not become kQueueClosed.
    dispatcher::Dispatcher dispatcher;

    MessageQueue queue(1);
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});
    dispatcher.SetQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_TRUE(queue.push(MakeMessage(1)));

    EXPECT_EQ(dispatcher.SendTo("out", MakeMessage(2)), SendResult::kQueueFull);
    dispatcher::Dispatcher::DropEvent event;
    ASSERT_TRUE(dispatcher.TakeDropEvent(event));
    EXPECT_EQ(event.reason, DropReason::kQueueFull);
    std::unordered_map<const MessageQueue*, std::uint64_t> drops;
    dispatcher.CollectEdgeDropCounts(drops);
    EXPECT_EQ(drops[&queue], static_cast<std::uint64_t>(1));
}

TEST(DispatcherTest, SendToReportsClosedWhenFullQueueIsShutDown) {
    // Once Stop() shuts down a full queue (which keeps its backlog until
    // clear()), kDropCurrent must classify the refusal as kClosed /
    // closedPushRejectedTotal (discardedTotal), never as kQueueFull /
    // droppedTotal.
    dispatcher::Dispatcher dispatcher;

    MessageQueue queue(1);
    dispatcher.AddSubscriber("out", ViewPtr<MessageQueue>{&queue});
    dispatcher.SetQueueFullPolicy(QueueFullPolicy::kDropCurrent);
    ASSERT_TRUE(queue.push(MakeMessage(1)));
    queue.shutdown();

    EXPECT_EQ(dispatcher.SendTo("out", MakeMessage(2)), SendResult::kClosed);
    dispatcher::Dispatcher::DropEvent event;
    ASSERT_TRUE(dispatcher.TakeDropEvent(event));
    EXPECT_EQ(event.reason, DropReason::kQueueClosed);
    std::unordered_map<const MessageQueue*, std::uint64_t> drops;
    dispatcher.CollectEdgeDropCounts(drops);
    EXPECT_EQ(drops[&queue], static_cast<std::uint64_t>(0));
    EXPECT_EQ(queue.GetStats().closedPushRejectedTotal, static_cast<std::uint64_t>(1));
}

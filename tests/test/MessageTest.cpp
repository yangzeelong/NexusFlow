#include "nexusflow/Message.hpp" // Assumes Message.hpp is in this include path
#include "gtest/gtest.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

// Use the nexusflow namespace for convenience.
using namespace nexusflow;

// --- Test Fixture ---
// A test fixture can be used to share setup and teardown code between tests.
class MessageTest : public ::testing::Test {
protected:
    void SetUp() override {}

    void TearDown() override {}
};

// --- Basic Functionality Tests ---
TEST_F(MessageTest, BasicFunctionality) {
    // 1. Test a default-constructed (empty) message.
    Message empty_msg;
    EXPECT_FALSE(empty_msg.HasData());
    EXPECT_FALSE(empty_msg.HasType<int>());

    // 2. Test construction with data.
    std::string test_string = "hello world";
    Message str_msg = MakeMessage(test_string, "TestSender");

    EXPECT_TRUE(str_msg.HasData());
    EXPECT_TRUE(str_msg.HasType<std::string>());
    EXPECT_FALSE(str_msg.HasType<int>());

    // 3. Test metadata.
    auto meta = str_msg.GetMetaData();
    EXPECT_EQ(meta.sourceName, "TestSender");
    // Message ID varies, so just check for a non-default value.
    EXPECT_NE(meta.messageId, (uint64_t)-1); // A simple check.
    // Construction must not read the wall clock; the timestamp is opt-in.
    EXPECT_EQ(meta.timestamp, 0u);
}

// --- Data Access Tests ---
TEST_F(MessageTest, DataAccess) {
    auto msg = MakeMessage(std::vector<int>{10, 20});

    // 1. Test successful access with Borrow<T>.
    const auto& vec_ref = msg.Borrow<std::vector<int>>();
    ASSERT_EQ(vec_ref.size(), 2);
    EXPECT_EQ(vec_ref[0], 10);

    // 2. Test that Borrow<T> throws an exception on type mismatch.
    EXPECT_THROW(msg.Borrow<std::string>(), std::runtime_error);

    // 3. Test successful access with BorrowPtr<T>.
    const auto* vec_ptr = msg.BorrowPtr<std::vector<int>>();
    ASSERT_NE(vec_ptr, nullptr);
    EXPECT_EQ((*vec_ptr)[1], 20);

    // 4. Test that BorrowPtr<T> returns nullptr on type mismatch (no-throw).
    const auto* str_ptr = msg.BorrowPtr<std::string>();
    EXPECT_EQ(str_ptr, nullptr);

    // 5. Test successful mutable access with Mut<T>.
    msg.Mut<std::vector<int>>()[0] = 11;
    EXPECT_EQ(msg.Borrow<std::vector<int>>()[0], 11);

    // 6. Test that Mut<T> throws an exception on type mismatch.
    EXPECT_THROW(msg.Mut<double>(), std::runtime_error);

    // 7. Test successful mutable access with MutPtr<T>.
    auto* mut_vec_ptr = msg.MutPtr<std::vector<int>>();
    ASSERT_NE(mut_vec_ptr, nullptr);
    mut_vec_ptr->push_back(30);
    EXPECT_EQ(msg.Borrow<std::vector<int>>().size(), 3);

    // 8. Test that MutPtr<T> returns nullptr on type mismatch (no-throw).
    auto* mut_double_ptr = msg.MutPtr<double>();
    EXPECT_EQ(mut_double_ptr, nullptr);
}

// --- Core Copy-On-Write (COW) Test ---
TEST_F(MessageTest, CopyOnWrite) {
    // 1. Create an original message and a copy.
    auto original_msg = MakeMessage(std::vector<int>{1, 2, 3});
    auto shared_copy = original_msg; // Cheap copy, data is shared.

    // Verify that data is identical initially.
    EXPECT_EQ(original_msg.Borrow<std::vector<int>>()[1], 2);
    EXPECT_EQ(shared_copy.Borrow<std::vector<int>>()[1], 2);

    // 2. Perform a mutable operation on the copy, which should trigger COW.
    shared_copy.Mut<std::vector<int>>()[1] = 99;

    // 3. Verify that the copy's data has been modified.
    EXPECT_EQ(shared_copy.Borrow<std::vector<int>>()[1], 99);

    // 4. Verify that the original message's data has *not* been modified.
    EXPECT_EQ(original_msg.Borrow<std::vector<int>>()[1], 2);
}

TEST_F(MessageTest, CopyOnWriteWithPtr) {
    // Test COW semantics using the pointer-based MutPtr.
    auto original_msg = MakeMessage(std::string("original"));
    auto shared_copy = original_msg;

    auto* str_ptr = shared_copy.MutPtr<std::string>();
    ASSERT_NE(str_ptr, nullptr);
    *str_ptr += " (modified)";

    EXPECT_EQ(shared_copy.Borrow<std::string>(), "original (modified)");
    EXPECT_EQ(original_msg.Borrow<std::string>(), "original");
}

// --- Clone Test ---
TEST_F(MessageTest, Clone) {
    auto original_msg = MakeMessage(42, "SourceA");
    auto cloned_msg = original_msg.Clone();

    // 1. Verify that the cloned message is not empty and has the correct type.
    ASSERT_TRUE(cloned_msg.HasData());
    ASSERT_TRUE(cloned_msg.HasType<int>());

    // 2. Modify the cloned message.
    cloned_msg.Mut<int>() = 99;

    // 3. Verify the cloned message is modified, but the original is unaffected.
    EXPECT_EQ(cloned_msg.Borrow<int>(), 99);
    EXPECT_EQ(original_msg.Borrow<int>(), 42);

    // 4. Verify that the metadata was also copied.
    EXPECT_EQ(original_msg.GetMetaData().sourceName, cloned_msg.GetMetaData().sourceName);
    EXPECT_EQ(original_msg.GetMetaData().messageId, cloned_msg.GetMetaData().messageId);
}

// --- Ownership and Lifecycle Test ---
TEST_F(MessageTest, OwnershipAndLifecycle) {
    auto original_ptr = std::make_shared<int>(10);
    // Use a weak_ptr to track the lifetime of the underlying data.
    std::weak_ptr<int> tracker = original_ptr;

    {
        Message msg1 = MakeMessage(original_ptr);
        original_ptr.reset(); // Release the external shared_ptr.
        EXPECT_FALSE(tracker.expired()); // The Message should still hold the data.

        {
            Message msg2 = msg1; // Copy construction.
            Message msg3;
            msg3 = msg2; // Copy assignment.
            EXPECT_FALSE(tracker.expired());
        } // msg2 and msg3 are destroyed.

        EXPECT_FALSE(tracker.expired());
    } // msg1 is destroyed.

    // All Message objects are gone, so the data should be released.
    EXPECT_TRUE(tracker.expired());
}

// --- Multithreading Test ---
TEST_F(MessageTest, Multithreading) {
    auto shared_msg = MakeMessage(std::vector<int>{0});
    std::atomic<int> read_sum{0};
    const int num_readers = 10;

    std::vector<std::thread> threads;

    // Create multiple reader threads.
    for (int i = 0; i < num_readers; ++i) {
        threads.emplace_back([&shared_msg, &read_sum]() {
            // Readers continuously read the data for a short period.
            for (int j = 0; j < 100; ++j) {
                // Use BorrowPtr for safe, read-only access.
                if (const auto* vec = shared_msg.BorrowPtr<std::vector<int>>()) {
                    if (!vec->empty()) {
                        read_sum += (*vec)[0];
                    }
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    // Create one writer thread.
    threads.emplace_back([&shared_msg]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(20)); // Wait for readers to start.
        // The writer modifies the data, which should trigger COW.
        auto* vec = shared_msg.MutPtr<std::vector<int>>();
        if (vec) {
            (*vec)[0] = 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        // Modify it again.
        vec = shared_msg.MutPtr<std::vector<int>>();
        if (vec) {
            (*vec)[0] = 2;
        }
    });

    for (auto& t : threads) {
        t.join();
    }

    // Verification:
    // The main purpose of this test is to ensure that concurrent access
    // does not lead to data races or crashes (is memory-safe).
    // The exact value of `read_sum` is non-deterministic because readers
    // might access the value before, during, or after modifications.
    // However, the final state of `shared_msg` should be consistent.

    EXPECT_EQ(shared_msg.Borrow<std::vector<int>>()[0], 2);

    // If the test completes without crashing, it's a good indication of thread safety.
    SUCCEED();
}

// --- Message ID Allocation Tests ---
// GenerateMessageId() now leases ids in blocks of 64 per thread and increments
// thread-locally inside a block. This pins the two properties that change must
// keep: ids are unique across threads, and they never go backwards within one
// thread (a later block always starts above the previous block's end).
TEST_F(MessageTest, MessageIdsAreUniqueAcrossThreadsAndIncreasingPerThread) {
    constexpr int kThreads = 8;
    constexpr int kPerThread = 20000; // spans many 64-id blocks per thread

    std::vector<std::vector<std::uint64_t>> ids(kThreads);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&ids, t, kPerThread]() {
            ids[t].reserve(kPerThread);
            for (int i = 0; i < kPerThread; ++i) {
                const Message message = MakeMessage(i);
                ids[t].push_back(message.GetMetaData().messageId);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    std::vector<std::uint64_t> all;
    all.reserve(static_cast<std::size_t>(kThreads) * kPerThread);
    for (int t = 0; t < kThreads; ++t) {
        ASSERT_EQ(ids[t].size(), static_cast<std::size_t>(kPerThread));
        for (std::size_t i = 1; i < ids[t].size(); ++i) {
            ASSERT_LT(ids[t][i - 1], ids[t][i]) << "thread " << t << " saw a non-increasing id";
        }
        all.insert(all.end(), ids[t].begin(), ids[t].end());
    }

    std::sort(all.begin(), all.end());
    EXPECT_EQ(std::adjacent_find(all.begin(), all.end()), all.end()) << "two messages got the same id";
}

// Message construction must not read the wall clock. The timestamp is opt-in:
// it stays 0 until the caller assigns an event time explicitly.
TEST_F(MessageTest, TimestampIsOptIn) {
    Message empty;
    EXPECT_EQ(empty.GetMetaData().timestamp, 0u);

    Message message = MakeMessage(1);
    EXPECT_EQ(message.GetMetaData().timestamp, 0u);

    message.MetaData().timestamp = GetCurrentTimestamp();
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    const auto stamp = static_cast<std::int64_t>(message.GetMetaData().timestamp);
    EXPECT_GT(stamp, 0);
    EXPECT_GE(stamp, now - 1000);
    EXPECT_LE(stamp, now + 1000);

    // Copying and moving carry the metadata as-is; nothing re-stamps the message.
    Message copy = message;
    Message moved = std::move(copy);
    EXPECT_EQ(moved.GetMetaData().timestamp, message.GetMetaData().timestamp);
    EXPECT_EQ(moved.GetMetaData().messageId, message.GetMetaData().messageId);
    EXPECT_EQ(moved.GetMetaData().sourceName, message.GetMetaData().sourceName);
}
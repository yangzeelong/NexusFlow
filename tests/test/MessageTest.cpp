#include "nexusflow/Message.hpp" // Assumes Message.hpp is in this include path
#include "gtest/gtest.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// Use the nexusflow namespace for convenience.
using namespace nexusflow;

namespace {

// Counts payload copy constructions so a test can prove that ordinary Message
// copies, Mut and MutPtr never copy the payload.
std::atomic<int> g_payloadCopies{0};
std::atomic<int> g_cloneCalls{0};

struct TrackedPayload {
    int value = 0;

    TrackedPayload() = default;
    explicit TrackedPayload(int v) : value(v) {}
    TrackedPayload(const TrackedPayload& other) : value(other.value) { g_payloadCopies.fetch_add(1); }
    TrackedPayload(TrackedPayload&& other) noexcept : value(other.value) {}
    TrackedPayload& operator=(const TrackedPayload& other) {
        value = other.value;
        g_payloadCopies.fetch_add(1);
        return *this;
    }
    TrackedPayload& operator=(TrackedPayload&& other) noexcept {
        value = other.value;
        return *this;
    }
};

// A move-only payload whose clone semantics are supplied by an explicit
// CloneAble specialisation; Clone counts how often it is entered.
struct MoveOnlyClonePayload {
    int value = 0;

    MoveOnlyClonePayload() = default;
    explicit MoveOnlyClonePayload(int v) : value(v) {}
    MoveOnlyClonePayload(const MoveOnlyClonePayload&) = delete;
    MoveOnlyClonePayload& operator=(const MoveOnlyClonePayload&) = delete;
    MoveOnlyClonePayload(MoveOnlyClonePayload&& other) noexcept : value(other.value) {}
    MoveOnlyClonePayload& operator=(MoveOnlyClonePayload&& other) noexcept {
        value = other.value;
        return *this;
    }
};

} // namespace

namespace nexusflow {
template <>
struct CloneAble<MoveOnlyClonePayload> {
    static MoveOnlyClonePayload Clone(const MoveOnlyClonePayload& src) {
        g_cloneCalls.fetch_add(1);
        MoveOnlyClonePayload out;
        out.value = src.value;
        return out;
    }
};
} // namespace nexusflow

// --- Test Fixture ---
// A test fixture can be used to share setup and teardown code between tests.
class MessageTest : public ::testing::Test {
protected:
    void SetUp() override {
        g_payloadCopies.store(0);
        g_cloneCalls.store(0);
    }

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

// --- Empty Message Behavior ---
TEST_F(MessageTest, EmptyMessageAccessFollowsExistingContract) {
    Message empty_msg;

    EXPECT_THROW(empty_msg.Borrow<int>(), std::runtime_error);
    EXPECT_THROW(empty_msg.Mut<int>(), std::runtime_error);
    EXPECT_EQ(empty_msg.BorrowPtr<int>(), nullptr);
    EXPECT_EQ(empty_msg.MutPtr<int>(), nullptr);
}

// --- §7.1 Plain copies share the holder ---
TEST_F(MessageTest, CopiesShareThePayloadHolder) {
    auto original = MakeMessage(std::vector<int>{1, 2, 3});
    auto copy = original; // Cheap copy: the payload stays shared.

    EXPECT_EQ(original.Borrow<std::vector<int>>()[1], 2);
    EXPECT_EQ(copy.Borrow<std::vector<int>>()[1], 2);

    // Mut writes through the shared holder, so the other alias sees it.
    copy.Mut<std::vector<int>>()[1] = 99;

    EXPECT_EQ(copy.Borrow<std::vector<int>>()[1], 99);
    EXPECT_EQ(original.Borrow<std::vector<int>>()[1], 99);
}

TEST_F(MessageTest, MutPtrWritesThroughTheSharedHolder) {
    auto original = MakeMessage(std::string("original"));
    auto copy = original;

    auto* str_ptr = copy.MutPtr<std::string>();
    ASSERT_NE(str_ptr, nullptr);
    *str_ptr += " (modified)";

    EXPECT_EQ(copy.Borrow<std::string>(), "original (modified)");
    EXPECT_EQ(original.Borrow<std::string>(), "original (modified)");
}

TEST_F(MessageTest, CopyAndMutNeverCopyThePayload) {
    Message msg = MakeMessage(TrackedPayload(7));
    ASSERT_EQ(g_payloadCopies.load(), 0);

    Message copy = msg;
    EXPECT_EQ(g_payloadCopies.load(), 0) << "copying a Message must not copy the payload";

    copy.Mut<TrackedPayload>().value = 8;
    EXPECT_EQ(g_payloadCopies.load(), 0) << "Mut must not detach or copy the payload";
    EXPECT_EQ(msg.Borrow<TrackedPayload>().value, 8) << "the shared payload sees the write";

    auto* ptr = copy.MutPtr<TrackedPayload>();
    ASSERT_NE(ptr, nullptr);
    ptr->value = 9;
    EXPECT_EQ(g_payloadCopies.load(), 0) << "MutPtr must not detach or copy the payload";
    EXPECT_EQ(msg.Borrow<TrackedPayload>().value, 9);

    EXPECT_EQ(g_cloneCalls.load(), 0) << "ordinary access must not enter CloneAble";
}

TEST_F(MessageTest, EmptyMessageCopiesAreHarmless) {
    Message empty_msg;
    Message copy = empty_msg;
    Message assigned;
    assigned = copy;

    EXPECT_FALSE(copy.HasData());
    EXPECT_FALSE(assigned.HasData());
    EXPECT_EQ(copy.BorrowPtr<int>(), nullptr);
}

// --- §7.2 Explicit Clone ---
TEST_F(MessageTest, CloneCreatesAnIndependentHolder) {
    auto original = MakeMessage(42, "SourceA");
    auto cloned = original.Clone();

    ASSERT_TRUE(cloned.HasData());
    ASSERT_TRUE(cloned.HasType<int>());

    cloned.Mut<int>() = 99;

    EXPECT_EQ(cloned.Borrow<int>(), 99);
    EXPECT_EQ(original.Borrow<int>(), 42);
}

TEST_F(MessageTest, CloneCopiesMetadata) {
    auto original = MakeMessage(42, "SourceA");
    original.MetaData().SetMessageTimingMs("stage", 1.25);

    auto cloned = original.Clone();

    EXPECT_EQ(cloned.GetMetaData().sourceName, original.GetMetaData().sourceName);
    EXPECT_EQ(cloned.GetMetaData().messageId, original.GetMetaData().messageId);
    ASSERT_EQ(cloned.GetMetaData().GetMessageTimings().count("stage"), 1u);
    EXPECT_DOUBLE_EQ(cloned.GetMetaData().GetMessageTimings().at("stage"), 1.25);
}

TEST_F(MessageTest, CloneOfCopyConstructiblePayloadUsesCopyConstruction) {
    Message original = MakeMessage(TrackedPayload(5));
    ASSERT_EQ(g_payloadCopies.load(), 0);

    Message cloned = original.Clone();

    EXPECT_EQ(g_payloadCopies.load(), 1) << "default CloneAble copies the payload exactly once";
    EXPECT_EQ(cloned.Borrow<TrackedPayload>().value, 5);

    cloned.Mut<TrackedPayload>().value = 6;
    EXPECT_EQ(original.Borrow<TrackedPayload>().value, 5) << "the clone owns its own payload";
}

TEST_F(MessageTest, CloneUsesTheCloneAbleSpecialisation) {
    Message original = MakeMessage(MoveOnlyClonePayload(3));
    ASSERT_TRUE(original.IsCloneable());

    Message cloned = original.Clone();

    EXPECT_EQ(g_cloneCalls.load(), 1) << "CloneAble<T>::Clone must be entered exactly once";
    ASSERT_TRUE(cloned.HasData());
    EXPECT_EQ(cloned.Borrow<MoveOnlyClonePayload>().value, 3);

    cloned.Mut<MoveOnlyClonePayload>().value = 4;
    EXPECT_EQ(original.Borrow<MoveOnlyClonePayload>().value, 3);
}

TEST_F(MessageTest, IsCloneableReflectsThePayloadPolicy) {
    EXPECT_TRUE(MakeMessage(1).IsCloneable());
    EXPECT_TRUE(MakeMessage(std::vector<int>{}).IsCloneable());
    EXPECT_TRUE(MakeMessage(MoveOnlyClonePayload(1)).IsCloneable());

    EXPECT_FALSE(Message().IsCloneable()) << "an empty Message is not cloneable";
}

TEST_F(MessageTest, CloneOfEmptyMessageYieldsAnEmptyMessage) {
    Message empty_msg;

    EXPECT_FALSE(empty_msg.IsCloneable());
    Message cloned = empty_msg.Clone();
    EXPECT_FALSE(cloned.HasData());
}

TEST_F(MessageTest, CloneOfNonCloneablePayloadThrowsLogicError) {
    Message msg = MakeMessage(std::unique_ptr<int>(new int(7)));

    EXPECT_FALSE(msg.IsCloneable());
    EXPECT_THROW(msg.Clone(), std::logic_error);
}

// --- §7.4 move-only payloads ---
TEST_F(MessageTest, MoveOnlyPayloadCanBeHeldCopiedAndAccessed) {
    Message msg = MakeMessage(std::unique_ptr<int>(new int(11)));
    ASSERT_TRUE(msg.HasData());

    // Ordinary copy shares the holder and must not need a payload copy.
    Message copy = msg;
    EXPECT_EQ(copy.BorrowPtr<std::unique_ptr<int>>(), msg.BorrowPtr<std::unique_ptr<int>>());

    ASSERT_NE(copy.BorrowPtr<std::unique_ptr<int>>(), nullptr);
    EXPECT_EQ(**copy.BorrowPtr<std::unique_ptr<int>>(), 11);

    copy.Mut<std::unique_ptr<int>>().reset(new int(12));
    ASSERT_NE(msg.BorrowPtr<std::unique_ptr<int>>(), nullptr);
    EXPECT_EQ(**msg.BorrowPtr<std::unique_ptr<int>>(), 12) << "the shared payload sees the write";

    EXPECT_FALSE(msg.IsCloneable());
    EXPECT_THROW(msg.Clone(), std::logic_error);
}

TEST_F(MessageTest, MoveOnlyPayloadWithSpecialisationIsCloneable) {
    Message original = MakeMessage(MoveOnlyClonePayload(21));

    Message clone = original.Clone();
    EXPECT_EQ(g_cloneCalls.load(), 1);
    EXPECT_EQ(clone.Borrow<MoveOnlyClonePayload>().value, 21);
}

// --- §7.5 MessageMeta timing map keeps its own copy-on-write ---
TEST_F(MessageTest, MessageMetaTimingMapIsStillCopyOnWriteAcrossMessageCopies) {
    Message original = MakeMessage(std::string("payload"));
    Message copy = original;

    copy.MetaData().SetMessageTimingMs("copy_stage", 3.0);

    EXPECT_TRUE(original.MetaData().GetMessageTimings().empty())
        << "adding a timing on one alias must not touch the other";
    ASSERT_EQ(copy.MetaData().GetMessageTimings().count("copy_stage"), 1u);
    EXPECT_DOUBLE_EQ(copy.MetaData().GetMessageTimings().at("copy_stage"), 3.0);
}

// --- §7.6 Concurrency: read-only sharing and externally synchronised writes ---
TEST_F(MessageTest, CopiesCanBeReadConcurrently) {
    auto original = MakeMessage(std::vector<int>{7});
    const int num_readers = 8;

    std::atomic<int> read_sum{0};
    std::vector<std::thread> threads;
    threads.reserve(num_readers);
    for (int i = 0; i < num_readers; ++i) {
        // Each thread gets its own Message object; only the payload is shared.
        Message reader_copy = original;
        threads.emplace_back([reader_copy, &read_sum]() {
            for (int j = 0; j < 1000; ++j) {
                const auto* vec = reader_copy.BorrowPtr<std::vector<int>>();
                if (vec != nullptr && !vec->empty()) {
                    read_sum.fetch_add((*vec)[0]);
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(read_sum.load(), num_readers * 1000 * 7);
    EXPECT_EQ(original.Borrow<std::vector<int>>()[0], 7) << "readers must not modify the payload";
}

TEST_F(MessageTest, WritesToASharedPayloadNeedExternalSynchronisation) {
    // Message provides no lock: this test only documents the supported usage,
    // where the caller serialises access to the shared payload itself.
    auto shared_msg = MakeMessage(std::vector<int>{0});
    auto other_view = shared_msg;

    std::mutex guard;
    std::vector<std::thread> threads;
    for (int writer = 0; writer < 4; ++writer) {
        threads.emplace_back([&shared_msg, &guard, writer]() {
            for (int i = 0; i < 250; ++i) {
                std::lock_guard<std::mutex> lock(guard);
                auto* vec = shared_msg.MutPtr<std::vector<int>>();
                if (vec != nullptr && !vec->empty()) {
                    (*vec)[0] += writer + 1;
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    // 250 iterations per writer; writers contribute 1+2+3+4 = 10 per round.
    const int expected = 250 * 10;
    EXPECT_EQ(other_view.Borrow<std::vector<int>>()[0], expected);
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

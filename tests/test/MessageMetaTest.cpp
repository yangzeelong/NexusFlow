#include <nexusflow/Message.hpp>

#include <gtest/gtest.h>

#include <string>

using namespace nexusflow;

TEST(MessageMetaTest, MessageTimingsAreCopyOnWrite) {
    MessageMeta meta;
    meta.SetMessageTimingMs("first", 1.5);

    // Copies share the timing map until one of them writes to it.
    MessageMeta copy = meta;
    copy.SetMessageTimingMs("second", 2.5);

    EXPECT_EQ(meta.GetMessageTimings().size(), 1u);
    EXPECT_EQ(meta.GetMessageTimings().count("second"), 0u);
    ASSERT_EQ(meta.GetMessageTimings().count("first"), 1u);
    EXPECT_DOUBLE_EQ(meta.GetMessageTimings().at("first"), 1.5);

    EXPECT_EQ(copy.GetMessageTimings().size(), 2u);
    EXPECT_DOUBLE_EQ(copy.GetMessageTimings().at("second"), 2.5);
}

TEST(MessageMetaTest, EmptyTimingsAreReadableWithoutAllocating) {
    MessageMeta meta;
    EXPECT_TRUE(meta.GetMessageTimings().empty());
    EXPECT_EQ(meta.messageTimingMs, nullptr);
}

TEST(MessageMetaTest, CopiedMessageAddsTimingsWithoutTouchingTheOriginal) {
    Message original = MakeMessage(std::string("payload"));
    Message copy = original;

    copy.MetaData().SetMessageTimingMs("copy_stage", 3.0);

    EXPECT_TRUE(original.MetaData().GetMessageTimings().empty());
    ASSERT_EQ(copy.MetaData().GetMessageTimings().count("copy_stage"), 1u);
    EXPECT_DOUBLE_EQ(copy.MetaData().GetMessageTimings().at("copy_stage"), 3.0);
}

TEST(MessageMetaTest, SourceNameComparesWithStdStringInBothOrders) {
    Message message = MakeMessage(1);
    message.MetaData().sourceName = std::string("source");

    EXPECT_FALSE(message.MetaData().sourceName != std::string("source"));
    EXPECT_TRUE(message.MetaData().sourceName != std::string("other"));
    EXPECT_FALSE(std::string("source") != message.MetaData().sourceName);
    EXPECT_TRUE(std::string("other") != message.MetaData().sourceName);
}

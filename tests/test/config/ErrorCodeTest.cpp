#include <nexusflow/ErrorCode.hpp>

#include <gtest/gtest.h>

namespace {

using namespace nexusflow;

TEST(ErrorCodeTest, ToStringNamesEveryCodeAndStaysSafeForUnknownValues) {
    EXPECT_STREQ(ToString(SUCCESS), "SUCCESS");
    EXPECT_STREQ(ToString(FAILURE), "FAILURE");
    EXPECT_STREQ(ToString(FAILED_ALREADY_START), "FAILED_ALREADY_START");
    EXPECT_STREQ(ToString(FAILED_ALREADY_STOP), "FAILED_ALREADY_STOP");
    EXPECT_STREQ(ToString(FAILED_TO_START_WORKER), "FAILED_TO_START_WORKER");
    EXPECT_STREQ(ToString(FAILED_TO_STOP_WORKER), "FAILED_TO_STOP_WORKER");
    EXPECT_STREQ(ToString(UNINITIALIZED_ERROR), "UNINITIALIZED_ERROR");
    EXPECT_STREQ(ToString(FAILED_TO_OPEN_FILE), "FAILED_TO_OPEN_FILE");
    EXPECT_STREQ(ToString(FAILED_STRICT_MODE_UNSUPPORTED), "FAILED_STRICT_MODE_UNSUPPORTED");
    EXPECT_STREQ(ToString(FAILED_PIPELINE_NOT_STOPPED), "FAILED_PIPELINE_NOT_STOPPED");
    // An out-of-range value must not return nullptr or crash.
    EXPECT_STREQ(ToString(static_cast<ErrorCode>(999)), "UNKNOWN_ERROR_CODE");
}

} // namespace

#include <gtest/gtest.h>

#include <string>

#include "nexusflow/Version.hpp"

namespace {

std::string NumericBase(const std::string& version) {
    const std::size_t dash = version.find('-');
    return dash == std::string::npos ? version : version.substr(0, dash);
}

} // namespace

TEST(Version, MacrosMatchReleaseString) {
    const std::string expected = std::to_string(NEXUSFLOW_VERSION_MAJOR) + "." +
                                 std::to_string(NEXUSFLOW_VERSION_MINOR) + "." +
                                 std::to_string(NEXUSFLOW_VERSION_PATCH);
    const std::string release = nexusflow::ReleaseVersion();
    EXPECT_EQ(expected, NumericBase(release));
    EXPECT_STREQ(NEXUSFLOW_RELEASE_VERSION, nexusflow::ReleaseVersion());
}

TEST(Version, PrereleaseFlagMatchesSuffix) {
    const std::string release = nexusflow::ReleaseVersion();
    const int expected = release.find('-') == std::string::npos ? 0 : 1;
    EXPECT_EQ(expected, NEXUSFLOW_VERSION_IS_PRERELEASE);
}

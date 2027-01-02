#include <nexusflow/Config.hpp>

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

namespace {

using namespace nexusflow;

TEST(ConfigTest, MissingKeyReturnsFalseAndLeavesOutUntouched) {
    Config config;
    config.Set("maxBatchSize", 16);

    int value = 7;
    EXPECT_FALSE(config.Get("missing", value));
    EXPECT_EQ(value, 7);
    EXPECT_FALSE(config.Has("missing"));
    EXPECT_TRUE(config.Has("maxBatchSize"));
}

TEST(ConfigTest, ScalarTypesAndStrictConversions) {
    Config config;
    config.Set("enabled", true);
    config.Set("maxBatchSize", 16);
    config.Set("ratio", 0.5);
    config.Set("name", "detector");
    config.Set("big", static_cast<unsigned long long>(18446744073709551615ull));

    bool enabled = false;
    EXPECT_TRUE(config.Get("enabled", enabled));
    EXPECT_TRUE(enabled);

    int maxBatchSize = 0;
    EXPECT_TRUE(config.Get("maxBatchSize", maxBatchSize));
    EXPECT_EQ(maxBatchSize, 16);

    double ratio = 0.0;
    EXPECT_TRUE(config.Get("ratio", ratio));
    EXPECT_EQ(ratio, 0.5);

    double widened = 0.0;
    EXPECT_TRUE(config.Get("maxBatchSize", widened));
    EXPECT_DOUBLE_EQ(widened, 16.0);

    std::string name;
    EXPECT_TRUE(config.Get("name", name));
    EXPECT_EQ(name, "detector");

    unsigned long long big = 0;
    EXPECT_TRUE(config.Get("big", big));
    EXPECT_EQ(big, 18446744073709551615ull);

    // A floating-point node does not narrow to an integer.
    EXPECT_FALSE(config.Get("ratio", maxBatchSize));
    // A string node is not silently parsed as a number.
    config.Set("maxBatchSize", std::string("16"));
    EXPECT_FALSE(config.Get("maxBatchSize", maxBatchSize));
    EXPECT_TRUE(config.Get("maxBatchSize", name));
    EXPECT_EQ(name, "16");
}

TEST(ConfigTest, IntegerRangeIsChecked) {
    Config config;
    config.Set("huge", 3000000000LL);
    config.Set("negative", -1);

    int small = 0;
    EXPECT_FALSE(config.Get("huge", small));
    long long large = 0;
    EXPECT_TRUE(config.Get("huge", large));
    EXPECT_EQ(large, 3000000000LL);
    unsigned int unsignedValue = 0;
    EXPECT_FALSE(config.Get("negative", unsignedValue));
    std::int64_t signedValue = 0;
    EXPECT_TRUE(config.Get("negative", signedValue));
    EXPECT_EQ(signedValue, -1);

    config.Set("maxUnsigned", static_cast<unsigned long long>(18446744073709551615ull));
    long long signedOut = 5;
    EXPECT_FALSE(config.Get("maxUnsigned", signedOut));
    EXPECT_EQ(signedOut, 5);
}

TEST(ConfigTest, NestedPathsSectionsAndKeys) {
    Config config;
    config.Set("preprocess.width", 640);
    config.Set("preprocess.norm.scale", 0.5);
    config.Set("uri.0", "a.mp4");
    config.Set("uri.2.skipInterval", 2);

    EXPECT_TRUE(config.IsMap("preprocess"));
    EXPECT_TRUE(config.IsMap("uri"));
    EXPECT_TRUE(config.IsMap("uri.2"));
    EXPECT_FALSE(config.IsMap("preprocess.width"));

    int width = 0;
    EXPECT_TRUE(config.Get("preprocess.width", width));
    EXPECT_EQ(width, 640);
    double scale = 0.0;
    EXPECT_TRUE(config.Get("preprocess.norm.scale", scale));
    EXPECT_DOUBLE_EQ(scale, 0.5);

    const std::vector<std::string> keys = config.Keys("uri");
    ASSERT_EQ(keys.size(), 2u);
    EXPECT_EQ(keys[0], "0");
    EXPECT_EQ(keys[1], "2");

    Config section = config.Section("preprocess");
    EXPECT_TRUE(section.IsMap());
    int sectionWidth = 0;
    EXPECT_TRUE(section.Get("width", sectionWidth));
    EXPECT_EQ(sectionWidth, 640);

    EXPECT_FALSE(config.Get("preprocess.height", width));

    // Walking through a scalar fails.
    config.Set("scalar", 1);
    EXPECT_FALSE(config.Get("scalar.child", width));
}

TEST(ConfigTest, SetCreatesIntermediateMapsAndReplacesNodes) {
    Config config;
    config.Set("a", 1);
    EXPECT_EQ(config.Type(), ConfigValueType::kMap);
    config.Set("a.b", 2);
    EXPECT_TRUE(config.IsMap("a"));
    int value = 0;
    EXPECT_TRUE(config.Get("a.b", value));
    EXPECT_EQ(value, 2);

    config.Set("a.b", "text");
    std::string text;
    EXPECT_TRUE(config.Get("a.b", text));
    EXPECT_EQ(text, "text");
}

TEST(ConfigTest, DefaultInitThenGetPattern) {
    Config config;
    config.Set("maxBatchSize", 8);
    config.Set("name", "x");

    int maxBatchSize = 1;
    config.Get("maxBatchSize", maxBatchSize);
    EXPECT_EQ(maxBatchSize, 8);

    int missing = 1;
    config.Get("missing", missing);
    EXPECT_EQ(missing, 1);

    int wrongType = 5;
    config.Get("name", wrongType);
    EXPECT_EQ(wrongType, 5);

    std::string text = "fallback";
    config.Get("name", text);
    EXPECT_EQ(text, "x");

    EXPECT_EQ(config.GetOr("maxBatchSize", 1), 8);
    EXPECT_EQ(config.GetOr("missing", 1), 1);
    EXPECT_EQ(config.GetOr<std::string>("name", "fallback"), "x");
    EXPECT_EQ(config.GetOr<std::string>("missing", "fallback"), "fallback");
    EXPECT_EQ(config.GetOr("name", "fallback"), "x");
    EXPECT_EQ(config.GetOr("missing", "fallback"), "fallback");
}

TEST(ConfigTest, VectorOfScalarsAndElementErrors) {
    Config config;
    config.Set("ids", std::vector<int>{1, 2, 3});

    std::vector<int> ids;
    EXPECT_TRUE(config.Get("ids", ids));
    EXPECT_EQ(ids, (std::vector<int>{1, 2, 3}));

    Config::Array mixed;
    mixed.push_back(Config(1));
    mixed.push_back(Config("two"));
    config.Set("mixed", Config(std::move(mixed)));
    std::vector<int> bad;
    EXPECT_FALSE(config.Get("mixed", bad));
    EXPECT_TRUE(bad.empty());

    config.Set("notAnArray", 5);
    EXPECT_FALSE(config.Get("notAnArray", bad));
}

TEST(ConfigTest, EmptyConfigTreatsAnyKeyAsMissing) {
    const Config config;
    int value = 3;
    EXPECT_FALSE(config.Get("joinTimeoutMs", value));
    EXPECT_EQ(value, 3);
    EXPECT_FALSE(config.Has("syncInputs"));

    // An explicit null nested value is unreadable.
    Config withNull;
    withNull.Set("section", Config());
    EXPECT_FALSE(withNull.Get("section.value", value));
}

TEST(ConfigTest, BoolReadFailsOnMissingFalseAndNull) {
    Config config;
    bool value = true;
    EXPECT_FALSE(config.Get("loopFile", value));
    EXPECT_TRUE(value);

    config.Set("loopFile", true);
    value = false;
    EXPECT_TRUE(config.Get("loopFile", value));
    EXPECT_TRUE(value);

    config.Set("loopFile", false);
    value = true;
    EXPECT_TRUE(config.Get("loopFile", value));
    EXPECT_FALSE(value);

    config.Set("loopFile", Config());
    value = true;
    EXPECT_FALSE(config.Get("loopFile", value));
    EXPECT_TRUE(value);
}

} // namespace

#include <nexusflow/ConfigSerde.hpp>
#include <nexusflow/Config.hpp>

#include "base/GraphUtils.hpp"

#include <gtest/gtest.h>
#include <yaml-cpp/yaml.h>

#include <string>
#include <vector>

namespace config_serde_test {

struct PreprocessConfig {
    int width = 0;
    double scale = 1.0;
};

struct InferConfig {
    std::string backend = "tensorrt";
    int maxBatchSize = 1;
    bool loopFile = true;
    std::vector<int> ids;
    PreprocessConfig preprocess;
};

struct RequiredConfig {
    std::string modelPath;
};

struct RequiredInner {
    int a = 0;
    int b = 0;
};

struct OuterWithRequiredInner {
    RequiredInner inner;
    std::string name = "outer";
};

struct OptionalOnly {
    int x = 11;
    std::string s = "def";
};

} // namespace config_serde_test

NEXUSFLOW_SERDE(config_serde_test::PreprocessConfig, width, scale);
NEXUSFLOW_SERDE(config_serde_test::OptionalOnly, x, s);
NEXUSFLOW_SERDE(config_serde_test::InferConfig, backend, maxBatchSize, loopFile, ids, preprocess);
NEXUSFLOW_SERDE_REQUIRED(config_serde_test::RequiredConfig, modelPath);
NEXUSFLOW_SERDE_REQUIRED(config_serde_test::RequiredInner, a, b);
NEXUSFLOW_SERDE(config_serde_test::OuterWithRequiredInner, inner, name);

namespace {

using namespace nexusflow;
using config_serde_test::InferConfig;
using config_serde_test::OptionalOnly;
using config_serde_test::OuterWithRequiredInner;
using config_serde_test::PreprocessConfig;
using config_serde_test::RequiredConfig;

TEST(ConfigSerdeTest, DefaultsApplyWhenFieldsAreMissing) {
    Config config;
    config.Set("backend", std::string("onnx"));

    InferConfig parsed;
    ASSERT_TRUE(config.Get("", parsed));
    EXPECT_EQ(parsed.backend, "onnx");
    EXPECT_EQ(parsed.maxBatchSize, 1);
    EXPECT_TRUE(parsed.loopFile);
    EXPECT_TRUE(parsed.ids.empty());
    EXPECT_EQ(parsed.preprocess.width, 0);
}

TEST(ConfigSerdeTest, NullNodeFailsWithoutTouchingOut) {
    const Config empty;
    OptionalOnly value;
    value.x = 99;
    value.s = "keep";
    EXPECT_FALSE(empty.Get("", value));
    EXPECT_EQ(value.x, 99);
    EXPECT_EQ(value.s, "keep");

    Config withNull;
    withNull.Set("section", Config());
    EXPECT_FALSE(withNull.Get("section", value));
    EXPECT_EQ(value.x, 99);
    EXPECT_EQ(value.s, "keep");
}

TEST(ConfigSerdeTest, RequiredFieldMissingReturnsFalse) {
    Config config;
    RequiredConfig parsed;
    parsed.modelPath = "keep";
    EXPECT_FALSE(config.Get("", parsed));
    EXPECT_EQ(parsed.modelPath, "keep");

    config.Set("modelPath", std::string("model.onnx"));
    ASSERT_TRUE(config.Get("", parsed));
    EXPECT_EQ(parsed.modelPath, "model.onnx");
}

TEST(ConfigSerdeTest, NestedRequiredFieldMissingReturnsFalse) {
    Config config;
    config.Set("inner.a", 5);
    OuterWithRequiredInner failed;
    EXPECT_FALSE(config.Get("", failed));

    config.Set("inner.b", 7);
    OuterWithRequiredInner complete;
    ASSERT_TRUE(config.Get("", complete));
    EXPECT_EQ(complete.inner.a, 5);
    EXPECT_EQ(complete.inner.b, 7);
    EXPECT_EQ(complete.name, "outer");

    Config nullInner;
    nullInner.Set("inner", Config());
    EXPECT_FALSE(nullInner.Get("", failed));
}

TEST(ConfigSerdeTest, FieldsOverrideDefaultsAndWrongTypeFails) {
    Config config;
    config.Set("backend", std::string("onnx"));
    config.Set("maxBatchSize", 4);
    config.Set("loopFile", false);
    config.Set("ids", std::vector<int>{4, 5});
    config.Set("preprocess.width", 640);
    config.Set("preprocess.scale", 0.25);

    InferConfig parsed;
    ASSERT_TRUE(config.Get("", parsed));
    EXPECT_EQ(parsed.backend, "onnx");
    EXPECT_EQ(parsed.maxBatchSize, 4);
    EXPECT_FALSE(parsed.loopFile);
    EXPECT_EQ(parsed.ids, (std::vector<int>{4, 5}));
    EXPECT_EQ(parsed.preprocess.width, 640);
    EXPECT_DOUBLE_EQ(parsed.preprocess.scale, 0.25);

    config.Set("preprocess.width", "640");
    InferConfig rejected;
    rejected.backend = "keep";
    EXPECT_FALSE(config.Get("", rejected));
    EXPECT_EQ(rejected.backend, "keep");
}

TEST(ConfigSerdeTest, FindUnknownKeysReportsDirectChildrenOnly) {
    Config config;
    config.Set("backend", std::string("onnx"));
    config.Set("maxBatchSize", 2);
    config.Set("tpyo", 1);
    config.Set("preprocess.width", 640);
    config.Set("preprocess.bogus", 1);

    const std::vector<std::string> unknown = FindUnknownKeys<InferConfig>(config, "");
    ASSERT_EQ(unknown.size(), 1u);
    EXPECT_EQ(unknown[0], "tpyo");

    const std::vector<std::string> nested = FindUnknownKeys<PreprocessConfig>(config, "preprocess");
    ASSERT_EQ(nested.size(), 1u);
    EXPECT_EQ(nested[0], "bogus");
    EXPECT_TRUE(FindUnknownKeys<InferConfig>(config, "missing").empty());
}

TEST(ConfigSerdeTest, YamlConversionPreservesTypes) {
    const YAML::Node node = YAML::Load(
        "backend: tensorrt\n"
        "maxBatchSize: 3000000000\n"
        "preprocess:\n"
        "  width: \"640\"\n"
        "  scale: 0.5\n"
        "quoted: \"007\"\n"
        "escape: \"true\"\n"
        "hex: 0x10\n"
        "hexFloat: 0x1p4\n"
        "loopFile: true\n"
        "ids: [1, 2]\n");

    const Config config = graphutils::convertYamlNodeToConfig(node);

    // 3000000000 exceeds int but stays an exact 64-bit integer.
    int tooSmall = 0;
    EXPECT_FALSE(config.Get("maxBatchSize", tooSmall));
    long long exact = 0;
    EXPECT_TRUE(config.Get("maxBatchSize", exact));
    EXPECT_EQ(exact, 3000000000LL);

    // Quoted scalars stay strings even when they look numeric or boolean.
    std::string widthText;
    ASSERT_TRUE(config.Get("preprocess.width", widthText));
    EXPECT_EQ(widthText, "640");
    EXPECT_FALSE(config.Get("preprocess.width", tooSmall));
    std::string quoted;
    EXPECT_TRUE(config.Get("quoted", quoted));
    EXPECT_EQ(quoted, "007");
    std::string escaped;
    EXPECT_TRUE(config.Get("escape", escaped));
    EXPECT_EQ(escaped, "true");
    // Hex floats are not decimal numbers; they stay strings instead of becoming doubles.
    std::string hex;
    EXPECT_TRUE(config.Get("hex", hex));
    EXPECT_EQ(hex, "0x10");
    std::string hexFloat;
    EXPECT_TRUE(config.Get("hexFloat", hexFloat));
    EXPECT_EQ(hexFloat, "0x1p4");

    double scale = 0.0;
    EXPECT_TRUE(config.Get("preprocess.scale", scale));
    EXPECT_DOUBLE_EQ(scale, 0.5);
    bool loopFile = false;
    EXPECT_TRUE(config.Get("loopFile", loopFile));
    EXPECT_TRUE(loopFile);
    std::vector<int> ids;
    EXPECT_TRUE(config.Get("ids", ids));
    EXPECT_EQ(ids, (std::vector<int>{1, 2}));

    // preprocess.width is a string, so the whole struct read fails.
    InferConfig parsed;
    EXPECT_FALSE(config.Get("", parsed));
}

} // namespace


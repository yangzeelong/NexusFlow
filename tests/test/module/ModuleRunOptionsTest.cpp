#include <nexusflow/Config.hpp>

#include "module/ModuleRunOptions.hpp"

#include <gtest/gtest.h>

namespace {

using namespace nexusflow;

TEST(ModuleRunOptionsTest, DefaultsApplyToEmptyConfig) {
    const ModuleRunOptions options = ModuleRunOptions::Load(Config(), "mod");
    EXPECT_EQ(options.joinTimeout.count(), 60000);
    EXPECT_EQ(options.sourceIdleMs, 1);
    EXPECT_FALSE(options.syncInputs);
    EXPECT_FALSE(options.moduleMetrics);
}

TEST(ModuleRunOptionsTest, DefaultsApplyWhenOnlyUnrelatedKeysArePresent) {
    Config config;
    config.Set("unrelated", 1);
    const ModuleRunOptions options = ModuleRunOptions::Load(config, "mod");
    EXPECT_EQ(options.joinTimeout.count(), 60000);
    EXPECT_EQ(options.sourceIdleMs, 1);
}

TEST(ModuleRunOptionsTest, ExplicitValuesAreRead) {
    Config config;
    config.Set("joinTimeoutMs", 200);
    config.Set("sourceIdleMs", 5);
    config.Set("syncInputs", true);
    config.Set("moduleMetrics", true);

    const ModuleRunOptions options = ModuleRunOptions::Load(config, "mod");
    EXPECT_EQ(options.joinTimeout.count(), 200);
    EXPECT_EQ(options.sourceIdleMs, 5);
    EXPECT_TRUE(options.syncInputs);
    EXPECT_TRUE(options.moduleMetrics);
}

TEST(ModuleRunOptionsTest, LegacyFusionTimeoutIsIgnored) {
    Config config;
    config.Set("fusionTimeoutMs", 123);
    const ModuleRunOptions options = ModuleRunOptions::Load(config, "mod");
    EXPECT_EQ(options.joinTimeout.count(), 60000);
}

TEST(ModuleRunOptionsTest, NegativeJoinTimeoutFallsBackToDefault) {
    Config config;
    config.Set("joinTimeoutMs", -5);
    const ModuleRunOptions options = ModuleRunOptions::Load(config, "mod");
    EXPECT_EQ(options.joinTimeout.count(), 60000);
}

} // namespace

// Regression tests for the comparison harness's source pacing. The clock and the
// sleep are injected so the schedule can be advanced deterministically instead
// of depending on real time.

#include "../../benchmarks/comparison/PacingCore.hpp"

#include <gtest/gtest.h>

namespace {

std::uint64_t g_nowNs = 0;
double g_sleptUs = 0.0;

std::uint64_t FakeNow() { return g_nowNs; }

void FakeSleep(double microseconds) {
    g_sleptUs += microseconds;
    g_nowNs += static_cast<std::uint64_t>(microseconds * 1000.0);
}

} // namespace

TEST(SourcePacerTest, FirstWaitAnchorsAtCallTime) {
    cmp::PacingConfig config;
    config.fps = 30;
    g_nowNs = 1000000000ull; // constructed "long ago", first Wait() happens at 1 s
    g_sleptUs = 0.0;

    cmp::PacingCore pacer(config, &FakeNow, &FakeSleep);
    pacer.Wait(); // anchor at 1 s: no backlog from construction
    EXPECT_DOUBLE_EQ(g_sleptUs, 0.0);

    pacer.Wait(); // second frame is due one interval after the anchor
    EXPECT_NEAR(g_sleptUs, 33333.0, 100.0);
}

TEST(SourcePacerTest, BehindScheduleSkipsMissedPeriods) {
    cmp::PacingConfig config;
    config.fps = 30;
    g_nowNs = 0;
    g_sleptUs = 0.0;

    cmp::PacingCore pacer(config, &FakeNow, &FakeSleep);
    pacer.Wait(); // anchor at 0

    g_nowNs += 2000000000ull; // producer was blocked for 2 s
    pacer.Wait();             // behind: re-anchor, do not replay the backlog
    EXPECT_DOUBLE_EQ(g_sleptUs, 0.0);

    pacer.Wait(); // next frame is one interval from now, not a catch-up burst
    EXPECT_NEAR(g_sleptUs, 33333.0, 100.0);
}

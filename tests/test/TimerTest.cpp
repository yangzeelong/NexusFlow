#include <nexusflow/common/Timer.hpp>

#include <gtest/gtest.h>

#include <chrono>
#include <thread>

namespace {

using namespace nexusflow;

} // namespace

TEST(TimerTest, ElapsedGrowsWithTheClock) {
    time::Timer timer;
    const std::uint64_t first = static_cast<std::uint64_t>(timer.ElapsedCount<time::Ms>());
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    const std::uint64_t second = static_cast<std::uint64_t>(timer.ElapsedCount<time::Ms>());

    EXPECT_GE(second, first);
    EXPECT_GE(second, std::uint64_t(1)) << "2 ms of sleeping must show up in whole milliseconds";
    EXPECT_GE(timer.ElapsedCount<time::MsF>(), static_cast<double>(second));

    timer.Restart();
    EXPECT_LE(timer.ElapsedCount<time::Ms>(), std::int64_t(1)) << "Restart() must rewind the start reading";
}

TEST(TimerTest, ElapsedInAnyUnitMatchesTheClock) {
    time::Timer timer;
    const time::TimePoint start = timer.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    EXPECT_LE(start, time::Now()) << "Start() is the reading taken at construction";
    EXPECT_GE(timer.Elapsed<time::Us>().count(), std::int64_t(1000)) << "2 ms is at least 1000 us";
    EXPECT_GE(timer.ElapsedCount<time::MsF>(), 1.0) << "the *F aliases keep fractional counts";
}

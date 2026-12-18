#include "nexusflow/Metrics.hpp"

#include "gtest/gtest.h"

#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

using nexusflow::CounterSnapshot;
using nexusflow::Metrics;
using nexusflow::Summary;
using nexusflow::TimerPrintPolicy;

TEST(MetricsTest, CountsOneItemPerMeasurementByDefault) {
    Metrics metrics;
    metrics.AddSample("test.aggregate", 10.0);
    metrics.AddSample("test.aggregate", 20.0);

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.aggregate", stats));
    EXPECT_EQ(stats.itemsTotal, 2U);
    EXPECT_DOUBLE_EQ(stats.sum, 30.0);
    EXPECT_DOUBLE_EQ(stats.average, 15.0);
    EXPECT_DOUBLE_EQ(stats.last, 20.0);
    EXPECT_DOUBLE_EQ(stats.min, 10.0);
    EXPECT_DOUBLE_EQ(stats.max, 20.0);
    // Nearest rank over both items: 0.95 * (2 - 1) rounds to the maximum.
    EXPECT_DOUBLE_EQ(stats.p95, 20.0);
    EXPECT_EQ(metrics.GetSamples("test.aggregate").size(), 2U);
}

TEST(MetricsTest, DeclaredItemsNormalizeEveryDuration) {
    Metrics metrics;

    // One measurement covering four items: the reported numbers describe a
    // single item, both in the average and in the extremes.
    metrics.AddSample("test.batch", 40.0, 4);
    metrics.AddSample("test.batch", 80.0, 8);

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.batch", stats));
    EXPECT_EQ(stats.itemsTotal, 12U);
    EXPECT_DOUBLE_EQ(stats.sum, 120.0);
    EXPECT_DOUBLE_EQ(stats.average, 10.0);
    EXPECT_DOUBLE_EQ(stats.last, 10.0);
    EXPECT_DOUBLE_EQ(stats.min, 10.0);
    EXPECT_DOUBLE_EQ(stats.max, 10.0);
    EXPECT_DOUBLE_EQ(stats.p95, 10.0);
}

TEST(MetricsTest, CountersAccumulateSeparatelyFromSamples) {
    Metrics metrics;

    metrics.IncrementCounter("test.counter", 2);
    metrics.IncrementCounter("test.counter", 3);

    CounterSnapshot counter;
    ASSERT_TRUE(metrics.GetCounter("test.counter", counter));
    EXPECT_EQ(counter.name, "test.counter");
    EXPECT_EQ(counter.total, 5U);

    const std::vector<CounterSnapshot> counters = metrics.GetAllCounters();
    ASSERT_EQ(counters.size(), 1U);
    EXPECT_EQ(counters[0].name, "test.counter");
    EXPECT_EQ(counters[0].total, 5U);

    // A counter is not a sample series and never appears in sample views.
    Summary stats;
    EXPECT_FALSE(metrics.GetSummary("test.counter", stats));
    EXPECT_TRUE(metrics.GetSamples("test.counter").empty());
    EXPECT_TRUE(metrics.GetAllSummaries().empty());

    metrics.Reset();
    EXPECT_FALSE(metrics.GetCounter("test.counter", counter));
    EXPECT_TRUE(metrics.GetAllCounters().empty());
    metrics.IncrementCounter("test.counter");
    ASSERT_TRUE(metrics.GetCounter("test.counter", counter));
    EXPECT_EQ(counter.total, 1U);
}

TEST(MetricsTest, SupportsScopedAndIncrementedItems) {
    Metrics metrics;

    metrics.StartTimer("test.scoped", TimerPrintPolicy::EveryMs(1000));
    metrics.IncrementTimerItems("test.scoped", 5);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const double elapsedMs = metrics.EndTimer("test.scoped");

    EXPECT_GT(elapsedMs, 0.0);
    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.scoped", stats));
    EXPECT_EQ(stats.itemsTotal, 5U);
    EXPECT_DOUBLE_EQ(stats.sum, elapsedMs);
    EXPECT_DOUBLE_EQ(stats.average, elapsedMs / 5.0);
    EXPECT_DOUBLE_EQ(stats.last, elapsedMs / 5.0);
    EXPECT_DOUBLE_EQ(stats.max, elapsedMs / 5.0);

    {
        auto timer = metrics.ScopeTimer("test.raii", TimerPrintPolicy::EveryMs(1000));
        (void)timer;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(metrics.GetSummary("test.raii", stats));
    EXPECT_EQ(stats.itemsTotal, 1U);
    EXPECT_GT(stats.sum, 0.0);

    {
        auto timer = metrics.ScopeTimer(
            "test.every-call", TimerPrintPolicy::EachCall());
        (void)timer;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(metrics.GetSummary("test.every-call", stats));
    EXPECT_EQ(stats.itemsTotal, 1U);

    // Two measurements that declare nothing count two items.
    metrics.StartTimer("test.two-calls", TimerPrintPolicy::EveryMs(1000));
    metrics.EndTimer("test.two-calls");
    metrics.StartTimer("test.two-calls", TimerPrintPolicy::EveryMs(1000));
    metrics.EndTimer("test.two-calls");
    ASSERT_TRUE(metrics.GetSummary("test.two-calls", stats));
    EXPECT_EQ(stats.itemsTotal, 2U);
}

TEST(MetricsTest, ReportingPoliciesDoNotAffectAggregation) {
    Metrics metrics;

    // Windowed reporting resets its window every N measurements, and the
    // cumulative numbers have to survive that.
    for (int call = 0; call < 2; ++call) {
        metrics.StartTimer("test.interval", TimerPrintPolicy::Interval(2));
        metrics.IncrementTimerItems("test.interval", 4);
        metrics.EndTimer("test.interval");
    }
    metrics.StartTimer("test.interval", TimerPrintPolicy::EveryCalls(2));
    metrics.EndTimer("test.interval");

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.interval", stats));
    EXPECT_EQ(stats.itemsTotal, 9U);
    EXPECT_GT(stats.sum, 0.0);
}

TEST(MetricsTest, AggregationIsThreadSafe) {
    Metrics metrics;

    constexpr int kThreadCount = 4;
    constexpr int kItemsPerThread = 100;
    std::vector<std::thread> workers;
    workers.reserve(kThreadCount);
    for (int thread = 0; thread < kThreadCount; ++thread) {
        workers.emplace_back([&metrics, kItemsPerThread]() {
            for (int item = 0; item < kItemsPerThread; ++item) {
                metrics.AddSample("test.concurrent", 2.0, 3);
            }
        });
    }
    for (auto& worker : workers) worker.join();

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.concurrent", stats));
    EXPECT_EQ(stats.itemsTotal, static_cast<std::uint64_t>(kThreadCount * kItemsPerThread * 3));
    EXPECT_DOUBLE_EQ(stats.sum,
                     static_cast<double>(kThreadCount * kItemsPerThread * 2));
    // 2 ms per measurement spread over 3 items.
    EXPECT_DOUBLE_EQ(stats.average, 2.0 / 3.0);
    EXPECT_DOUBLE_EQ(stats.max, 2.0 / 3.0);
    // Each AddSample call records one window sample; items only scale itemsTotal/sum.
    EXPECT_EQ(stats.windowSamples,
              static_cast<std::uint64_t>(kThreadCount * kItemsPerThread));
}

TEST(MetricsTest, RepeatedSampleNamesAccumulateInOneSeries) {
    Metrics metrics;

    metrics.AddSample("test.name", 10.0);
    metrics.AddSample("test.name", 20.0);

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.name", stats));
    EXPECT_EQ(stats.itemsTotal, 2U);
    EXPECT_DOUBLE_EQ(stats.sum, 30.0);
    EXPECT_DOUBLE_EQ(stats.min, 10.0);
    EXPECT_DOUBLE_EQ(stats.max, 20.0);
    EXPECT_EQ(metrics.GetSamples("test.name").size(), 2U);
    EXPECT_EQ(metrics.GetAllSummaries().size(), 1U);

    metrics.AddSample("", 5.0);
    EXPECT_FALSE(metrics.GetSummary("", stats));
    EXPECT_TRUE(metrics.GetSamples("").empty());
}

TEST(MetricsTest, ScopeTimerRecordsCallSiteAcrossReset) {
    Metrics metrics;

    {
        auto timer = metrics.ScopeTimer("test.scope", TimerPrintPolicy::EveryCalls(1000),
                                        __FILE__, __LINE__);
        (void)timer;
    }

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.scope", stats));
    EXPECT_EQ(stats.itemsTotal, 1U);
    EXPECT_GT(stats.sum, 0.0);
    EXPECT_FALSE(stats.file.empty());
    EXPECT_GT(stats.line, 0);

    metrics.Reset();
    EXPECT_FALSE(metrics.GetSummary("test.scope", stats));
    EXPECT_TRUE(metrics.GetAllSummaries().empty());

    const int expectedLine = 4242;
    metrics.StartTimer("test.scope", TimerPrintPolicy::EveryCalls(1000), __FILE__, expectedLine);
    metrics.IncrementTimerItems("test.scope", 4);
    metrics.IncrementTimerItems("test.scope", 6);
    metrics.EndTimer("test.scope");
    ASSERT_TRUE(metrics.GetSummary("test.scope", stats));
    EXPECT_EQ(stats.itemsTotal, 10U);
    EXPECT_EQ(stats.file, __FILE__);
    EXPECT_EQ(stats.line, expectedLine);
}

TEST(MetricsTest, UnknownAndEmptyNamesAreNoOps) {
    Metrics metrics;

    metrics.StartTimer("", TimerPrintPolicy::EveryCalls(1));
    metrics.IncrementTimerItems("", 5);
    EXPECT_DOUBLE_EQ(metrics.EndTimer(""), 0.0);
    metrics.AddSample("", 10.0);

    Summary stats;
    EXPECT_FALSE(metrics.GetSummary("", stats));
    EXPECT_TRUE(metrics.GetAllSummaries().empty());
    EXPECT_TRUE(metrics.GetSamples("").empty());
    EXPECT_DOUBLE_EQ(metrics.EndTimer("never.started"), 0.0);
    EXPECT_TRUE(metrics.GetAllCounters().empty());
}

TEST(MetricsTest, PercentilesCarryTheirWindow) {
    Metrics metrics;

    // One hundred items with distinct durations, so every percentile has a
    // different expected value and a mix-up between two ranks cannot pass.
    // Item i costs i ms; nearest rank over 100 entries puts p95 at index 94
    // (95th) and p99 at index 98 (99th).
    for (int i = 0; i < 100; ++i) {
        metrics.AddSample("test.percentile.window", static_cast<double>(i));
    }

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.percentile.window", stats));
    EXPECT_EQ(stats.itemsTotal, 100U);
    EXPECT_DOUBLE_EQ(stats.p95, 94.0);
    EXPECT_DOUBLE_EQ(stats.p99, 98.0);
    EXPECT_LT(stats.p95, stats.p99)
        << "a tail percentile that never exceeds p95 would hide the spikes a "
           "pipeline actually stalls on";

    // The window is described, not guessed: its sample count is what the
    // percentiles were computed over, and its span is wall time between the
    // oldest and the newest sample still in it.
    EXPECT_EQ(stats.windowSamples, 100U);
    EXPECT_GT(stats.windowSpanMs, 0.0);
}

TEST(MetricsTest, WindowStopsGrowingAtItsCapacity) {
    Metrics metrics;

    // 2000 measurements against a 1024-entry window: the percentiles must stay
    // bounded, so the first half of the run has already fallen out of it.
    for (int i = 0; i < 1024; ++i) {
        metrics.AddSample("test.percentile.capacity", 1.0);
    }
    for (int i = 0; i < 976; ++i) {
        metrics.AddSample("test.percentile.capacity", 10.0);
    }

    Summary stats;
    ASSERT_TRUE(metrics.GetSummary("test.percentile.capacity", stats));
    EXPECT_EQ(stats.itemsTotal, 2000U);
    EXPECT_EQ(stats.windowSamples, 1024U);
    EXPECT_DOUBLE_EQ(stats.sum, 10784.0);
    EXPECT_DOUBLE_EQ(stats.min, 1.0);
    EXPECT_DOUBLE_EQ(stats.max, 10.0);
    EXPECT_DOUBLE_EQ(stats.p95, 10.0);
    EXPECT_DOUBLE_EQ(stats.p99, 10.0);

    // The window size is a constructor argument, not a compile-time constant:
    // a narrower instance keeps only its last four samples while the item total
    // still counts every measurement.
    Metrics narrow(4);
    for (int i = 0; i < 10; ++i) {
        narrow.AddSample("test.percentile.narrow", 1.0);
    }
    Summary narrowStats;
    ASSERT_TRUE(narrow.GetSummary("test.percentile.narrow", narrowStats));
    EXPECT_EQ(narrowStats.itemsTotal, 10U);
    EXPECT_EQ(narrowStats.windowSamples, 4U);

    // Zero capacity clamps to 1 so the window remains non-empty and never divides by zero.
    Metrics zeroCap(0);
    zeroCap.AddSample("test.percentile.zero", 5.0);
    zeroCap.AddSample("test.percentile.zero", 9.0);
    Summary zeroStats;
    ASSERT_TRUE(zeroCap.GetSummary("test.percentile.zero", zeroStats));
    EXPECT_EQ(zeroStats.itemsTotal, 2U);
    EXPECT_EQ(zeroStats.windowSamples, 1U);
    EXPECT_DOUBLE_EQ(zeroStats.p99, 9.0);
}

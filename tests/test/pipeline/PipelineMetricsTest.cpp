#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <gtest/gtest.h>

#include "../TestSupport.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <memory>
#include <string>
#include <stdexcept>
#include <thread>

namespace {

using namespace nexusflow;

constexpr int kRunMs = 60;

// Emits a bounded number of messages and then idles, so the counters have a
// deterministic lower bound without the source spinning forever.
class MetricsSourceModule : public Module {
public:
    explicit MetricsSourceModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override {
        if (m_emitted < kEmitCount) {
            ++m_emitted;
            Broadcast(std::move(MakeMessage(1)));
        }
    }

private:
    static const int kEmitCount = 8;
    int m_emitted = 0;
};

// Slow sink so the queue actually builds up a backlog while the test runs.
class MetricsSinkModule : public Module {
public:
    explicit MetricsSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        if (inputMessage.HasData()) {
            received.fetch_add(1, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
};

NEXUSFLOW_REGISTER_MODULE(MetricsSourceModule);
NEXUSFLOW_REGISTER_MODULE(MetricsSinkModule);

// Throws on every invocation, to prove a failing Process is counted rather than
// disappearing from the accounting.
class ThrowingSinkModule : public Module {
public:
    explicit ThrowingSinkModule(const std::string& name) : Module(name) {}

protected:
    void Process(Message&) override { throw std::runtime_error("sink always throws"); }
};

NEXUSFLOW_REGISTER_MODULE(ThrowingSinkModule);

using namespace nexusflow_test;

TEST(PipelineMetricsTest, BuilderSetsQueueCapacityAndCounters) {
    auto source = std::make_shared<MetricsSourceModule>("metrics-source");
    auto sink = std::make_shared<MetricsSinkModule>("metrics-sink");

    std::unique_ptr<Pipeline> pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("metrics-source", "metrics-sink").Build(7);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    EXPECT_EQ(pipeline->GetEdgeCapacity(), 7);

    PipelineSnapshot metrics = pipeline->GetSnapshot();
    ASSERT_EQ(metrics.edges.size(), std::size_t(1));
    EXPECT_EQ(metrics.edges[0].capacity, std::size_t(7));
    EXPECT_EQ(metrics.edges[0].pushedTotal, std::uint64_t(0));
    ASSERT_EQ(metrics.modules.size(), std::size_t(2));

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    metrics = pipeline->GetSnapshot();
    ASSERT_EQ(metrics.edges.size(), std::size_t(1));
    EXPECT_EQ(metrics.edges[0].capacity, std::size_t(7));
    EXPECT_GT(metrics.edges[0].pushedTotal, std::uint64_t(0));
    EXPECT_GT(metrics.edges[0].poppedTotal, std::uint64_t(0));
    EXPECT_GE(metrics.edges[0].maxSize, std::size_t(1));
    EXPECT_LE(metrics.edges[0].maxSize, std::size_t(7));
    EXPECT_NE(metrics.edges[0].Name().find("metrics-source"), std::string::npos);

    ASSERT_EQ(metrics.modules.size(), std::size_t(2));
    for (const ModuleSnapshot& module : metrics.modules) {
        EXPECT_GT(module.processTotal, std::uint64_t(0)) << module.name;
    }
}

TEST(PipelineMetricsTest, YamlConfigSetsQueueCapacity) {
    TempYamlFile yaml(R"(graph:
  name: MetricsYamlGraph
  messageQueueCapacity: 3
  modules:
    - name: yaml-source
      class: MetricsSourceModule
    - name: yaml-sink
      class: MetricsSinkModule
  connections:
    - from: yaml-source
      to: yaml-sink
)");

    std::unique_ptr<Pipeline> pipeline = Pipeline::CreateFromYaml(yaml.Path());
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    const PipelineSnapshot metrics = pipeline->GetSnapshot();
    ASSERT_EQ(metrics.edges.size(), std::size_t(1));
    EXPECT_EQ(metrics.edges[0].capacity, std::size_t(3));
    ASSERT_EQ(metrics.modules.size(), std::size_t(2));
}

// Emits forever without idling, so it is still producing when the pipeline is
// stopped and its downstream queue is shut down underneath it.
class MetricsStreamSourceModule : public Module {
public:
    explicit MetricsStreamSourceModule(const std::string& name) : Module(name) {}

    /// How many messages this source started to emit. Incremented before the
    /// broadcast, so the test can tell that a push has been attempted.
    int Emitted() const { return m_emitted.load(std::memory_order_relaxed); }

protected:
    void Process(Message&) override {
        m_emitted.fetch_add(1, std::memory_order_relaxed);
        Broadcast(std::move(MakeMessage(1)));
    }

private:
    std::atomic<int> m_emitted{0};
};

// Gives the stream source a downstream edge that stops consuming on purpose.
// Holding the first message until the test releases it keeps the capacity-1 edge
// full deterministically, so Stop() closes the edge while the source is parked
// inside a Broadcast() attempt.
class MetricsIdleSinkModule : public Module {
public:
    explicit MetricsIdleSinkModule(const std::string& name) : Module(name) {}

    void Release() { m_release.store(true, std::memory_order_release); }
    bool Entered() const { return m_entered.load(std::memory_order_acquire); }

protected:
    void Process(Message&) override {
        m_entered.store(true, std::memory_order_release);
        while (!m_release.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    }

private:
    std::atomic<bool> m_entered{false};
    std::atomic<bool> m_release{false};
};

NEXUSFLOW_REGISTER_MODULE(MetricsStreamSourceModule);
NEXUSFLOW_REGISTER_MODULE(MetricsIdleSinkModule);

TEST(PipelineMetricsTest, StopLeavesEveryEmittedMessageAccountedFor) {
    auto source = std::make_shared<MetricsStreamSourceModule>("stream-source");
    auto sink = std::make_shared<MetricsIdleSinkModule>("idle-sink");

    std::unique_ptr<Pipeline> pipeline =
        PipelineBuilder().AddModule(source).AddModule(sink).Connect("stream-source", "idle-sink").Build(1);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    // Init alone must not count anything as dropped.
    ASSERT_EQ(pipeline->GetSnapshot().modules.size(), std::size_t(2));
    for (const ModuleSnapshot& module : pipeline->GetSnapshot().modules) {
        EXPECT_EQ(module.droppedTotal, std::uint64_t(0)) << module.name;
    }

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    // Wait until the source is actually parked instead of sleeping for a fixed
    // window: the sink holds the first message, so the capacity-1 edge fills and
    // the source's third push cannot complete.
    constexpr int kParkWaitMs = 5000;
    bool parked = false;
    for (int waited = 0; waited < kParkWaitMs && !parked; ++waited) {
        const PipelineSnapshot snapshot = pipeline->GetSnapshot();
        parked = sink->Entered() && source->Emitted() >= 3 && !snapshot.edges.empty() &&
                 snapshot.edges.front().size > 0;
        if (!parked) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    ASSERT_TRUE(parked) << "source emitted " << source->Emitted() << " messages but the edge never filled";

    std::atomic<int> stopCode{-1};
    std::thread stopper([&]() { stopCode.store(static_cast<int>(pipeline->Stop()), std::memory_order_release); });

    // Stop() shuts the edge down and wakes the source's parked Broadcast; wait
    // for that refusal before releasing the sink, so Stop() is still waiting on
    // the already-entered Process() call here.
    bool sourceWoken = false;
    for (int waited = 0; waited < kParkWaitMs && !sourceWoken; ++waited) {
        const PipelineSnapshot snapshot = pipeline->GetSnapshot();
        // The refusal is the edge's event now, not the module's: a push the closed
        // queue rejected is counted as that edge's discard.
        if (!snapshot.edges.empty() && snapshot.edges[0].discardedTotal > 0) {
            sourceWoken = true;
        }
        if (!sourceWoken) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    EXPECT_TRUE(sourceWoken);
    sink->Release();
    stopper.join();
    ASSERT_EQ(stopCode.load(std::memory_order_acquire), static_cast<int>(ErrorCode::SUCCESS));

    const PipelineSnapshot metrics = pipeline->GetSnapshot();
    std::uint64_t sinkProcessed = 0;
    std::uint64_t sourceDropped = 0;
    for (const ModuleSnapshot& module : metrics.modules) {
        if (module.name.find("idle-sink") != std::string::npos) {
            sinkProcessed = module.processTotal;
        }
        if (module.name.find("stream-source") != std::string::npos) {
            sourceDropped = module.droppedTotal;
        }
    }

    // Every message the source started to emit ended in exactly one place: the
    // sink processed it, the sender could not push it (droppedTotal), or Stop()
    // discarded it from the edge backlog (EdgeSnapshot::discardedTotal).
    ASSERT_EQ(metrics.edges.size(), std::size_t(1));
    const std::uint64_t edgeDiscarded = metrics.edges[0].discardedTotal;
    EXPECT_GT(sinkProcessed, std::uint64_t(0));
    // Emitted messages either reached the sink, were dropped after Pull, or were
    // destroyed at shutdown. discardedTotal also counts a push the closed queue
    // refused, which was emitted but never pushed, so this is a lower bound.
    EXPECT_GE(sinkProcessed + sourceDropped + edgeDiscarded, static_cast<std::uint64_t>(source->Emitted()));
    EXPECT_GE(metrics.edges[0].pushedTotal, metrics.edges[0].poppedTotal);
    EXPECT_LE(metrics.edges[0].pushedTotal,
              metrics.edges[0].poppedTotal + static_cast<std::uint64_t>(metrics.edges[0].size) +
                  metrics.edges[0].droppedTotal + edgeDiscarded);

    // Output-edge drops are charged to the edge, not to a module; the idle sink
    // never drops anything internally and must stay at zero.
    ASSERT_EQ(metrics.modules.size(), std::size_t(2));
    for (const ModuleSnapshot& module : metrics.modules) {
        if (module.name.find("idle-sink") != std::string::npos) {
            EXPECT_EQ(module.droppedTotal, std::uint64_t(0)) << module.name;
        }
    }

    EXPECT_GE(metrics.edges[0].pushedTotal, metrics.modules[1].processTotal);
    EXPECT_GE(metrics.edges[0].poppedTotal, metrics.modules[1].processTotal);
}

// Cross-layer reconciliation: each layer's counters must agree with the edge
// between them, after a stop that drained everything. This is the whole-chain
// form of the accounting invariant: the source's own totals add up to what the
// edge accepted, the edge accepted exactly what it handed out, and the sink
// processed exactly what it took. The per-module test below cannot see this,
// because a message can be lost between two modules without any single module's
// counters looking wrong.
TEST(PipelineMetricsTest, EdgeCountersReconcileWithBothEnds) {
    auto source = std::make_shared<MetricsSourceModule>("reconcile-source");
    auto sink = std::make_shared<MetricsSinkModule>("reconcile-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("reconcile-source", "reconcile-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    ASSERT_EQ(snapshot.edges.size(), std::size_t(1));
    ASSERT_EQ(snapshot.modules.size(), std::size_t(2));
    const EdgeSnapshot& edge = snapshot.edges[0];
    const ModuleSnapshot& sourceSnapshot = snapshot.modules[0];
    const ModuleSnapshot& sinkSnapshot = snapshot.modules[1];

    // Producer side: processTotal counts calls, so a source that was asked for
    // work and produced nothing adds calls without adding pushes. Every delivered
    // or dropped output is one of those calls.
    EXPECT_GE(sourceSnapshot.processTotal, edge.pushedTotal + sourceSnapshot.droppedTotal)
        << sourceSnapshot.name;
    // Both directions of the edge agree. A push the closed queue refused is
    // counted in discardedTotal without entering pushedTotal, so the ledger is a
    // two-sided bound rather than an equality (see EdgeSnapshot).
    EXPECT_GE(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size)) << edge.Name();
    EXPECT_LE(edge.pushedTotal, edge.poppedTotal + static_cast<std::uint64_t>(edge.size) + edge.droppedTotal +
                                    edge.discardedTotal)
        << edge.Name();
    // Consumer side: after Stop() returns every popped message was processed or
    // dropped because Stop was observed between Pull and Process. processTotal
    // already contains the failed calls.
    EXPECT_EQ(sinkSnapshot.processTotal + sinkSnapshot.droppedTotal, edge.poppedTotal)
        << sinkSnapshot.name;

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// The accounting invariant: every message a module was handed ends up counted
// exactly once, as processed, dropped or failed. Without failedTotal a throwing
// invocation leaves a message counted nowhere, which is the hole this covers.
TEST(PipelineMetricsTest, ProcessedDroppedAndFailedAccountForEveryMessage) {
    auto source = std::make_shared<MetricsSourceModule>("invariant-source");
    auto sink = std::make_shared<MetricsSinkModule>("invariant-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("invariant-source", "invariant-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    ASSERT_EQ(snapshot.modules.size(), std::size_t(2));

    // The source is the producer: it is asked for work even when it has nothing
    // to emit, so its call count covers everything the edge accepted or dropped.
    ASSERT_EQ(snapshot.edges.size(), std::size_t(1));
    const ModuleSnapshot& sourceSnapshot = snapshot.modules[0];
    EXPECT_EQ(sourceSnapshot.failedTotal, std::uint64_t(0)) << sourceSnapshot.name;
    EXPECT_LE(sourceSnapshot.joinExpiredTotal, sourceSnapshot.droppedTotal) << sourceSnapshot.name;
    EXPECT_GE(sourceSnapshot.processTotal, snapshot.edges[0].pushedTotal + sourceSnapshot.droppedTotal)
        << sourceSnapshot.name;

    // The sink is the consumer: every popped message became one Process call or
    // was dropped after Stop was observed between Pull and Process.
    const ModuleSnapshot& sinkSnapshot = snapshot.modules[1];
    EXPECT_EQ(sinkSnapshot.processTotal + sinkSnapshot.droppedTotal, snapshot.edges[0].poppedTotal)
        << sinkSnapshot.name;
    EXPECT_EQ(snapshot.edges[0].pushedTotal,
              snapshot.edges[0].poppedTotal + static_cast<std::uint64_t>(snapshot.edges[0].size) +
                  snapshot.edges[0].discardedTotal);

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// A throwing Process must be counted, not silently vanish from the accounting.
TEST(PipelineMetricsTest, ThrowingProcessIsCountedAsFailed) {
    auto source = std::make_shared<MetricsSourceModule>("throw-source");
    auto sink = std::make_shared<ThrowingSinkModule>("throw-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("throw-source", "throw-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    ASSERT_EQ(snapshot.modules.size(), std::size_t(2));
    EXPECT_GT(snapshot.modules[1].failedTotal, std::uint64_t(0)) << snapshot.modules[1].name;
    // Every call threw, so the total and the failure count are the same and no
    // successful call is left over.
    EXPECT_EQ(snapshot.modules[1].processTotal, snapshot.modules[1].failedTotal) << snapshot.modules[1].name;
    EXPECT_EQ(snapshot.code, ErrorCode::FAILURE);
    EXPECT_NE(snapshot.msg.find("throw-sink"), std::string::npos) << snapshot.msg;

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// The snapshot carries names a reader can correlate: an edge knows both of its
// ends, and ToString() prints them without any further work by the caller.
TEST(PipelineMetricsTest, SnapshotNamesEdgesAndRendersALine) {
    auto source = std::make_shared<MetricsSourceModule>("named-source");
    auto sink = std::make_shared<MetricsSinkModule>("named-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("named-source", "named-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    const PipelineSnapshot snapshot = pipeline->GetSnapshot();
    ASSERT_EQ(snapshot.edges.size(), std::size_t(1));
    EXPECT_EQ(snapshot.edges[0].from, "named-source");
    EXPECT_EQ(snapshot.edges[0].to, "named-sink");
    EXPECT_EQ(snapshot.edges[0].Name(), "named-source -> named-sink");

    const std::string line = snapshot.ToString();
    EXPECT_NE(line.find("named-source->named-sink"), std::string::npos) << line;
    EXPECT_NE(line.find("named-sink process="), std::string::npos) << line;

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// maxSize is a water mark, so it survives the queue draining but starts over
// after ResetWatermarks(), while the counters keep accumulating.
TEST(PipelineMetricsTest, ResetWatermarksResetsOnlyTheWaterMark) {
    auto source = std::make_shared<MetricsSourceModule>("reset-source");
    auto sink = std::make_shared<MetricsSinkModule>("reset-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("reset-source", "reset-sink")
                        .Build(4);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(kRunMs));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    const PipelineSnapshot before = pipeline->GetSnapshot();
    ASSERT_EQ(before.edges.size(), std::size_t(1));
    ASSERT_GE(before.edges[0].maxSize, std::size_t(1));

    pipeline->ResetWatermarks();
    const PipelineSnapshot after = pipeline->GetSnapshot();
    // The water mark restarts from whatever is still queued: after a stop that
    // is nothing because Stop() cleared the queues, and a live reset would use
    // the live queue depth as the new baseline. Every cumulative counter stays.
    EXPECT_EQ(after.edges[0].maxSize, after.edges[0].size) << "reset must use the current backlog as baseline";
    EXPECT_LE(after.edges[0].maxSize, before.edges[0].maxSize) << after.edges[0].maxSize << " vs "
                                                              << before.edges[0].maxSize;
    EXPECT_EQ(after.edges[0].pushedTotal, before.edges[0].pushedTotal);
    EXPECT_EQ(after.edges[0].poppedTotal, before.edges[0].poppedTotal);
    EXPECT_EQ(after.edges[0].droppedTotal, before.edges[0].droppedTotal);
    EXPECT_EQ(after.edges[0].discardedTotal, before.edges[0].discardedTotal);

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// The worker publishes its counters behind a release fence (Worker::PublishCounters)
// and a snapshot reader takes an acquire fence before loading them. This is a
// monotonicity smoke test, not a proof of the fence: relaxed atomics never move
// backwards on their own, so removing the fence would still pass. What it catches
// is a publish bug -- a lost update, or a snapshot assembled out of order -- while
// GetSnapshot() is hammered from a second thread; the final snapshot still has to
// account for every message the source emitted.
TEST(PipelineMetricsTest, SnapshotCountersNeverRegressWhileThePipelineRuns) {
    auto source = std::make_shared<MetricsStreamSourceModule>("live-source");
    auto sink = std::make_shared<MetricsSinkModule>("live-sink");

    auto pipeline = PipelineBuilder()
                        .AddModule(source)
                        .AddModule(sink)
                        .Connect("live-source", "live-sink")
                        .Build(8);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

    std::atomic<bool> stopped{false};
    std::atomic<bool> regressed{false};
    std::atomic<int> samples{0};

    std::thread reader([&]() {
        std::uint64_t lastSource = 0;
        std::uint64_t lastSink = 0;
        std::uint64_t lastPushed = 0;
        while (!stopped.load(std::memory_order_relaxed)) {
            const PipelineSnapshot snapshot = pipeline->GetSnapshot();
            std::uint64_t sourceProcessed = 0;
            std::uint64_t sinkProcessed = 0;
            for (const ModuleSnapshot& module : snapshot.modules) {
                if (module.name.find("live-source") != std::string::npos) {
                    sourceProcessed = module.processTotal;
                } else if (module.name.find("live-sink") != std::string::npos) {
                    sinkProcessed = module.processTotal;
                }
            }
            const std::uint64_t pushed = snapshot.edges.empty() ? 0 : snapshot.edges.front().pushedTotal;
            if (sourceProcessed < lastSource || sinkProcessed < lastSink || pushed < lastPushed) {
                regressed.store(true, std::memory_order_relaxed);
            }
            lastSource = sourceProcessed;
            lastSink = sinkProcessed;
            lastPushed = pushed;
            samples.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });

    // GetSnapshot copies the whole snapshot (names included), so sampling it is
    // far from free; a longer window keeps the sample count meaningful.
    constexpr int kLiveRunMs = 300;
    std::this_thread::sleep_for(std::chrono::milliseconds(kLiveRunMs));
    stopped.store(true, std::memory_order_relaxed);
    reader.join();

    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    EXPECT_FALSE(regressed.load()) << "a snapshot read moved a counter backwards";
    EXPECT_GT(samples.load(), 10) << "the reader never sampled the running pipeline";

    const PipelineSnapshot finalSnapshot = pipeline->GetSnapshot();
    std::uint64_t sinkProcessed = 0;
    std::uint64_t sourceDropped = 0;
    for (const ModuleSnapshot& module : finalSnapshot.modules) {
        if (module.name.find("live-sink") != std::string::npos) {
            sinkProcessed = module.processTotal;
        } else if (module.name.find("live-source") != std::string::npos) {
            sourceDropped = module.droppedTotal;
        }
    }
    EXPECT_GT(sinkProcessed, std::uint64_t(0));
    const std::uint64_t edgeDiscarded =
        finalSnapshot.edges.empty() ? 0 : finalSnapshot.edges.front().discardedTotal;
    // Emitted messages either reached the sink, were dropped after Pull, or were
    // destroyed at shutdown. discardedTotal also counts a push the closed queue
    // refused, which was emitted but never pushed, so this is a lower bound.
    EXPECT_GE(sinkProcessed + sourceDropped + edgeDiscarded, static_cast<std::uint64_t>(source->Emitted()));
}

// GetSnapshot(), ResetWatermarks(), GetContext() and GetThreadPoolStats() are
// documented safe to call concurrently with Stop() and DeInit(). SnapshotView
// pins the queues, actors and context while a reader holds it so DeInit()
// clearing Impl members cannot cause a use-after-free.
TEST(PipelineMetricsTest, GetSnapshotAndResetWatermarksAreSafeAcrossStopAndDeInit) {
    constexpr int kIterations = 25;
    for (int iter = 0; iter < kIterations; ++iter) {
        auto source = std::make_shared<MetricsStreamSourceModule>("uaf-source");
        auto sink = std::make_shared<MetricsSinkModule>("uaf-sink");
        auto pipeline = PipelineBuilder()
                            .AddModule(source)
                            .AddModule(sink)
                            .Connect("uaf-source", "uaf-sink")
                            .Build(8);
        ASSERT_NE(pipeline, nullptr);
        if ((iter % 2) == 1) {
            pipeline->GetContext()->WithThreadPoolSize(2);
        }
        ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);

        std::atomic<bool> stopReader{false};
        std::atomic<int> snapshotsRead{0};
        std::thread reader([&]() {
            while (!stopReader.load(std::memory_order_acquire)) {
                const PipelineSnapshot snap = pipeline->GetSnapshot();
                (void)snap.edges.size();
                (void)snap.modules.size();
                pipeline->ResetWatermarks();
                (void)pipeline->GetContext();
                (void)pipeline->GetThreadPoolStats();
                snapshotsRead.fetch_add(1, std::memory_order_relaxed);
            }
        });

        while (snapshotsRead.load(std::memory_order_relaxed) < 5) {
            std::this_thread::yield();
        }
        ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
        ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

        stopReader.store(true, std::memory_order_release);
        reader.join();

        EXPECT_GT(snapshotsRead.load(std::memory_order_relaxed), 0);
        const PipelineSnapshot afterDeInit = pipeline->GetSnapshot();
        EXPECT_TRUE(afterDeInit.edges.empty());
        EXPECT_TRUE(afterDeInit.modules.empty());
        EXPECT_EQ(pipeline->GetContext(), nullptr);
    }
}

TEST(PipelineMetricsTest, SnapshotAppendToMatchesToStringAndPreservesPrefix) {
    PipelineSnapshot snapshot;
    snapshot.name = "append-demo";
    EdgeSnapshot edge;
    edge.from = "source";
    edge.to = "sink";
    edge.capacity = 0;
    edge.size = 2;
    edge.maxSize = 3;
    edge.pushedTotal = 4;
    edge.poppedTotal = 2;
    edge.droppedTotal = 1;
    edge.discardedTotal = 5;
    ModuleSnapshot module;
    module.name = "source";
    module.processTotal = 4;
    module.droppedTotal = 1;
    module.joinExpiredTotal = 0;
    module.failedTotal = 1;
    snapshot.edges.push_back(edge);
    snapshot.modules.push_back(module);
    snapshot.stopPipelineMs = 12;
    snapshot.code = ErrorCode::FAILURE;
    snapshot.msg = "boom";
    const std::string expected =
        "pipeline 'append-demo' edges: [source->sink size=2/inf max=3 pushed=4 popped=2 dropped=1 "
        "discarded=5] modules: [source process=4 dropped=1 joinExpired=0 failed=1] stop: "
        "stopPipelineMs=12 execution=" +
        std::to_string(static_cast<int>(ErrorCode::FAILURE)) + " msg=\"boom\"";

    EXPECT_EQ(snapshot.ToString(), expected);
    std::string buffer = "[prefix] ";
    snapshot.AppendTo(buffer);
    EXPECT_EQ(buffer, "[prefix] " + expected);
}

} // namespace

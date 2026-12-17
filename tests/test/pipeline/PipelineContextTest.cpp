#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Logging.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace nexusflow;

// Collects the records a sink receives so a test can inspect them.
class MemorySink final : public log::LogSink {
public:
    void Write(const log::LogRecord& record) override {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_records.push_back(record);
    }

    std::size_t Size() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_records.size();
    }

    std::vector<log::LogRecord> Records() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_records;
    }

private:
    mutable std::mutex m_mutex;
    std::vector<log::LogRecord> m_records;
};

// Swallows records so a test does not print the framework's own logs.
class NullSink final : public log::LogSink {
public:
    void Write(const log::LogRecord&) override {}
};

class ScopedGlobalSink {
public:
    explicit ScopedGlobalSink(std::shared_ptr<log::LogSink> sink) : m_previous(log::GetSink()) {
        log::SetSink(std::move(sink));
    }
    ~ScopedGlobalSink() { log::SetSink(m_previous); }

private:
    std::shared_ptr<log::LogSink> m_previous;
};

class ScopedLogLevel {
public:
    explicit ScopedLogLevel(log::Level level) : m_previous(log::GetLogLevel()) { log::SetLogLevel(level); }
    ~ScopedLogLevel() { log::SetLogLevel(m_previous); }

private:
    log::Level m_previous;
};

class ContextSourceModule : public Module {
public:
    explicit ContextSourceModule(const std::string& name) : Module(name) {}

    std::shared_ptr<PipelineContext> context;

protected:
    ErrorCode Init() override {
        context = GetContext();
        if (context) {
            // Metric names carry the module name: the context is shared by the
            // whole pipeline, so a bare "init" would collide across modules.
            context->GetMetrics().AddSample(GetModuleName() + ".init", 1.0);
        }
        return ErrorCode::SUCCESS;
    }

    void Process(Message& inputMessage) override {
        (void)inputMessage;
        if (context) {
            context->GetMetrics().AddSample(GetModuleName() + ".frames", 947.0);
        }
        LOG_DEBUG("[context-test] processed a frame");
        Broadcast(std::move(MakeMessage(1)));
    }
};

class ContextSinkModule : public Module {
public:
    explicit ContextSinkModule(const std::string& name) : Module(name) {}

    std::atomic<int> received{0};

protected:
    void Process(Message& inputMessage) override {
        (void)inputMessage;
        received.fetch_add(1, std::memory_order_relaxed);
    }
};

std::unique_ptr<Pipeline> BuildContextPipeline(const std::shared_ptr<ContextSourceModule>& source,
                                               const std::shared_ptr<ContextSinkModule>& sink) {
    return PipelineBuilder()
        .AddModule(source)
        .AddModule(sink)
        .Connect(source->GetModuleName(), sink->GetModuleName())
        .Build(8);
}

bool HasMarker(const std::vector<log::LogRecord>& records, const std::string& marker) {
    for (const auto& record : records) {
        if (record.message.find(marker) != std::string::npos) {
            return true;
        }
    }
    return false;
}

} // namespace

TEST(PipelineContextTest, ModulesReceiveThePipelineContext) {
    ScopedGlobalSink quiet(std::make_shared<NullSink>());
    auto source = std::make_shared<ContextSourceModule>("context-source");
    auto sink = std::make_shared<ContextSinkModule>("context-sink");
    auto pipeline = BuildContextPipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);

    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);
    const auto context = pipeline->GetContext();
    ASSERT_NE(context, nullptr);
    EXPECT_FALSE(context->GetName().empty());
    EXPECT_EQ(source->context, context);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

TEST(PipelineContextTest, ContextSinkReceivesWorkerLogs) {
    ScopedLogLevel level(log::Level::DEBUG);
    auto global = std::make_shared<MemorySink>();
    ScopedGlobalSink quiet(global);
    auto contextSink = std::make_shared<MemorySink>();

    auto source = std::make_shared<ContextSourceModule>("context-source");
    auto sink = std::make_shared<ContextSinkModule>("context-sink");
    auto pipeline = BuildContextPipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    auto context = pipeline->GetContext();
    ASSERT_NE(context, nullptr);
    context->SetSink(contextSink);

    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);
    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);

    // The worker thread's records go to the pipeline sink, not the process sink.
    EXPECT_TRUE(HasMarker(contextSink->Records(), "[context-test]"));
    EXPECT_FALSE(HasMarker(global->Records(), "[context-test]"));
}

TEST(PipelineContextTest, ReportedMetricsAreAccumulated) {
    ScopedGlobalSink quiet(std::make_shared<NullSink>());
    auto source = std::make_shared<ContextSourceModule>("context-source");
    auto sink = std::make_shared<ContextSinkModule>("context-sink");
    auto pipeline = BuildContextPipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);
    ASSERT_EQ(pipeline->Init(), ErrorCode::SUCCESS);

    auto context = pipeline->GetContext();
    ASSERT_NE(context, nullptr);
    ASSERT_EQ(pipeline->Start(), ErrorCode::SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    ASSERT_EQ(pipeline->Stop(), ErrorCode::SUCCESS);

    bool sawInit = false;
    bool sawFrames = false;
    for (const auto& metric : context->GetMetrics().GetAllSummaries()) {
        if (metric.name == "context-source.init") {
            sawInit = true;
            EXPECT_EQ(metric.count, 1u);
            EXPECT_DOUBLE_EQ(metric.last, 1.0);
        }
        if (metric.name == "context-source.frames") {
            sawFrames = true;
            EXPECT_GT(metric.count, 0u);
            EXPECT_GT(metric.average, 0.0);
        }
    }
    EXPECT_TRUE(sawInit);
    EXPECT_TRUE(sawFrames);

    ASSERT_EQ(pipeline->DeInit(), ErrorCode::SUCCESS);
}

// Samples with the same name accumulate in one series.
TEST(PipelineContextTest, RepeatedMetricNamesAccumulateInOneSeries) {
    PipelineContext context("metric-test");

    context.GetMetrics().AddSample("mod.latency", 2.0);
    context.GetMetrics().AddSample("mod.latency", 4.0);
    context.GetMetrics().AddSample("mod.latency", 6.0);

    const std::vector<nexusflow::Summary> metrics =
        context.GetMetrics().GetAllSummaries();
    ASSERT_EQ(metrics.size(), std::size_t(1));
    EXPECT_EQ(metrics[0].name, "mod.latency");
    EXPECT_EQ(metrics[0].count, 3u);
    EXPECT_DOUBLE_EQ(metrics[0].last, 6.0);
    EXPECT_DOUBLE_EQ(metrics[0].average, 4.0);
    EXPECT_EQ(context.GetMetrics().GetSamples("mod.latency").size(), std::size_t(3));
}

// Empty names are ignored and reading a missing series reports nothing.
TEST(PipelineContextTest, EmptyMetricNameIsIgnored) {
    PipelineContext context("bad-name-test");
    context.GetMetrics().AddSample("", 1.0);
    EXPECT_TRUE(context.GetMetrics().GetAllSummaries().empty());
    nexusflow::Summary summary;
    EXPECT_FALSE(context.GetMetrics().GetSummary("missing", summary));
    EXPECT_TRUE(context.GetMetrics().GetSamples("missing").empty());
}

// All read shapes must agree: list everything, look up one summary, or fetch
// the raw samples of a series.
TEST(PipelineContextTest, MetricReadersAgreeWithEachOther) {
    PipelineContext context("reader-test");
    context.GetMetrics().AddSample("mod.first", 1.0);
    context.GetMetrics().AddSample("mod.first", 3.0);
    context.GetMetrics().AddSample("mod.second", 5.0);

    const std::vector<nexusflow::Summary> copied =
        context.GetMetrics().GetAllSummaries();
    ASSERT_EQ(copied.size(), std::size_t(2));

    nexusflow::Summary first;
    ASSERT_TRUE(context.GetMetrics().GetSummary("mod.first", first));
    EXPECT_EQ(first.name, "mod.first");
    EXPECT_EQ(first.count, 2U);
    EXPECT_DOUBLE_EQ(first.average, 2.0);
    EXPECT_EQ(context.GetMetrics().GetSamples("mod.first").size(), std::size_t(2));

    nexusflow::Summary second;
    ASSERT_TRUE(context.GetMetrics().GetSummary("mod.second", second));
    EXPECT_EQ(second.name, "mod.second");
    EXPECT_EQ(second.count, 1U);
    EXPECT_TRUE(context.GetMetrics().GetSamples("mod.second").size() == 1U);
}

TEST(PipelineContextTest, ContextCanBeDetachedWithoutBreakingTheModule) {
    auto source = std::make_shared<ContextSourceModule>("standalone-source");
    EXPECT_EQ(source->GetContext(), nullptr);
    source->AttachContext(nullptr);
    EXPECT_EQ(source->GetContext(), nullptr);
}

// The per-hop timing chain is a pipeline-wide switch on the context: off by
// default, and chainable with the context's other setters.
TEST(PipelineContextTest, MessageMetricsSwitchIsOffByDefaultAndChainable) {
    ScopedGlobalSink quiet(std::make_shared<NullSink>());
    auto source = std::make_shared<ContextSourceModule>("context-source");
    auto sink = std::make_shared<ContextSinkModule>("context-sink");
    auto pipeline = BuildContextPipeline(source, sink);
    ASSERT_NE(pipeline, nullptr);

    auto context = pipeline->GetContext();
    ASSERT_NE(context, nullptr);
    EXPECT_FALSE(context->MessageMetricsEnabled());

    PipelineContext& chained = context->EnableMessageMetrics();
    EXPECT_EQ(&chained, context.get());
    EXPECT_TRUE(context->MessageMetricsEnabled());

    // The setters chain, so a caller can configure a pipeline in one expression.
    EXPECT_EQ(&context->SetSink(std::make_shared<NullSink>()).EnableMessageMetrics(), context.get());

    EXPECT_FALSE(context->EnableMessageMetrics(false).MessageMetricsEnabled());
}

# Profiling a Module

> Part of the [NexusFlow README](../../README.md).


`nexusflow::Metrics` is the single public metrics class. Inside a module, use the
pipeline's `Metrics` instance to time a scope and report on the policy you name:

```cpp
#include "nexusflow/Metrics.hpp"

auto& metrics = GetContext()->GetMetrics();        // per pipeline, not global

{
    metrics.StartTimer("detect.infer",
                       nexusflow::TimerPrintPolicy::EveryMs(1000));  // report every second
    RunInference(frame);
    metrics.EndTimer("detect.infer");
}

nexusflow::Summary summary;
if (metrics.GetSummary("detect.infer", summary)) {
    // summary.itemsTotal, summary.sum, summary.average, summary.min, summary.max,
    // summary.p95, summary.p99, summary.last, summary.windowSamples,
    // summary.windowSpanMs
}
```

`Summary::sum` is the raw sum of the recorded values. The remaining numeric fields
describe a single item: a sample recorded with `items = N` contributes `value / N`
per item, so the average and tail stay comparable even when one call covers a
batch. The p95/p99 cover a recent window (`windowSamples` recorded samples
spanning `windowSpanMs` milliseconds) while min/max cover the whole run. Both
percentiles come from the same ordered window, and `windowSamples` travels with
the number because a p99 over 20 samples is just the slowest of those 20, not a
tail.

There is deliberately no throughput field: a rate is `itemsTotal` divided by wall-clock
time, and these samples are cumulative, so they cannot tell how long the run has
been going. Take two snapshots and divide the deltas:

```cpp
const auto start = std::chrono::steady_clock::now();
snapshotNow();                                     // read itemsTotal here
// ... run for a while ...
const double wallS = std::chrono::duration<double>(
    std::chrono::steady_clock::now() - start).count();
const double itemsPerSecond = (itemsNow - itemsThen) / wallS;
```

`Metrics::Instance()` is the process-wide store used for code without a pipeline
context (for example a standalone `ModuleRuntime`); framework per-module timers use
the pipeline's `GetMetrics()` store.

## Built-in module aggregate timers (`moduleMetrics`)

To record aggregate processing and wait times for a module without adding manual timer
calls inside `Process()`, enable `moduleMetrics` in that module's `config` block (off by
default):

```yaml
modules:
  - name: "detector"
    class: "DetectorModule"
    config:
      moduleMetrics: true
```

When enabled, the framework records `<MODULE>_PROCESS` and `<MODULE>_WAIT` timers (and
`<MODULE>_DROPPED` / `<MODULE>_FAILED` / `<MODULE>_JOIN_EXPIRED` counters) into the
pipeline's `Metrics` store, where `<MODULE>` is normalized from the module name (e.g.
`"detector"` → `"DETECTOR_PROCESS"`). `Pipeline::Init()` rejects graphs where two
enabled modules normalize to the same label.

## Per-message hop timing (`EnableMessageMetrics`)

If you need per-message stage latencies attached to each `Message` (read via
`msg.GetMeta().GetMessageTimings()`), opt in on `PipelineContext`:

```cpp
pipeline->GetContext()->EnableMessageMetrics(true);
```

This is **off by default** because copying the per-hop timing table on every message adds
measurable overhead on high-throughput pipelines. It can be toggled while the pipeline is
running; modules observe the change on their next message.

# Profiling a Module

> Part of the [NexusFlow README](../../README.md).


`nexusflow::Metrics` is the single public metrics class. Inside a module, the
`TIMER_START_*` macros time a scope and report on the policy they name:

```cpp
#include "nexusflow/Metrics.hpp"

{
    TIMER_START_AVERAGE_MS("detect.infer", 1000);   // report every second
    RunInference(frame);
    TIMER_STOP_AVERAGE("detect.infer");
}

auto& metrics = GetContext()->GetMetrics();        // per pipeline, not global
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

`Metrics::Instance()` is the process-wide store used by the instrumentation
macros; framework per-module timers use the pipeline's `GetMetrics()` store.

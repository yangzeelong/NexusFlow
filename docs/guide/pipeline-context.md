# Pipeline Context

> Part of the [NexusFlow README](../../README.md).


Each pipeline owns one context object that its modules can reach through
`Module::GetContext()`. It bundles the services that are genuinely shared by a
whole pipeline, instead of forcing them through process-wide singletons:

```cpp
auto pipeline = nexusflow::Pipeline::CreateFromYaml("graph.yaml");
pipeline->Init();

auto context = pipeline->GetContext();
context->SetSink(customSink);          // logs from this pipeline's module threads
context->GetMetrics().AddSample("detect.frames", 1.0);
const auto metrics = context->GetMetrics().GetAllSummaries();
```

- `SetSink` routes records produced on this pipeline's module threads to the given
  sink. Without one, the process-wide facade sink is used, so existing programs do
  not change.
- `GetMetrics()` returns a per-pipeline `nexusflow::Metrics` store. `AddSample`
  records a numeric sample under a name; counters live in a separate table and
  are updated with `IncrementCounter` and read with `GetCounter` or
  `GetAllCounters`. Read sample aggregates with `GetSummary(name, summary)` or
  `GetAllSummaries()`; `GetSamples(name)` returns the recent values in order.
  `Pipeline::GetSnapshot()` reports the framework edges and module counters.
- Metric names are prefixed with the module name (`"detect.frames"`), because the
  context is shared by the whole pipeline and a bare `"latency"` from two modules
  would be indistinguishable.
- There are no stop tokens on the context: `Stop()` is synchronous and waits for an
  already-entered `Process()` call to return, so modules do not poll shutdown state.
- The per-pipeline store is isolated: two pipelines that use identical module
  names no longer merge their samples or counters.
- **Run-level policy and runtime controls** (chainable setters, evaluated at `Start()`
  unless noted):
  - `WithQueueFullPolicy(QueueFullPolicy)` — selects `kBlock` (default), `kDropCurrent`,
    or `kDropOldest` for all edges of the pipeline (frozen at `Start()`).
  - `WithThreadPoolSize(std::size_t)` / `WithThreadPoolMapping(ThreadPoolMapping)` —
    opts into a shared worker pool (`0` = default one thread per module; `kContiguous`
    default or `kRoundRobin`; frozen at `Start()`).
  - `EnableMessageMetrics(bool = true)` — turns on per-message hop timing in
    `MessageMeta::GetMessageTimings()` (off by default; safe to toggle while running).
  - `EnableStrictLifecycle(bool = true)` — enables preflight topology/policy
    certification on `Start()`; returns `FAILED_STRICT_MODE_UNSUPPORTED` if the pipeline
    uses a shared thread pool, multi-input join, fan-out, or non-blocking queue policy
    (off by default; set before `Start()`).

The context is created when the pipeline is built; `DeInit()` releases the pipeline's
runtime resources and `GetContext()` returns null afterwards. Modules that never call
`GetContext()` behave exactly as before.

# 15 - Per-pipeline observability

Two hooks live on `PipelineContext`:

- `SetSink(sink)` redirects the log records produced by **this pipeline's worker
  threads** to a custom `log::LogSink`. Records logged from the application
  thread still go to the process-wide sink.
- `GetMetrics()` returns the pipeline's isolated `Metrics` store. Sample
  summaries report cumulative `itemsTotal / average / min / max` plus `p95` and
  `p99` over a bounded window of the most recent samples, so the tail reflects
  the current workload instead of the whole run.

The example installs a counting sink, times each message in `TimedModule`, then
prints the sink totals and the metric summaries:

```
custom sink: records=... info=... last="[Timed] handled ..."
metric Timed.processMs: items=... avg=... ms p95=... ms p99=... ms window=... samples / ... ms
```

## Run

```bash
./build/examples/15-observability/nexusflow_observability
```

`Metrics` is a diagnostics surface, not a pipeline primitive; use
`GetMetrics().AddSample()` / `GetAllSummaries()` for named samples and
distributions.

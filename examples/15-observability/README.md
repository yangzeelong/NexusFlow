# 15 - Per-pipeline observability

Two hooks live on `PipelineContext`:

- `SetSink(sink)` redirects the log records produced by **this pipeline's worker
  threads** to a custom `log::LogSink`. Records logged from the application
  thread still go to the process-wide sink.
- `Profiler()` is a `profiling::MetricsCollector` isolated per pipeline. Timers
  report cumulative `items / avg / min / max` plus `p95` and `p99` over a
  bounded window of the most recent items, so the tail reflects the current
  workload instead of the whole run.

The example installs a counting sink, times each message in `TimedModule`, then
prints the sink totals and the profiler snapshot:

```
custom sink: records=... info=... last="[Timed] handled ..."
timer Timed.processMs: items=... avg=... ms p95=... ms p99=... ms window=... items / ... ms
```

## Run

```bash
./build/examples/15-observability/nexusflow_observability
```

`MetricsCollector` is a diagnostics surface, not a pipeline primitive; use
`GetReportedMetrics()` (example 5) for simple named metrics and `Profiler()`
when you want distributions.

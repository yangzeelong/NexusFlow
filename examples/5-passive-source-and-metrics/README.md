# 5 - Passive source and metrics

Shows how an application feeds a pipeline from its own thread and how a module
reports custom metrics:

```
Source (passive) -> Worker -> Sink
```

- `Source` reports `IsPassiveSource() == true`: it has no input edge and never
  produces on its own. The application calls `Pipeline::Push()`.
- `Worker` records `Worker.latencyMs` with `GetMetrics().AddSample()`; there is no
  handle or `Intern()` API to set up first.
- `Sink` prints the per-hop timings collected because the pipeline enabled
  `EnableMessageMetrics()`.

## Run

```bash
./build/examples/5-passive-source-and-metrics/nexusflow_passive_source_metrics
```

The program pushes 50 messages, 10 ms apart, then stops and prints the snapshot
and the reported metrics.

## What to look at

- `Pipeline::Push("Source", msg)` blocks while an output edge is full; that is
  how backpressure reaches the application thread. `TryPush()` is the
  non-blocking variant.
- The metric name is a plain string key: `AddSample()` hashes it on every call and
  takes the pipeline metrics lock. That is fine at vision frame rates; a tighter
  loop should batch its own samples before reporting.
- `EnableMessageMetrics()` is off by default because the per-hop chain deep-copies
  a map on every hop.
- `Pipeline::GetSnapshot()` reports per-edge and per-module counters.

# 5 - Passive source and metrics

Shows how an application feeds a pipeline from its own thread and how a module
reports custom metrics:

```
Source (passive) -> Worker -> Sink
```

- `Source` reports `IsPassiveSource() == true`: it has no input edge and never
  produces on its own. The application calls `Pipeline::Push()`.
- `Worker` records `Worker.latencyMs` through
  `PipelineContext::Intern()` / `Record()`.
- `Sink` prints the per-hop timings collected because the pipeline enabled
  `EnableMessageProfiler()`.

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
- `Intern()` is called once in `Init()`; the hot path records under a handle, so
  no string is hashed per message.
- `EnableMessageProfiler()` is off by default because the per-hop chain deep-copies
  a map on every hop.
- `Pipeline::GetSnapshot()` reports per-edge and per-module counters.

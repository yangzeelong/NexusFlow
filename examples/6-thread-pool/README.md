# 6 - Thread pool

Compares the two threading models on a four-stage linear pipeline:

```
Stage0 -> Stage1 -> Stage2 -> Stage3
```

- **Run 1** uses the default: one thread per module.
- **Run 2** shares two threads between the four stages with
  `ThreadPoolMapping::kContiguous` (consecutive stages on the same thread).

## Run

```bash
./build/examples/6-thread-pool/nexusflow_thread_pool
```

Each run lasts 500 ms. The pool counters are read while the pipeline runs;
`Stop()` releases the pool but retains the run's final counters until the next
`Start()` clears them.

## What to look at

- `PipelineContext::WithThreadPoolSize(2)` and
  `WithThreadPoolMapping(...)` must be set before `Start()`.
- `Pipeline::GetThreadPoolStats()` reports `roundsTotal`, `turnsTotal`,
  `blockedRoundsTotal` and `idleRoundsTotal`. Run 1 reports all zeros because no
  pool is used.
- A join module always keeps its own thread, so this example uses a linear graph.

# 12 - Lifecycle modes

The unified lifecycle contract: `Stop()` is a graceful drain for every supported
topology, and `Abort()` is the immediate stop. There is no opt-in strict mode.

| Run | What it shows | Expected |
| --- | --- | --- |
| 1 | `Stop()` on a fan-out (`Source -> Left`, `Source -> Right`) | every message reaches both sinks, `reason == kNormal` |
| 2 | `Abort()` with a backlog | the backlog is discarded, `reason == kAborted` |
| 3 | `Abort()` issued while a `Stop()` is draining | the drain is abandoned, `reason == kAborted`, `drainComplete == false` |

`Stop()` drains producers-first: a stage is joined once every stage that feeds it
is joined and its output edges are closed, so it processes the whole backlog it
was handed. `Abort()` closes the queues at once, discards what is buffered, and
waits for the workers to exit; it never kills a thread or interrupts a running
`Process()`/`OnStop()`.

## Run

```bash
./build/examples/12-lifecycle-modes/nexusflow_lifecycle_modes
```

The example exits non-zero if any of the three expectations is not met.

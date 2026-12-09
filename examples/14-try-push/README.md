# 14 - TryPush and backpressure

The application thread feeds a passive source through `Pipeline::TryPush()` and
`Pipeline::Push()`. The edge capacity is 2 and the worker takes 20 ms per
message, so the queue is full most of the time.

| Call | Behaviour |
| --- | --- |
| `TryPush()` | Returns immediately: `kOk`, or `kQueueFull` when the edge is full |
| `Push()` | Blocks until the edge has room, then returns `kOk` |

The example counts how many `TryPush()` attempts were refused, then fills the
edge and times one blocking `Push()` (expect roughly one worker interval).
It also shows the boundary diagnostics:

- `TryPush("Worker", ...)` -> `kNotSource` (the stage has an input edge)
- `TryPush("Nope", ...)` -> `kUnknownModule`
- `Push()` after `Stop()` -> `kNotRunning`

## Run

```bash
./build/examples/14-try-push/nexusflow_try_push
```

`TryPush()` is best-effort on a multi-output source: a failure can leave the
message delivered to the edges visited before the full one, so a fan-out source
should use `Push()` when lossless injection matters.

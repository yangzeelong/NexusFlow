# 13 - Stop tokens

A module that runs a long `Process()` can poll three read-only tokens on its
`PipelineContext`:

| Token | Set by | Meaning |
| --- | --- | --- |
| `StopRequested()` | `Stop()` and `Cancel()` | Stop working |
| `InputStopRequested()` | normal `Stop()` only | Stop producing, but finish delivered input |
| `CancelRequested()` | `Cancel()` only | Abort now |

`CooperativeSourceModule` runs a 1 s job in 5 ms chunks and polls between
chunks:

- **Run 1, `Stop()`**: `inputStop=true`, so the source sends one tail message
  and the sink drains it. The snapshot reports `reason=normal`.
- **Run 2, `Cancel()`**: `cancel=true`, so the source returns without
  producing. The snapshot reports `reason=cancelled` and
  `drainComplete=false`.

## Run

```bash
./build/examples/13-stop-token/nexusflow_stop_token
```

Both tokens are reset by the next `Start()`, so one module instance can serve
several runs.

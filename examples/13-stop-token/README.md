# 13 - Stop mode

A module that runs a long `Process()` can poll one read-only value on its
`PipelineContext`:

| `GetStopMode()` | Set by | Meaning |
| --- | --- | --- |
| `kNone` | a new `Start()` | Keep working |
| `kGraceful` | `Stop()` | Stop producing, but finish delivered input |
| `kAbort` | `Abort()` | Abort now |

The mode only moves forward (`kNone -> kGraceful -> kAbort`): a graceful request
that arrives after an abort never downgrades it.

`CooperativeSourceModule` runs a 1 s job in 5 ms chunks and polls between
chunks:

- **Run 1, `Stop()`**: the mode is `kGraceful`, so the source sends one tail
  message and the sink drains it. The snapshot reports `reason=normal`.
- **Run 2, `Abort()`**: the mode is `kAbort`, so the source returns without
  producing. The snapshot reports `reason=aborted` and `drainComplete=false`.

## Run

```bash
./build/examples/13-stop-token/nexusflow_stop_token
```

The mode is reset to `kNone` by the next `Start()`, so one module instance can
serve several runs.

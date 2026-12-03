# 4 - Lifecycle hooks

Shows the four module callbacks and the queue-full policy:

```
Source -> Flaky -> SlowSink
```

- `Source` produces one message every 10 ms.
- `Flaky` throws every 5th message and reports drops when its output queue is
  full.
- `SlowSink` takes 50 ms per message, which is what fills the middle stage's
  output queue.

The pipeline uses `QueueFullPolicy::kDropCurrent` and an edge capacity of 2, so
the middle stage drops instead of blocking.

## Run

```bash
# Stop(): OnStop(kNormal), one tail message is allowed
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks

# Cancel(): OnStop(kCancelled), buffered work is discarded
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --cancel
```

## What to look at

| Hook | Triggered by | Log line |
| --- | --- | --- |
| `OnError` | `Flaky::Process()` throws | `[Flaky] OnError: code=1, ...` |
| `OnDropped` | output queue full under `kDropCurrent` | `[Flaky] OnDropped: from=... reason=queue-full` |
| `OnStop(kNormal)` | `Pipeline::Stop()` | `[Source] OnStop(kNormal): flushing one tail message` |
| `OnStop(kCancelled)` | `Pipeline::Cancel()` | `[Source] OnStop(kCancelled): discarding buffered work` |

`HasStopWork()` and `HasDropEvents()` opt in to the callbacks; without them the
hot path pays no virtual call. The final snapshot reports
`reason=failed` in the default run because `Flaky` threw, and `reason=cancelled`
under `--cancel`.

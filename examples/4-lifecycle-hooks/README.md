# 4 - Lifecycle hooks and queue-full policy

Shows the module callbacks that remain and the queue-full policy:

```
Source -> Flaky -> SlowSink
```

- `Source` produces one message every 10 ms.
- `Flaky` throws every 5th message (`OnError`) and reports drops when its output
  queue is full (`OnDropped`).
- `SlowSink` takes 50 ms per message, which is what fills the middle stage's
  output queue.
- `Pipeline::Stop()` is the single synchronous stop operation: it shuts the
  queues down, waits for already-entered `Process()` calls to return, discards
  the remaining backlog (`EdgeSnapshot::discardedTotal`) and does not invoke any
  module stop callback.

The pipeline uses `QueueFullPolicy::kDropCurrent` by default and an edge
capacity of 2, so the middle stage drops instead of blocking.

`--queue-full` selects the policy from the command line:

| Value | Behaviour | Where the loss shows up |
| --- | --- | --- |
| `block` | Waits for room; nothing is lost to the drop policy | No `OnDropped` logs; `SlowSink` lags behind `Source` |
| `drop` | Discards the message being sent | `OnDropped` (`reason=queue-full`) and `EdgeSnapshot::droppedTotal` (not module `droppedTotal`) |
| `drop-oldest` | Evicts the oldest queued message | `OnDropped` (`reason=evicted`) and `EdgeSnapshot::droppedTotal` (not module `droppedTotal`) |

## Run

```bash
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --queue-full block
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --queue-full drop
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --queue-full drop-oldest
```

## What to look at

| Hook | Triggered by | Log line |
| --- | --- | --- |
| `OnError` | `Flaky::Process()` throws | `[Flaky] OnError: code=1, ...` |
| `OnDropped` | output queue full under `drop` | `[Flaky] OnDropped: from=... reason=queue-full` |

`HasDropEvents()` opts in to `OnDropped`; without it the hot path pays no
virtual call. The final snapshot reports the run's execution result in
`code`/`msg` (for the default run `code=FAILURE` and `msg` names `Flaky` because
it threw), separately from `Stop()`'s return code. Discarding the edge backlog
on `Stop()` is expected and does not mark the run failed. Under `drop-oldest`
`OnDropped` reports `reason=evicted`, while the loss is charged to the edge's
`droppedTotal` rather than `Flaky.droppedTotal`.

# 11 - Restart semantics

`Start -> Stop -> Start` on the same pipeline object, with no `Init()` in
between:

| Run | What happens | `PipelineSnapshot` execution result |
| --- | --- | --- |
| 1 | `Worker` throws on its first message | `code=FAILURE`, `msg` names `Worker` |
| 2 | No failure | `code=SUCCESS`, `msg` empty |

Three guarantees are checked:

- **The execution result belongs to one run.** `Start()` clears it; a snapshot
  taken while run 2 is going reports `code=SUCCESS`, `msg` empty and
  `stopPipelineMs=0`, not the failure of run 1. Stop()'s return code is the
  stop operation's result and remains separate from the run result.
- **`*Total` counters never go back.** `pushedTotal` after run 2 is strictly
  larger than after run 1.
- **`ResetWatermarks()` clears only water marks.** It resets `maxSize` to the
  current backlog size (0 after `Stop()` has cleared the queue) and leaves
  `pushedTotal` unchanged.

## Run

```bash
./build/examples/11-restart-semantics/nexusflow_restart_semantics
```

The example exits non-zero if any of the three guarantees is violated.

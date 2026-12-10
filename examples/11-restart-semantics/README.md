# 11 - Restart semantics

`Start -> Stop -> Start` on the same pipeline object, with no `Init()` in
between:

| Run | What happens | Stop report |
| --- | --- | --- |
| 1 | `Worker` throws on its first message | `reason=failed`, `executionSucceeded=false` |
| 2 | No failure | `reason=normal`, `executionSucceeded=true`, `drainComplete=true` |

Three guarantees are checked:

- **The stop report belongs to one run.** `Start()` clears it; a snapshot taken
  while run 2 is going reports `reason=none`, `stopPipelineMs=0` and
  `executionSucceeded=false`, not the failure of run 1.
- **`*Total` counters never go back.** `pushedTotal` after run 2 is strictly
  larger than after run 1.
- **`ResetMetrics()` clears only water marks.** It sets `maxSize` back to 0 and
  leaves `pushedTotal` unchanged.

## Run

```bash
./build/examples/11-restart-semantics/nexusflow_restart_semantics
```

The example exits non-zero if any of the three guarantees is violated.

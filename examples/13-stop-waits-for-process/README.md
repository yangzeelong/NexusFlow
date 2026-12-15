# 13 - Stop waits for an entered Process()

`Pipeline::Stop()` is the single synchronous stop operation. It is not a forced
kill and there are no stop tokens on `PipelineContext` to poll:

- `Stop()` closes the external Push entry, shuts every edge queue down to wake
  blocked Push/Pull calls, and waits for already-admitted Push calls to leave.
- An already-entered `Module::Process()` call is allowed to run to return;
  `Stop()` waits for it. Workers do not take new work and do not run any module
  stop callback.
- Remaining queue backlog is cleared after all workers have exited and accounted
  in `EdgeSnapshot::discardedTotal`.
- When `Stop()` returns, every worker loop has exited and the pipeline can be
  started again with `Start()`.

`SlowCallSourceModule` sleeps 200 ms inside its `Process()` call. The example
starts `Stop()` while that call is running and verifies that `Stop()` waits for
it, reports `SUCCESS` (execution result stays clean), and that the pipeline can
be restarted without clearing any token.

## Run

```bash
./build/examples/13-stop-waits-for-process/nexusflow_stop_waits_for_process
```

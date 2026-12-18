# Stopping a Pipeline

> Part of the [NexusFlow README](../../README.md).


There is one bidirectional stop operation, `Pipeline::Stop()`, and one mode: stop
scheduling immediately, without draining. Stop is synchronous and leaves the
pipeline reusable, so a later `Start()` runs it again.

What `Stop()` does, in order:

1. Closes the external `Push()` / `TryPush()` entry so no new injection enters.
2. Shuts every edge queue down and wakes blocked Push / Pull calls; shutdown rejects
   new pushes and new consumption and keeps the backlog for step 5.
3. Waits for already-admitted `Push()` calls to leave the entry. The gate mutex is
   not held while waiting.
4. Calls `ModuleRuntime::Stop()` in deterministic Source → Sink topological order.
   Each actor requests its worker to stop and synchronously waits for that worker's
   loop to exit; independent threads are joined by their actor, and pooled workers
   publish their exit so the actor can wait without joining a pool thread. A worker
   that already exited because its queues were shut down is waited on immediately.
5. After all workers exited, stops and joins the shared thread pool (if any), clears
   remaining queue backlog and records it in `EdgeSnapshot::discardedTotal`. Join
   caches owned by a worker are cleared by that worker before it exits and counted
   as message counts in `ModuleSnapshot::droppedTotal`, never in `joinExpiredTotal`.

```cpp
pipeline->Stop();     // synchronous, immediate: backlog is discarded
pipeline->Start();    // ...and runs again
```

`Stop()` does not interrupt a `Module::Process()` call that has already started: that
call is allowed to return and `Stop()` waits for it. A permanently blocked `Process()`
therefore blocks `Stop()` forever; the framework does not kill user threads and has no
fake timeout. `Module::Process()`, source callbacks and worker threads must not
synchronously call `Start()`, `Stop()` or `DeInit()` (that would wait for their own
worker).

Calling `Stop()` when the pipeline is not running is an idempotent no-op that
returns `ErrorCode::SUCCESS` (matching `Start()` on a running pipeline);
repeated calls never join or tear down twice. `Start()`, `Stop()` and `DeInit()`
are serialised by one non-recursive control mutex, so concurrent lifecycle calls
from different threads are ordered by lock acquisition.

No module stop callback is invoked and there are no stop tokens on
`PipelineContext` to poll: `Module::Process()` handles one message per call and the
worker owns the loop, so the module does not coordinate pipeline shutdown.

### Stopping does not discard silently

Discarding on Stop is accounted for on the edge, not on a module:
`EdgeSnapshot::discardedTotal` counts the backlog Stop destroyed plus any push a
closed queue refused. Run-time losses live on the same edge in
`EdgeSnapshot::droppedTotal` (a `kDropCurrent` refusal or a `kDropOldest`
eviction). Every pushed message is therefore popped, still queued, evicted or
cleared:

```
pushedTotal == poppedTotal + size + evicted + cleared
droppedTotal  = dropCurrent + evicted
discardedTotal = closedPushRejected + cleared
```

so `poppedTotal + size <= pushedTotal <= poppedTotal + size + droppedTotal +
discardedTotal` holds for every edge at all times. It is a bound rather than a
single equality because a refusal and a closed push rejection never entered
`pushedTotal` at all. Charging these to a module would double-count them — the
producer already counted the message as processed and pushed, while no consumer
ever popped it.

### Return code and run result

`Stop()`'s return code reports whether the stop operation itself completed.
`PipelineSnapshot::code` / `msg` report whether *this run* had a Module execution
error and give the first failure with its module name. They are separate:

- `Stop()` discarding unprocessed messages is expected and never marks the run failed.
- A successful `Stop()` does not erase a Module execution error that already happened.
- `Start()` resets `code` / `msg` (and stop timing), so an earlier run's failure does
  not condemn a clean restart; cumulative `*Total` counters stay monotonic.

### De-initializing

`DeInit()` does not stop a running pipeline. It returns
`FAILED_PIPELINE_NOT_STOPPED` and changes nothing when the pipeline is running, a
worker has not exited, or a previous `Stop()` did not complete. Call `Stop()`, confirm
it returns `SUCCESS`, then call `DeInit()`. On success `Module::DeInit()` runs in
reverse topological order (Sink → Source); if a module's `DeInit()` returns an error
the pipeline stays initialized and already-deinitialized modules are skipped on retry.
After all modules succeed, the graph/actor/dispatcher/context runtime resources are
released. Calling `DeInit()` on a never-initialized or already-deinitialized pipeline
is a no-op returning `SUCCESS`.

### Where the stop went

`PipelineSnapshot::stopPipelineMs` is the wall time of the last `Stop()`, and each
`ModuleSnapshot::exitLoopMs` is how long that module's actor waited for its worker to
leave its loop after being asked. Both are cleared by `Start()`, so a snapshot taken
mid-run never reports the previous run's numbers.

```cpp
pipeline->Stop();
const auto snapshot = pipeline->GetSnapshot();
LOG_INFO("stop took {} ms", snapshot.stopPipelineMs);
for (const auto& module : snapshot.modules) {
    if (module.exitLoopMs > 0) {
        LOG_INFO("{}: exit {} ms", module.name, module.exitLoopMs);
    }
}
```

A large `exitLoopMs` means that stage was still inside `Process()` when its turn
to stop came, and Stop() waited for it.

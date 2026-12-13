# Examples

Sixteen small programs, each focused on one part of the framework. They are built
with `-DWITH_EXAMPLES=ON` (the default) and land under
`build/examples/<dir>/` (Unix Makefiles) or `build/examples/<dir>/Release/`
(Visual Studio).

| # | Directory | Shows |
| --- | --- | --- |
| 1 | [`1-basic-graph`](1-basic-graph/) | The same diamond graph built in code (`PipelineBuilder`) and from YAML |
| 2 | [`2-vision-linear`](2-vision-linear/) | A linear vision pipeline declared in YAML |
| 3 | [`3-vision-join`](3-vision-join/) | A fan-out/fan-in graph with a join (`syncInputs`) |
| 4 | [`4-lifecycle-hooks`](4-lifecycle-hooks/) | `OnStop`, `OnError`, `OnDropped`, and the queue-full policy |
| 5 | [`5-passive-source-and-metrics`](5-passive-source-and-metrics/) | `Pipeline::Push()`, custom metrics, per-hop timings, snapshots |
| 6 | [`6-thread-pool`](6-thread-pool/) | One thread per module vs. a shared thread pool |
| 7 | [`7-business-timestamp`](7-business-timestamp/) | A timestamp kept in a custom payload and read downstream |
| 8 | [`8-resource-payload`](8-resource-payload/) | A move-only payload that owns a buffer, and `CloneAble<T>` making `Clone()` produce an independent one |
| 9 | [`9-device-memory-payload`](9-device-memory-payload/) | A payload whose `shared_ptr` points at device memory: payload copies share it, `CloneAble<T>` performs the device copy |
| 10 | [`10-payload-lifetime`](10-payload-lifetime/) | A payload crossing real pipeline edges: fan-out sharing, branch `Clone()`, and one release |
| 11 | [`11-restart-semantics`](11-restart-semantics/) | `Start -> Stop -> Start`: per-run stop report, cumulative totals, `ResetMetrics()` water marks |
| 12 | [`12-lifecycle-modes`](12-lifecycle-modes/) | Unified lifecycle: `Stop()` drains every topology, `Abort()` discards, and `Stop -> Abort` escalates |
| 13 | [`13-stop-token`](13-stop-token/) | `GetStopMode()` (`kNone` / `kGraceful` / `kAbort`) in a long-running module |
| 14 | [`14-try-push`](14-try-push/) | `TryPush` returns `kQueueFull`; `Push` blocks, and the boundary diagnostics |
| 15 | [`15-observability`](15-observability/) | Per-pipeline `SetSink` and `Profiler()` with p95/p99 |
| 16 | [`16-error-paths`](16-error-paths/) | `Init()` rollback, `Start()` refusal, missing/cyclic YAML |

Shared helpers live in [`common/ExampleRunner.hpp`](common/ExampleRunner.hpp):
logger setup plus the `Init -> Start -> run -> Stop -> DeInit` shape.

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DWITH_EXAMPLES=ON
cmake --build build --parallel 16
```

## Run

```bash
# 1: programmatic mode (no argument) or YAML mode
./build/examples/1-basic-graph/nexusflow_basic_graph
./build/examples/1-basic-graph/nexusflow_basic_graph examples/1-basic-graph/config.yaml

# 2 and 3: YAML only
./build/examples/2-vision-linear/nexusflow_vision_linear examples/2-vision-linear/config.yaml
./build/examples/3-vision-join/nexusflow_vision_join examples/3-vision-join/config.yaml

# 4: Stop (OnStop(kGraceful)), Abort (OnStop(kAbort)), or a queue-full policy
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --cancel
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --queue-full block
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --queue-full drop
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --queue-full drop-oldest

# 5 through 16: no arguments
./build/examples/5-passive-source-and-metrics/nexusflow_passive_source_metrics
./build/examples/6-thread-pool/nexusflow_thread_pool
./build/examples/7-business-timestamp/nexusflow_business_timestamp
./build/examples/8-resource-payload/nexusflow_resource_payload
./build/examples/9-device-memory-payload/nexusflow_device_memory_payload
./build/examples/10-payload-lifetime/nexusflow_payload_lifetime
./build/examples/11-restart-semantics/nexusflow_restart_semantics
./build/examples/12-lifecycle-modes/nexusflow_lifecycle_modes
./build/examples/13-stop-token/nexusflow_stop_token
./build/examples/14-try-push/nexusflow_try_push
./build/examples/15-observability/nexusflow_observability
./build/examples/16-error-paths/nexusflow_error_paths
```

On Windows the executables are under `build/examples/<dir>/Release/`.

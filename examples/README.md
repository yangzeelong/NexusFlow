# Examples

Seven small programs, each focused on one part of the framework. They are built
with `-DWITH_EXAMPLES=ON` (the default) and land under
`build/examples/<dir>/` (Unix Makefiles) or `build/examples/<dir>/Release/`
(Visual Studio).

| # | Directory | Shows |
| --- | --- | --- |
| 1 | [`1-how-to-use`](1-how-to-use/) | The same diamond graph built in code (`PipelineBuilder`) and from YAML |
| 2 | [`2-linear-vision-pipeline`](2-linear-vision-pipeline/) | A linear vision pipeline declared in YAML |
| 3 | [`3-joined-vision-pipeline`](3-joined-vision-pipeline/) | A fan-out/fan-in graph with a join (`syncInputs`) |
| 4 | [`4-lifecycle-hooks`](4-lifecycle-hooks/) | `OnStop`, `OnError`, `OnDropped`, and the queue-full policy |
| 5 | [`5-passive-source-and-metrics`](5-passive-source-and-metrics/) | `Pipeline::Push()`, custom metrics, per-hop timings, snapshots |
| 6 | [`6-thread-pool`](6-thread-pool/) | One thread per module vs. a shared thread pool |
| 7 | [`7-business-timestamp`](7-business-timestamp/) | A timestamp kept in a custom payload and read downstream |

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
./build/examples/1-how-to-use/nexusflow_how_to_use
./build/examples/1-how-to-use/nexusflow_how_to_use examples/1-how-to-use/config.yaml

# 2 and 3: YAML only
./build/examples/2-linear-vision-pipeline/nexusflow_linear_pipeline examples/2-linear-vision-pipeline/config.yaml
./build/examples/3-joined-vision-pipeline/nexusflow_joined_pipeline examples/3-joined-vision-pipeline/config.yaml

# 4: Stop (OnStop(kNormal)) or Cancel (OnStop(kCancelled))
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks
./build/examples/4-lifecycle-hooks/nexusflow_lifecycle_hooks --cancel

# 5, 6 and 7: no arguments
./build/examples/5-passive-source-and-metrics/nexusflow_passive_source_metrics
./build/examples/6-thread-pool/nexusflow_thread_pool
./build/examples/7-business-timestamp/nexusflow_business_timestamp
```

On Windows the executables are under `build/examples/<dir>/Release/`.

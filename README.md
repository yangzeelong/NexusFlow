# NexusFlow: A High-Performance, Modern C++ Dataflow Pipeline Framework

[![CI](https://github.com/yangzeelong/Nexusflow/actions/workflows/ci.yml/badge.svg)](https://github.com/yangzeelong/Nexusflow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/yangzeelong/Nexusflow?sort=semver)](https://github.com/yangzeelong/Nexusflow/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![C++_Version](https://img.shields.io/badge/C++-14%2B-blue.svg)]()

**NexusFlow** is a high-performance, highly-decoupled, and dynamically configurable dataflow pipeline framework designed for modern C++. It aims to help developers easily build complex, multi-stage data processing tasks, such as video analytics pipelines, real-time ETL, industrial sensor data processing, and more.

The core idea of the framework is to decompose complex processing workflows into a series of independent **Modules**, which can then be connected like LEGO bricks into a powerful **Directed Acyclic Graph (DAG)** using simple configurations.

## At a glance

| Command | Result |
| --- | --- |
| `--topology inject --modules 6 --capacity 64`<br>(WSL2, 5 s × 3) | **3.80 M msg/s**, 1.52 µs CPU/msg, p50 61 µs |
| `--topology linear --modules 4 --capacity 16 --pool-size 0`<br>(Windows, 300 s) | **2.86 M msg/s**, p50 7.03 µs |
| `--topology linear --modules 4 --capacity 16 --pool-size 4`<br>(Windows, 300 s) | **3.00 M msg/s** — 105% of the `--pool-size 0` row above |
| `--topology linear --modules 16 --capacity 8 --pool-size 4`<br>(Windows, 5 s × 3) | **1.41 M msg/s**, +44% after the Windows timer fix |
| `--topology inject --modules 6 --capacity 64`<br>(WSL2, 5 s × 3, cycle cost) | **5,005 cycles/msg**, about 1,000 per hop |
| `nexusflow_tests` | Windows MSVC + Linux GCC; the binary reports the current count |

The benchmark rows are a snapshot for orientation; the authoritative numbers and
measurement protocol live in [`benchmarks/PERFORMANCE.md`](benchmarks/PERFORMANCE.md)
(Chinese: [`benchmarks/PERFORMANCE.zh-CN.md`](benchmarks/PERFORMANCE.zh-CN.md)).

### What those numbers mean

The benchmark is a separate program (`benchmarks/pipeline_benchmark.cpp`) that
builds one of three graph shapes and counts what arrives at the sink.

| `--topology` | Graph | Who produces messages | What it measures |
| --- | --- | --- | --- |
| `linear` | source → (N−2) processing modules → sink, where N = `--modules` | the framework's own source thread | steady-state end-to-end throughput |
| `inject` | passive source → … → sink | the benchmark's main thread, via `Pipeline::Push` / `TryPush` | ingress rate and backpressure (`--push-mode block\|try`) |
| `diamond` | source → `--branches` parallel branches → join sink | the framework's own source thread | fan-out / fan-in and join cost (`--sync-inputs`) |

Parameter semantics, in the order people usually get them wrong:

| Flag | Meaning |
| --- | --- |
| `--modules N` | **Every** module in the graph, including the source and the sink. `--modules 6` = source + 4 processing modules + sink. |
| `--capacity N` | Per-edge queue capacity. `0` (or negative) means unbounded, which falls back to the mutex queue. |
| `--pool-size N` | `0` (default) = one thread per module; `N > 0` = every non-join module packed onto `N` threads, each module pinned to one of them. |
| `--cpus N` | Process affinity mask: the first `N` logical CPUs. Pool runs are pinned to `2 × pool-size` (physical core + SMT). |
| `--duration S --repeat R` | One warm-up window, then `R` measured windows of `S` seconds; medians are reported. |
| `--payload`, `--workload`, `--straggler-us` | Per-message payload (`none`, `1080p-rgb`, …), per-message work (`delay`, `compute`, `memory`), and an optional slow branch. |

How the four numbers are produced: `delivered` counts messages consumed by the
sink module; throughput is `delivered / wall seconds`; latency is
`now − stamp`, stamped when the source produces (or when `Push` is called) and
read at the sink; CPU time comes from `GetProcessTimes` / `getrusage`, and
`cycles/msg = CPU seconds × TSC / delivered`. A message rejected by the queue-full
policy is not delivered and therefore not counted.

Two caveats that change how you read a row: pinning `2 × pool-size` logical CPUs
matters because the mask is inherited by every thread, producer included; and on
WSL2 the same configuration can land in a slow batch (0.7–0.9 M msg/s on the
16-module deep chain versus 2.4–2.6 M), which shows up as a blown p99 rather than
a worse p50. The full protocol lives in [`benchmarks/README.md`](benchmarks/README.md).

```mermaid
flowchart LR
    S[Source module] --> Q1[(queue)] --> A[Stage module]
    A --> Q2[(queue)] --> B[Stage module]
    B --> Q3[(queue)] --> K[Sink module]
    A -. hosted by .-> P[[pool thread]]
    B -. hosted by .-> P
```

Each module reads from its input queue and hands one message to every outgoing
edge. By default every module gets its own thread; `WithThreadPoolSize(n)` packs
several modules onto `min(modules, n)` threads instead, keeping each module on a
fixed thread so the single-writer counter contract still holds.

### 90-second quickstart

```bash
# Linux / WSL2
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --parallel
./build/tests/nexusflow_tests
./build/benchmarks/pipeline_benchmark --topology linear --modules 6 --capacity 16 --duration 10
```

```powershell
# Windows (MSVC)
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DWITH_BENCHMARK=ON
cmake --build build --config Release --parallel
.\build\tests\Release\nexusflow_tests.exe
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 16 --duration 10
```

The benchmark prints a `csv,` line per repetition plus a median summary
(`median throughput`, `p50`, `cycles per msg`). Every number above comes from
that harness — see [`benchmarks/README.md`](benchmarks/README.md) for the
protocol and [`benchmarks/PERFORMANCE.md`](benchmarks/PERFORMANCE.md)
for the full tables.

## Documentation map

| File | What it covers |
| --- | --- |
| [`AGENTS.md`](AGENTS.md) | Rules for anyone (human or agent) changing this repo: build, tests, counter conventions, hard rules. |
| [`TODO.md`](TODO.md) | Long-term roadmap: finished work, open items, known pitfalls. |
| [`NEXT-VERSION.md`](NEXT-VERSION.md) | The next release's work order: items, decisions to settle first, acceptance criteria. |
| [`CHANGELOG.md`](CHANGELOG.md) | What each release changed. v1.0.0 is the first stable release. |
| [`docs/releases/`](docs/releases/README.md) | Per-release notes for users; `CHANGELOG.md` stays the full record. |
| [`benchmarks/README.md`](benchmarks/README.md) | Benchmark numbers, measurement protocol, and the machine they were taken on. |
| [`extensions/README.md`](extensions/README.md) | Extension layout and how to add a new one. |

## Core Features

*   **Modular Design, Highly Decoupled**: Each module focuses exclusively on its own business logic. Modules communicate asynchronously via message queues, remaining completely unaware of each other's existence.
*   **Dynamic Configuration, Powerful & Flexible**: Use simple YAML files to define the entire pipeline topology, module types, and parameters. Reconfigure and refactor complex business flows without recompiling your code.
*   **Automatic Concurrency, Simplified Development**: The framework automatically assigns dedicated threads to drive each module (or uses a defined strategy). You can focus on your business logic without manually managing complex thread synchronization and lifecycles.
*   **Clean API, Easy to Use**: Provides two primary ways to construct a pipeline: a **programmatic approach (`PipelineBuilder`)** for rapid development and testing, and a **declarative approach (from YAML)** for production environments.
*   **High-Performance & Modern C++**: Core components are designed for performance, leveraging modern C++ features. Its core data container, `nexusflow::Message`, copies by sharing the payload holder, so broadcasting stays cheap without hiding data copies behind mutation.

---

## Extensions

Optional functionality ships as extensions under `extensions/`. The framework
core does not depend on any of them: an extension is built only when it is
listed in `-DNEXUSFLOW_EXTENSIONS=<name>` (semicolon-separated for several).

This repository does not currently ship a concrete extension. See
[`extensions/README.md`](extensions/README.md) for the extension layout and how
to add a new one.

---

## Quick Start

The following example demonstrates how to build a pipeline with four modules: one input node distributes data to two parallel processing nodes, and one output node gathers the results.

### Option 1: Declarative Build via YAML (Recommended)

This is the most powerful and recommended way to use NexusFlow. It allows you to define your entire system through a configuration file, providing maximum flexibility.

#### 1. Create a Configuration File (`graph.yaml`)

```yaml
graph:
  name: "VideoAnalyticsPipeline"

  # Maximum in-flight messages per edge. Required: the builder never guesses one.
  messageQueueCapacity: 64

  # 1. Define all module instances
  modules:
    - name: "InputNode"          # A unique instance name for the module
      class: "InputModule"   # The class name registered in the ModuleFactory

    - name: "ProcessNode1"
      class: "ProcessModule"

    - name: "ProcessNode2"
      class: "ProcessModule"

    - name: "OutputNode"
      class: "OutputModule"

  # 2. Define the connections (the dataflow topology)
  connections:
    - from: "InputNode"
      to: "ProcessNode1"
    - from: "InputNode"
      to: "ProcessNode2"
    - from: "ProcessNode1"
      to: "OutputNode"
    - from: "ProcessNode2"
      to: "OutputNode"
```

#### 2. Write the C++ Entry Point (`example.cpp`)

```cpp
#include "nexusflow/Pipeline.hpp"
#include "nexusflow/ModuleFactory.hpp"
#include "modules/InputModule.hpp"    // Include your custom module headers
#include "modules/ProcessModule.hpp"
#include "modules/OutputModule.hpp"
#include "nexusflow/Logging.hpp"               // Your logging utility

#include <iostream>
#include <chrono>
#include <thread>
#include <stdexcept>
#include <memory>

using namespace nexusflow;

// Each module header registers its class with the factory through
// NEXUSFLOW_REGISTER_MODULE(...), so including the header is enough for
// Pipeline::CreateFromYaml() to resolve the class name.

// A helper function to encapsulate the pipeline execution and teardown logic.
void executePipeline(Pipeline& pipeline) {
    if (pipeline.Init() != ErrorCode::SUCCESS) {
        throw std::runtime_error("Pipeline initialization failed.");
    }

    pipeline.Start();
    LOG_INFO("Pipeline running for 10 seconds...");
    std::this_thread::sleep_for(std::chrono::seconds(10));
    pipeline.Stop();
    pipeline.DeInit();
}

int main(int argc, char* argv[]) {
    // ... Initialize logger ...

    if (argc < 2) {
        LOG_ERROR("Usage: {} <path_to_graph_yaml>", argv[0]);
        return 1;
    }

    try {
        std::string configPath = argv[1];
        
        // The Pipeline class provides a static factory method.
        auto pipeline = Pipeline::CreateFromYaml(configPath);
        if (!pipeline) {
            throw std::runtime_error("Failed to create pipeline from YAML config.");
        }

        executePipeline(*pipeline);

    } catch (const std::exception& e) {
        LOG_CRITICAL("An exception occurred: {}", e.what());
        return 1;
    }

    LOG_INFO("Execution finished successfully.");
    return 0;
}
```

### Option 2: Programmatic Build via `PipelineBuilder`

This approach is suitable for simple applications, unit tests, or scenarios where the topology needs to be generated dynamically in code.

```cpp
#include "nexusflow/Pipeline.hpp"
#include "nexusflow/PipelineBuilder.hpp"
// ... other necessary headers ...

void runWithBuilder() {
    auto inputModule    = std::make_shared<InputModule>("InputNode");
    auto process1Module = std::make_shared<ProcessModule>("ProcessNode1");
    auto process2Module = std::make_shared<ProcessModule>("ProcessNode2");
    auto outputModule   = std::make_shared<OutputModule>("OutputNode");

    auto pipeline = PipelineBuilder()
                        .AddModules(inputModule, process1Module, process2Module, outputModule)
                        .Connect(inputModule, process1Module)
                        .Connect(inputModule, process2Module)
                        .Connect(process1Module, outputModule)
                        .Connect(process2Module, outputModule)
                        .Build(64);   // required: the builder will not guess an edge capacity
    if (!pipeline) {
        throw std::runtime_error("Failed to build pipeline.");
    }
    
    executePipeline(*pipeline);
}
```

---

## Runtime Tuning and Metrics

Every graph edge gets its own bounded message queue, and the queue capacity is the
backpressure depth of the pipeline: how many messages may be in flight between two
stages. Depth is a property of the pipeline, not of the framework, so there is no
default: raise it for throughput-heavy stages and lower it for latency-sensitive
ones.

In YAML (required):

```yaml
graph:
  name: "VideoAnalyticsPipeline"
  messageQueueCapacity: 64   # required, must be positive
  modules:
    # ...
```

Programmatically:

```cpp
auto pipeline = nexusflow::PipelineBuilder()
    .AddModule(source)
    .AddModule(sink)
    .Connect("source", "sink")
    .Build(64);   // required: the builder will not guess an edge capacity
```

`Pipeline::GetEdgeCapacity()` reports the depth the built pipeline used.

`Pipeline::GetSnapshot()` returns a snapshot of the runtime counters without
stopping the pipeline:

```cpp
const nexusflow::PipelineSnapshot snapshot = pipeline->GetSnapshot();

for (const auto& edge : snapshot.edges) {
    // edge.from, edge.to, edge.capacity, edge.size, edge.maxSize,
    // edge.pushedTotal, edge.poppedTotal, edge.droppedTotal, edge.discardedTotal
}
for (const auto& module : snapshot.modules) {
    // module.name, module.processTotal, module.droppedTotal,
    // module.joinExpiredTotal, module.failedTotal
}
std::cout << snapshot.ToString() << std::endl;   // one line, greppable
```

An edge reports `capacity == 0` when it is unbounded, and `maxSize` is the deepest
backlog observed so far. `ResetMetrics()` clears only those water marks: the
`*Total` counters are cumulative for the life of the pipeline and never go back, so
differencing two snapshots stays a rate. The modules are read before the edges, so a
reader can take a module and then the edge it writes into without seeing a message
that left the module but has not reached the edge yet.

## Stopping a Pipeline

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

Calling `Stop()` when the pipeline is not running is a no-op that returns
`FAILED_ALREADY_STOP`; repeated calls never join or tear down twice. `Start()`,
`Stop()` and `DeInit()` are serialised by one non-recursive control mutex, so
concurrent lifecycle calls from different threads are ordered by lock acquisition.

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

## Feeding a Running Pipeline

A graph normally feeds itself: every source produces from its own `Process()`. For external
data (a decoder, a socket, a test driver) the source can instead be *passive*: override
`Module::IsPassiveSource()` to return `true`, leave `Process()` empty, and call
`Pipeline::Push()` / `TryPush()` on the running pipeline.

```cpp
class InletModule : public nexusflow::Module {
public:
    InletModule() : Module("inlet") {}
    bool IsPassiveSource() const override { return true; }
    void Process(nexusflow::Message&) override {}   // never produces on its own
};

// ... build the pipeline with InletModule connected downstream, then Init() and Start()
nexusflow::Message msg = nexusflow::MakeMessage(frame, "inlet");  // payload is a shared_ptr
const auto result = pipeline->Push("inlet", msg);   // blocks while an output edge is full
if (result != nexusflow::PushResult::kOk) {
    LOG_WARN("inlet push rejected: {}", static_cast<int>(result));
}
```

`Push()` writes straight into the passive source's output edges; from there the message
travels the graph like any other message, so the sink histograms and counters work
unchanged. `TryPush()` never blocks and reports `kQueueFull` instead, which is what a
non-blocking producer loop wants.

| `PushResult` | Meaning |
| --- | --- |
| `kOk` | every output edge accepted the message |
| `kNotRunning` | `Start()` has not been called (or the pipeline is not initialized) |
| `kUnknownModule` | no module with that name |
| `kNotSource` | the named module has inputs, so it is not a boundary source |
| `kNotPassiveSource` | the source produces on its own; use a passive source instead |
| `kQueueFull` | `TryPush()` only: an output edge is full right now |
| `kClosed` | the Push entry is closed or an output edge is shut down, e.g. `Stop()` is in progress |

Rules of the road:

- **One producer thread** may call `Push`/`TryPush` at a time. The edges are single-producer
  queues, so a second caller would be a second producer; serialize it externally.
- A fan-out passive source has several output edges. Push fan-out is not an atomic
  broadcast across edges: if a blocking `Push()` races with `Stop()`, some earlier edges
  may accept the message while a later edge is closed and refuses it. The call returns
  failure as a whole (never reports overall success when any output failed); already
  delivered copies are not rolled back and are cleaned up as normal Stop discards. A
  failed Push must not be interpreted as "no output received the message".
- `Stop()` discards the remaining queue backlog, including messages accepted from a
  passive source: after `Stop()` returns, every accepted-but-unprocessed message is
  counted in `EdgeSnapshot::discardedTotal`.
- The framework does not attach a timestamp to messages. If an application needs event time,
  it carries it in its own payload; the caller decides what the sink's latency histogram measures.

The behavior is covered by `tests/test/PipelinePushTest.cpp`.

## Pipeline Context

Each pipeline owns one context object that its modules can reach through
`Module::GetContext()`. It bundles the services that are genuinely shared by a
whole pipeline, instead of forcing them through process-wide singletons:

```cpp
auto pipeline = nexusflow::Pipeline::CreateFromYaml("graph.yaml");
pipeline->Init();

auto context = pipeline->GetContext();
context->SetSink(customSink);          // logs from this pipeline's module threads
context->GetMetrics().AddSample("detect.frames", 1.0);
const auto metrics = context->GetMetrics().GetAllSummaries();
```

- `SetSink` routes records produced on this pipeline's module threads to the given
  sink. Without one, the process-wide facade sink is used, so existing programs do
  not change.
- `GetMetrics()` returns a per-pipeline `nexusflow::Metrics` store. `AddSample`
  records a numeric sample under a name; counters live in a separate table and
  are updated with `IncrementCounter` and read with `GetCounter` or
  `GetAllCounters`. Read sample aggregates with `GetSummary(name, summary)` or
  `GetAllSummaries()`; `GetSamples(name)` returns the recent values in order.
  `Pipeline::GetSnapshot()` reports the framework edges and module counters.
- Metric names are prefixed with the module name (`"detect.frames"`), because the
  context is shared by the whole pipeline and a bare `"latency"` from two modules
  would be indistinguishable.
- There are no stop tokens on the context: `Stop()` is synchronous and waits for an
  already-entered `Process()` call to return, so modules do not poll shutdown state.
- The per-pipeline store is isolated: two pipelines that use identical module
  names no longer merge their samples or counters.

The context is created when the pipeline is built; `DeInit()` releases the pipeline's
runtime resources and `GetContext()` returns null afterwards. Modules that never call
`GetContext()` behave exactly as before.

## Profiling a Module

`nexusflow::Metrics` is the single public metrics class. Inside a module, the
`TIMER_START_*` macros time a scope and report on the policy they name:

```cpp
#include "nexusflow/Metrics.hpp"

{
    TIMER_START_AVERAGE_MS("detect.infer", 1000);   // report every second
    RunInference(frame);
    TIMER_STOP_AVERAGE("detect.infer");
}

auto& metrics = GetContext()->GetMetrics();        // per pipeline, not global
nexusflow::Summary summary;
if (metrics.GetSummary("detect.infer", summary)) {
    // summary.count, summary.sum, summary.average, summary.min, summary.max,
    // summary.p95, summary.p99, summary.last, summary.windowSamples,
    // summary.windowSpanMs
}
```

`Summary::sum` is the raw sum of the recorded values. The remaining numeric fields
describe a single item: a sample recorded with `items = N` contributes `value / N`
per item, so the average and tail stay comparable even when one call covers a
batch. The p95/p99 cover a recent window (`windowSamples` recorded samples
spanning `windowSpanMs` milliseconds) while min/max cover the whole run. Both
percentiles come from the same ordered window, and `windowSamples` travels with
the number because a p99 over 20 samples is just the slowest of those 20, not a
tail.

There is deliberately no throughput field: a rate is `count` divided by wall-clock
time, and these samples are cumulative, so they cannot tell how long the run has
been going. Take two snapshots and divide the deltas:

```cpp
const auto start = std::chrono::steady_clock::now();
snapshotNow();                                     // read count here
// ... run for a while ...
const double wallS = std::chrono::duration<double>(
    std::chrono::steady_clock::now() - start).count();
const double itemsPerSecond = (countNow - countThen) / wallS;
```

`Metrics::Instance()` is the process-wide store used by the instrumentation
macros; framework per-module timers use the pipeline's `GetMetrics()` store.

## Core Component: The `nexusflow::Message`

The `nexusflow::Message` is the universal data wrapper that flows through the pipeline. It is designed to be both highly performant and explicit about when data is copied.

### Design Philosophy

1.  **Type-Erasure**: A `Message` can hold an object of **any data type**, allowing different modules to communicate seamlessly.
2.  **Cheap copies, shared payload**: Copying a `Message` copies a payload holder, not the payload. Broadcasting to several downstream modules stays a fast pointer operation, and every copy of that message sees the same payload object.
3.  **No hidden copies on mutation**: `Mut<T>()` / `MutPtr<T>()` write the payload the message currently holds. They do not detach, clone or otherwise protect other messages that share it. A separate payload object is produced only by an explicit `Clone()`.
4.  **Explicit cloning via an extension point**: `CloneAble<T>` decides how a payload type is cloned. Copy-constructible payloads are cloneable by default; payloads with special resource semantics (device buffers, external views) specialise it. `Message` does not guess whether internal resources should be copied.
5.  **Expressive accessors**: Instead of traditional getters, `Message` uses a `Borrow`/`Mut` naming convention inspired by Rust to make the developer's intent crystal clear.

### Concurrency

`Message` is safe to copy and to read from several threads, because the shared payload is kept alive by reference counting. It provides **no lock** and makes **no promise** about writing to one payload concurrently: reference counting being thread-safe does not make the payload itself thread-safe. Serialise writes to shared payloads yourself, or work on independent `Clone()`s.

### How to Use `Message`

#### Creating a Message
The recommended way is to use the `nexusflow::MakeMessage` factory function.
```cpp
#include "nexusflow/Message.hpp"

// Create a message containing a string
auto msg1 = nexusflow::MakeMessage(std::string("Hello, Pipeline!"));

// Create a message containing a vector, specifying its source
auto msg2 = nexusflow::MakeMessage(std::vector<int>{1, 2, 3}, "SensorModule");
```

#### Immutable Access (Borrowing)
Use "borrowing" for **read-only** access. This operation is always fast and **never** copies the payload.

*   **`Borrow<T>()`**: Returns a `const` reference. Throws `std::runtime_error` on type mismatch.
*   **`BorrowPtr<T>()`**: Returns a `const` pointer. Returns `nullptr` on type mismatch (no-throw).

```cpp
// Safely check for type with BorrowPtr
if (const auto* content_ptr = msg1.BorrowPtr<std::string>()) {
    std::cout << "Content: " << *content_ptr << std::endl;
} else {
    std::cout << "Message does not contain a string." << std::endl;
}
```

#### Mutable Access (Mutating)
Use "mutating" for **read-write** access. This writes the payload held by the message; it does **not** copy it.

*   **`Mut<T>()`**: Returns a non-`const` reference. Throws `std::runtime_error` on type mismatch.
*   **`MutPtr<T>()`**: Returns a non-`const` pointer. Returns `nullptr` on type mismatch (no-throw).

```cpp
// Safely get a mutable pointer
if (auto* vec_ptr = msg2.MutPtr<std::vector<int>>()) {
    vec_ptr->push_back(4); // Writes the payload this message holds
}
```

#### Explicit Clone
Call `Clone()` when you need a message with its own payload object. It produces a new payload through `CloneAble<T>`, copies `MessageMeta`, and leaves the original untouched.

```cpp
auto original = nexusflow::MakeMessage(std::vector<int>{10, 20, 30});
auto independent = original.Clone();       // New payload holder

independent.Mut<std::vector<int>>()[1] = 99;

std::cout << original.Borrow<std::vector<int>>()[1];    // -> 20
std::cout << independent.Borrow<std::vector<int>>()[1]; // -> 99
```

`IsCloneable()` reports whether the payload supports this; an empty message is never cloneable. Cloning a payload type that has no `CloneAble<T>` support throws `std::logic_error`.

### Sharing and Explicit Cloning in Action

```cpp
// 1. Create an original message (SharedCount: 1)
auto original_msg = nexusflow::MakeMessage(std::vector<int>{10, 20, 30});

// 2. Copy it: the payload holder is shared, not the payload (SharedCount becomes 2)
auto shared_copy = original_msg;

// 3. Mutating through either alias writes the same payload.
shared_copy.Mut<std::vector<int>>()[1] = 99;

std::cout << original_msg.Borrow<std::vector<int>>()[1]; // -> 99
std::cout << shared_copy.Borrow<std::vector<int>>()[1];  // -> 99

// 4. Clone first if the copies must diverge.
auto independent = original_msg.Clone();
independent.Mut<std::vector<int>>()[1] = 42;

std::cout << original_msg.Borrow<std::vector<int>>()[1]; // -> 99
std::cout << independent.Borrow<std::vector<int>>()[1];  // -> 42
```

### Extending `CloneAble<T>`

`CloneAble<T>` defaults to copy construction for copy-constructible payloads and to "not cloneable" otherwise. A payload with its own resource semantics specialises it explicitly, before the type is first used through `Message`:

```cpp
#include "nexusflow/Message.hpp"

struct DeviceBuffer { /* ... */ };

namespace nexusflow {
template <>
struct CloneAble<DeviceBuffer> {
    static DeviceBuffer Clone(const DeviceBuffer& src) { return src.CloneStorage(); }
};
} // namespace nexusflow
```

The accepted shape is exactly `static T Clone(const T&)`, returning `T` by value. A payload's own member `Clone()` is not treated as this protocol; use `IsCloneAble<T>` to check a specialisation at compile time. A payload that is not copy-constructible can still be held, copied and accessed through `Message` -- only `Clone()` is unavailable, and it throws `std::logic_error`.

---

## How to Write a Custom Module

Creating a new module is a simple two-step process:

#### 1. Inherit from `nexusflow::Module` and implement `Process`

```cpp
// modules/MultiplierModule.hpp
#include "nexusflow/Module.hpp"
#include "nexusflow/Message.hpp"

class MultiplierModule : public nexusflow::Module {
public:
    // Every module must have a constructor that accepts a name.
    explicit MultiplierModule(std::string name) : nexusflow::Module(std::move(name)) {}

    // Implement the core processing logic.
    void Process(nexusflow::Message& msg) override {
        // Use MutPtr for safe, mutable access.
        if (auto* data = msg.MutPtr<int>()) {
            // Multiply the received number by 2.
            *data *= 2;
            
            // Broadcast the modified message downstream.
            // The message is implicitly shared, no extra copy needed.
            Broadcast(msg);
        }
    }
};
```

#### 2. Register it in the module header

```cpp
// modules/MultiplierModule.hpp
#include "nexusflow/Module.hpp"
#include "nexusflow/ModuleFactory.hpp"

class MultiplierModule : public nexusflow::Module {
    // ...
};

// Runs when the header is included: registers "MultiplierModule" with the factory.
NEXUSFLOW_REGISTER_MODULE(MultiplierModule);
```
That's it! Any application that includes the header can now use `class: "MultiplierModule"` in its `graph.yaml` file.

## Building the Project

The project uses CMake (3.15+) and is written in C++14.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 16
```

| Option | Default | Meaning |
| --- | --- | --- |
| `WITH_TESTING` | `ON` | Build the GoogleTest suite (`nexusflow_tests`). |
| `WITH_EXAMPLES` | `ON` | Build the example programs under `examples/`. |
| `WITH_BENCHMARK` | `ON` | Build the Google Benchmark targets under `benchmarks/`. |
| `NEXUSFLOW_EXTENSIONS` | empty | Semicolon-separated extensions to build from `extensions/<name>` (see [Extensions](#extensions)). |

Third-party dependencies (GoogleTest, Google Benchmark, the Containers CLI
parser, spdlog, yaml-cpp and jsoncpp) are all vendored under `vendor/`
(versions and licenses in [`vendor/README.md`](vendor/README.md)), so
configuring and building need no network access.

There is no custom output directory: the tree is CMake's default layout, so the
library lands in `build/src/` and the test binary in `build/tests/`. Multi-config
generators (Visual Studio) add a per-configuration directory such as
`build/src/Release/`.

```bash
./build/tests/nexusflow_tests                                      # unit tests
./build/examples/1-basic-graph/nexusflow_basic_graph examples/1-basic-graph/config.yaml
```

Examples cover the framework from a first pipeline to lifecycle hooks,
`Pipeline::Push()`, metrics, the thread pool, a business timestamp carried in a
custom payload, and payloads that own a resource or refer to device memory. See
[`examples/README.md`](examples/README.md) for the index and every run command.

### Installing and Exporting the Package

```bash
cmake --install build --prefix <install-dir>
```

The install rule publishes:

- `lib/libnexusflow.a` (or the MSVC `.lib`) — the framework library;
- `include/nexusflow/**` — public headers, including the header-only utilities in
  `include/nexusflow/common/` (`Any`, `ConcurrentQueue`, `Optional`, `ViewPtr`);
- `lib/cmake/Nexusflow/` — `NexusflowConfig.cmake`,
  `NexusflowConfigVersion.cmake` and `nexusflowTargets.cmake` (namespace
  `Nexusflow::`).

The bundled `spdlog` and `yaml-cpp` builds are installed into the same prefix, so
the exported targets can resolve their dependencies without a second install.

A downstream CMake project can then write:

```cmake
find_package(Nexusflow CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE Nexusflow::nexusflow)
```

`Nexusflow::nexusflow_common` is the header-only INTERFACE target for the
containers and utilities and is exported as well. The exported targets link
`spdlog::spdlog` and `yaml-cpp::yaml-cpp`, so a consumer must be able to resolve
those targets; `nexusflowConfig.cmake` calls `find_dependency` when they are
missing.

#### Version information

The package version file carries only the numeric `PROJECT_VERSION` (no
pre-release suffix), which is what a versioned `find_package(Nexusflow ...)`
request compares, so CMake compatibility stays numeric. The full release
identity, including any SemVer pre-release suffix, is available in three places:

- `NEXUSFLOW_RELEASE_VERSION` at configure time, also exposed to consumers as
  `Nexusflow_RELEASE_VERSION` together with `Nexusflow_VERSION_IS_PRERELEASE`;
- `nexusflow/Version.hpp` at compile time (`NEXUSFLOW_RELEASE_VERSION`,
  `NEXUSFLOW_VERSION_IS_PRERELEASE`, and the numeric
  `NEXUSFLOW_VERSION_MAJOR/MINOR/PATCH`);
- `nexusflow::ReleaseVersion()` at runtime.

## Contributing

Contributions of any kind are welcome! If you have ideas, suggestions, or have found a bug, please feel free to open a Pull Request or create an Issue.

## License

This project is licensed under the **MIT License**. See the [LICENSE](LICENSE) file for details.

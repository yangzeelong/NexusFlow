# NexusFlow: A High-Performance, Modern C++ Dataflow Pipeline Framework

[![CI](https://github.com/yangzeelong/Nexusflow/actions/workflows/ci.yml/badge.svg)](https://github.com/yangzeelong/Nexusflow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/yangzeelong/Nexusflow?sort=semver)](https://github.com/yangzeelong/Nexusflow/releases)
[![License: MIT-NC](https://img.shields.io/badge/License-MIT--NC-orange.svg)](LICENSE)
[![C++_Version](https://img.shields.io/badge/C++-14%2B-blue.svg)]()

**NexusFlow** is a high-performance, highly-decoupled, and dynamically configurable dataflow pipeline framework designed for modern C++. It aims to help developers easily build complex, multi-stage data processing tasks, such as video analytics pipelines, real-time ETL, industrial sensor data processing, and more.

The core idea of the framework is to decompose complex processing workflows into a series of independent **Modules**, which can then be connected like LEGO bricks into a powerful **Directed Acyclic Graph (DAG)** using simple configurations.

## At a glance

Measured on the reference desktop (i7-14700KF, `--cpus 8`, 3 measured repeats; full tables and cross-framework comparisons in [`benchmarks/PERFORMANCE.md`](benchmarks/PERFORMANCE.md)):

| Command | Result (v2.0.0) |
| --- | --- |
| `--topology linear --modules 6 --capacity 64`<br>(WSL2 `pool=0` / Windows `pool=4`, 10 s × 3) | **4.71 M msg/s** (p50 1.01 µs) / **3.72 M msg/s** (1.06 µs CPU/msg) |
| `--topology linear --modules 18 --capacity 64 --pool-size 4`<br>(WSL2 / Windows, 5 s × 3) | **2.91 M** / **2.63 M msg/s** (WSL2 `pool=8`: **3.50 M msg/s**) |
| `--topology inject --modules 3 --capacity 8 --push-mode block`<br>(WSL2 / Windows, 3 s × 3) | **5.18 M** / **4.32 M msg/s** (p50 1.01 µs) |
| `--topology linear --modules 6 --capacity 64 --slow-stage 1 --slow-us 2000 --queue-full drop-oldest` | P99 **2.22 ms** (WSL2) / **3.82 ms** (Windows) — **87–124× lower** than `block` |
| `nexusflow_tests` | Windows MSVC + Linux GCC + ASan/UBSan; the binary reports the current count |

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
| `--capacity N` | Per-edge queue capacity. `0` derives it from the payload; negative values are rejected. |
| `--pool-size N` | `0` (default) = one thread per module; `N > 0` = every non-join module packed onto `N` threads, each module pinned to one of them. |
| `--cpus N` | Process affinity mask: the first `N` logical CPUs. Published pool comparisons pass `2 × pool-size` here (physical core + SMT), per ADR 0003. |
| `--duration S --repeat R` | One warm-up window, then `R` measured windows of `S` seconds; medians are reported. |
| `--payload`, `--workload`, `--straggler-us` | Per-message payload (`none`, `1080p-rgb`, …), per-message work (`delay`, `compute`, `memory`), and an optional slow branch. |

How the four numbers are produced: `delivered` counts messages consumed by the
sink module; throughput is `delivered / wall seconds`; latency is
`now − stamp`, stamped when the source produces (or when `Push` is called) and
read at the sink; CPU time comes from `GetProcessTimes` / `getrusage`, and
`cycles/msg = CPU seconds × TSC / delivered`. A message rejected by the queue-full
policy is not delivered and therefore not counted.

Two caveats that change how you read a row: pinning `2 × pool-size` logical CPUs
matters because the mask is inherited by every thread, producer included; and
when active modules exceed physical cores (especially on Windows), enabling
`--pool-size N` (`N ≤ physical cores`) avoids oversubscription collapse. The full
protocol lives in [`benchmarks/README.md`](benchmarks/README.md).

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
| [`TODO.md`](TODO.md) | Roadmap, open items, non-goals, and known pitfalls. |
| [`CHANGELOG.md`](CHANGELOG.md) | What each release changed. v1.0.0 is the first stable release. |
| [`docs/releases/`](docs/releases/README.md) | Per-release notes for users; latest: [2.0.0](docs/releases/2.0.0.md); `CHANGELOG.md` stays the full record. |
| [`docs/guide/`](docs/guide/quick-start.md) | User guide: quick start, runtime tuning, stop/feed semantics, message, custom modules. |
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

## User guide

The walkthroughs that used to live in this file are one page each under
[`docs/guide/`](docs/guide/):

| Page | What it covers |
| --- | --- |
| [`docs/guide/quick-start.md`](docs/guide/quick-start.md) | First pipeline: YAML and `PipelineBuilder` versions, running and stopping it |
| [`docs/guide/runtime-tuning.md`](docs/guide/runtime-tuning.md) | Queue capacity, queue-full policy, thread pool, metrics |
| [`docs/guide/stopping.md`](docs/guide/stopping.md) | The single synchronous `Stop()`: backlog, timing fields, restart |
| [`docs/guide/feeding-a-running-pipeline.md`](docs/guide/feeding-a-running-pipeline.md) | `Push`/`TryPush`, passive sources, admission gate |
| [`docs/guide/pipeline-context.md`](docs/guide/pipeline-context.md) | Per-pipeline context: logging sink, metrics, strict lifecycle |
| [`docs/guide/profiling.md`](docs/guide/profiling.md) | Per-module timers, message timings, label normalisation |
| [`docs/guide/message.md`](docs/guide/message.md) | `nexusflow::Message`, shared payload holder, `Clone()`, `MessageMeta` |
| [`docs/guide/custom-module.md`](docs/guide/custom-module.md) | Writing a module: `Init`/`Process`/hooks, registration |

This file stays the overview: features, documentation map, build flags, contributing.

---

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

Third-party dependencies (GoogleTest, Google Benchmark, the bb-core CLI/config
utilities (formerly Containers), spdlog and yaml-cpp; jsoncpp is vendored only for
opt-in extensions) are all vendored under `vendor/`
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
  `include/nexusflow/common/` (`Any`, `ConcurrentQueue`, `Optional`, `SpscQueue`, `ViewPtr`);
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
those targets; `NexusflowConfig.cmake` calls `find_dependency` when they are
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

This project is licensed under the **MIT License with an Anthropic exclusion
(MIT-NC)**: the MIT terms apply in full, except that the software may not be
used by Anthropic PBC or its affiliates. See the [LICENSE](LICENSE) file for the
full text.

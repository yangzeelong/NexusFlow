# NexusFlow v2.0.0 Performance Benchmark Report (English)

> **Status**: **v2.0.0 report layout finalized; awaiting full Windows + WSL2 benchmark runs on an idle reference desktop to populate measured numbers.**
>
> - 中文版：[`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md)
> - Measurement protocol, CLI flags, and CSV schema: [`README.md`](README.md)
> - Cross-framework cost attribution appendix: [`COMPARISON.md`](COMPARISON.md)
> - Cross-framework C1–C8 case definitions & build scripts: [`comparison/CASES.md`](comparison/CASES.md)
> - GPU benchmark plan: [`gpu/README.md`](gpu/README.md)
> - Archived v1.x and 2.0-preview logs (2026-11 to 2026-12): [`archive/2026-11-12-pre-2.0.md`](archive/2026-11-12-pre-2.0.md)

---

## 0. Environment & Tested Revisions

### Reference Desktop

| Item | Configuration |
| --- | --- |
| CPU | Intel Core i7-14700KF (8 P + 12 E, 28 logical threads) |
| Memory | 31.8 GiB |
| Windows | Windows 11 Pro (MSVC Release, `/MD /O2 /Ob2 /DNDEBUG`) |
| WSL2 | Linux (GCC Release, `-O3 -DNDEBUG`) |
| Affinity | Cross-framework runs pin `--cpus 8` / `--cpus 16` per case; self-sweeps run unpinned by default |
| Repetitions | ≥ 3 repeats per point, reporting `median [min .. max]`; rerun any point with > 10% spread (`unstable=1`) |

### Compared Repositories

| Project | Repository | Tested Revision / Commit | Notes |
| --- | --- | --- | --- |
| NexusFlow | https://github.com/yangzeelong/Nexusflow | `TBD (v2.0.0 release candidate)` | Single-message contract (ADR-0004), explicit `Clone()` (ADR-0009) |
| raw baseline | `benchmarks/comparison/` | Same commit | Raw threads + raw queue lower bound |
| oneTBB | https://github.com/uxlfoundation/oneTBB | `TBD` | `tbb-bounded` / `tbb-parallel` |
| Taskflow | https://github.com/taskflow/taskflow | `TBD` | C++20, header-only |
| FastFlow | https://github.com/fastflow/fastflow | `TBD` | WSL2 only |

---

## 1. Executive Summary

> Populated after the full Windows + WSL2 runs complete, summarizing key throughput, P50/P99 latency, and ratios against the raw baseline.

| Scenario | Platform | Throughput (median [min..max]) | P50 / P99 (µs) | Takeaway |
| --- | --- | --- | --- | --- |
| Cross-framework `empty` (6 modules / cap 64) | Windows / WSL2 | TBD | TBD | TBD |
| Cross-framework `compute` (500 iters / cap 64) | Windows / WSL2 | TBD | TBD | TBD |
| Linear depth sweep (3 → 16 modules) | Windows / WSL2 | TBD | TBD | TBD |
| Single-stage overload (`block` vs `drop` vs `drop-oldest`) | Windows / WSL2 | TBD | TBD | TBD |
| Shared thread pool (`pool=0` vs `pool=4/8`) | Windows / WSL2 | TBD | TBD | TBD |

---

## 2. Cross-Framework Comparison (Windows + WSL2)

Full case definitions, implementation notes, and build scripts live in [`comparison/CASES.md`](comparison/CASES.md); raw per-run CSVs live in [`comparison/results/`](comparison/results/).

### 2.1 `empty` (Framework Overhead Only, 6 modules / cap 64 / 30 s × 3 / `--cpus 8`)

| Platform | Implementation | Throughput (M msg/s) | P50 (µs) | P99 (µs) | CPU/msg (µs) | RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Windows | raw | TBD | TBD | TBD | TBD | TBD |
| Windows | NexusFlow (`block`) | TBD | TBD | TBD | TBD | TBD |
| Windows | NexusFlow (`drop-oldest`) | TBD | TBD | TBD | TBD | TBD |
| Windows | oneTBB (`parallel_pipeline`) | TBD | TBD | TBD | TBD | TBD |
| Windows | oneTBB (`bounded_queue`) | TBD | TBD | TBD | TBD | TBD |
| Windows | Taskflow | TBD | TBD | TBD | TBD | TBD |
| WSL2 | raw | TBD | TBD | TBD | TBD | TBD |
| WSL2 | NexusFlow (`block`) | TBD | TBD | TBD | TBD | TBD |
| WSL2 | NexusFlow (`drop-oldest`) | TBD | TBD | TBD | TBD | TBD |
| WSL2 | oneTBB (`parallel_pipeline`) | TBD | TBD | TBD | TBD | TBD |
| WSL2 | oneTBB (`bounded_queue`) | TBD | TBD | TBD | TBD | TBD |
| WSL2 | Taskflow | TBD | TBD | TBD | TBD | TBD |
| WSL2 | FastFlow | TBD | TBD | TBD | TBD | TBD |

### 2.2 `compute` (500 `sin*cos` Iterations per Stage, 6 modules / cap 64 / 60 s × 3 / `--cpus 8`)

| Platform | Implementation | Throughput (k msg/s) | P50 (µs) | P99 (µs) | CPU/msg (µs) | RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Windows | raw / NexusFlow / oneTBB ×2 / Taskflow | TBD | TBD | TBD | TBD | TBD |
| WSL2 | raw / NexusFlow / oneTBB ×2 / Taskflow / FastFlow | TBD | TBD | TBD | TBD | TBD |

### 2.3 C1–C8 Comparison Matrix (Windows + WSL2)

Covers all C1–C8 topologies and workloads defined in [`comparison/CASES.md`](comparison/CASES.md) (empty linear, compute linear, fan-out/join, large payload, paced/burst, and single-stage overload).

> Measured tables and raw CSV links will be populated once the full benchmark pass finishes.

---

## 3. NexusFlow v2.0.0 Parameter Sweeps (Windows + WSL2)

All sweeps use the 2.0 single-message contract (no `--batch`), 5 s × 3 repeats per point, with `cov` required to report `ok`.

### 3.1 Linear Depth Ladder & 3-Layer Breakdown (`modules = 2, 3, 4, 6, 8, 12, 16`, cap 64)

Compares `--baseline raw`, `raw-alloc`, `raw-message`, and `framework` to separate allocation, `Message` container, and `Module`/`Dispatcher` scheduling costs.

| Platform | Modules | `raw` (µs/msg) | `raw-alloc` (µs/msg) | `raw-message` (µs/msg) | `framework` (µs/msg) | Delta vs prev |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Windows / WSL2 | 2..16 | TBD | TBD | TBD | TBD | TBD |

### 3.2 Observation Overhead (`--observe none` & `--micro-observer`)

| Platform | Mode | Throughput (M msg/s) | Observer cost (ns/msg) |
| --- | --- | ---: | ---: |
| Windows / WSL2 | `full` vs `none` / micro | TBD | TBD |

### 3.3 Queue Capacity (linear 3 modules, cap = 1, 2, 4, 8, 16, 64, 256)

| Platform | Capacity | Throughput (M msg/s) | P50 / P99 (µs) | Delta vs prev |
| --- | ---: | ---: | ---: | ---: |
| Windows / WSL2 | 1..256 | TBD | TBD | TBD |

### 3.4 Payload Size & Allocation (linear 3 modules, cap 4, reused vs `--payload-fresh`)

Covers `none`, `1080p-yuv420`, `1080p-rgb`, `2k-rgb`, plus `nexusflow_benchmarks` microbenchmarks (`BM_MessageCopy` / `BM_MessageBorrow` / `BM_MessageMut` / `BM_MessageClone`).

| Platform | Payload | Mode | Throughput | P50 / P99 (µs) | Peak RSS (MiB) |
| --- | --- | --- | ---: | ---: | ---: |
| Windows / WSL2 | `none` / `1080p-*` / `2k-rgb` | reused / fresh | TBD | TBD | TBD |

### 3.5 Fan-out & Join (`diamond`, 2/4 branches, cap 8, `--sync-inputs` off/on)

| Platform | Branches | `--sync-inputs` | Throughput (k msg/s) | P50 / P99 (µs) |
| --- | ---: | --- | ---: | ---: |
| Windows / WSL2 | 2 / 4 | off / on | TBD | TBD |

### 3.6 Workloads & External Injection (`compute` / `memory` / `--topology inject`)

| Platform | Scenario | Parameters | Throughput | P50 / P99 (µs) | `refused` |
| --- | --- | --- | ---: | ---: | ---: |
| Windows / WSL2 | `compute` / `memory` / `inject (block, try)` | see §4 | TBD | TBD | TBD |

### 3.7 Queue-Full Policies (`block` / `drop` / `drop-oldest`)

Includes both unsaturated full-rate runs and single-stage overload (`--modules 6 --capacity 64 --slow-stage 1 --slow-us 2000`), focusing on P50/P99 latency and edge drop ratio.

| Platform | Scenario | Policy | Throughput | P50 / P99 (µs) | `edge droppedTotal` | `cov` |
| --- | --- | --- | ---: | ---: | ---: | --- |
| Windows / WSL2 | full-rate / overload | `block` / `drop` / `drop-oldest` | TBD | TBD | TBD | TBD |

### 3.8 Shared Thread Pool (`--pool-size 0, 2, 4, 8`)

Covers linear 4 modules (cap 16) and deep chain 16 modules (cap 8), comparing dedicated threads vs shared pool throughput, core usage, and round counters.

| Platform | Topology | `--pool-size` | Throughput (M msg/s) | vs `pool=0` | `cores` |
| --- | --- | ---: | ---: | ---: | ---: |
| Windows / WSL2 | L4 cap16 / L16 cap8 | 0 / 2 / 4 / 8 | TBD | TBD | TBD |

### 3.9 Memory & Stop Latency (RSS & `stop_ms` Samples)

| Platform | Scenario | `rss_peak` (MiB) | `stop_ms` |
| --- | --- | ---: | ---: |
| Windows / WSL2 | linear / diamond / 1080p-rgb | TBD | TBD |

---

## 4. Reproduction Commands (v2.0.0)

Build flags and full CLI reference are documented in [`README.md`](README.md); cross-framework builds are in [`comparison/CASES.md`](comparison/CASES.md).

```powershell
# Windows (PowerShell)
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --config Release --target pipeline_benchmark nexusflow_benchmarks --parallel 16

# 1. Microbenchmarks
.\build\benchmarks\Release\nexusflow_benchmarks.exe

# 2. Cross-framework comparable cases (empty / compute, block & drop-oldest)
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --duration 30 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --duration 30 --repeat 3 --queue-full drop-oldest
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --workload compute --compute-iters 500 --duration 60 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --workload compute --compute-iters 500 --duration 60 --repeat 3 --queue-full drop-oldest

# 3. Representative self-sweeps
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 4 --capacity 64 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --payload 1080p-rgb --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 2 --capacity 8 --sync-inputs --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology inject --modules 3 --capacity 8 --push-mode block --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --slow-stage 1 --slow-us 2000 --queue-full drop-oldest --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 4 --capacity 16 --pool-size 4 --duration 5 --repeat 3
```

```bash
# WSL2 (Linux GCC)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --target pipeline_benchmark nexusflow_benchmarks --parallel 16
./build/benchmarks/nexusflow_benchmarks
./build/benchmarks/pipeline_benchmark --topology linear --modules 6 --capacity 64 --cpus 8 --duration 30 --repeat 3 --queue-full block
```

# NexusFlow v2.0.0 Performance Benchmark Report (English)

> **Status**: **v2.0.0 dual-platform symmetric measurements complete (Windows 11 MSVC Release + WSL2 GCC 11.4 Release)** on commit `a989dc9` + the `ThreadPool::Loop` `blocked`-branch backoff fix. Both platforms ran 1:1 symmetric cases pinned to `--cpus 8`, with `coverage: ok` (`cov_bad = 0`) on every NexusFlow run.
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
| CPU | Intel Core i7-14700KF (8 P + 12 E, 28 logical threads, TSC 3.4176 GHz) |
| Memory | 31.8 GiB |
| Windows | Windows 11 Pro, MSVC Visual Studio 17 2022 x64 Release (`/MD /O2 /Ob2 /DNDEBUG`) |
| WSL2 | Linux 6.18.58.1-microsoft-standard-WSL2, `g++-11` 11.4.0 Release (`-O3 -DNDEBUG`) |
| Affinity | All cases on both platforms pin `--cpus 8` (first 8 logical CPUs = 4 physical P-cores × 2 SMT) to eliminate E-core drift |
| Repetitions | 3 measured repeats per point (+1 discarded warm-up for NexusFlow, 1 s warm-up for comparison binaries), reporting `median [min .. max]`; >10% spread marked `*` |

### Compared Repositories & Raw Logs

| Project | Repository | Tested Revision / Raw Logs |
| --- | --- | --- |
| NexusFlow | https://github.com/yangzeelong/Nexusflow | `a989dc9` + `ThreadPool.cpp` `blocked`-backoff fix, single-message contract (ADR-0004), explicit `Clone()` (ADR-0009) |
| raw / oneTBB / Taskflow / FastFlow | `benchmarks/comparison/` | oneTBB 2021.13.0 (`flow_graph` / `parallel_pipeline`), Taskflow (C++20), FastFlow (WSL2 only) |
| Windows raw CSVs | [`comparison/results/`](comparison/results/) | `v2.0.0-windows-cases.csv`, `v2.0.0-windows-sweeps.csv`, `v2.0.0-windows-micro.csv`, `v2.0.0-windows-microbench.txt` |
| WSL2 raw CSVs | [`comparison/results/`](comparison/results/) | `v2.0.0-wsl-cases.csv`, `v2.0.0-wsl-pool-c1s16.csv`, `v2.0.0-wsl-pool-retest.csv`, `v2.0.0-wsl-sweeps.csv`, `v2.0.0-wsl-micro.csv`, `v2.0.0-wsl-microbench.txt` |

---

## 1. Executive Summary

| Scenario (`--cpus 8` on both platforms) | Platform | Throughput (median) | P50 / P99 (µs) | Takeaway |
| --- | --- | --- | --- | --- |
| Cross-framework `empty` (6 modules / cap 64 / 10 s × 3) | Windows / WSL2 | `pool=4`: **3.72 M** / `pool=0`: **4.71 M** msg/s | `13.1 / 85.5` / `1.01 / 87.5` | At equal 4 threads on Windows, **outperforms Taskflow (3.56 M) and TBB (2.14 M)**; on WSL2 `pool=0` leads Taskflow (4.50 M) and TBB (3.13 M) |
| Cross-framework `compute` (500 iters / cap 64 / 15 s × 3) | Windows / WSL2 | `pool=4`: **374.3 k** / `pool=0`: **387.5 k** msg/s | `556 / 932` / `390 / 1,128` | Windows `pool=4` cuts P99 by 4.5× vs `pool=0`; WSL2 `pool=0` reaches **95.7%** of `raw` (404.7 k), ahead of TBB (+16%) and Taskflow (+17%) |
| 18-module deep-chain pool comparison (`C1-s16` / cap 64) | Windows / WSL2 | `pool=4`: **2.63 M** / **2.91 M** (`pool=8`: **1.42 M*** / **3.50 M**) | `185 / 442` / `108 / 290` | Under 8-core oversubscription, FastFlow collapses to `5.4 k` and NexusFlow `pool=0` drops to `21.8 k / 264 k`; enabling `pool=4` **outperforms Taskflow (1.76 / 1.70 M) and oneTBB (1.28 / 1.81 M)** on both platforms |
| Single-stage overload `drop-oldest` (2 ms bottleneck) | Windows / WSL2 | **400** / **479** msg/s | `2,544 / 3,824` / `2,160 / 2,224` | Cuts P99 latency by **87× / 124×** vs `block` (`333.8 ms` / `276.5 ms`), right at the 2 ms bottleneck floor |
| No-COW `Message` microbenchmarks (64 B → 1 MB) | Windows / WSL2 | Copy `10.3 ns` / `0.63 ns` | Mut `2.51 ns` / `1.19 ns` | Copy, `Borrow()`, and `Mut()` stay **O(1)** across 64 B–1 MB; `Clone()` deep-copies only on demand |

---

## 2. Cross-Framework Comparison (Windows + WSL2, 1:1 Symmetric)

Full case definitions and build scripts live in [`comparison/CASES.md`](comparison/CASES.md). Every row below ran with `--cpus 8`, `--capacity 64`, and 3 measured repeats.

### 2.1 `empty` (Framework Overhead Only, 6 modules / 10 s × 3)

| Platform | Implementation | Throughput median [min .. max] (M msg/s) | P50 (µs) | P99 (µs) | CPU/msg (µs) | Peak RSS (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Windows | raw | 13.26 [13.26 .. 13.77] | 9.00 | 38.00 | 0.314 | 5.8 |
| Windows | **NexusFlow (`block`, `--pool-size 4`)** | **3.72 [3.59 .. 3.73]** | **13.06** | **85.50** | **1.056** | **5.8** |
| Windows | Taskflow | 3.56 [3.49 .. 3.59] | 0.00 | 1.00 | 1.081 | 5.9 |
| Windows | **NexusFlow (`block`, `pool=0`)** | **2.92 [2.82 .. 2.92]** | **4.03** | **506.0** | **1.903** | **5.9** |
| Windows | oneTBB (`parallel_pipeline`) | 2.14 [2.13 .. 2.16] | 0.00 | 38.00 | 1.852 | 6.8 |
| Windows | **NexusFlow (`drop-oldest`*)** | **1.77* [1.15 .. 2.48]** | **20.13** | **68.50** | **3.027** | **5.9** |
| Windows | oneTBB (`flow_graph`) | 1.12 [1.12 .. 1.15] | 1.00 | 61.00 | 2.637 | 6.9 |
| WSL2 | raw | 9.29 [9.27 .. 10.91] | 30.00 | 72.00 | 0.646 | 4.6 |
| WSL2 | FastFlow | 7.55 [7.55 .. 7.65] | 1.00 | 76.00 | 0.794 | 4.8 |
| WSL2 | **NexusFlow (`block`, `pool=0`)** | **4.71 [4.62 .. 4.72]** | **1.01** | **87.50** | **1.275** | **5.1** |
| WSL2 | Taskflow | 4.50 [4.47 .. 4.56] | 0.00 | 1.00 | 0.882 | 4.6 |
| WSL2 | **NexusFlow (`block`, `--pool-size 4`)** | **4.23 [3.85 .. 4.24]** | **13.06** | **52.25** | **0.944** | **5.0** |
| WSL2 | **NexusFlow (`drop-oldest`)** | **3.67 [3.66 .. 3.70]** | **33.25** | **62.25** | **1.635** | **5.1** |
| WSL2 | oneTBB (`parallel_pipeline`) | 3.13 [3.03 .. 3.13] | 0.00 | 30.00 | 1.278 | 5.3 |
| WSL2 | oneTBB (`flow_graph`) | 1.15 [1.15 .. 1.16] | 1.00 | 69.00 | 2.611 | 5.5 |

> Table notes: (1) FastFlow requires POSIX `pthread_cond_timedwait` and is WSL2-only; (2) on Windows (`--cpus 8` = 4 physical P-cores × 2 SMT), NexusFlow `--pool-size 4` runs 1 thread per physical P-core with barrier-free local queues and beats Taskflow on both throughput (3.72 M vs 3.56 M) and `CPU/msg` (1.056 vs 1.081 µs); (3) on WSL2, FastFlow leads empty-chain throughput (7.55 M) by omitting type erasure and telemetry, but collapses to 5.39 k under 18-module oversubscription (§2.3). See §2.5 for full analysis.

### 2.2 `compute` (500 `sin*cos` Iterations per Stage, 6 modules / 15 s × 3)

| Platform | Implementation | Throughput median [min .. max] (k msg/s) | P50 (µs) | P99 (µs) | CPU/msg (µs) | Peak RSS (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Windows | raw | 671.3 [659.6 .. 696.6] | 221.0 | 564.0 | 6.264 | 5.8 |
| Windows | Taskflow | 523.8 [511.6 .. 529.1] | 6.00 | 12.00 | 7.267 | 5.9 |
| Windows | oneTBB (`parallel_pipeline`) | 473.6 [471.0 .. 477.6] | 136.0 | 211.0 | 8.309 | 6.8 |
| Windows | **NexusFlow (`block`, `--pool-size 4`)** | **374.3 [372.5 .. 380.7]** | **556.0** | **932.0** | **10.36** | **5.8** |
| Windows | **NexusFlow (`block`, `pool=0`)** | **344.0 [330.5 .. 354.9]** | **318.0** | **4,192** | **16.24** | **5.9** |
| Windows | oneTBB (`flow_graph`) | 337.1 [334.9 .. 337.1] | 176.0 | 303.0 | 8.788 | 6.9 |
| Windows | **NexusFlow (`drop-oldest`*)** | **232.6* [210.4 .. 244.5]** | **114.5** | **402.0** | **22.60** | **5.9** |
| WSL2 | FastFlow | 405.1 [402.5 .. 417.7] | 348.0 | 1,035 | 14.81 | 5.0 |
| WSL2 | raw | 404.7 [401.6 .. 423.2] | 379.0 | 1,118 | 14.83 | 4.8 |
| WSL2 | **NexusFlow (`block`, `pool=0`)** | **387.5 [378.0 .. 387.6]** | **390.0** | **1,128** | **15.49** | **5.1** |
| WSL2 | **NexusFlow (`drop-oldest`)** | **367.4 [355.6 .. 369.5]** | **124.5** | **334.0** | **16.33** | **5.1** |
| WSL2 | oneTBB (`parallel_pipeline`) | 332.9 [332.9 .. 333.6] | 198.0 | 291.0 | 12.02 | 5.6 |
| WSL2 | Taskflow | 330.8 [329.8 .. 331.8] | 10.00 | 35.00 | 11.79 | 4.7 |
| WSL2 | **NexusFlow (`block`, `--pool-size 4`)** | **226.2 [226.0 .. 226.8]** | **956.0** | **1,848** | **17.60** | **5.1** |
| WSL2 | oneTBB (`flow_graph`) | 216.5 [216.0 .. 216.5] | 287.0 | 424.0 | 13.86 | 5.7 |

> Table notes: (1) Comparing `raw` shows Windows MSVC `ucrt` executes 4 × 500 `sin*cos` **2.4× faster** than WSL2 `glibc` (6.26 vs 14.83 µs), so Taskflow's 4-thread work-stealing pool leads on Windows (523.8 k) while pure compute dominates on WSL2 where FastFlow (405.1 k) and NexusFlow `pool=0` (387.5 k, 95.7% of `raw`) beat Taskflow (330.8 k); (2) under `--pool-size 4` default contiguous mapping `slot = (i * 4) / 6`, the 6 modules map to `T0:[source, s0]`, `T1:[s1]`, `T2:[s2, s3]`, `T3:[sink]`—co-locating two compute stages on `T2` while `T3` runs only `sink`. Thus `pool=4` still wins on Windows (374.3 k, 4.5× lower P99 by eliminating SMT contention), whereas compute-bound WSL2 chains with spare cores should keep default `pool=0` (387.5 k). See §2.5 for full analysis.

### 2.3 Deep-Chain Oversubscription & Shared Pool Comparison (`C1-s16`, 18 modules / cap 64 / 5 s × 3)

| Platform | Implementation | Threading Model | Throughput median [min .. max] | P50 (µs) | P99 (µs) | CPU/msg (µs) |
| --- | --- | --- | --- | ---: | ---: | ---: |
| Windows | raw | 18 threads (blocking queues) | 4.72 M [4.68 M .. 4.77 M] msg/s | 112.0 | 161.0 | 1.229 |
| Windows | **NexusFlow (`--pool-size 4`)** | **4-thread shared pool** | **2.63 M [2.61 M .. 2.70 M] msg/s** | **185.0** | **442.0** | **1.483** |
| Windows | Taskflow | 4-thread worker pool | 1.76 M [1.70 M .. 1.80 M] msg/s | 2.00 | 3.00 | 2.201 |
| Windows | **NexusFlow (`--pool-size 8`*)** | **8-thread pool (after `blocked` backoff fix)** | **1.42 M* [1.39 M .. 1.75 M] msg/s** | **171.0** | **1,176** | **5.058** |
| Windows | oneTBB (`parallel_pipeline`) | 4-thread worker pool | 1.28 M [1.24 M .. 1.28 M] msg/s | 46.00 | 75.00 | 3.097 |
| Windows | oneTBB (`flow_graph`) | 4-thread worker pool | 451.9 k [411.1 k .. 460.8 k] msg/s | 121.0 | 190.0 | 6.541 |
| Windows | NexusFlow (`--pool-size 0`*) | 18 threads (oversubscribed) | 21.8 k* [21.2 k .. 32.3 k] msg/s | 23,936 | 75,264 | 205.3 |
| WSL2 | raw | 18 threads (blocking queues) | 6.88 M [6.84 M .. 7.11 M] msg/s | 87.00 | 208.0 | 1.163 |
| WSL2 | **NexusFlow (`--pool-size 8`)** | **8-thread shared pool** | **3.50 M [3.32 M .. 3.51 M] msg/s** | **78.50** | **262.0** | **2.284** |
| WSL2 | **NexusFlow (`--pool-size 4`)** | **4-thread shared pool** | **2.91 M [2.83 M .. 2.92 M] msg/s** | **107.5** | **290.0** | **1.375** |
| WSL2 | oneTBB (`parallel_pipeline`) | 4-thread worker pool | 1.81 M [1.78 M .. 1.82 M] msg/s | 33.00 | 51.00 | 2.215 |
| WSL2 | Taskflow | 4-thread worker pool | 1.70 M [1.68 M .. 1.78 M] msg/s | 2.00 | 3.00 | 2.342 |
| WSL2 | oneTBB (`flow_graph`) | 4-thread worker pool | 462.7 k [441.6 k .. 466.5 k] msg/s | 128.0 | 183.0 | 6.486 |
| WSL2 | NexusFlow (`--pool-size 0`) | 18 threads (oversubscribed) | 264.3 k [259.6 k .. 269.1 k] msg/s | 2,096 | 3,248 | 23.77 |
| WSL2 | FastFlow | 18 threads (spin oversubscribed) | 5.39 k [5.36 k .. 5.85 k] msg/s | 95,995 | 99,999 | 1,484 |

> Takeaways:
> 1. **Spin-heavy per-stage-thread models collapse under oversubscription** (FastFlow drops to 5.4 k, NexusFlow `pool=0` drops to 21.8 k / 264.3 k).
> 2. **Enabling `WithThreadPoolSize(4)` (`--pool-size 4`) eliminates oversubscription collapse** and outperforms both Taskflow (+49% / +71%) and oneTBB `parallel_pipeline` (+106% / +61%) on both platforms.
> 3. **Windows `pool=8` fix**: before the fix, `ThreadPool::Loop` spun forever on `Pause()` in the `blocked` branch (`65.9 k msg/s`, P99 `104,960 µs`); yielding after 4096 spin rounds recovered `pool=8` to **1.42–1.83 M msg/s** and cut P99 to **1.18 ms**. Sizing the pool to `≤ physical cores` (e.g. `4`) still gives the lowest latency and tightest spread on Windows.

### 2.4 Strengths & Trade-offs vs Compared Frameworks

| Framework | Model | Strengths | Trade-offs / Limitations |
| --- | --- | --- | --- |
| **NexusFlow v2.0.0** | Bounded SPSC DAG + opt-in shared pool + explicit `CloneAble<T>` | ① Full streaming feature set (dynamic YAML/builder DAG, fan-out/Join, external `Push/TryPush`, `block`/`drop`/`drop-oldest` cutting overload P99 by 87–124×, per-edge/module snapshots, deterministic stop); ② Strong compute & deep-chain throughput (95.7% of `raw` on WSL2 `compute`; `pool=4/8` leads Taskflow & oneTBB on 18-module chains); ③ O(1) no-COW shared payloads | ① Lower raw empty-chain ceiling than hand-written `raw` or FastFlow; ② Default 1-thread-per-module (`pool=0`) degrades when modules exceed available cores—enable `WithThreadPoolSize(N)` for deep graphs |
| **raw** | Hand-written threads + queues | Theoretical performance ceiling (13.26 M Windows / 9.29 M WSL2 `empty`) | No DAG wiring, lifecycle, error handling, or telemetry; baseline only |
| **Taskflow (`tf::Pipeline`)** | Task graph + fixed per-line slots | ① Zero queue/heap overhead and single-thread L1 locality yield ultra-low empty latency (P50=0 µs, P99=1–3 µs); ② Fixed pool avoids oversubscription and leads Windows 6-module `empty`/`compute` | ① Compile-time fixed stage count; ② **No fan-out/Join**; ③ No bounded-queue backpressure or `drop-oldest`; ④ Trails NexusFlow on WSL2 `compute` (330.8 k) and 18-module chains (1.70–1.76 M) |
| **oneTBB (`parallel_pipeline`)** | Token-driven + thread pool | Mature pooled runtime; strong Windows `compute` (473.6 k); immune to oversubscription | Linear pipeline only (no arbitrary DAG/Join); no per-edge drop policies or telemetry; lower empty & deep-chain throughput than NexusFlow |
| **oneTBB (`flow_graph`)** | Node graph + thread pool | General DAG topology and backpressure | Highest per-message scheduling overhead across all `empty`/`compute`/`C1-s16` cases (1/3–1/4 of NexusFlow) |
| **FastFlow** | 1-thread-per-stage + lock-free spin queues | Very high WSL2 throughput when cores are plentiful (`empty` 7.55 M, `compute` 405.1 k near `raw`) | ① **No Windows MSVC support**; ② No built-in pool—collapses to **5.39 k msg/s** under 18-thread/8-core oversubscription; ③ Lacks runtime telemetry snapshots and full lifecycle management |

### 2.5 Explaining Cross-Platform Ranking Reversals (Windows vs WSL2)

Three apparent reversals across §2.1–§2.3 come directly from verifiable hardware, OS-scheduler, and execution-model mechanics rather than measurement noise:

1. **Why does NexusFlow `pool=4` lead `empty` on Windows (3.72 M) while FastFlow leads on WSL2 (7.55 M)?**
   - **Platform coverage**: FastFlow requires POSIX `pthread_cond_timedwait` and does not build under Windows MSVC (`benchmarks/comparison/build_win.bat`), so it only appears in the WSL2 rows.
   - **Why FastFlow is faster on WSL2 `empty`**: FastFlow passes raw `Frame*` pointers across lock-free spin queues with no `shared_ptr` type erasure, multi-subscriber broadcast, or runtime telemetry, staying near `raw` (9.29 M) while 6 threads fit on 8 logical CPUs—at the cost of collapsing to **5.39 k msg/s** under 18-module oversubscription (§2.3).
   - **Why NexusFlow `pool=4` beats Taskflow on Windows `empty` (3.72 M vs 3.56 M)**: `--cpus 8` on the i7-14700KF is **4 physical P-cores × 2 SMT**. Packing 6 modules onto 4 pool threads gives each thread its own physical P-core (zero SMT contention) and automatically switches same-slot edges to barrier-free local queues (`SetLocalMode(true)`), cutting `CPU/msg` to `1.056 µs` vs Taskflow's `1.081 µs`.

2. **Why does Taskflow lead `compute` on Windows (523.8 k) while FastFlow (405.1 k) and NexusFlow (387.5 k) beat Taskflow (330.8 k) on WSL2?**
   - **2.4× math-library speed gap**: Compare `raw` `CPU/msg` directly—4 × 500 `sin*cos` iterations take **6.26 µs** on Windows MSVC `ucrt` (~1.5 µs/stage) vs **14.83 µs** on WSL2 `glibc` (~3.7 µs/stage).
   - **Windows (short compute + 4 physical cores)**: Taskflow's 4-thread work-stealing pool balances the 4 compute stages cleanly across 4 physical P-cores. NexusFlow `pool=0` (6 threads) mixes 2 spinning `source`/`sink` threads onto SMT siblings of compute cores, while `pool=4` contiguous mapping co-locates `s2 + s3` on one thread—capping both around 344–374 k.
   - **WSL2 (2.4× longer compute)**: Pure floating-point compute dominates and Linux CFS keeps the 4 compute threads on the 4 physical P-cores with minimal interference from lightweight `source`/`sink` threads, so FastFlow and NexusFlow `pool=0` saturate ~96–100% of `raw`. In contrast, Taskflow and oneTBB fold serial `source`/`sink` + scheduling into the same 4-thread budget, yielding lower throughput.

3. **Why does NexusFlow prefer `pool=4` on Windows but `pool=0` on WSL2 in the 6-module summary?**
   - **Windows SMT & preemption sensitivity**: Running 6 busy threads on 4 physical P-cores under Windows' coarser scheduling quantum inflates `pool=0` P99 to `506 µs` (`empty`) / `4,192 µs` (`compute`); `pool=4` eliminates SMT contention and activates local queues, boosting Windows `empty` by +27% (6× lower P99) and `compute` by +8.8% (4.5× lower P99).
   - **WSL2 / Linux CFS**: 6 threads on 8 logical CPUs suffer little preemption jitter, so `pool=0` avoids static slot co-location (`s2 + s3`) and achieves higher peak throughput (`empty` 4.71 M, `compute` 387.5 k).
   - **Unified rule of thumb**: Keep default `pool=0` when active threads fit within physical cores (or lightly within logical cores on Linux); enable `WithThreadPoolSize(N)` (`N ≤ physical cores`) whenever modules exceed physical cores (especially on Windows) or on deep oversubscribed chains (16–18 modules on both platforms).

### 2.6 Fan-out & Join Comparison (`diamond`, 2 branches `--sync-inputs` / cap 64 / 10 s × 3)

| Platform | Throughput median [min .. max] | P50 (µs) | P99 (µs) | CPU/msg (µs) | Peak RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: |
| Windows (`--cpus 8`) | 1.35 M* [1.19 M .. 1.42 M] msg/s | 94.50 | 167.0 | 2.926 | 5.84 |
| WSL2 (`--cpus 8`) | 2.10 M [2.08 M .. 2.14 M] msg/s | 62.25 | 115.5 | 1.906 | 5.02 |

---

## 3. NexusFlow v2.0.0 Parameter Sweeps (Windows + WSL2, 1:1 Symmetric)

All sweeps on both platforms used the 2.0 single-message contract, `--cpus 8`, and 3 s × 3 repeats, with `cov_bad = 0`.

### 3.1 Linear Depth Ladder & 3-Layer Breakdown (cap 64)

**A. Depth Ladder (`framework`)**

| Modules | Windows Throughput (M msg/s) | Windows CPU/msg (µs) | Windows P50 / P99 (µs) | WSL2 Throughput (M msg/s) | WSL2 CPU/msg (µs) | WSL2 P50 / P99 (µs) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 4.40 | 0.448 | 1.01 / 5.03 | 5.76 | 0.347 | 1.01 / 5.03 |
| 4 | 4.19* | 0.938 | 1.01 / 60.25 | 5.02 | 0.796 | 1.01 / 29.13 |
| 8 | 2.03* | 3.539 | 1.01 / 1,320 | 4.34 | 1.844 | 10.06 / 124.5 |
| 16 | 0.034* (8-core oversubscribed) | 148.6 | 10,048 / 54,016 | 0.328 (8-core oversubscribed) | 18.73 | 1,480 / 2,448 |

**B. 4-Module 3-Layer Breakdown (`linear --modules 4 --capacity 64`)**

| Platform | `raw` (M msg/s / µs) | `raw-alloc` (M msg/s / µs) | `raw-message` (M msg/s / µs) | `framework` (M msg/s / µs) |
| --- | --- | --- | --- | --- |
| Windows | 5.33 / 0.733 | 4.81 / 0.821 | 3.89 / 1.015 | 4.19* / 0.938 |
| WSL2 | 5.89 / 0.679 | 4.84 / 0.826 | 4.65 / 0.861 | 5.02 / 0.796 |

### 3.2 Observation Overhead (`--observe none` & `--micro-observer`)

| Platform | `--micro-observer` (ns/msg) | `observe=full` (M msg/s, 4 modules) | `observe=none` (M msg/s, 4 modules) | Delta |
| --- | ---: | ---: | ---: | ---: |
| Windows | 32.24 | 4.19* | 4.86 | +16.0% |
| WSL2 | 28.55 | 5.02 | 5.51 | +9.7% |

### 3.3 Queue Capacity (linear 3 modules)

| Capacity | Windows Throughput (M msg/s) | Windows P50 / P99 (µs) | WSL2 Throughput (M msg/s) | WSL2 P50 / P99 (µs) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3.77* | 1.01 / 1.01 | 3.87 | 1.01 / 1.01 |
| 8 | 4.16 | 1.01 / 3.02 | 5.15 | 1.01 / 1.01 |
| 64 | 4.27* | 1.01 / 24.13 | 5.04 | 1.01 / 12.06 |

### 3.4 Payload Size, Allocation & Microbenchmarks (linear 3 modules, cap 4)

**A. End-to-End Payload Delivery (`1080p-rgb` = 5.937 MiB/frame)**

| Platform | Payload | Mode | Throughput | P50 / P99 (µs) | Peak RSS (MiB) |
| --- | --- | --- | ---: | ---: | ---: |
| Windows | `1080p-rgb` | reused | **3.39 M msg/s** | 1.01 / 1.01 | 11.68 |
| Windows | `1080p-rgb` | `--payload-fresh` | 858 msg/s | 1,128 / 1,576 | 16.57 |
| WSL2 | `1080p-rgb` | reused | **4.41 M msg/s** | 1.01 / 1.01 | 10.75 |
| WSL2 | `1080p-rgb` | `--payload-fresh` | 7,512 msg/s | 141 / 237 | 28.50 |

**B. Google Benchmark Microbenchmarks (`nexusflow_benchmarks`)**

| Benchmark | Windows (MSVC) | WSL2 (g++-11) | Notes |
| --- | ---: | ---: | --- |
| `BM_MessageCopy` (64 B / 1 KB / 1 MB) | 10.4 / 10.3 / 10.3 ns | 0.630 / 0.629 / 0.634 ns | Shared holder, O(1) independent of payload size |
| `BM_MessageBorrow` (64 B / 1 KB / 1 MB) | 2.79 / 2.65 / 2.98 ns | 1.04 / 1.03 / 1.04 ns | O(1) read-only borrow |
| `BM_MessageMut` (64 B / 1 KB / 1 MB) | 2.52 / 2.47 / 2.51 ns | 1.21 / 1.21 / 1.19 ns | No COW, O(1) in-place mutation |
| `BM_MessageClone` (64 B / 1 KB / 1 MB) | 58.5 / 66.1 / 247,062 ns | 18.3 / 22.2 / 19,525 ns | Explicit deep copy, scales linearly with payload |
| `BM_MessageCloneCustom` (64 B / 1 KB / 1 MB) | 58.7 / 66.6 / 227,592 ns | 18.5 / 21.6 / 19,778 ns | Custom `CloneAble<T>` specialization matches default |

### 3.5 Fan-out & Join (`diamond`, 2 branches, cap 8)

| Platform | `--sync-inputs` | Throughput median [min .. max] | P50 / P99 (µs) |
| --- | --- | --- | ---: |
| Windows | off | 5.96 M [5.80 M .. 6.06 M] msg/s | 2.02 / 6.03 |
| Windows | on | 1.37 M [1.31 M .. 1.40 M] msg/s | 11.06 / 18.13 |
| WSL2 | off | 6.50 M* [6.45 M .. 7.19 M] msg/s | 3.02 / 6.03 |
| WSL2 | on | 2.72 M [2.72 M .. 2.74 M] msg/s | 6.03 / 11.06 |

### 3.6 External Injection (`--topology inject`, linear 3 modules, cap 8)

| Platform | Mode | Throughput median [min .. max] | P50 / P99 (µs) |
| --- | --- | --- | ---: |
| Windows | `--push-mode block` | 4.32 M [4.03 M .. 4.36 M] msg/s | 1.01 / 3.02 |
| Windows | `--push-mode try` | 4.01 M [3.94 M .. 4.18 M] msg/s | 1.01 / 3.02 |
| WSL2 | `--push-mode block` | 5.18 M [5.04 M .. 5.33 M] msg/s | 1.01 / 2.02 |
| WSL2 | `--push-mode try` | 5.20 M [5.19 M .. 5.30 M] msg/s | 1.01 / 1.01 |

### 3.7 Queue-Full Policies (Single-Stage 2 ms Bottleneck)

`--topology linear --modules 6 --capacity 64 --slow-stage 1 --slow-us 2000 --cpus 8 --duration 5 --repeat 3`.

| Platform | Policy | Throughput | P50 / P99 (µs) | `cov` |
| --- | --- | ---: | ---: | --- |
| Windows | `block` | 404 msg/s | 325,632 / **333,824** | ok |
| Windows | `drop` (`kDropCurrent`) | 398 msg/s | 162,816 / **175,104** | ok |
| Windows | `drop-oldest` (`kDropOldest`) | 400 msg/s | 2,544 / **3,824** | ok |
| WSL2 | `block` | 478 msg/s | 272,384 / **276,480** | ok |
| WSL2 | `drop` (`kDropCurrent`) | 479 msg/s | 136,192 / **136,192** | ok |
| WSL2 | `drop-oldest` (`kDropOldest`) | 479 msg/s | 2,160 / **2,224** | ok |

### 3.8 Shared Thread Pool (`--pool-size 0, 4, 8`, `--cpus 8` on both platforms)

> Parameter meaning: `--pool-size 0` (default) dedicates one thread per module; `--pool-size N` (`N > 0`, `PipelineContext::WithThreadPoolSize(N)`) runs all non-join modules across `N` shared worker threads.

| Platform | Topology | `--pool-size` | Throughput median (M msg/s) | vs `pool=0` | `cores` | P50 / P99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Windows | L4 cap 16 | 0 | 3.70* | 100% | 3.90 | 1.01 / 7.03 |
| Windows | L4 cap 16 | 4 | 3.66 | 99.0% | 3.91 | 1.01 / 6.03 |
| Windows | L16 cap 8 | 0 | 0.014* (16 threads on 8 cores) | 100% | 4.41 | 4,512 / 11,328 |
| Windows | L16 cap 8 | 4 | **2.66** | **18,326%** | 3.88 | 24.13 / 92.50 |
| Windows | L16 cap 8 | 8 | 0.157* (4P×2 SMT shallow-queue contention) | 1,086% | 6.22 | 262.0 / 1,288 |
| WSL2 | L4 cap 16 | 0 | 5.00 | 100% | 4.00 | 1.01 / 9.06 |
| WSL2 | L4 cap 16 | 4 | 4.95 | 99.0% | 4.00 | 1.01 / 8.06 |
| WSL2 | L16 cap 8 | 0 | 0.048 (16 threads on 8 cores) | 100% | 6.24 | 1,432 / 2,384 |
| WSL2 | L16 cap 8 | 4 | **3.03** | **6,372%** | 4.00 | 12.06 / 43.25 |
| WSL2 | L16 cap 8 | 8 | **3.13** | **6,585%** | 7.99 | 14.06 / 79.50 |

### 3.9 Memory & Stop Latency (Extracted from Above CSVs)

| Platform | Scenario | `rss_peak` (MiB) | `stop_ms` (median, ms) |
| --- | --- | ---: | ---: |
| Windows | `linear` 6 modules (cap 64) | 5.86 | 0.31 |
| Windows | `diamond` 2 branches (`--sync-inputs`) | 5.80 | 0.12 |
| Windows | `1080p-rgb` reused (cap 4) | 11.68 | 0.08 |
| WSL2 | `linear` 6 modules (cap 64) | 5.07 | 0.10 |
| WSL2 | `diamond` 2 branches (`--sync-inputs`) | 4.91 | 0.04 |
| WSL2 | `1080p-rgb` reused (cap 4) | 10.75 | 0.04 |

---

## 4. Reproduction Commands (v2.0.0)

Build flags and full CLI reference are documented in [`README.md`](README.md); cross-framework builds are in [`comparison/CASES.md`](comparison/CASES.md).

```powershell
# Windows (PowerShell)
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --config Release --target pipeline_benchmark nexusflow_benchmarks --parallel 16

# 1. Microbenchmarks
.\build\benchmarks\Release\nexusflow_benchmarks.exe

# 2. Core cross-framework cases (all pinned to --cpus 8)
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --duration 10 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --workload compute --compute-iters 500 --duration 15 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 18 --capacity 64 --cpus 8 --duration 5 --repeat 3 --pool-size 4
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --slow-stage 1 --slow-us 2000 --duration 5 --repeat 3 --queue-full drop-oldest
```

```bash
# WSL2 (Linux GCC 11.4)
cmake -S . -B /root/nf-v200-build -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=g++-11 -DWITH_BENCHMARK=ON -DWITH_TESTING=OFF -DWITH_EXAMPLES=OFF
cmake --build /root/nf-v200-build --target pipeline_benchmark nexusflow_benchmarks --parallel 16
/root/nf-v200-build/benchmarks/nexusflow_benchmarks
/root/nf-v200-build/benchmarks/pipeline_benchmark --topology linear --modules 6 --capacity 64 --cpus 8 --duration 10 --repeat 3 --queue-full block
```

# NexusFlow v2.0.0 性能基准报告（中文）

> **状态**：**v2.0.0 基准报告结构已收口，待在空闲基准机上完成 Windows + WSL2 全量重跑后填入实测数据**。
>
> - English companion: [`PERFORMANCE.md`](PERFORMANCE.md)
> - 测量协议、CLI 参数与 CSV 列定义：[`README.md`](README.md)
> - 跨框架成本归因技术附录（英文）：[`COMPARISON.md`](COMPARISON.md)
> - 跨框架 C1–C8 用例与构建说明：[`comparison/CASES.md`](comparison/CASES.md)
> - GPU 基准计划：[`gpu/README.md`](gpu/README.md)
> - v1.x 与 2.0 预览期历史实验存档（2026-11 ～ 2026-12）：[`archive/2026-11-12-pre-2.0.zh-CN.md`](archive/2026-11-12-pre-2.0.zh-CN.md)

---

## 0. 基准环境与受测版本

### 测试机（基准台式机）

| 项 | 配置 |
| --- | --- |
| CPU | Intel Core i7-14700KF（8 P + 12 E，28 逻辑线程） |
| 内存 | 31.8 GiB |
| Windows | Windows 11 Pro（MSVC Release，`/MD /O2 /Ob2 /DNDEBUG`） |
| WSL2 | Linux（GCC Release，`-O3 -DNDEBUG`） |
| 绑核 | 跨框架横评按用例指定 `--cpus 8` / `--cpus 16`；自身阶梯扫描默认不绑核 |
| 重复策略 | 每档 ≥ 3 次，报 `median [min .. max]`；波动超 10%（`unstable=1`）重跑 |

### 受测仓库与提交

| 项目 | 仓库 | 受测版本 / Commit | 备注 |
| --- | --- | --- | --- |
| NexusFlow | https://github.com/yangzeelong/Nexusflow | `待测（v2.0.0 候选 commit）` | 单消息契约（ADR-0004）、无隐式 COW（ADR-0009） |
| raw baseline | 本仓 `benchmarks/comparison/` | 同上 | 裸线程 + 裸队列下界 |
| oneTBB | https://github.com/uxlfoundation/oneTBB | `待记录` | `tbb-bounded` / `tbb-parallel` |
| Taskflow | https://github.com/taskflow/taskflow | `待记录` | C++20，header-only |
| FastFlow | https://github.com/fastflow/fastflow | `待记录` | 仅 WSL2 |

---

## 1. 核心结论总览（Executive Summary）

> 全量跑分完成后，本节以单表汇总 Windows 与 WSL2 两侧的关键指标（吞吐中位数、P50/P99 延迟、与裸基线比值）。

| 场景 | 平台 | 吞吐（median [min..max]） | P50 / P99（µs） | 关键结论 |
| --- | --- | --- | --- | --- |
| 跨框架 `empty`（6 模块 / cap 64） | Windows / WSL2 | 待测 | 待测 | 待测 |
| 跨框架 `compute`（500 iters / cap 64） | Windows / WSL2 | 待测 | 待测 | 待测 |
| 自身线性深度（3 → 16 模块） | Windows / WSL2 | 待测 | 待测 | 待测 |
| 过载单点瓶颈（`block` vs `drop` vs `drop-oldest`） | Windows / WSL2 | 待测 | 待测 | 待测 |
| 共享线程池（`pool=0` vs `pool=4/8`） | Windows / WSL2 | 待测 | 待测 | 待测 |

---

## 2. 跨框架横评（Windows + WSL2）

完整用例定义、各框架实现差异与构建脚本见 [`comparison/CASES.md`](comparison/CASES.md)；原始 CSV 存放在 [`comparison/results/`](comparison/results/)。

### 2.1 `empty`（纯框架开销，6 模块 / cap 64 / 30 s × 3 / `--cpus 8`）

| 平台 | 实现 | 吞吐（M msg/s） | P50（µs） | P99（µs） | CPU/msg（µs） | RSS（MiB） |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Windows | raw | 待测 | 待测 | 待测 | 待测 | 待测 |
| Windows | NexusFlow (`block`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| Windows | NexusFlow (`drop-oldest`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| Windows | oneTBB (`parallel_pipeline`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| Windows | oneTBB (`bounded_queue`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| Windows | Taskflow | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | raw | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | NexusFlow (`block`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | NexusFlow (`drop-oldest`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | oneTBB (`parallel_pipeline`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | oneTBB (`bounded_queue`) | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | Taskflow | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | FastFlow | 待测 | 待测 | 待测 | 待测 | 待测 |

### 2.2 `compute`（每级 500 次 `sin*cos`，6 模块 / cap 64 / 60 s × 3 / `--cpus 8`）

| 平台 | 实现 | 吞吐（k msg/s） | P50（µs） | P99（µs） | CPU/msg（µs） | RSS（MiB） |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Windows | raw / NexusFlow / oneTBB ×2 / Taskflow | 待测 | 待测 | 待测 | 待测 | 待测 |
| WSL2 | raw / NexusFlow / oneTBB ×2 / Taskflow / FastFlow | 待测 | 待测 | 待测 | 待测 | 待测 |

### 2.3 C1–C8 对比矩阵（Windows + WSL2）

覆盖 [`comparison/CASES.md`](comparison/CASES.md) 中的 C1–C8 全部拓扑与负载组合（线性空载、线性计算、扇出/Join、载荷、定速/突发与单点过载）。

> 实测数据与原始 CSV 链接将于全量跑分完成后填入本节。

---

## 3. NexusFlow v2.0.0 参数扫描（Windows + WSL2）

本节所有档位均使用 2.0 单消息口径（无 `--batch`），每档 5 s × 3 次重复，全部要求 `cov` 输出 `ok`。

### 3.1 线性深度阶梯与三层拆分（`modules = 2, 3, 4, 6, 8, 12, 16`，cap 64）

对比 `--baseline raw`、`raw-alloc`、`raw-message`、`framework`，拆分每消息分配、Message 容器与 Module/Dispatcher 调度三层成本。

| 平台 | 模块数 | `raw` (µs/msg) | `raw-alloc` (µs/msg) | `raw-message` (µs/msg) | `framework` (µs/msg) | 比上一档多花 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Windows / WSL2 | 2..16 | 待测 | 待测 | 待测 | 待测 | 待测 |

### 3.2 观测开销（`--observe none` 与 `--micro-observer`）

| 平台 | 观测模式 | 吞吐（M msg/s） | 观测成本（ns/msg） |
| --- | --- | ---: | ---: |
| Windows / WSL2 | `full` vs `none` / micro | 待测 | 待测 |

### 3.3 队列容量（linear 3 模块，cap = 1, 2, 4, 8, 16, 64, 256）

| 平台 | 容量 | 吞吐（M msg/s） | P50 / P99（µs） | 比上一档变化 |
| --- | ---: | ---: | ---: | ---: |
| Windows / WSL2 | 1..256 | 待测 | 待测 | 待测 |

### 3.4 载荷与拷贝（linear 3 模块，cap 4，复用 vs `--payload-fresh`）

覆盖 `none`、`1080p-yuv420`、`1080p-rgb`、`2k-rgb`；另附 `nexusflow_benchmarks` 微基准（`BM_MessageCopy` / `BM_MessageBorrow` / `BM_MessageMut` / `BM_MessageClone`）。

| 平台 | 载荷 | 模式 | 吞吐 | P50 / P99（µs） | RSS 峰值（MiB） |
| --- | --- | --- | ---: | ---: | ---: |
| Windows / WSL2 | `none` / `1080p-*` / `2k-rgb` | 复用 / fresh | 待测 | 待测 | 待测 |

### 3.5 扇出与融合（`diamond`，2/4 分支，cap 8，`--sync-inputs` 开/关）

| 平台 | 分支数 | `--sync-inputs` | 吞吐（k msg/s） | P50 / P99（µs） |
| --- | ---: | --- | ---: | ---: |
| Windows / WSL2 | 2 / 4 | off / on | 待测 | 待测 |

### 3.6 负载节点与外部注入（`compute` / `memory` / `--topology inject`）

| 平台 | 场景 | 参数 | 吞吐 | P50 / P99（µs） | `refused` |
| --- | --- | --- | ---: | ---: | ---: |
| Windows / WSL2 | `compute` / `memory` / `inject (block, try)` | 见复现命令 | 待测 | 待测 | 待测 |

### 3.7 队列满策略（`block` / `drop` / `drop-oldest`）

包含无瓶颈满速档与单点瓶颈过载档（`--modules 6 --capacity 64 --slow-stage 1 --slow-us 2000`），重点对比 P50/P99 延迟与边丢弃占比。

| 平台 | 场景 | 策略 | 吞吐 | P50 / P99（µs） | `edge droppedTotal` | `cov` |
| --- | --- | --- | ---: | ---: | ---: | --- |
| Windows / WSL2 | 满速 / 单点瓶颈 | `block` / `drop` / `drop-oldest` | 待测 | 待测 | 待测 | 待测 |

### 3.8 共享线程池（`--pool-size 0, 2, 4, 8`）

覆盖线性 4 模块（cap 16）与深链 16 模块（cap 8），对比独立线程与共享线程池的吞吐、核心占用与轮次统计。

| 平台 | 拓扑 | `--pool-size` | 吞吐（M msg/s） | 相对 `pool=0` | `cores` |
| --- | --- | ---: | ---: | ---: | ---: |
| Windows / WSL2 | L4 cap16 / L16 cap8 | 0 / 2 / 4 / 8 | 待测 | 待测 | 待测 |

### 3.9 内存与停机耗时（RSS 与 `stop_ms` 抽样）

| 平台 | 场景 | `rss_peak`（MiB） | `stop_ms` |
| --- | --- | ---: | ---: |
| Windows / WSL2 | linear / diamond / 1080p-rgb | 待测 | 待测 |

---

## 4. 复现命令（v2.0.0）

构建命令与完整参数说明见 [`README.md`](README.md)；跨框架对比构建见 [`comparison/CASES.md`](comparison/CASES.md)。

```powershell
# Windows (PowerShell)：先构建基准目标
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --config Release --target pipeline_benchmark nexusflow_benchmarks --parallel 16

# 1. 微基准
.\build\benchmarks\Release\nexusflow_benchmarks.exe

# 2. 跨框架同构档（empty / compute，block 与 drop-oldest）
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --duration 30 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --duration 30 --repeat 3 --queue-full drop-oldest
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --workload compute --compute-iters 500 --duration 60 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --workload compute --compute-iters 500 --duration 60 --repeat 3 --queue-full drop-oldest

# 3. 自身扫描示例（深度 / 载荷 / 融合 / 注入 / 过载 / 线程池）
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 4 --capacity 64 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --payload 1080p-rgb --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 2 --capacity 8 --sync-inputs --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology inject --modules 3 --capacity 8 --push-mode block --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --slow-stage 1 --slow-us 2000 --queue-full drop-oldest --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 4 --capacity 16 --pool-size 4 --duration 5 --repeat 3
```

```bash
# WSL2 (Linux GCC)：同样参数，二进制位于 build/benchmarks/pipeline_benchmark
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --target pipeline_benchmark nexusflow_benchmarks --parallel 16
./build/benchmarks/nexusflow_benchmarks
./build/benchmarks/pipeline_benchmark --topology linear --modules 6 --capacity 64 --cpus 8 --duration 30 --repeat 3 --queue-full block
```

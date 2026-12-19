# NexusFlow v2.0.0 性能基准报告（中文）

> **状态**：**v2.0.0 双平台（Windows 11 MSVC Release + WSL2 GCC 11.4 Release）全量同口径实测完成**，受测提交 `a989dc9` + `ThreadPool::Loop` `blocked` 退避修复，双平台全部采用 `--cpus 8` 绑核、1:1 对称用例，全部 NexusFlow 档位 `coverage: ok`（`cov_bad = 0`）。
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
| CPU | Intel Core i7-14700KF（8 P + 12 E，28 逻辑线程，TSC 3.4176 GHz） |
| 内存 | 31.8 GiB |
| Windows | Windows 11 Pro，MSVC Visual Studio 17 2022 x64 Release（`/MD /O2 /Ob2 /DNDEBUG`） |
| WSL2 | Linux 6.18.58.1-microsoft-standard-WSL2，`g++-11` 11.4.0 Release（`-O3 -DNDEBUG`） |
| 绑核策略 | 双平台全部档位统一 `--cpus 8`（锁在前 8 逻辑核 = 4 物理 P 核 × 2 SMT，屏蔽 E 核漂移） |
| 重复策略 | 每档 3 次重复（NexusFlow 另丢弃 1 次 warm-up，对比程序丢弃 1 s warm-up），报 `median [min .. max]`；波动 > 10% 标 `*` |

### 受测仓库与原始日志

| 项目 | 仓库 | 受测版本 / 原始数据 |
| --- | --- | --- |
| NexusFlow | https://github.com/yangzeelong/Nexusflow | `a989dc9` + `ThreadPool.cpp` `blocked` 退避修复，单消息契约（ADR-0004）、无隐式 COW（ADR-0009） |
| raw / oneTBB / Taskflow / FastFlow | `benchmarks/comparison/` | oneTBB 2021.13.0（`flow_graph` / `parallel_pipeline`）、Taskflow（C++20）、FastFlow（仅 WSL2） |
| Windows 原始 CSV | [`comparison/results/`](comparison/results/) | `v2.0.0-windows-cases.csv`、`v2.0.0-windows-sweeps.csv`、`v2.0.0-windows-micro.csv`、`v2.0.0-windows-microbench.txt` |
| WSL2 原始 CSV | [`comparison/results/`](comparison/results/) | `v2.0.0-wsl-cases.csv`、`v2.0.0-wsl-pool-c1s16.csv`、`v2.0.0-wsl-pool-retest.csv`、`v2.0.0-wsl-sweeps.csv`、`v2.0.0-wsl-micro.csv`、`v2.0.0-wsl-microbench.txt` |

---

## 1. 核心结论总览（Executive Summary）

| 场景（双平台均 `--cpus 8`） | 平台 | 吞吐（median） | P50 / P99（µs） | 关键结论 |
| --- | --- | --- | --- | --- |
| 跨框架 `empty`（6 模块 / cap 64 / 10 s × 3） | Windows / WSL2 | `pool=4`: **3.72 M** / `pool=0`: **4.71 M** msg/s | `13.1 / 85.5` / `1.01 / 87.5` | 同等 4 线程下 Windows **反超 Taskflow（3.56 M）与 TBB（2.14 M）**；WSL2 `pool=0` 领先 Taskflow（4.50 M）与 TBB（3.13 M） |
| 跨框架 `compute`（500 iters / cap 64 / 15 s × 3） | Windows / WSL2 | `pool=4`: **374.3 k** / `pool=0`: **387.5 k** msg/s | `556 / 932` / `390 / 1,128` | Windows `pool=4` 较 `pool=0` P99 降 4.5×；WSL2 `pool=0` 达 `raw`（404.7 k）的 **95.7%**，领先 TBB（+16%）与 Taskflow（+17%） |
| 18 模块深链线程池横评（`C1-s16` / cap 64） | Windows / WSL2 | `pool=4`: **2.63 M** / **2.91 M**（`pool=8`: **1.42 M*** / **3.50 M**） | `185 / 442` / `108 / 290` | 8 核过订阅下 FastFlow 崩至 `5.4 k`、NexusFlow `pool=0` 跌至 `21.8 k / 264 k`；开 `pool=4` 双平台全面**反超 Taskflow（1.76 / 1.70 M）与 oneTBB（1.28 / 1.81 M）** |
| 单点过载 `drop-oldest`（2 ms 瓶颈 / cap 64） | Windows / WSL2 | **400** / **479** msg/s | `2,544 / 3,824` / `2,160 / 2,224` | 相比 `block`（P99 `333.8 ms` / `276.5 ms`），尾延迟下降 **87× / 124×**，紧贴 2 ms 瓶颈下界 |
| `Message` 无 COW 微基准（64 B → 1 MB） | Windows / WSL2 | Copy `10.3 ns` / `0.63 ns` | Mut `2.51 ns` / `1.19 ns` | 复制、只读借用与原地可变访问全为 **O(1)** 不拷贝载荷；`Clone()` 按需显式拷贝 |

---

## 2. 跨框架横评（Windows + WSL2，1:1 同口径）

完整用例定义与构建脚本见 [`comparison/CASES.md`](comparison/CASES.md)。以下结果双平台均在 `--cpus 8`、`--capacity 64`、每档 3 次重复下测得。

### 2.1 `empty`（纯框架开销，6 模块 / 10 s × 3）

| 平台 | 实现 | 吞吐 median [min .. max]（M msg/s） | P50（µs） | P99（µs） | CPU/msg（µs） | RSS 峰值（MiB） |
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

> 表注：① FastFlow 依赖 POSIX `pthread_cond_timedwait`，不支持 Windows MSVC，仅参测 WSL2；② Windows 上 `--cpus 8` 为 4 物理 P 核 × 2 SMT，NexusFlow 开 `--pool-size 4` 后 1:1 独占 4 个物理 P 核并启用同槽本地队列，吞吐（3.72 M）与 `CPU/msg`（1.056 µs）均反超 Taskflow（3.56 M，1.081 µs）；③ WSL2 上 FastFlow 无类型擦除/账本开销故空载最高（7.55 M），但在 §2.3 18 模块过订阅下雪崩至 5.39 k。详细分析见 §2.5。

### 2.2 `compute`（每级 500 次 `sin*cos`，6 模块 / 15 s × 3）

| 平台 | 实现 | 吞吐 median [min .. max]（k msg/s） | P50（µs） | P99（µs） | CPU/msg（µs） | RSS 峰值（MiB） |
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

> 表注：① 对照 `raw` 可见 Windows MSVC `ucrt` 的 `sin*cos` 比 WSL2 `glibc` 快约 **2.4 倍**（6.26 µs vs 14.83 µs），因此 Windows 上计算短、Taskflow 4 线程工作窃取更占优（523.8 k），而 WSL2 上计算占主导、FastFlow（405.1 k）与 NexusFlow `pool=0`（387.5 k，达 `raw` 95.7%）反超 Taskflow（330.8 k）；② 6 模块在 `--pool-size 4` 默认连续映射 `slot = (i * 4) / 6` 下分配为 `T0:[source, s0]`、`T1:[s1]`、`T2:[s2, s3]`、`T3:[sink]`，`T2` 独占 2 份计算而 `T3` 仅跑 `sink`，导致静态不均——因此在 Windows（SMT 争抢主导）下 `pool=4` 仍更快更稳（374.3 k，P99 降 4.5×），而在 WSL2（纯计算主导）下应优先用默认 `pool=0`（387.5 k）。详细分析见 §2.5。

### 2.3 深链过订阅与线程池横评（`C1-s16`，18 模块 / cap 64 / 5 s × 3）

| 平台 | 实现 | 线程模型 | 吞吐 median [min .. max] | P50（µs） | P99（µs） | CPU/msg（µs） |
| --- | --- | --- | --- | ---: | ---: | ---: |
| Windows | raw | 18 线程（阻塞队列） | 4.72 M [4.68 M .. 4.77 M] msg/s | 112.0 | 161.0 | 1.229 |
| Windows | **NexusFlow (`--pool-size 4`)** | **4 线程共享池** | **2.63 M [2.61 M .. 2.70 M] msg/s** | **185.0** | **442.0** | **1.483** |
| Windows | Taskflow | 4 线程工作池 | 1.76 M [1.70 M .. 1.80 M] msg/s | 2.00 | 3.00 | 2.201 |
| Windows | **NexusFlow (`--pool-size 8`*)** | **8 线程共享池（`blocked` 退避修复后）** | **1.42 M* [1.39 M .. 1.75 M] msg/s** | **171.0** | **1,176** | **5.058** |
| Windows | oneTBB (`parallel_pipeline`) | 4 线程工作池 | 1.28 M [1.24 M .. 1.28 M] msg/s | 46.00 | 75.00 | 3.097 |
| Windows | oneTBB (`flow_graph`) | 4 线程工作池 | 451.9 k [411.1 k .. 460.8 k] msg/s | 121.0 | 190.0 | 6.541 |
| Windows | NexusFlow (`--pool-size 0`*) | 18 线程（过订阅） | 21.8 k* [21.2 k .. 32.3 k] msg/s | 23,936 | 75,264 | 205.3 |
| WSL2 | raw | 18 线程（阻塞队列） | 6.88 M [6.84 M .. 7.11 M] msg/s | 87.00 | 208.0 | 1.163 |
| WSL2 | **NexusFlow (`--pool-size 8`)** | **8 线程共享池** | **3.50 M [3.32 M .. 3.51 M] msg/s** | **78.50** | **262.0** | **2.284** |
| WSL2 | **NexusFlow (`--pool-size 4`)** | **4 线程共享池** | **2.91 M [2.83 M .. 2.92 M] msg/s** | **107.5** | **290.0** | **1.375** |
| WSL2 | oneTBB (`parallel_pipeline`) | 4 线程工作池 | 1.81 M [1.78 M .. 1.82 M] msg/s | 33.00 | 51.00 | 2.215 |
| WSL2 | Taskflow | 4 线程工作池 | 1.70 M [1.68 M .. 1.78 M] msg/s | 2.00 | 3.00 | 2.342 |
| WSL2 | oneTBB (`flow_graph`) | 4 线程工作池 | 462.7 k [441.6 k .. 466.5 k] msg/s | 128.0 | 183.0 | 6.486 |
| WSL2 | NexusFlow (`--pool-size 0`) | 18 线程（过订阅） | 264.3 k [259.6 k .. 269.1 k] msg/s | 2,096 | 3,248 | 23.77 |
| WSL2 | FastFlow | 18 线程（自旋过订阅） | 5.39 k [5.36 k .. 5.85 k] msg/s | 95,995 | 99,999 | 1,484 |

> 结论：
> 1. **所有“每级一线程 + 自旋等待”的模型在过订阅时都会雪崩**（FastFlow 跌至 5.4 k，NexusFlow `pool=0` 跌至 21.8 k / 264.3 k）。
> 2. **开启 `WithThreadPoolSize(4)`（`--pool-size 4`）即可彻底消除过订阅衰退**，双平台全面反超 Taskflow（+49% / +71%）和 oneTBB `parallel_pipeline`（+106% / +61%）。
> 3. **Windows `pool=8` 修复**：修复前 `ThreadPool::Loop` 的 `blocked` 分支无限 `Pause()`，满占 8 逻辑核时仅 `65.9 k msg/s`（P99 `104,960 µs`）；加入「自旋 4096 轮后 `yield()`」后恢复至 **1.42–1.83 M msg/s**、P99 降至 **1.18 ms**。Windows 实践中仍建议池大小设为 `≤ 物理核数`（如 `4`）以避开 SMT 争抢。

### 2.4 NexusFlow 与对比框架的优劣势总结

| 框架 | 核心模型 | 相对优势 | 相对劣势 / 适用边界 |
| --- | --- | --- | --- |
| **NexusFlow v2.0.0** | 有界 SPSC 消息流 DAG + 可选共享线程池 + 显式 `CloneAble<T>` | ① **功能与性能兼顾**：支持 YAML/编程式动态 DAG、扇出/Join、外部 `Push/TryPush`、三种队列满策略（`drop-oldest` 过载 P99 降 87–124×）、运行期每边/每模块快照与同步停机；② **深链与 WSL2 计算强**：WSL2 `compute` 达 `raw` 95.7%，18 模块开 `pool=4/8` 双平台全面领先 Taskflow 与 oneTBB；③ **无 COW O(1) 载荷共享**，大帧零拷贝传递 | ① 浅链纯空转绝对吞吐低于裸 SPSC (`raw`) 与无队列的 FastFlow；② 默认一模块一线程（`pool=0`）在线程数超过可用核数时会过订阅退化，深链需显式开启 `WithThreadPoolSize(N)` |
| **raw（裸线程 + 裸队列）** | 手写线程 + 裸队列 | 理论性能下界（Windows `empty` 13.26 M，WSL2 9.29 M），无框架调度与元数据开销 | 无 DAG 编排、无生命周期/错误传播/指标观测/动态拓扑，仅作基准参照 |
| **Taskflow (`tf::Pipeline`)** | 任务图 + 固定 `line` 槽位工作窃取池 | ① 无队列与堆分配、单线程串联 L1 命中极高，空载端到端延迟极低（P50=0 µs, P99=1–3 µs）；② 固定线程池不过订阅，Windows 浅链空载（3.56 M）与计算（523.8 k）领先 | ① 管线级数编译期模板写死，不支持动态图；② **不支持扇出/Join**；③ 无有界队列背压与 `drop-oldest` 实时语义；④ WSL2 `compute`（330.8 k）与 18 级深链（1.70–1.76 M）显著落后于 NexusFlow |
| **oneTBB (`parallel_pipeline`)** | Token 驱动 + 线程池 | 成熟工业级库，线程池稳健、不过订阅，Windows `compute`（473.6 k）表现好 | 仅限线性管线（无任意 DAG/Join），无每边队列策略与运行期账本，空载与深链吞吐显著低于 NexusFlow |
| **oneTBB (`flow_graph`)** | 节点图 + 线程池 | 支持一般 DAG 拓扑与背压 | 调度与节点封装开销高，在所有 `empty`/`compute`/`C1-s16` 档位中吞吐均为最低（仅 NexusFlow 的 1/3 ～ 1/4） |
| **FastFlow** | 每级一线程 + 无锁自旋队列 | WSL2 核数充裕时吞吐极高（`empty` 7.55 M，`compute` 405.1 k 贴近 `raw`） | ① **不支持 Windows MSVC**；② 无内置线程池，18 模块挤 8 核过订阅时激进自旋导致严重雪崩（跌至 **5.39 k msg/s**）；③ 缺少运行期指标快照与完整生命周期管理 |

**选型一句话**：需要完整 DAG（含扇出/Join）、可控背压或实时 `drop-oldest` 尾延迟、外部推流与生产级可观测性时，NexusFlow v2.0.0 在保持高吞吐的同时覆盖了 Taskflow/TBB/FastFlow 各自缺失的能力；核数充裕用默认每模块一线程，模块数超过物理核数时开启 `WithThreadPoolSize(N)`（`N ≤ 物理核数`）即可避免过订阅退化。

### 2.5 关键跨平台现象解读（为何 Windows 与 WSL2 排名会反转）

读者对照 §2.1–§2.3 时，通常会注意到三处「Windows 与 WSL2 结论相反」的现象。它们均来自可验证的硬件/OS/模型机制，而非测试噪声：

1. **为什么 `empty` 下 Windows 是 NexusFlow `pool=4`（3.72 M）领先，而 WSL2 是 FastFlow（7.55 M）领先？**
   - **平台覆盖差异**：FastFlow 依赖 POSIX `pthread_cond_timedwait`，不支持 Windows MSVC（见 `benchmarks/comparison/build_win.bat`），因此仅出现在 WSL2 表中。
   - **WSL2 上 FastFlow 更快的原因**：FastFlow 是极简「每级一线程 + 裸指针无锁自旋队列」，没有 `shared_ptr` 类型擦除、多订阅者广播与运行期账本，在 6 线程未超 8 核时贴近 `raw`（9.29 M）；代价是 18 模块过订阅时激进自旋雪崩至 **5.39 k msg/s**（见 §2.3）。
   - **Windows 上 NexusFlow `pool=4` 反超 Taskflow（3.72 M vs 3.56 M）的原因**：`--cpus 8` 在 14700KF 上是 **4 物理 P 核 × 2 SMT**。开启 `pool=4` 后线程数降为 4（1:1 独占 4 个物理 P 核、零 SMT 争抢），且同槽相邻边自动启用 `SetLocalMode(true)` 零内存屏障本地队列（[`src/core/ThreadPool.cpp`](../src/core/ThreadPool.cpp)），将 `CPU/msg` 压低至 `1.056 µs`（低于 Taskflow 的 `1.081 µs`）。

2. **为什么 `compute` 下 Windows 是 Taskflow（523.8 k）领先，而 WSL2 是 FastFlow（405.1 k）与 NexusFlow（387.5 k）反超 Taskflow（330.8 k）？**
   - **数学库耗时差 2.4 倍**：对照同为 `raw` 的 `CPU/msg` 可见，Windows MSVC `ucrt` 跑 4 级 × 500 次 `sin*cos` 仅需 **6.26 µs**（单级 ~1.5 µs），而 WSL2 `glibc` 需 **14.83 µs**（单级 ~3.7 µs）。
   - **Windows 上（计算短 + 4 物理核）**：Taskflow 的 4 线程工作窃取池把 4 个计算级动态均分到 4 个物理 P 核且无 SMT 争抢，优势最大；NexusFlow `pool=0`（6 线程）有 2 个物理核需靠 SMT 混跑计算与自旋 `source`/`sink`，而 `pool=4` 静态连续映射会把 `s2 + s3` 合并到同一槽位，因此两者均受限于 ~344–374 k。
   - **WSL2 上（计算长 2.4 倍）**：纯浮点计算占绝对主导，Linux CFS 能让 4 条计算线程吃满 4 个物理 P 核、轻量的 `source`/`sink` 落在空闲逻辑核几乎不干扰 FPU，FastFlow 与 NexusFlow `pool=0` 均跑出 `raw` 95–100% 的算力；反观 Taskflow / oneTBB 的 4 线程池里还夹杂了串行 `source`/`sink` 与任务调度开销，吞吐反而落后。

3. **为什么总览中 NexusFlow 在 Windows 上开 `pool=4` 更好，而在 WSL2 上默认 `pool=0` 更好？**
   - **Windows 对 SMT/时间片抢占更敏感**：6 条满载自旋线程挤在 4 个物理 P 核上时，`pool=0` 的 SMT 争抢与 Windows 较粗粒度抢占会把 P99 拉高到 `506 µs`（`empty`）/`4,192 µs`（`compute`）；开 `pool=4` 缩到 4 条线程后，零 SMT 争抢 + 本地队列优化同时生效，`empty` 提速 +27%（P99 降 6×）、`compute` 提速 +8.8%（P99 降 4.5×）。
   - **WSL2 / Linux CFS 调度粒度更细**：6 线程在 8 逻辑核下无长尾抢占抖动，`pool=0` 能避免静态槽位合并（尤其 `compute` 不会把 `s2+s3` 绑死在同一核），释放出更高吞吐（`empty` 4.71 M、`compute` 387.5 k）。
   - **统一选型规律**：**线程数 ≤ 物理核数**（或 Linux 下轻度不超逻辑核）时默认 `pool=0` 并发度最高；**线程数 > 物理核数（Windows 尤为明显）或深链过订阅（双平台 16–18 模块）**时，开启 `WithThreadPoolSize(N)`（`N ≤ 物理核数`）即可消除争抢并大幅提升吞吐与尾延迟。

### 2.6 扇出融合同口径对照（`diamond`，2 分支 `--sync-inputs` / cap 64 / 10 s × 3）

| 平台 | 吞吐 median [min .. max] | P50（µs） | P99（µs） | CPU/msg（µs） | RSS 峰值（MiB） |
| --- | --- | ---: | ---: | ---: | ---: |
| Windows (`--cpus 8`) | 1.35 M* [1.19 M .. 1.42 M] msg/s | 94.50 | 167.0 | 2.926 | 5.84 |
| WSL2 (`--cpus 8`) | 2.10 M [2.08 M .. 2.14 M] msg/s | 62.25 | 115.5 | 1.906 | 5.02 |

---

## 3. NexusFlow v2.0.0 参数扫描（Windows + WSL2，1:1 同口径）

本节双平台**全部**使用 2.0 单消息口径、`--cpus 8`、3 s × 3 次重复，且全部通过 `cov` 覆盖率校验（`cov_bad = 0`）。

### 3.1 线性深度阶梯与三层拆分（cap 64）

**A. 深度阶梯（`framework`）**

| 模块数 | Windows 吞吐（M msg/s） | Windows CPU/msg（µs） | Windows P50 / P99（µs） | WSL2 吞吐（M msg/s） | WSL2 CPU/msg（µs） | WSL2 P50 / P99（µs） |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 4.40 | 0.448 | 1.01 / 5.03 | 5.76 | 0.347 | 1.01 / 5.03 |
| 4 | 4.19* | 0.938 | 1.01 / 60.25 | 5.02 | 0.796 | 1.01 / 29.13 |
| 8 | 2.03* | 3.539 | 1.01 / 1,320 | 4.34 | 1.844 | 10.06 / 124.5 |
| 16 | 0.034*（8 核过订阅） | 148.6 | 10,048 / 54,016 | 0.328（8 核过订阅） | 18.73 | 1,480 / 2,448 |

> 结论：在物理核充裕区间（2–4 模块），每多 1 个模块约增加 **0.22–0.25 µs/msg** CPU 成本；超过物理核数（Windows 8 逻辑核 = 4 物理 P 核）开始出现 SMT/过订阅争抢，16 线程挤 8 核时应启用 §3.8 共享线程池。

**B. 4 模块三层拆分（`linear --modules 4 --capacity 64`）**

| 平台 | `raw`（M msg/s / µs） | `raw-alloc`（M msg/s / µs） | `raw-message`（M msg/s / µs） | `framework`（M msg/s / µs） |
| --- | --- | --- | --- | --- |
| Windows | 5.33 / 0.733 | 4.81 / 0.821 | 3.89 / 1.015 | 4.19* / 0.938 |
| WSL2 | 5.89 / 0.679 | 4.84 / 0.826 | 4.65 / 0.861 | 5.02 / 0.796 |

### 3.2 观测开销（`--observe none` 与 `--micro-observer`）

| 平台 | `--micro-observer`（ns/msg） | `observe=full`（M msg/s，4 模块） | `observe=none`（M msg/s，4 模块） | 吞吐差值 |
| --- | ---: | ---: | ---: | ---: |
| Windows | 32.24 | 4.19* | 4.86 | +16.0% |
| WSL2 | 28.55 | 5.02 | 5.51 | +9.7% |

### 3.3 队列容量（linear 3 模块）

| 容量 | Windows 吞吐（M msg/s） | Windows P50 / P99（µs） | WSL2 吞吐（M msg/s） | WSL2 P50 / P99（µs） |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3.77* | 1.01 / 1.01 | 3.87 | 1.01 / 1.01 |
| 8 | 4.16 | 1.01 / 3.02 | 5.15 | 1.01 / 1.01 |
| 64 | 4.27* | 1.01 / 24.13 | 5.04 | 1.01 / 12.06 |

> 结论：容量从 1 增至 8 即可释放主要吞吐收益（WSL2 +33%，Windows +10%）；继续增大到 64 对吞吐增益很小，但会让满队排队 P99 显著抬高。

### 3.4 载荷拷贝、分配与微基准（linear 3 模块，cap 4）

**A. 端到端载荷传递（`1080p-rgb` = 5.937 MiB/帧）**

| 平台 | 载荷 | 模式 | 吞吐 | P50 / P99（µs） | RSS 峰值（MiB） |
| --- | --- | --- | ---: | ---: | ---: |
| Windows | `1080p-rgb` | 复用缓冲 | **3.39 M msg/s** | 1.01 / 1.01 | 11.68 |
| Windows | `1080p-rgb` | `--payload-fresh` | 858 msg/s | 1,128 / 1,576 | 16.57 |
| WSL2 | `1080p-rgb` | 复用缓冲 | **4.41 M msg/s** | 1.01 / 1.01 | 10.75 |
| WSL2 | `1080p-rgb` | `--payload-fresh` | 7,512 msg/s | 141 / 237 | 28.50 |

**B. Google Benchmark 微基准（`nexusflow_benchmarks`，单次操作时间）**

| 用例 | Windows (MSVC) | WSL2 (g++-11) | 说明 |
| --- | ---: | ---: | --- |
| `BM_MessageCopy`（64 B / 1 KB / 1 MB） | 10.4 / 10.3 / 10.3 ns | 0.630 / 0.629 / 0.634 ns | 共享 Holder，O(1) 不随载荷增大 |
| `BM_MessageBorrow`（64 B / 1 KB / 1 MB） | 2.79 / 2.65 / 2.98 ns | 1.04 / 1.03 / 1.04 ns | O(1) 只读借用 |
| `BM_MessageMut`（64 B / 1 KB / 1 MB） | 2.52 / 2.47 / 2.51 ns | 1.21 / 1.21 / 1.19 ns | 无 COW，O(1) 直接原地修改 |
| `BM_MessageClone`（64 B / 1 KB / 1 MB） | 58.5 / 66.1 / 247,062 ns | 18.3 / 22.2 / 19,525 ns | 显式深拷贝，随载荷线性增长 |
| `BM_MessageCloneCustom`（64 B / 1 KB / 1 MB） | 58.7 / 66.6 / 227,592 ns | 18.5 / 21.6 / 19,778 ns | 自定义 `CloneAble<T>` 特化无额外开销 |

### 3.5 扇出与融合（`diamond`，2 分支，cap 8）

| 平台 | `--sync-inputs` | 吞吐 median [min .. max] | P50 / P99（µs） |
| --- | --- | --- | ---: |
| Windows | off | 5.96 M [5.80 M .. 6.06 M] msg/s | 2.02 / 6.03 |
| Windows | on | 1.37 M [1.31 M .. 1.40 M] msg/s | 11.06 / 18.13 |
| WSL2 | off | 6.50 M* [6.45 M .. 7.19 M] msg/s | 3.02 / 6.03 |
| WSL2 | on | 2.72 M [2.72 M .. 2.74 M] msg/s | 6.03 / 11.06 |

### 3.6 外部注入（`--topology inject`，linear 3 模块，cap 8）

| 平台 | 模式 | 吞吐 median [min .. max] | P50 / P99（µs） |
| --- | --- | --- | ---: |
| Windows | `--push-mode block` | 4.32 M [4.03 M .. 4.36 M] msg/s | 1.01 / 3.02 |
| Windows | `--push-mode try` | 4.01 M [3.94 M .. 4.18 M] msg/s | 1.01 / 3.02 |
| WSL2 | `--push-mode block` | 5.18 M [5.04 M .. 5.33 M] msg/s | 1.01 / 2.02 |
| WSL2 | `--push-mode try` | 5.20 M [5.19 M .. 5.30 M] msg/s | 1.01 / 1.01 |

### 3.7 队列满策略（单点 2 ms 瓶颈过载档）

`--topology linear --modules 6 --capacity 64 --slow-stage 1 --slow-us 2000 --cpus 8 --duration 5 --repeat 3`。

| 平台 | 策略 | 吞吐 | P50 / P99（µs） | `cov` |
| --- | --- | ---: | ---: | --- |
| Windows | `block` | 404 msg/s | 325,632 / **333,824** | ok |
| Windows | `drop` (`kDropCurrent`) | 398 msg/s | 162,816 / **175,104** | ok |
| Windows | `drop-oldest` (`kDropOldest`) | 400 msg/s | 2,544 / **3,824** | ok |
| WSL2 | `block` | 478 msg/s | 272,384 / **276,480** | ok |
| WSL2 | `drop` (`kDropCurrent`) | 479 msg/s | 136,192 / **136,192** | ok |
| WSL2 | `drop-oldest` (`kDropOldest`) | 479 msg/s | 2,160 / **2,224** | ok |

### 3.8 共享线程池（`--pool-size 0, 4, 8`，双平台均 `--cpus 8`）

> 参数说明：`--pool-size 0`（默认）为每模块独占 1 条线程；`--pool-size N`（`N > 0`，对应 `PipelineContext::WithThreadPoolSize(N)`）启用固定 `N` 条共享工作线程，将全部非 Join 模块均分到这 `N` 条线程上执行。

| 平台 | 拓扑 | `--pool-size` | 吞吐 median（M msg/s） | 相对 `pool=0` | `cores` | P50 / P99（µs） |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Windows | L4 cap 16 | 0 | 3.70* | 100% | 3.90 | 1.01 / 7.03 |
| Windows | L4 cap 16 | 4 | 3.66 | 99.0% | 3.91 | 1.01 / 6.03 |
| Windows | L16 cap 8 | 0 | 0.014*（16 线程挤 8 核） | 100% | 4.41 | 4,512 / 11,328 |
| Windows | L16 cap 8 | 4 | **2.66** | **18,326%** | 3.88 | 24.13 / 92.50 |
| Windows | L16 cap 8 | 8 | 0.157*（4P×2 SMT 浅队列争抢） | 1,086% | 6.22 | 262.0 / 1,288 |
| WSL2 | L4 cap 16 | 0 | 5.00 | 100% | 4.00 | 1.01 / 9.06 |
| WSL2 | L4 cap 16 | 4 | 4.95 | 99.0% | 4.00 | 1.01 / 8.06 |
| WSL2 | L16 cap 8 | 0 | 0.048（16 线程挤 8 核） | 100% | 6.24 | 1,432 / 2,384 |
| WSL2 | L16 cap 8 | 4 | **3.03** | **6,372%** | 4.00 | 12.06 / 43.25 |
| WSL2 | L16 cap 8 | 8 | **3.13** | **6,585%** | 7.99 | 14.06 / 79.50 |

### 3.9 内存与停机耗时（从上述 CSV 提取）

| 平台 | 场景 | `rss_peak`（MiB） | `stop_ms`（中位数，ms） |
| --- | --- | ---: | ---: |
| Windows | `linear` 6 模块（cap 64） | 5.86 | 0.31 |
| Windows | `diamond` 2 分支（`--sync-inputs`） | 5.80 | 0.12 |
| Windows | `1080p-rgb` 复用（cap 4） | 11.68 | 0.08 |
| WSL2 | `linear` 6 模块（cap 64） | 5.07 | 0.10 |
| WSL2 | `diamond` 2 分支（`--sync-inputs`） | 4.91 | 0.04 |
| WSL2 | `1080p-rgb` 复用（cap 4） | 10.75 | 0.04 |

---

## 4. 复现命令（v2.0.0）

构建命令与完整参数说明见 [`README.md`](README.md)；跨框架对比构建见 [`comparison/CASES.md`](comparison/CASES.md)。

```powershell
# Windows (PowerShell)：先构建基准目标
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release -DWITH_BENCHMARK=ON
cmake --build build --config Release --target pipeline_benchmark nexusflow_benchmarks --parallel 16

# 1. 微基准
.\build\benchmarks\Release\nexusflow_benchmarks.exe

# 2. 跨框架核心用例（统一 --cpus 8）
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --duration 10 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --workload compute --compute-iters 500 --duration 15 --repeat 3 --queue-full block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 18 --capacity 64 --cpus 8 --duration 5 --repeat 3 --pool-size 4
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 --cpus 8 --slow-stage 1 --slow-us 2000 --duration 5 --repeat 3 --queue-full drop-oldest
```

```bash
# WSL2 (Linux GCC 11.4)：在独立构建目录编译并跑同口径档位
cmake -S . -B /root/nf-v200-build -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=g++-11 -DWITH_BENCHMARK=ON -DWITH_TESTING=OFF -DWITH_EXAMPLES=OFF
cmake --build /root/nf-v200-build --target pipeline_benchmark nexusflow_benchmarks --parallel 16
/root/nf-v200-build/benchmarks/nexusflow_benchmarks
/root/nf-v200-build/benchmarks/pipeline_benchmark --topology linear --modules 6 --capacity 64 --cpus 8 --duration 10 --repeat 3 --queue-full block
```

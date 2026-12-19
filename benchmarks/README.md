## 性能评测 (Performance Benchmark)

### 文档导航（各司其职）

| 文档 | 职责 |
| --- | --- |
| [`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md) / [`PERFORMANCE.md`](PERFORMANCE.md) | **v2.0.0 当前基准报告**（中英文结构 1:1 对齐，记录 Windows + WSL2 跨框架横评与自身参数扫描） |
| [`README.md`](README.md)（本文） | 基准目录结构、CLI 参数、CSV/stat/cov 输出协议与测量规则（唯一事实源） |
| [`COMPARISON.md`](COMPARISON.md) | 跨框架成本归因技术附录（英文） |
| [`comparison/CASES.md`](comparison/CASES.md) | 跨框架 C1–C8 用例定义、构建脚本与逐条复现命令 |
| [`gpu/README.md`](gpu/README.md) | GPU 基准计划 |
| [`archive/README.md`](archive/README.md) | v1.x 与 2.0 预览期（2026-11 ～ 12）历史实验与 A/B 归因存档 |
| [`../docs/platform/timer-differences.md`](../docs/platform/timer-differences.md) | Windows/Linux 定时器粒度差异与线程池停泊分析（原 `TIMERS.md` 已并入） |

### 目录内容

`benchmarks/` 顶层放两个基准目标的源码与文档；`pipeline_benchmark` 与 `comparison/` 共用的采集/拓扑/基线头文件在
`harness/` 下（Google Benchmark 微基准 `nexusflow_benchmarks` 不依赖 `harness/`）：

| 文件 | 目标 | 说明 |
| --- | --- | --- |
| `BenchmarkMessage.cpp` + `benchmark_main.cpp` | `nexusflow_benchmarks` | Google Benchmark 微基准：消息创建/广播（拷贝）/数据访问两种实现对比；以及 `BM_MessageCopy` / `BM_MessageBorrow` / `BM_MessageMut` / `BM_MessageClone` / `BM_MessageCloneCustom` 在 64 B / 1 KB / 1 MB 载荷上的开销（Copy 与 Mut 断言不复制载荷） |
| `pipeline_benchmark.cpp` | `pipeline_benchmark` | 端到端吞吐与延迟扫描：`--topology diamond|linear|inject`、`--baseline`、`--observe`、`--modules`、`--branches`、`--capacity`、`--payload`、`--payload-fresh`、`--sync-inputs`、`--workload`、`--cpus`、`--push-mode`、`--straggler-us`、`--pool-size`、`--queue-full`、`--timings`、`--fps` / `--burst --period-ms`（源端定速/突发，diamond|linear）、`--duration`、`--repeat`；自己带 `main()`。框架自身的参数扫描与跨框架横评见 [`PERFORMANCE.md`](PERFORMANCE.md)（中文 [`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md)） |
| `harness/LatencyHistogram.hpp` / `harness/ProcessCpuTime.hpp` / `harness/ProcessMemory.hpp` | — | 对数桶直方图（P50/P99）、CPU 时间与常驻内存采集 |
| `harness/BenchmarkNodes.hpp` / `harness/BenchmarkTopology.hpp` | — | 基准用的模块与拓扑构造器（线性 / 扇出扇入 / 外部注入）；`WorkloadModule` 提供 delay / compute / memory 三种负载 |
| `harness/RawPipeline.hpp` | — | 裸线程 + 裸 `SpscQueue` 的同构基线，用于把框架成本拆成三层 |
| `comparison/` | — | 跨框架横评的独立程序（raw / TBB ×2 / Taskflow / FastFlow），自带构建脚本、不参与 CMake；用例与命令见 [`comparison/CASES.md`](comparison/CASES.md) |

```powershell
# 微基准
cmake --build build --config Release --target nexusflow_benchmarks --parallel 16
.\build\benchmarks\Release\nexusflow_benchmarks.exe

# 端到端扫描（默认 diamond 2 分支，与旧基线同构）
cmake --build build --config Release --target pipeline_benchmark --parallel 16
.\build\benchmarks\Release\pipeline_benchmark.exe --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 8
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 2 --capacity 8   # 对照档：source→sink
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 2 --sync-inputs
.\build\benchmarks\Release\pipeline_benchmark.exe --payload 1080p-rgb          # 复用一块帧缓冲
.\build\benchmarks\Release\pipeline_benchmark.exe --payload 1080p-rgb --payload-fresh   # 每帧新建

# 外部注入：主线程用 Pipeline::Push/TryPush 喂 passive source
.\build\benchmarks\Release\pipeline_benchmark.exe --topology inject --modules 3 --capacity 8 --push-mode block
.\build\benchmarks\Release\pipeline_benchmark.exe --topology inject --modules 3 --capacity 8 --push-mode try

# 负载节点：把瓶颈从框架开销换成真实计算
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --workload compute --compute-iters 500
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --workload memory --memory-bytes 65536
```

每次运行会打印一行
`csv,<label>,<platform>,<baseline>,<batch>,<observe>,<topology>,<modules>,<branches>,<capacity>,<payload>,<fresh>,<sync>,<duration>,<rep>,<delivered>,<throughput>,<cpu_s>,<cores>,<avg>,<p50>,<p95>,<p99>,<min>,<max>,<cpus>,<timings>,<workload>,<work_param>,<push_mode>,<attempts>,<refused>,<rss_start>,<rss_peak>,<rss_end>,<edge_depth_max>,<stop_ms>,<cycles_per_msg>,<pool>,<queue_full>,<slow_stage>,<slow_us>`，
批量跑时 `grep '^csv,'` 收集成表。`min`/`max` 是单次样本的极值（`max` 通常是调度离群点，别当稳态读）。
`modules` / `branches` 是**实际建出来的拓扑**，不是命令行回显：`diamond --branches 2` 记 `modules=4, branches=2`，`linear --modules 2` 记 `modules=2, branches=0`。
`csv,` 后共 41 个数据列。`cpus` 之后的列是扩展字段：`cpus`（绑核数，0=不绑）、`timings`（逐跳计时 0/1）、`workload`/`work_param`（负载类型与参数）、`push_mode`（`block`/`try`）、`attempts`/`refused`（注入尝试/队列满拒绝次数）、`rss_start`/`rss_peak`/`rss_end`（MiB）、`edge_depth_max`（最深积压）、`stop_ms`（最近一次 Stop 的墙钟耗时，毫秒），随后是 `cycles_per_msg`（补充指标：`cpu/msg × TSC`，TSC 频率由 `tsc` 行给出（三窗校准）；ARM 上恒为 0，不伪造。口径见下文「测量协议」§4）与 `pool`（池化线程数，0 = 每模块一线程，`--pool-size N` 开启），最后 3 列是 `queue_full`（`block`/`drop`/`drop-oldest`）、`slow_stage`/`slow_us`（单点瓶颈档，-1/0 表示未启用）。

`--baseline raw|raw-alloc|raw-message` 跑**裸线程 + 裸 SpscQueue** 的同构基线（[`harness/RawPipeline.hpp`](harness/RawPipeline.hpp)），用来把"框架成本"和"机器成本"分开：同拓扑、同容量、同阻塞语义，一个 stage 一个线程。三档口径，用于三层拆分：

- `raw`：消息是普通结构体，**不分配**——任何框架成本的下界；
- `raw-alloc`：每条消息 `make_shared` 一个 payload 包装（同框架 `MakeMessage()` 的分配量）；
- `raw-message`：消息直接用框架的 `nexusflow::Message`（`MakeMessage` 建、`BorrowPtr` 读时间戳），**队列与消息层和框架完全同构**。

于是：`raw→raw-alloc` = 每消息分配成本；`raw-alloc→raw-message` = Message 自身（元数据/类型擦除/共享 Holder）；`raw-message→框架` = Module/Worker/Dispatcher 调度成本。
三者都不分批，所以和它们对比时框架侧也是每条消息一次调用。

2.0 起框架不再攒批，`--batch` 参数已从 harness 删除：一次 `Process()` 只处理一条消息。
历史 `batch=N` 结果保留原口径，不能与 2.0 的单消息结果直接比较。

`--observe none` 关掉 harness 自己的观测（source 的时钟读、sink 的时钟读 + 直方图采样），用来量观测开销；`--micro-observer N` 单独跑 N 次"两次时钟读 + 一次直方图采样"并退出，直接给 ns/消息。

`--micro-idle-source N` 单独跑 N 次「源模块本轮没有产出」的 `ModuleRuntime::RunStep()` 并退出，直接给 **ns/空转轮次**。真实 idle source 每轮之间有 1 ms 退避，会把计数开销埋掉，所以「每次 Process 调用都记账」这类改动用这个模式量增量。

`--topology inject` 把线性链的 source 换成 passive source（`IsPassiveSource()`），主线程用 `Pipeline::Push`（`--push-mode block`）或 `TryPush`（`--push-mode try`）从外部喂帧——就是解码器/网络收包的形状。`attempts` 是送入尝试次数，`refused` 是 `TryPush` 遇到边队列满的次数；Stop 前 harness 会校验 pushed/popped 与 sink 计数（见 `cov,` 行）。inject 必须配 `--baseline framework`。

`--pool-size N` 走线程池模型（`PipelineContext::WithThreadPoolSize`）：非融合模块固定绑定到 N 个共享线程，融合模块仍独占线程。池模式用精确配额背压（`OutputRoom()`），不丢帧，`cov` 应为 `ok`；代价是浅队列深链上吞吐下降，实测见 [`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md) §3.8（历史实验见 [`archive/2026-11-12-pre-2.0.zh-CN.md`](archive/2026-11-12-pre-2.0.zh-CN.md)）。

`--queue-full block|drop|drop-oldest` 选择输出队列满时的行为：`block`（默认）阻塞等待，慢下游给上游施加背压；`drop` 丢掉这条消息并计数（`QueueFullPolicy::kDropCurrent`），只在允许丢帧的流水线上有意义。丢弃发生在模块的发送路径（`Dispatcher::Broadcast`），不是队列内部：队列里的旧消息一条都不会被赶走，**被拒收的是正要入队的新消息**。`kDropCurrent` **逐边独立拒收**：满的那条边只拒收自己这一份并计入该边 `EdgeSnapshot::droppedTotal`，其余边照常收到消息；扇出到 Join 时允许出现不完整输入组，由现有 Join timeout 清理。实测见 [`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md) §3.7（历史实验见 [`archive/2026-11-12-pre-2.0.zh-CN.md`](archive/2026-11-12-pre-2.0.zh-CN.md)）：它买到的是活性，不是吞吐。

`drop-oldest`（`QueueFullPolicy::kDropOldest`）同样不阻塞，但保最新帧：边队列满时**驱逐队首**（最旧、消费端还没取走的那条），新消息立刻占据它的位置。被驱逐的消息计入该边的 `EdgeSnapshot::droppedTotal`（不是模块的 `droppedTotal`，也不是 `discardedTotal`），总账是双边不等式 `popped + size <= pushed <= popped + size + dropped + discarded`。语义上它是"实时处理"：消费者再慢，拿到的也是最新的那一帧，而不是越拖越旧的一摞积压。仅当边有界（`capacity > 0`）时才有意义；无界边永不触发。

`--slow-stage N --slow-us X` 只给第 N 个中间模块额外加 X 微秒延迟（覆盖/叠加 `--workload`），用来构造**单点瓶颈**：上游每条边必然被压满，于是队列满策略真正生效。过载用例的形状：`--modules 6 --capacity 64`，`--slow-stage 1 --slow-us 2000`，源不限速。此时吞吐对所有策略都≈瓶颈速率（500 msg/s），比较项是 **p50/p99 延迟**与 **`droppedTotal` 占比**，不是吞吐。

`--workload none|delay|compute|memory` 给每个中间 stage 加负载：`--delay-us`（等待；Windows 上用高精度 waitable timer，因为系统的 `Sleep` 在进程跑几秒后会被合并到 15.6 ms tick，`sleep_for` 不再可信；这个维度用 ≥2 ms 档）、`--compute-iters`（sin/cos 串行链）、`--memory-bytes`（每消息两次半区 memcpy）。`work_param` 记录实际参数。

`--cpus N` 用 `SetProcessAffinityMask`（Windows）/ `sched_setaffinity`（Linux）把进程绑到前 N 个逻辑核，0 表示不绑；`affinity:` 横幅会打印实际绑定。HARNESS 的阶梯矩阵默认不绑核。

`--timings` 打开框架的逐消息计时链（`PipelineContext::EnableMessageMetrics()`），默认关闭；打开后吞吐会明显下降，只用于确认瓶颈位置，不要和关闭档混在同一张表里。`--log-level trace|debug|info|warn|err|off` 控制日志，基准默认 `warn`。

除了每次运行一行的 `csv,`，还有两种行：

- 每个配置一行 **`stat,`**（阶梯表就是用它拼的）：
  `stat,<label>,<platform>,<baseline>,<batch>,<observe>,<topology>,<modules>,<branches>,<edges>,<capacity>,<payload>,<fresh>,<sync>,<reps>,<tp_med>,<tp_min>,<tp_max>,<tp_spread_pct>,<cores_med>,<cores_min>,<cores_max>,<p50_med>,<p95_med>,<p99_med>,<cpu_per_msg_med>,<unstable>`。
  中位数 + 三次重复的范围 + 波动百分比；`unstable=1` 表示吞吐波动超过 `--max-spread`（默认 10%），这一档别直接读，先重跑。
- 每次运行一行 **`cov,`**（覆盖率断言）：
  `cov,<label>,<baseline>,<modules>,<branches>,<capacity>,<rep>,<pushed>,<popped>,<discarded>,<residual>,<sink_popped>,<delivered>,<processed>,<dropped>,<failed>,<join_expired>,<dropped_mid_run>,<join_expired_mid_run>,<stop_ms>,<ok>`。
  判据：**跑动中** `dropped`（模块内部丢弃 + 输出边 `kDropCurrent`/`kDropOldest` 丢失）/`failed`/`join_expired` 必须为 0；`popped + residual <= pushed <= popped + residual + discarded + edgeDropped`（双边不等式：`discarded` 里还包含"队列已关闭、推送被拒"的条数，那些从未进过 `pushed`；`kDropOldest` 淘汰计入边 `droppedTotal`，也包含在 `dropped` 列里，所以不能写成等式）；sink 收到的条数与 `delivered` 对得上（融合路径按 `branches` 折算）。
  不满足就打印 `COVERAGE MISMATCH` 并让退出码为 1。停机尾部为关队列而丢掉的那几条只报不判错（`dropped`/`failed` 列照实给）。

`--payload` 档位：`none` / `1080p-rgb`（5.937 MiB）/ `1080p-yuv420`（2.969 MiB）/ `2k-rgb`（QHD 2560×1440，10.547 MiB）/ `2k-yuv420`（5.273 MiB）。
`--capacity` 在载荷模式下默认 4，因为 `capacity × payload` 就是每条边占的内存（1080p RGB × 64 ≈ 380 MiB/边）。

**参数下限与报错**（不再静默纠正，猜错就退出 1）：
`--topology linear` 的 `--modules` 最小 **2**（source→sink，1 条边，是深度阶梯的对照档）；`--topology diamond` 的 `--branches` 最小 **1**；
`--sync-inputs` 只能配 diamond；`--topology inject` 要求 `--baseline framework`、`--modules >= 2`，且不接受 `--sync-inputs`；`--baseline raw*` 不接受 `--workload`；数字参数不是整数、`--memory-bytes` 小于 1、`--payload` 未知档位、`--label` 含逗号，一律报错退出。

## 测量协议

一句话：**每个维度跑一条阶梯，把表贴出来，看「比上一档多花多少」就能下结论。**

成本只说「每多一个模块多花 X µs」：**不要发明「跳 / 段 / 级」这类同义词**（工具输出、报告、提交信息里都一样），机器里本来就叫模块，直接用它。
「模块」包括 source 与 sink：`--modules 3` = source + 1 个中间模块 + sink。**模块数 = 线程数**（一模块一线程），加一个模块就是同时加一个线程、一条队列、一次拷贝。

---

### 规则（5 条）

1. **每个维度跑一条阶梯**：≥5 档，跨过拐点两侧，含一个远端点；表里必须有「比上一档多花」这一列。
2. **每档跑 3 次**，报最小~最大；相邻差**大于波动**才允许解读（基准机上 5 s × 3 的相邻档波动也能到 10%，别省次数）。工具已经按 `--max-spread`（默认 10%）打 `UNSTABLE` 标记。
   附注：**`unstable` 也不等于可信**。遇到过 `spread` 没超阈值、但某一档明显反常的样本（比如 batch4 反而比 batch1 慢），复测就正常了。所以任何反常点先重跑一次；重跑还反常就在报告里标出来并说明，不许当数据用。
3. **每个数字带机器名 + commit**；两台机器各写各的报告（§5）。
4. **结论只写两句**：从哪一档开始变贵；是框架的事还是机器满了（拿裸基线对照，§3）。
5. **观测开销**：关掉计时/直方图再跑一遍，把差值写一行。

被砍掉的（不许再加回来）：回归、截距、R²、斜率区间、拐点判据公式、观测模式矩阵。

---

### 1. 怎么读表

历史读表示例（基准台式机 i7-14700KF，`--topology linear --payload none --capacity 8 --duration 5 --repeat 3 --batch 1`，2026-11-18、commit `31b4420`，完整历史表见 [`archive/2026-11-12-pre-2.0.zh-CN.md`](archive/2026-11-12-pre-2.0.zh-CN.md)）：

| 模块数 | 吞吐（M msg/s） | CPU/消息（µs） | 比上一档多花（µs） |
| --- | --- | --- | --- |
| 3 | 2.05 | 1.449 | — |
| 4 | 1.91 | 2.052 | +0.603 |
| 5 | 1.87 | 2.580 | +0.528 |
| 6 | 1.82 | 3.173 | +0.592 |
| 8 | 1.79 | 4.278 | +0.553/模块 |
| 10 | 1.80 | 5.364 | +0.543/模块 |
| 12 | 1.77 | 6.481 | +0.559/模块 |
| 16 | 1.76 | 8.755 | +0.569/模块 |

结论一句话：3–16 个模块每多一个模块 0.42–0.60 µs；16 已经贴到 P 核线程容量（8 P × SMT = 16），再往上（2026-11-20 复测）24→28 个模块从 13.6 涨到 23.5 µs/消息，28 = 逻辑核数。
所以**深度和线程数在这个框架里是同一件事**，报告里必须写出来；跨过拐点后单值不稳，要按区间报。

每条阶梯报告只要求三样：这张表、一句"从哪档开始变贵"、一句"归因"（§3 的对照）。

### 2. 跑哪些维度

| 维度 | 参数 | 阶梯 | 对照档 |
| --- | --- | --- | --- |
| 深度（linear） | `--modules` | 2,3,4,5,6,8,10,12,16 | **2**（source 直连 sink） |
| 扇出（diamond） | `--branches` | 1,2,3,4,6,8 | **1**（有边不分支） |
| 队列容量 | `--capacity` | 1,2,4,8,16,64,256 | — |
| 载荷 | `--payload` | none,1080p-yuv,1080p-rgb,2k-yuv,2k-rgb | **none** |
| 观测 | `--observe` | none,full | **none** |

批大小不再是维度：2.0 起一次 `Process()` 只处理一条消息，`--batch` 参数已删除；历史 batch 数据
见 [`archive/2026-11-12-pre-2.0.zh-CN.md`](archive/2026-11-12-pre-2.0.zh-CN.md)（1.0 口径）。

### 3. 两条基线

1. **裸线程 + 裸 SPSC 队列**（`std::thread` + `SpscQueue`，同容量、同拓扑，先只做 linear）：跑同一套阶梯。
   一直不贵 ⇒ 框架没问题；也变贵 ⇒ 是机器/队列模式，不是框架。
   三个口味：`raw`（普通结构体、零分配，下界）、`raw-alloc`（每消息 `make_shared` 一个 payload 包装）、`raw-message`（直接用框架的 `Message`，队列与消息层同构）。三层拆分：`raw→raw-alloc` = 分配，`raw-alloc→raw-message` = Message 自身，`raw-message→框架` = Module/Worker/Dispatcher 调度。三者都不分批，与 2.0 的框架侧同口径。
2. **无观测重跑**：同一配置加 `--observe none`，差值就是观测开销。本机实测这个差值落在批次噪声以下（测不出来），所以另有 `pipeline_benchmark --micro-observer N`，直接给「两次时钟读 + 一次直方图采样」的 ns/消息（早期另一台机器约 40 ns；基准机未跑该模式）。

### 4. 四个数字，别混用

同一个 run 给出四个量，都在 `csv,` 行里（`throughput` / `cpu_s` / `cores` / `cycles_per_msg`）。口径先定义清楚，
跨机器、跨框架才谈得上比较：

| 数字 | 公式 | 单位 | 回答什么 | 边界 |
| --- | --- | --- | --- | --- |
| 交付吞吐 | `delivered / wall`，wall = `Start()` 后到 `Stop()` 前的 `steady_clock` | msg/s | 这台机器每秒真正交出多少帧 | 不含启动与停机；跨 CPU 频率不可比 |
| CPU 归一吞吐 | `delivered / cpu_seconds` | msg/s·core | 单核能压出多少条 | **不是交付吞吐**：CPU 含自旋、轮询、丢帧重试，核多时数字好看而墙钟不涨 |
| 每消息 CPU | `cpu_seconds / delivered` | µs/msg | 一条消息摊多少 CPU | 多线程自旋会让它虚高，且不区分交付与丢弃 |
| 每消息周期 | `cpu_seconds / delivered × TSC` | cycles/msg | 同上的"无主频"表述 | 仅在 x86 启用；TSC 由三个 20 ms 窗口校准，取最大 |

三条恒等式用来交叉验算，避免口径串味：

- `cores = cpu_seconds / wall`，因此 `throughput = cores × 1e6 / cpu_per_msg`；
- `cycles_per_msg = cpu_per_msg × tsc_ghz × 1000`；
- 两条同时不成立时，多半是采样窗口错位：吞吐取 Stop 之前，CPU 取 Stop 之后。

一句话规则：**说"有多快"只用墙钟吞吐；跨机器比"cycles/消息"；跨框架比"每交付一条的 CPU"。**

常见坑：Google Benchmark 的 `items_per_second` 是 `items / cpu_time`，属 CPU 归一口径。
直接拿它和墙钟吞吐对比会差出数倍，必须先换算到同一口径（本文件用"每交付一条"）。

另外两个不在上表里的数字：**延迟 p50/p99** 是 source 造消息 → sink 处理的端到端排队与处理总时延；**观测开销** 是关掉观测的同一配置之差，回答"这些数字里有多少是测量本身"。

### 5. 报告落点与基准机

| 文件 | 内容 |
| --- | --- |
| `PERFORMANCE.md` / `PERFORMANCE.zh-CN.md` | 基准机（i7-14700KF，8 P + 12 E，28 逻辑核）v2.0.0 正式报告：§1 核心总览、§2 跨框架横评、§3 NexusFlow 参数扫描 |
| `comparison/CASES.md` | 横评的 C1–C8 用例定义、每个实现的支持矩阵与完整命令；结果里的每个数都必须来自这里的某条命令 |

基准机固定为这台台式机；换机器就新开一份 `PERFORMANCE-<machine>.md`，跨机器**只比趋势**，不比绝对值。台式机 v2.0.0 完整数据见 [`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md)（历史 v1.x / preview 对比归档在 [`archive/README.md`](archive/README.md)）。

---

### 6. 提 PR 前

- [ ] 每个维度有阶梯表，且含「比上一档多花」列
- [ ] 每档 3 次、写了噪声范围
- [ ] 每个数字带机器名 + commit
- [ ] 结论只有两句，且有一句是"归因"（§3 对照）
- [ ] 观测开销差值已写
- [ ] 构建 + `nexusflow_tests` 已跑，汇报里说明跑了没有
- [ ] 提交已收敛：PR 里的 commit 按「代码 / 基准文档 / 仓库文档」分组，`git log master..HEAD` 一眼能读完；逐次试跑的碎片提交在开 PR 前合并掉
- [ ] PR 由用户提交与合并：agent 只准备本地分支和本地提交；push、开 PR、合并都要用户明确指令（[`HARNESS.md`](../HARNESS.md) §1.1）
- [ ] PR 描述按 `.github/PULL_REQUEST_TEMPLATE.md` 填：有架构调整给「之前 / 之后 / 代价」表，有新增函数逐个写「做什么 / 为什么引入 / 边界」

### 7. 现状：还没做到的地方（改完一条删一条）

已完成（2026-11-18）：`--modules` 最小 2、`--branches` 最小 1；参数非法一律报错退出（不再静默 clamp 或静默回退）；CSV 的 `modules`/`branches` 改为记实际建出来的拓扑；`--topology linear --sync-inputs` 改为报错；每档输出 `median [min .. max]` 与波动百分比（`stat,` 行，超过 `--max-spread` 标 `UNSTABLE`）；读 `Pipeline::GetSnapshot()` 做覆盖率断言（`cov,` 行，跑动中有丢弃就让退出码非 0）；裸线程 + 裸 SpscQueue 基线已实现（`--baseline raw|raw-alloc|raw-message`，linear 已跑出三层拆分）；观测开销已量（早期另一台机器微基准约 40 ns/消息，流水线 A/B 落在噪声内；基准机尚未补跑 `--micro-observer`）。

### 结果

报告按机器分文件：

- 台式机（i7-14700KF，基准测试机）：[`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md) / [`PERFORMANCE.md`](PERFORMANCE.md)（v2.0.0 跨框架横评与参数扫描；历史归档见 [`archive/README.md`](archive/README.md)）

#### 2.1 优化批次 A/B（2026-12-18，master `a7a6049` → `10e4919`）

同一台机器、同一批参数、同一天连跑，基线是 `origin/master`（`a7a6049`）构建的二进制，
对照是本分支 HEAD（`10e4919`）。这段分支里的热路径改动是三条：逐跳计时改成指向
输入 `MessageMeta` 的 const 指针（不再按消息拷一份 map）、`RecentWindow` 预分配 +
`SpanMs()` O(1)、`MessageMetricsEnabled` 内联 + 池空转退避从 4096 次 yield 收到 64 次。
两个平台各跑一遍，因为计时链的降幅差别很大。

Windows 11 / i7-14700KF（8 P + 12 E，28 逻辑核）/ MSVC 19.4x Release x64；
WSL2 / Ubuntu / g++-11 / 28 核。命令统一为

```bash
pipeline_benchmark --topology linear --modules 6 --capacity 64 --cpus 8 --duration 5 --repeat 3
```

| 平台 | 档位 | master | HEAD | 变化 |
| --- | --- | --- | --- | --- |
| Windows | `--timings`（逐跳计时开） | 523,357 msg/s，11.04 µs/msg | **652,144 msg/s，8.91 µs/msg** | **+24.6%** |
| WSL2 | `--timings`（逐跳计时开） | 909,959 msg/s，6.59 µs/msg | **1,474,725 msg/s，4.07 µs/msg** | **+62%**（p50 274 → 157 µs） |
| Windows | 默认（计时关） | 3.416 M msg/s | 3.419 M msg/s | 持平 |
| WSL2 | 默认（计时关） | 4.355 M msg/s | 4.364 M msg/s | 持平 |

结论两句：收益全部落在**计时链打开**的档位（+25% / +62%），默认关计时的路径没有变化——
`EnableMessageMetrics()` 关着时那些代码本来就不执行，改的是它开着时的账本结构。
WSL 涨幅远大于 Windows，是因为 g++-11 对「每消息拷一份 `std::map`」的代价比 MSVC 更敏感；
两边都是同一份数值证据，不要跨平台混合解读。

池模式（`--pool-size 4`，8 模块 linear，`--capacity 16`，Windows 绑 8 核）单看 CPU 占用，
源端以 60 fps 定速时两种平台都只交 59 msg/s，所以比的是**处理这些帧花了几个核**：

| 平台 | 项目 | master | HEAD | 变化 |
| --- | --- | --- | --- | --- |
| Windows | `cores`（60 fps 定速） | 0.0234 | **0.0156** | **−33%** |
| WSL2 | `cores`（60 fps 定速） | 0.0387 | **0.0289** | **−25%** |
| Windows | 吞吐（不定速） | 3.433 M msg/s | 3.530 M msg/s | 噪声内 |
| WSL2 | 吞吐（不定速） | 3.965 M msg/s | 3.910 M msg/s | 持平 |

定速档省下来的是**空转轮次**：退避阶梯的 yield 段缩短后，池里没有活干的 slot 更早进入
`sleep_for(1 ms)`，于是每秒的忙等次数下降。不定速档没有空转，因此看不出差别。

波动与复现口径：两个平台各自 5 s × 3 取中位数，同配置重跑落在中位数 ±10% 内；
基线二进制分别是 Windows 的 `tmp/bench/baseline.exe`（最早）与 `baseline2.exe`（`32871d3` 前），
WSL 的构建树在 `/tmp/bb`（master）与 `/tmp/bh`（HEAD）。这些构建与脚本不入库，
换机器复测请按同一张表重新采集，不要把绝对值搬过去。

#### 2.2 注入路径：`Push()` 不再每条消息重建边列表

`Pipeline::Push()` / `TryPush()` 每喂一条消息都会问一次「这个 passive source 有哪几条输出边」。
原来的 `GetOutputQueues()` 是**按值返回 `std::vector`**，于是外部喂帧的拓扑在调用方线程上
每条消息多一次堆分配；现在这份列表在装配期（`Dispatcher::AddSubscriber`）就填好，两处调用
都改成拿 const 引用。

命令：`pipeline_benchmark --topology inject --modules 6 --capacity 64 --cpus 8 --push-mode {block,try}`，
Windows 11 / i7-14700KF / MSVC Release、WSL2 / g++-11，各自 5 s × 3、两轮交替：

| 平台 | push-mode | 改前 | 改后 | 变化 |
| --- | --- | --- | --- | --- |
| Windows | `block` | 2.53–2.64 M msg/s，2.30 µs/msg | **3.37–3.49 M msg/s，1.74 µs/msg** | **+33%**（p50 55 → 17 µs） |
| Windows | `try` | 2.95–3.02 M，2.02 µs | **3.50–3.61 M，1.65 µs** | **+19%** |
| WSL2 | `block` | 3.90–4.38 M | 4.24–4.31 M | +3.6%（四轮均值） |
| WSL2 | `try` | 4.28–4.47 M | 4.25–4.33 M | 噪声内 |

linear / diamond 拓扑不经过 `Push()`，同批复测没有变化（linear 6 3.45 M、linear 3 3.81 M、
diamond 2 分支 5.56 M）。

#### 2.3 测量陷阱：模块数超过可用核数

`--cpus 8` 在这台机器上是前 8 个逻辑核，也就是 **4 个 P 核**（超线程），所以 8 个模块本身
已经是 2× 过订阅。再加深，吞吐不是缓慢下降而是塌掉（`--capacity 8`）：

| 拓扑 | `--cpus 8`（4 物理核） | 不绑核（28 逻辑核） |
| --- | --- | --- |
| linear 8 模块 | 2.37 M msg/s | 3.25 M |
| linear 12 模块 | **35.7 k**（5.2 核，p50 4.4 ms） | 3.17 M |
| linear 16 模块 | **17.1 k**（4.7 核） | 3.09 M |

塌下去的是「每条边都 park→wake 一次」的链路：线程被反调度时，边队列的空转自旋还在烧 CPU，
每次交接都要等一次调度。把空转预算从 20 µs 压到 2 µs 能把 12 模块从 35.7 k 拉到 65.9 k，
但同一改动让健康的 linear 6（`--capacity 64`）掉 7%，因此**没有采用**。这个表的作用是口径：
深度阶梯一旦越过物理核数，读到的不是框架开销。

#### 2.4 边队列槽位 SoA 与 Push 准入原子化（2026-12-18）

两条改动：一条改边队列的内存布局，一条改外部注入的准入路径。基线是 `6d41aea`；改后分别是槽位拆分
`3ada4b5` 与 Push 准入 `28e6d24`（均在 `master` 历史中）。原始 `csv,/stat,/cov` 行未随仓库存档，
复测请按本节参数在目标机器重新采集。

测量口径：**两台机器各 5 轮、基线与改后交替跑**，每轮 `--duration 5 --repeat 3` 取中位，再对 5 轮取均值。
两台机器只比趋势，不比绝对值。

| 机器 | 系统 / 工具链 | 核 |
| --- | --- | --- |
| 台式机 | Windows 11 / MSVC 19.4x Release x64 | i7-14700KF，28 逻辑核，`--cpus 8` |
| 测试机 `192.168.1.17` | Ubuntu 22.04 / g++ 11.3 Release | 8 核，`--cpus 8` |

**(a) 槽位拆分（payload 环 + 元数据数组）**。原来 `Slot` 是 `storage(56 B) + seq(8) + claim(1)`，
MSVC 上 72 B、且 `new Slot[]` 只保证 16 B 对齐，所以 `Message` 每次入队/出队都跨两条 cache line。
现在 payload 单独成环并按 64 B 手工对齐（C++14 没有 aligned new，超额分配后对指针取整），
`sizeof(T) > 32` 才补齐到 64 B，小载荷保持紧凑；`seq`/`claim` 拆到 16 B 的 `SlotMeta[]`。

| 配置 | 台式机 | 测试机 |
| --- | --- | --- |
| linear 6 / cap 8 | **+8.8%**（CPU/msg −8.3%） | **+9.7%**（CPU/msg −9.1%） |
| linear 6 / cap 64 | **+7.2%**（CPU/msg −6.5%） | +4.1%（CPU/msg −3.9%） |
| diamond 2 / cap 64 | **+5.9%**（CPU/msg −5.3%） | **+5.7%**（CPU/msg −5.5%） |
| linear 6 / cap 64 / pool 4 | +3.6% | 未测 |

代价是每槽从 72 B 涨到 80 B（`Message` 档，+11%）；`int` 这类小载荷因为不再和元数据同行，
反而从 24 B 降到 20 B。

**(b) Push 准入与名字解析**。注入路径每条消息原来要拿两次 `pushMutex`（进出各一次）并做一次
`actorModuleMap` 字符串查找。现在准入是一个原子字（bit0=关闭，其余位=在飞计数，归零且**已关闸**
时才通知 Stop），名字解析走 `Start()` 时建好的一条不可变记录（名字比较命中即用，未命中才回落到
哈希查找并保留原来的三个错误码）。

| 配置 | 台式机 | 测试机 |
| --- | --- | --- |
| inject 6 / cap 64 / `block` | **+19.1%**（CPU/msg −15.7%） | **+12.0%**（CPU/msg −10.4%） |
| inject 6 / cap 64 / `try` | **+18.4%**（CPU/msg −15.4%） | **+14.1%**（CPU/msg −12.0%） |

台式机 5 轮明细（`block`）：改前 3.04–3.45 M（均值 3.25 M），改后 3.77–4.10 M（均值 3.87 M）；
`try`：改前 3.48–3.69 M（均值 3.56 M），改后 4.16–4.27 M（均值 4.21 M）。

> 口径提醒：这一节早先记录过 +15.9%/+13.0%，那是**只跑 2 轮**的样本，落在噪声里；5 轮交替后
> 回到 +19%/+18%。同一批还发现过一次「二进制比源码旧」的事故（源码 14:42 改完、exe 还是 06:22 的），
> 所以现在每次测量前都先确认构建真的重编了。

`IsPassiveSource()` 的判定从「每次 Push 求值」变为「`Start()` 求值一次」，这是本轮唯一的语义
变化：`Start()` 在全部 `Module::Init()` 之后运行，所以依赖 `Init()` 状态的重写仍然正确，运行期
再翻转该判定则不再生效。

同批被否掉的（都有实测）：`AddProcessCall()` 批量化（−2.2%，且破坏运行中快照的精确性）、
去掉拉取后的重复 stop 检查（−1.1%）、128 B payload 步长（−2.5%）、pop 侧预取下一槽（−1.5%）。
验证：MSVC 与 g++-11 各 278/278，Push/Stop/生命周期/队列四个 suite `--gtest_repeat=20` 共 1460 次
全绿；ThreadSanitizer 在改动前后各跑一遍，未新增数据竞争。

下面两张表是 1.0.0 收尾时的最小基线，**用旧工具测的、不满足现行规则**（无区间、无覆盖率断言、无裸基线），只作历史对照，不许跨机器或跨 commit 比较。

#### 本机 Windows / MSVC 实测（2026-11-17，旧工具：diamond 2 分支、仅 avg 延迟）

| 提交 | 平台 | capacity | 吞吐 (msg/s) | 平均延迟 (µs) |
| --- | --- | --- | --- | --- |
| `1594ccb` | Windows / MSVC 19.40 / Release / x64 | 8 | **3,495,318** | **5.318** |
| `1594ccb` | 同上 | 64 | 3,295,229 | 25.220 |

**测量协议**：先跑一次热身并丢弃，再连跑 3 次取中位数；每次固定跑满 10 s。同机多批测量落在
**2.965M–3.814M msg/s**，波动约 ±15%，所以前后对比必须同批测量；`capacity=64` 的延迟由排队深度决定，
本批 3 次的延迟是 14.5–30.8 µs。
`capacity=1` 是病态档位（每边只能排 1 条消息，吞吐在 2k–15k msg/s 之间随调度抖动），不作为指标记录。

#### 资源占用（同一拓扑，capacity=8，跑满 10 s）

| 指标 | 值 |
| --- | --- |
| 拓扑 | 线性 3 模块（source → passthrough → sink），**模块内无计算** |
| CPU | 10.0101 s 墙钟内 **38.86 s** CPU ≈ **3.883 个核**（16 逻辑核机器） |
| 每消息 CPU | 38.86 s ÷ 35,435,513 条 ≈ **1.097 µs** |
| 每多一个模块的 CPU | ≈ **366 ns**（3 个模块） |
| 常驻内存 | 工作集 **5.1 MB**，10 s 内不增长 |
| 进程线程数 | **8**（其中 3 个是模块 worker） |

**改动说明**：本次收尾改了三处——每消息级日志 DEBUG→TRACE、默认日志级别 DEBUG→INFO、逐模块计时链改为按需开启
（`PipelineContext::EnableMessageMetrics()`，默认关）。前两项不影响本基准（基准运行在 INFO，且日志不在热路径）；
第三项是本轮吞吐变化的主因：**开启时 capacity=8 中位约 1.33M msg/s，关闭后约 2.97M msg/s（约 2.2×）**。
（另一次 A/B 的关闭组测到 3.58M，本机同条件波动约 ±15%，比较时请同批测量。）

> 表里的 sha 是实测时的代码提交（`perf(module): make per-hop timings opt-in and default logs to INFO`）。重测时请新增一行，不要覆盖旧行。

### 历史结果（WSL2 / GCC 9.4，2025-07-19 及更早，仅作参考）

下面记录 `pipeline_benchmark` 的测试拓扑与历史数字（在 WSL2 上测得）。

为了评估 NexusFlow 框架的性能开销，项目内提供了一个基准测试脚本。该脚本用于测量在特定拓扑结构下，框架的消息**吞吐量**和端到端**平均延迟**。

### 测试拓扑

评测采用了一个经典的 **扇出/扇入 (Fan-out/Fan-in)** 拓扑结构，以测试框架的并行分发和数据汇总能力：



### 评测环境 (Benchmark Environment)

以下性能数据是在特定的硬件和软件环境下测得。在不同配置的机器上，您的结果可能会有所差异。

*   **CPU**: `Intel(R) Core(TM) i7-14700KF`
*   **核心数 (Cores)**: 28 (14 Cores x 2 Threads)
*   **L3 缓存 (L3 Cache)**: 33 MB
*   **内存 (Memory)**: 16 GB
*   **操作系统 (OS)**: Ubuntu 20.04.5 LTS WSL2
*   **内核版本 (Kernel)**: `6.6.87.2-microsoft-standard-WSL2`
*   **编译器 (Compiler)**: `g++ (Ubuntu 9.4.0-1ubuntu1~20.04.2) 9.4.0`

```bash 
# Release
--- Benchmark Results ---
Total Duration:   10.0005 s
Messages Processed: 1614764
-------------------------
Throughput:       161468 msg/s
Avg. Latency:     100.415 us
-------------------------

# Latest Release Result (2025.07.19)
--- Benchmark Results ---
Total Duration:   10.0004 s
Messages Processed: 2804190
-------------------------
Throughput:       280406 msg/s
Avg. Latency:     35.4208 us
-------------------------

```

### 说明

- **Total Duration**: 总测试时间。
- **Messages Processed**: 总处理消息数。
- **Throughput**: 吞吐量，即每秒处理的消息数。
- **Avg. Latency**: 平均延迟，即处理每条消息的平均时间。

### 注意

基准测试脚本仅用于评估 NexusFlow 框架的性能，实际使用时需要根据具体应用场景和需求进行调整。

# 线程池设计（`--pool-size N`）

> 目标：**用更少的线程跑出同样的吞吐**，不是提高吞吐上限。默认关闭（`pool = 0` 时
> 每模块一条线程，行为与 v1.0.x 完全一致）。

## 1. 开关与生命周期

- `PipelineContext::WithThreadPoolSize(n)`（链式）→ `Pipeline::Start()` 前设置（`Init()` 之后也生效）。
  `0` = 关闭；`n` = 池线程数。
- `Pipeline::Start()` 建池 → 把每个 `ModuleRuntime` 挂到池上（`AttachThreadPool`）→
  启动线程；`Stop()` 在按拓扑顺序等待全部模块的 Runtime 退出之后 `StopAndJoin()` 并清空池。
- 融合（join）模块**不进池**，仍独占线程：`ModuleRuntime::HasJoinInputs()` 为真时走原有
  `m_workThread`。
- 计数契约不变：每个模块仍固定由**同一条**宿主线程调用 `RunStep()`，计数器是
  `std::atomic<uint64_t>` 的 relaxed 读写，`PublishCounters()` 用 release fence，
  快照读取用 acquire fence（详见 `AGENTS.md §5`）。

## 2. 映射：谁和谁共享一条线程

| 模式 | 规则 | 用途 |
|---|---|---|
| `kContiguous`（默认） | `slot = i * n / total`，连续模块打包到同一线程 | 让相邻 stage 同线程，减少跨核交接 |
| `kRoundRobin` | `slot = i % n` | 仅用于对照实验（`--pool-map round-robin`） |

槽内遍历**下游优先**（`rbegin()`）：共享线程里的下游 stage 先把输出发出去，
上游才不会因为边满而空转。每个模块每轮最多 `kTurnBudget = 16` 次
`RunStep()`，防止一个热模块把同线程的其它模块饿死。

实测（MSVC，5 s × 3，L16cap8-p4）：连续映射比轮转高 **25%**；跨核次数
15 → 3 的收益被证实。

## 3. `RunStep()`：非阻塞单步

```
stopFlag  → MarkExited()，返回 PoolStepResult{}
join 模块 → 返回 PoolStepResult{}（不进池）
source    → 最多 16 个 turn：InvokeOnce(empty)，成功产出则 consumed room
stage     → room = OutputRoom(); room == 0 时本轮 RunStep 直接返回 blocked
            TryPullMessage()（只 tryPop，不等待）→ 空则停止
            InvokeOnce(message)，成功则 consumed room
每步返回 PoolStepResult{didWork, blocked}；池线程聚合 blocked
```

`InvokeOnce()` 统一记录本次 `Process` 调用（`AddProcessCall`/`failedTotal` 等），
源与 stage 都不再各自记账。`RunStep()` 的返回值取代了原来的
`RunStep() + BlockedOnOutputs()` 成对协议。一次 `RunStep()`
最多推进 16 个 turn，每个 turn 至多一次 `Process()` 调用，产出至多一个逻辑输出；
`didWork` 为真时发布计数器。`ThreadPool` 每个模块每轮最多调用 16 次 `RunStep()`。
`OutputRoom()` 返回**最紧**的有界输出边剩余槽位（无界边忽略，全无界返回
`SIZE_MAX`）。因为每条边只有一个生产者、每次调用最多发一条，room 只增不减，
所以按 room 单步执行精确且**零溢出、零丢弃**。

## 4. 退避策略（空闲与阻塞）

- **空闲退避阶梯**（`IdleBackoff::Wait()`，本槽无活可干且无背压）：

```cpp
if (m_rounds < 4096)                  { ++m_rounds; Pause(); }    // PAUSE，~50-70 us
else if (m_rounds < 4096 + 64)        { ++m_rounds; yield(); }
else                                  { sleep_for(1ms); }
```

- **阻塞背压退避**（`ThreadPool::Loop()` `blocked` 分支，输出边满）：

```cpp
if (blockedStreak < 4096)             { ++blockedStreak; Pause(); }
else                                  { std::this_thread::yield(); }
```

- **为什么阻塞分支不能无限 `Pause()`**：正常情况下下游几百周期内会取走一条，前 4096 轮 `Pause()` 保持零热路径开销；但在 Windows 满占核/SMT 争抢场景下（如 `--cpus 8` 配 `--pool-size 8`），若下游消费者被 OS 抢占，无限 `Pause()` 会把整个时间片耗死在自旋上（实测 18 模块 `C1-s16 --pool-size 8` 跌至 `65.9 k msg/s`、P99 `105 ms`）。超过 4096 轮后 `yield()` 可立刻把 CPU 让给下游消费者（恢复至 **1.42–1.83 M msg/s**，P99 降至 **1.18 ms**）。
- **为什么不用微秒**：Windows 上 `sleep_for(10µs)` 等于一次 1.9 ms 的 tick 停泊，
  而池线程没有唤醒源（`push` 不唤醒池线程），每次停泊就是这一级流水线停 2 ms。
  修复前后：MSVC L4cap16-p4 2.221 M → 3.019 M（**+36%**），p4/p0 68% → **93.6%**。
- **为什么 4096 轮 PAUSE + 64 轮 yield**：整链 3 M msg/s、每消息过 3 条边 → 单边到达间隔 ≈ 0.33 µs；burst 间隙在亚微秒到几微秒。4096 轮 PAUSE（≈50–70 µs）覆盖稳态间隙，随后仅短暂 yield 64 轮就停泊，避免长时间占用调度带宽（2026-12-18 从 4096 yield 收敛至 64，见 [`benchmarks/README.md`](../../benchmarks/README.md) §2.1）。
- **为什么不用条件变量**：池里一次交接间隔几十纳秒到几微秒，挂起/唤醒的内核
  往返比自旋贵；实测 cv 版本吞吐腰斩（2.03 M → 1.087 M）。

详细机制与平台差异见 [`../platform/windows.md`](../platform/windows.md)、
[`../platform/linux.md`](../platform/linux.md)。

## 5. 观测

`Pipeline::GetThreadPoolStats()` → `ThreadPoolSnapshot{roundsTotal, turnsTotal, blockedRoundsTotal, idleRoundsTotal}`，
基准在 `Stop()` 之前打印 `poolstats,<label>,<rep>,...`。

- `roundsTotal`：一次槽循环；`turnsTotal`：一次成功的 `RunStep`；
- `blockedRoundsTotal`：本槽本轮没有 worker 推进工作，且至少一个 worker 的 `RunStep` 因输出边无剩余 room（背压）返回 blocked；
- `idleRoundsTotal`：本槽本轮没有活干且没有 room 背压。

`Stop()` 在释放池之前把本轮最终 `ThreadPoolSnapshot` 保存到 Pipeline；`GetThreadPoolStats()`
停机后返回这份副本，下一次 `Start()` 时才清零。读法：`blockedRoundsTotal` 高说明背压、
`idleRoundsTotal` 高说明没喂饱；两者都是**次数**，不是时间。

## 6. 现状与边界

v2.0.0 双平台（`--cpus 8`）实测摘要（完整数据见 [`benchmarks/PERFORMANCE.zh-CN.md`](../../benchmarks/PERFORMANCE.zh-CN.md) §2.3 与 §3.8）：

| 场景（`--cpus 8`） | `pool=0` | `pool=4` | 结论 |
|---|---|---|---|
| `L4 cap 16`（Windows / WSL2） | 3.70 M* / 5.00 M | 3.66 M / 4.95 M | 99.0% / 99.0% |
| `L16 cap 8`（Windows / WSL2） | 14.5 k* / 47.6 k | **2.66 M** / **3.03 M** | 彻底消除 8 核过订阅雪崩 |
| 18 模块 `C1-s16`（Windows / WSL2） | 21.8 k* / 264.3 k | **2.63 M** / **2.91 M** | 反超 Taskflow 与 oneTBB `parallel_pipeline` |

- **静态连续映射的边界**：`kContiguous` 保证单写者计数与同槽零屏障本地队列，但在计算密集且模块数略大于池线程数（如 6 模块配 `pool=4`）时可能把两个计算 stage 分到同一槽位；核数充裕的计算密集流水线优先使用默认 `pool=0`，或改用 `ThreadPoolMapping::kRoundRobin`。
- **非目标**：替代动态工作窃取任务图；打破单线程模块归属契约。

## 7. 所有权与生命周期（开发计划 Q8 验证记录）

对应《v2.0.0.preview.2｜开发计划｜ModuleRuntime 合并》Q8：`ThreadPool` 持
`shared_ptr<ModuleRuntime>` 时，是否会形成 Pipeline / ThreadPool / Module / Context 的强引用环。
本节只记录核查结论，不改代码。

持有关系（箭头都是 `shared_ptr`）：

```
Pipeline::Impl ──▶ core::ThreadPool ──▶ ModuleRuntime (m_registered / m_workers)
      ├──▶ ModuleRuntime (actorOrderedNodes，ActorNode 是它的别名)
      └──▶ PipelineContext ◀── ModuleRuntime

ModuleRuntime ──▶ Module
              ──▶ PipelineContext
```

- `ModuleRuntime` 反向只持裸指针：`core::ThreadPool* m_pool`（`src/module/ModuleRuntime.hpp`
  的 `m_pool`，由 `AttachThreadPool()` 赋值），不参与 pool 的所有权。
- `Module` 与 `PipelineContext` 都不回指 Pipeline、Impl 或 ThreadPool：`PipelineContext` 的成员
  只有日志 sink 与 `Metrics`（`include/nexusflow/PipelineContext.hpp`）。
- `ThreadPool` 的两个 `shared_ptr` 容器只用于本轮运行；`ThreadPool::StopAndJoin()` 先 join 线程，再依次
  清空 `m_threads`、`m_workers[*]`、`m_registered`（`src/core/ThreadPool.cpp`）。

结论：所有权图是 DAG，从 `ModuleRuntime` 出发没有任何路径回到 `Pipeline::Impl` 或
`ThreadPool`，因此不存在强引用环。`Stop()` 的顺序（先按 Source→Sink 停每个 runtime 并等它的
loop 退出，再 `StopAndJoin()`）也保证 pool 里的 `shared_ptr` 不会在 worker 仍在 `RunStep()`
时被释放。注册/停止路径由 `ThreadPoolTest` 与 `PipelineStopTest` 覆盖。

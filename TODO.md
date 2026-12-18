# NexusFlow 路线图与待办

本文只放**长期路线图**：已完成结论、当前待办、改代码前的经验。

- 下一版还差什么、按什么顺序做 → [`NEXT-VERSION.md`](NEXT-VERSION.md)
- 基准数字、测量协议与测量机器 → [`benchmarks/README.md`](benchmarks/README.md)
- 构建/测试命令、用例基线、硬规则 → [`AGENTS.md`](AGENTS.md)
- 变更历史 → [`CHANGELOG.md`](CHANGELOG.md)

> 写条目前先在当前代码里确认它还成立。路径失效、结论被新契约推翻的条目直接删，
> 不要以"历史待办"的形式留着——上一版就是因为贴满已删文件而整体作废的。

---

## 1. 已完成（只留结论，过程在 CHANGELOG / ADR）

| 主题 | 结论 | 细节 |
| --- | --- | --- |
| 停止语义 | 只有同步 `Stop()`：生产者优先，逐阶段"关输出边 → 等输入空 → join"，无超时预算 | ADR-006、`CHANGELOG.md` |
| 单消息契约 | 一次 `Process()` 处理一条消息、至多一个逻辑输出；没有攒批与 `ProcessBatch` | ADR 0004 |
| 消息 | 复制共享 Payload Holder，可变访问直接写共享 Payload，独立副本靠显式 `Clone()` | ADR 0009 |
| 可观测性 | `nexusflow::Metrics` 单类 + `*Snapshot`；命名与并发规则以 `AGENTS.md` §5 为准 | [`docs/design/telemetry.md`](docs/design/telemetry.md) |
| 日志 | `Logging.hpp` 公开门面，不 include spdlog；后端在 `src/common/Logging.cpp` | `CHANGELOG.md` |
| 边队列 | 无锁 SPSC，非正容量回退 `ConcurrentQueue` | `include/nexusflow/common/SpscQueue.hpp` |
| 线程池（可选） | `PipelineContext::WithThreadPoolSize()`；不设置时仍是每模块一线程 | [`docs/design/thread-pool.md`](docs/design/thread-pool.md) |
| 目录 | 用例按域分组在 `tests/test/<area>/`；基准源码集中在 `benchmarks/` | 本仓库 |

仍在生效的不变式：

```text
edge.poppedTotal + edge.size <= edge.pushedTotal <= edge.poppedTotal + edge.size + edge.discardedTotal
```

- `discardedTotal` 只记在边上，**不要**计入任何模块的 `droppedTotal`：生产者已经把它算进
  `processedTotal` + `pushedTotal`，记给谁都是重复计账。
- `*Total` 在流水线生命周期内永不回退；`ResetMetrics()` 只清 water mark（`maxSize`）。

---

## 2. 当前待办

### 2.1 线程模型：默认仍是 1 线程/模块

- 现状：`src/module/ModuleRuntime.cpp:146` 的 `m_workThread = std::thread([this]() { RunLoop(); })`；
  共享池只在显式调用 `PipelineContext::WithThreadPoolSize()` 时启用。
- 待做：池化 + 模块亲和（同一模块固定同一宿主线程）、按 P 核/E 核摆放。
- 约束：必须保住 `AGENTS.md` §5 的"每计数器单写者"前提，以及停机时"生产者先关边、再 join"的顺序；
  共享线程后 per-module 的排水完成信号要重做。
- 验收：同机、同 commit 的线程数/吞吐曲线；`WorkerBehaviorTest` / `PipelineLifecycleTest` 全绿。

### 2.2 Join 分组缓存

- 已变化：双层哈希已经不在了。`src/module/ModuleExecutor.cpp:167` 的 `RunJoin()` 用
  `std::unordered_map<uint64_t, JoinGroup>`，组内是 `std::vector<JoinPart>`。
- 剩余：外层 map 每帧的哈希与分配、半凑齐状态的峰值内存（`GetSnapshot()` 看不到，
  用进程 RSS 或临时统计，统计代码不要入库）。

### 2.3 空闲/超时等待的定时器地板

- 现状：`ModuleExecutor.cpp:503/522` 用 `sleep_for(sourceIdleMs)`（默认 1 ms）；
  `src/core/ThreadPool.cpp:75` 退避仍是 `sleep_for(1ms)`；`SpscQueue::kParkTimeoutMs` 做兜底。
- 待做：空闲等待换成高精度可等待定时器（Windows）/ `eventfd`（Linux），正常唤醒走事件，超时只兜底。
- 验收：100 msg/s 持续 30 s，p99 < 2 ms。

### 2.4 快照字符串

- 现状：`include/nexusflow/Stats.hpp` 只有 `ToString()`，`GetSnapshot()` 与 `ToString()` 各拼一次。
- 待做：`AppendTo(std::string&)`。

### 2.5 Metrics 窗口容量

- 现状：`src/common/Metrics.cpp:17` 的 `kRecentCapacity = 1024` 是编译期常量，p95/p99 的可信度直接绑在它上面。
- 待做：容量可配，并在 `docs/design/telemetry.md` 写明窗口大小与可信度。

### 2.6 错误上下文（`Result`）

- 现状：`include/nexusflow/ErrorCode.hpp` 是 9 值裸 `enum`；`Init/Start/Stop/DeInit` 只能返回它。
- 待做：引入携带上下文的 `Result`。**破坏性变更**，走 major 版本，同步改 `PipelineBuilder`、
  `examples/`、扩展与全部用例。
- 未确认：是否仍用"源码内化 `yangzeelong/Containers`"的方案，见 [`NEXT-VERSION.md`](NEXT-VERSION.md) 决策节。

### 2.7 明确不做

- **仓库层清理**（73 个本地分支 / 6 个 worktree / 2 个 stash）：2026-12-18 决定整体跳过。
  全量 ref 已备份为 `tmp/backup/all-refs-20261218.bundle`（`tmp/` 不入库）。
- **examples 2/3 号公共模块抽取**：11 个同名文件里只有 3 个真正相同，实现文件各不相同；
  抽公共头会造成"头文件共享、实现各写一份"的隐性耦合，比重复更糟。

---

## 3. 经验（改代码前先看）

| 坑 | 表现 | 处理 |
| --- | --- | --- |
| 陈旧 MSBuild 节点 | 构建显示 exit 0，但改动没进二进制 | `Get-Process MSBuild \| Stop-Process -Force` |
| 陈旧 `.obj` | 改了测试，exe 还是旧断言 | 删掉 `build\tests\nexusflow_tests.dir\Release\<File>.obj` 后重建 |
| `Copy-Item` 还原源码 | 文件 mtime 跟着回退，MSBuild 认为源码比 `.obj` 旧 → 静默不重编 | 还原后 `(Get-Item <file>).LastWriteTime = Get-Date`，并删对应 `.obj` |
| `--parallel` 参数写错 | 构建 exit 1 且**什么都没编** | 永远 `--parallel 16` |
| PowerShell 改写文件 | UTF-8 被转 GBK，出现 U+FFFD / U+00BE | 用 `[System.IO.File]::ReadAllBytes` + `UTF8Encoding($false,$true)`；改完扫 `[char]0x00BE` |
| 测试运行弹控制台 | 阻塞或看不到输出 | `Start-Process -PassThru -WindowStyle Hidden -RedirectStandardOutput/Error` |

停机相关的三个坑（都让实现回退过）：

- **不要让 worker 在"输入全关且取空"时自行退出**：与一次已通过 shutdown 检查的在途 push 竞态，
  那条消息落地时消费者已经退出。
- **源必须"先关输出边、再 join"**：下游若是从不消费的 sink，源会永久卡在 push 里。
- **`clear()` 只能在确认没有线程使用队列时调用**，且它必须先析构残留元素再归零索引。

写文档的坑：

- 不要在 `TODO.md` / `NEXT-VERSION.md` 里贴具体行号：重构后必定失效，写"文件 + 符号名"。
- `docs/` 已入库并受 `python tools/check_docs.py` 校验（相对链接必须指向存在的路径）。
- 不要为了让测试通过而改测试语义（`AGENTS.md` §6.4）。

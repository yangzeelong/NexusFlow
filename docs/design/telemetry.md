# NexusFlow 运行期指标速查（telemetry.md）

本文件与实现同源，随代码一起入库（见 [`../README.md`](../README.md)），
所以可以随便改。它记录的是**现在已经落地的代码**；命名与并发规则的权威表述在
[`../../AGENTS.md` §5](../../AGENTS.md)，设计取舍见 [`../adr/`](../adr/README.md)。

---

## 0. 三套命名空间

| 命名空间 | 谁写 | 谁读 | 回答什么问题 |
| --- | --- | --- | --- |
| 边（edge） | 队列自己（`SpscQueue::push/pop` 顺手更新 head/tail） | `Pipeline::GetSnapshot()` | 这条边现在积压多少？累计过了多少条？ |
| 模块（module） | 该模块的 worker 线程 | `Pipeline::GetSnapshot()` | 这个模块处理了多少、丢了多少、抛了多少？ |
| 指标（metric） | 模块自己或框架（`GetMetrics().AddSample` / `IncrementCounter`） | `GetSummary()` / `GetAllSummaries()` / `GetCounter()` / `GetAllCounters()` | 这个模块自报的耗时/计数（例如推理 p95）分布如何？ |

三者的连接点只有名字：边的 `from`/`to` 是模块名，模块自报的指标名必须以
`<模块名>.` 开头。这样日志里一行 `sink process=...`、一行 `detect.infer p95Ms=...`
和一行 `source -> sink max=...` 能对得上同一个模块。

---

## 1. 后缀规则（写新字段前先读这一节）

| 后缀/形式 | 语义 | 例子 | Prometheus 侧 |
| --- | --- | --- | --- |
| `*Total` | 累计计数，只增不减；**两次快照相减**才有意义 | `pushedTotal`、`processTotal`、`droppedTotal` | counter → `_total` |
| `*Sum` | 值的累加和（不是"发生了几次"） | `sumMs` | counter / `_sum` |
| 无后缀的名词 | 快照里的裸名就是"此刻"（gauge） | `size`、`capacity` | gauge |
| `max*` | 自上次 reset 以来的极值（water mark；reset 基线为当时队列深度） | `maxSize` | gauge |
| `*Ms` | 单样本/分位数的服务时间（毫秒），不是累计 | `minMs`、`maxMs`、`p95Ms` | histogram 派生 |

三条硬规则：

1. **累计量必须带后缀**，其余一律不加（不发明 `*Current`、`*Peak`、
   `highWaterMark`）。
2. **快照与聚合结构分名**：运行期快照用 `*Snapshot`（`EdgeSnapshot` / `ModuleSnapshot` /
   `PipelineSnapshot`），队列计数用 `QueueStats`，采样聚合用 `Summary`。对外指标入口统一为
   `nexusflow::Metrics` 类（`include/nexusflow/Metrics.hpp`）；不要再新增
   别的 `Metrics*Collector`/`Profiler` 包装层。
3. **模块自报指标名必须带模块名前缀**（`"detect.frames"`），context 是整条流水线
   共享的，裸名会撞。

---

## 2. 快照（`include/nexusflow/Stats.hpp`）

取法：`Pipeline::GetSnapshot()`。它是**纯值**，每秒拿一次不心疼。

```cpp
nexusflow::PipelineSnapshot snap = pipeline->GetSnapshot();
std::cout << snap.ToString() << std::endl;
pipeline->ResetWatermarks();   // 只清 maxSize（重置为当前队列深度），*Total 不回退
```

### `EdgeSnapshot`（每条边一份）

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `from` | `std::string` | 上游模块名 |
| `to` | `std::string` | 下游模块名 |
| `capacity` | `std::size_t` | 队列容量，`0` 表示无界 |
| `size` | `std::size_t` | 此刻积压的消息数 |
| `maxSize` | `std::size_t` | 自上次 `ResetWatermarks()` 以来最深的积压（重置基线为当时的 `size`） |
| `pushedTotal` | `std::uint64_t` | 累计 push 成功次数 |
| `poppedTotal` | `std::uint64_t` | 累计 pop 成功次数 |
| `droppedTotal` | `std::uint64_t` | 运行期丢在该边上的消息：`kDropCurrent` 拒收（从未进入队列）+ `kDropOldest` 淘汰 |
| `discardedTotal` | `std::uint64_t` | 停机丢掉的：Stop 清理的 backlog + 队列关闭后拒收的推送 |

`Name()` 返回 `"from -> to"`，只给展示用；**反查请用 `from`/`to` 字段**。

### `ModuleSnapshot`（每个模块一份）

| 字段 | 含义 |
| --- | --- |
| `name` | 模块名 |
| `processTotal` | `Process` 调用次数：成功与失败都算，Source 空转也算一次；成功数 = `processTotal - failedTotal` |
| `droppedTotal` | 无法归属到输出边的模块内部丢弃：Join 超时、Stop 清理 Join 私有缓存、Pull 后观察到 Stop |
| `joinExpiredTotal` | `droppedTotal` 的子集：Join 组超时丢弃的已到达消息条数（按消息计，不是按组计） |
| `failedTotal` | `processTotal` 的子集：`Process` 抛异常的调用次数（按调用次数算，不按消息数） |
| `exitLoopMs` | 最近一次 Stop 等待该模块 worker 离开循环的耗时（毫秒）；`Start()` 清零 |
| `SucceededTotal()` | 成功调用数（`processTotal - failedTotal`，实时快照下下限钳到 0；静默时精确） |

恒等式（`PipelineMetricsTest.EdgeCountersReconcileWithBothEnds` 守着）：

```text
source.processTotal >= source 成功产出的条数 + source.droppedTotal   // 空转也计一次调用；仅主动 source
edge.poppedTotal + edge.size <= edge.pushedTotal
edge.pushedTotal <= edge.poppedTotal + edge.size + edge.droppedTotal + edge.discardedTotal
edge.poppedTotal >= sink.processTotal
```

第一条是**不等式而不是等式**：主动 Source 每次调用最多产出一条消息，但没有产出时也照样算一次
`Process` 调用，所以调用数只会大于等于产出数。Passive source 的消息由 `Pipeline::Push()`
直接写入输出边、不经过该模块的 `Process()`，因此不适用于这条对主动 source 的恒等式，应看边
的 `pushedTotal`。边的账本是**双边不等式**：`droppedTotal`
包含「队列已满被 `kDropCurrent` 拒收（从未进入 `pushedTotal`）」与「`kDropOldest` 淘汰」，
`discardedTotal` 包含「Stop 清理的 backlog」与「队列已关闭被拒收（同样从未进入 `pushedTotal`）」，
因此 `pushedTotal` 只能以 `poppedTotal + size + droppedTotal + discardedTotal` 为上界，
不能写成一个单一等式（契约见 `EdgeSnapshot::droppedTotal` / `discardedTotal`）。
第四条同理，这是故意的：消费者先把消息 `poppedTotal` 取走（先 +1），再进入 `Process` 记账，`Stop()` 不打断已经进入的调用，所以一次
运行**允许**在「已取走但还没记账」这个缝隙里结束。`Stop()` 返回 `SUCCESS` 且所有 worker 退出后，
普通单输入 sink 满足 `sink.processTotal + sink.droppedTotal == edge.poppedTotal`（测试直接断言）；
Join sink 的 `processTotal` 按合并后的消息计数，不与单条输入边的 `poppedTotal` 逐边对账。

### `PipelineSnapshot`

`name`（图名）+ `edges` + `modules` + `stopPipelineMs`（最近一次 Stop 墙钟耗时，毫秒；`Start()` 清零）+
`code` / `msg`（本轮执行结果，`Start()` 重置）+ `ToString()` / `AppendTo(std::string&)`（一行，给日志用，**格式不稳定，别解析它**）。

### 读出来的数可能"不真实"

`GetSnapshot()` 先读模块、后读它写出去的那条边。所以能得到的最坏情况是
"pushed 已经 +1、popped 还没跟上"——一个**从未同时存在**的组合。反过来读就会
看到凭空出现的消息。要精确对账，先 `Stop()` 并确认它返回 `SUCCESS`、所有 worker 已退出，
再取（若某个模块停止失败，`StopInternal()` 会继续停完其余模块并返回失败码，推迟清队列与
切换停止态直至重试成功，仅「从 `Stop()` 返回」不等于管线已静默）。

`ResetWatermarks()` **只清 water mark**（`maxSize`，重置为当前队列深度）；`*Total` 在流水线生命周期内
永不回退，`Start()` 重新启动也不清零。

---

## 3. 指标（`include/nexusflow/Metrics.hpp`）

对外只有 `nexusflow::Metrics` 一个类。它内部按名字维护两张表：计数器和数值样本；
样本表同时承载计时器（计时器就是“记录 elapsed ms 的样本序列”）。
`PipelineContext::GetMetrics()` 返回当前 pipeline 的 `Metrics` 实例；无 pipeline 上下文的
独立 `ModuleRuntime` 回退到进程级 `Metrics::Instance()`。

```cpp
auto& metrics = GetContext()->GetMetrics();
metrics.AddSample(GetModuleName() + ".infer", elapsedMs);

// 直接计时（带打印策略；作用域形式用 metrics.ScopeTimer(...)）
metrics.StartTimer(GetModuleName() + ".infer",
                   nexusflow::TimerPrintPolicy::EveryMs(5000));
DoInference();
metrics.EndTimer(GetModuleName() + ".infer");
```

`Summary` 字段：

| 字段 | 含义 |
| --- | --- |
| `name` | 指标名 |
| `itemsTotal` | 累计 item 数（每条样本按 `items` 计数，默认 1；一次 `items=N` 就 +N） |
| `sum` | 所有样本值的累加和（不是 `total`：它是值的累加） |
| `last` | 最近一次样本的单条值 |
| `average` / `min` / `max` | 全程的单条样本统计；`average = sum / itemsTotal` |
| `p95` / `p99` | 最近滑窗（默认 `kDefaultRecentCapacity = 1024`，可通过 `Metrics(recentCapacity)` 构造参数配置）内的分位数，不是全程 |
| `windowSamples` / `windowSpanMs` | 该窗口内的样本记录数（不是 item 总数）与墙钟跨度 |
| `file` / `line` | 第一次测量/样本记录的调用点 |

`GetSummary(name, summary)` 返回是否存在该序列；`GetAllSummaries()` 返回全部非空
序列；`GetSamples(name)` 返回最近窗口内按时间顺序排列的单条值。`AddSample` 的
`items == 0` 按 1 计。计数器是独立表：
`IncrementCounter(name, delta)`、`GetCounter(name, counter)`、
`GetAllCounters()`。`Reset()` 同时清空两张表。

`StartTimer`/`EndTimer`/`IncrementTimerItems` 的活动计时器状态是线程局部的，必须同一线程配对
（`TimerScope` 不可跨线程传递）；`Metrics` 实例必须比任何尚未结束的 `TimerScope`/`StartTimer`
活得更久。`Reset()` 只清当前实例的两张表，不取消当前线程上未结束的活动计时器。

### 框架内置的模块级计时标签

配置了 `moduleMetrics: true` 的模块由框架自己计时，标签固定为 `<MODULE>_PROCESS` 与
`<MODULE>_WAIT`（模块名在前，后缀区分计时区间）。模块名先规范化为 ASCII 标识符：保留
字母、数字和下划线，小写转大写，其它字符逐一替换为 `_`（按 UTF-8 码点计：一个非 ASCII
字符对应一个 `_`），数字开头补 `_`。

`Pipeline::Init()` 会预检所有启用 `moduleMetrics` 的模块，规范化后标签冲突时 Init 直接
返回失败并报告两个原始模块名与冲突标签，不会把两个模块的样本混进同一个聚合。未启用
`moduleMetrics` 的模块不参与该预检。

同一模块在启用 `moduleMetrics` 时还会记录三个累计计数器：
`<MODULE>_DROPPED`、`<MODULE>_FAILED`、`<MODULE>_JOIN_EXPIRED`。
它们通过 `Metrics::GetCounter()` / `GetAllCounters()` 读取，不进入样本序列；
`<MODULE>_PROCESS` 的 `itemsTotal` 仍表示 `Process()` 调用次数。

### 逐消息计时（Module 私有实现）

`PipelineContext::EnableMessageMetrics()` 是唯一开关，打开逐消息计时。成功提交的输出
消息在 `MessageMeta::GetMessageTimings()` 中携带按模块名索引的 `Process()` 耗时
（毫秒），并随消息向下游传播；计时状态与提交逻辑由 `Module` 私有实现，不再有独立的
`MessageProfiler` 类，`MessageMeta` 中的 map 仍采用写时复制。该功能与 `moduleMetrics`
的聚合计时器分开：它默认关闭，不会写入 `Metrics`。

### 没有 QPS 字段，自己算

`Summary` 故意不带吞吐：QPS 需要一段墙钟时间跨度，采样统计里没有。

```cpp
nexusflow::Summary a, b;
GetContext()->GetMetrics().GetSummary("detect.infer", a);
std::this_thread::sleep_for(std::chrono::seconds(1));
GetContext()->GetMetrics().GetSummary("detect.infer", b);
const double itemsPerSecond = static_cast<double>(b.itemsTotal - a.itemsTotal);   // Δt = 1 s
```

边缘同理：`(snap2.edges[i].pushedTotal - snap1.edges[i].pushedTotal) / Δt`。
若只想在日志里看当前窗口的吞吐，用 `TimerPrintPolicy::Interval(n)` 传给 `StartTimer()`
或 `ScopeTimer()`——那个策略自己知道窗口。

---

## 4. 模块自报指标（`PipelineContext`）

```cpp
auto& metrics = GetContext()->GetMetrics();
metrics.AddSample(GetModuleName() + ".frames", 1.0);

// 读回聚合、全部聚合或最近窗口的原始样本
nexusflow::Summary frames;
if (metrics.GetSummary("detect.frames", frames)) { ... }
std::vector<nexusflow::Summary> all = metrics.GetAllSummaries();
std::vector<double> recent = metrics.GetSamples("detect.frames");
```

`Summary` 的 `itemsTotal` / `sum` / `average` / `min` / `max` 表示累计聚合，
`p95` / `p99` 与 `windowSamples` / `windowSpanMs` 表示最近滑窗（默认 1024 个样本，构造可配）；
`file` / `line` 保留第一次记录的调用点。`GetAllSummaries()` 只返回有样本的序列，
`GetSamples()` 只返回最近窗口内的原始值（按时间顺序）。没有句柄 API：名字就是键，
所有写入和读取都经 `Metrics` 的单把互斥锁。

---

## 5. 并发模型

计数器的类型、内存序与发布/观察规则以 [`../../AGENTS.md` §5](../../AGENTS.md) 为准，
本节只留速查：模块计数在 `ModuleCounters`（`std::atomic<std::uint64_t>`，写端
relaxed `fetch_add`，读端先 `ObserveCounters()` 再 relaxed `load`）；边的
`pushedTotal` / `poppedTotal` / `maxSize` 由 `SpscQueue` 内的原子持有；`Dispatcher`
的丢帧计数按边各持一个原子。

- 写者每个循环迭代结束调一次 `PublishCounters()`（release fence）；读者先
  `ObserveCounters()`（acquire fence）再读。两对 fence 之间没有原子握手，可见性由
  每个计数器自身的 relaxed 原子保证，fence 只影响重排。
- `RecordDropped()` 这类"对外可写"的入口第一次被第二个线程调用时，用一次 CAS 把
  `m_counterWriters` 由 1 翻到 0：写者数量是**检测**出来的，不是约定。
- 读到的组合可能从未同时成立（见 §2），所以顺序固定为模块 → 边。

---

## 6. 字段 → Prometheus 映射（**未实现**，仅备查）

导出层（`MetricsExporter` / `ToLine` / `ToJson` / `ToPrometheus`）按用户决定**不做**。
若将来要接，映射应该集中在一处，规则是 `*Total → _total`、`*Sum → _sum`、
`*Ms → _seconds`、裸 gauge 不加后缀：

| 结构体字段 | Prometheus 名 | `# TYPE` |
| --- | --- | --- |
| `EdgeSnapshot::pushedTotal` | `nxf_edge_pushed_total{from,to}` | counter |
| `EdgeSnapshot::poppedTotal` | `nxf_edge_popped_total{from,to}` | counter |
| `EdgeSnapshot::size` | `nxf_edge_size{from,to}` | gauge |
| `EdgeSnapshot::maxSize` | `nxf_edge_max_size{from,to}` | gauge |
| `ModuleSnapshot::processTotal` | `nxf_module_process_total{module}` | counter |
| `ModuleSnapshot::droppedTotal` | `nxf_module_dropped_total{module}` | counter |
| `Summary::sum`（计时器为毫秒） | `nxf_metric_sum_seconds{name}` | counter |
| `Summary::p95`（计时器为毫秒） | `nxf_metric_p95_seconds{name}` | gauge |

---

## 7. 归属速查

| 想问的问题 | 找谁 |
| --- | --- |
| 这个模块被调用了多少次？ | `ModuleSnapshot::processTotal`（成功数 = `processTotal - failedTotal`） |
| 累计丢了多少条？多少次抛异常？ | `ModuleSnapshot::droppedTotal` / `failedTotal` |
| 这条边现在积压多少？最深积压过多少？ | `EdgeSnapshot::size` / `maxSize` |
| 现在每秒多少条？（瞬时） | 两次快照相减除以 Δt，或用 `TimerPrintPolicy::Interval` 打印的窗口值 |
| 这帧推理花了多久？p95 多少？ | `Summary::average` / `p95`（计时器单位毫秒） |
| 模块自己报的指标？ | `PipelineContext::GetMetrics().GetSummary()` / `GetAllSummaries()` |
| 为什么 `Stop()` 之后还有残余？ | 先 `Stop()` 再 `GetSnapshot()`，看 `edge.discardedTotal`（Stop 清理 backlog + 关闭后拒收）与 `edge.size`，模块侧看 `ModuleSnapshot::droppedTotal` |

---

## 8. 改了指标之后要跑什么

```pwsh
cmake --build build --config Release --parallel 16
Start-Process .\build\tests\Release\nexusflow_tests.exe -PassThru -WindowStyle Hidden `
  -RedirectStandardOutput build\snap.log -RedirectStandardError build\snap.err
```

- 动了计数器/快照：必须跑 `PipelineMetricsTest.*`（里面有跨层对账的
  `EdgeCountersReconcileWithBothEnds`）与 `PipelineContextTest.*`。
- 动了热路径（`ModuleRuntime.cpp` 的迭代体、`SpscQueue`、`Dispatcher`）：再跑
  `pipeline_benchmark --duration 3 --repeat 3`（同拓扑/容量/推送模式）对比吞吐/延迟；微基准用
  `nexusflow_benchmarks --benchmark_min_time=3s`。前后数字必须同机、同
  commit、同参数，不要引用别的机器上的绝对值。
- 改了源码里被变异测试改过的文件，先删对应的 `.obj` 再编译，否则 exe 里还是旧的断言。

# Changelog

本文件记录 NexusFlow 的对外变更。格式参考
[Keep a Changelog](https://keepachangelog.com/)，版本号遵循
[Semantic Versioning](https://semver.org/)。v1.0.0 起，公开头文件
(`include/nexusflow/`) 中的 API 按 semver 承诺。

## [Unreleased]

### Changed

- **breaking**：`nexusflow::Config` 改为类型化配置树（Null / Bool / Int / UInt / Double / String / Array / Map，内部不再使用 `Any` map）。删除 `Reset()`、`Add()`、`GetValueOrDefault()`、`GetConfigMap()`；新增 `Set()`、`Get<T>(path, out)`（读到返回 `true` 并写入 `out`，缺失/类型不符/越界返回 `false` 且 `out` 不变）、`GetOr<T>(path, fallback)`、`Has()`、`IsMap()`、`Section()`、`Keys()`。`Get<T>` 支持标量、`std::vector<T>` 与 serde 结构体。
- **breaking**：移除 `fusionTimeoutMs` 旧拼写兼容，仅读取 `joinTimeoutMs`。
- 新增公开头文件 `include/nexusflow/ConfigSerde.hpp`：`NEXUSFLOW_SERDE` / `NEXUSFLOW_SERDE_REQUIRED` 注册结构体字段解析，`FindUnknownKeys<T>()` 检查未知键。字段缺省保留成员默认值；已存在但无法按字段类型读取（或必填字段缺失）时整个 `Get<T>()` 返回 `false`。
- `GraphUtils` 直接将 YAML 模块配置转换为类型化 `Config`：引号标量保持字符串、整数保真到 64 位、小数存储为 double（不再收窄为 float）；`convertYamlNodeToAny()` 更名为 `convertYamlNodeToConfig()`。

### Migration

- `Config::Reset(map)` / `Config::Add(key, value)` → `Config::Set(path, value)`（点分路径自动创建嵌套 map）或 `Config::Map` 构造。
- `Config::GetValueOrDefault<T>(key, default)` → `config.GetOr<T>(key, default)`（或先给变量赋默认值再 `config.Get(key, value)`，失败时保持原值）。
- `Config::GetConfigMap()` → `Config::Keys(path)` / `Config::Section(path)`。点号是路径分隔符，连续/首尾点号会被忽略（`a..b` 等同 `a.b`）：原先扁平插入的带 `.` 键改写为嵌套 `Set`，含 `.` 的字面键不可用路径寻址。
- `GraphUtils::convertYamlNodeToAny` → `convertYamlNodeToConfig`。
- `fusionTimeoutMs` → `joinTimeoutMs`。
- 公开枚举值统一 `k` 前缀：`ConfigValueType::kNull/kBool/kInt/kUInt/kDouble/kString/kArray/kMap`。
- 结构体解析：包含 `<nexusflow/ConfigSerde.hpp>`，用 `NEXUSFLOW_SERDE(Type, fields...)`（字段默认可选，缺省保留成员默认值）或 `NEXUSFLOW_SERDE_REQUIRED(Type, fields...)`（每个 key 必须存在）注册；单结构体最多 32 个字段；`FindUnknownKeys<T>()` 检查未知直接子键；宏必须在全局作用域展开。

## [2.2.0] - 2026-12-30

### Added

- 正式导出并安装内置的 header-only `bb-core` 目标 `Nexusflow::bb_core`（保留 `BB::Core::cli` 别名兼容基准程序）：`cmake/3rdparty/bb-core.cmake` 不再受限于 `WITH_BENCHMARK=ON`，`cmake --install` 同步安装 `include/bbcore/**` 与 `licenses/bb-core/LICENSE`，扩展工程及下游 `find_package(Nexusflow CONFIG)` 可直接链接使用（PR #104）。

### Changed

- 移除 `ModuleRunOptions` 中的旧版保留配置键黑名单，不再误拦扩展模块自定义配置键（PR #103）。

## [2.1.0] - 2026-12-26

### Added

- 新增模块空闲超时钩子 `Module::GetNextIdleDeadline()` 与 `Module::OnIdleTimeout()`（ADR-001），使需要定时/事件驱动轮询的模块在无新输入到达时也能按期唤醒（PR #102）。

### Fixed

- 通过 `QueryIdleDeadline` 隔离 `GetNextIdleDeadline()` 异常，并在空闲钩子路径中保持 `processTotal >= failedTotal` 计数不变量（PR #102）。

## [2.0.0] - 2026-12-19

Pipeline 生命周期收敛为单一同步、立即停止语义（ADR-0012）：删除 `Cancel()`、Graceful
Drain、`OnStop` 模块回调与 `PipelineContext` 停止 token，统计快照改用 `code`/`msg` 表达
本轮执行结果。

Message 不再承担 Copy-on-Write（ADR-0009）：复制共享 Payload Holder，可变访问直接写共享
Payload，独立副本只能通过显式 `Clone()` 取得。

### Removed

- **breaking**：删除公开指标类 `profiling::MetricsCollector` 与头文件
  `include/nexusflow/MetricsCollector.hpp`；删除 `MetricSamples`、`TimerHandle`、
  `CounterHandle` 及 `PipelineContext` 的 `Profiler()`、`Intern()`、`Record()`、
  `GetReportedMetrics()`、`GetReportedMetricCount()`、`FindMetric()`、`ForEachMetric()`
  接口，统一迁移到 `nexusflow::Metrics` 与 `PipelineContext::GetMetrics()`。
- **breaking**：删除 `include/nexusflow/Metrics.hpp` 中的 `TIMER_*` 宏
  （`TIMER_START`、`TIMER_STOP`、`TIMER_START_AVERAGE_MS`、`TIMER_START_AVERAGE_N`、
  `TIMER_STOP_AVERAGE`、`TIMER_INCREMENT_AVERAGE`、`TIMER_START_INTERVAL`、
  `TIMER_STOP_INTERVAL`、`TIMER_SCOPE`、`TIMER_SCOPE_AVERAGE_MS`、`TIMER_ADD_ITEMS`）；
  宏原先写入进程级 `Metrics::Instance()`，现改为显式调用
  `PipelineContext::GetMetrics()` 或 `Metrics::Instance()` 的计时/样本方法。
- **breaking**（ADR-0012）：删除 `Pipeline::Cancel()` 与 Graceful Stop/Drain 语义；唯一公开
  停止入口 `Pipeline::Stop()` 采用立即停止语义：关闭 Push 入口、全局 shutdown 队列并等待
  已进入的 Push 退出，按 Source → Sink 拓扑顺序同步停止 Actor/Worker，最后停止并 join
  ThreadPool、清理队列 backlog（计入 `EdgeSnapshot::discardedTotal`）。
- **breaking**（ADR-0012）：删除 `Module::OnStop()`、`Module::HasStopWork()`、`ModuleStopKind`
  与 `Worker` 的停止回调路径；停止过程不调用任何模块停止回调。
- **breaking**（ADR-0012）：删除 `PipelineContext::RequestStop()` / `StopRequested()` /
  `RequestInputStop()` / `InputStopRequested()` / `RequestCancel()` / `CancelRequested()`；
  不提供 `IsStopping()` / `StopToken()` 替代接口。
- **breaking**（ADR-0012）：删除 `PipelineSnapshot::drainComplete` / `reason` /
  `executionSucceeded` / `errorModule` / `errorCode` 与 `ModuleSnapshot::drainInputsMs`、
  `StopReason`、内部 `StopReport` 与 per-run baseline 差分。
- **breaking**：移除 `Message` 的隐式 Copy-on-Write。`Mut<T>()` / `MutPtr<T>()` 不再在 Holder
  被共享时 detach 或复制 Payload，它们直接修改当前共享 Payload；所有共享同一 Holder 的
  Message 别名都能观察到修改。需要独立数据时先调用 `Message::Clone()`。
- 删除仅为 Payload COW 服务的 `detach_if_shared()` 与 `Model<T>` 的 copy-constructible
  `static_assert`。依赖「`Mut` 自动隔离」的代码必须改为显式 `Clone()`。
- **breaking**：清理未使用代码，删除以下公开符号：头文件
  `include/nexusflow/TypeTraits.hpp`（`nexusflow::is_any_of`，也不再由
  `Nexusflow.hpp` / `Module.hpp` 间接包含）、`nexusflow/log::OS_SEP` 宏、
  `SpscQueue::IsOverwriteOldest()` 与 `SpscQueue::isEventDriven()`。同时删除
  未使用的内部接口（`MessageQueuePtr`）与注释代码块；内部类 `Dispatcher` 的
  构造函数不再接收未使用的 `ViewPtr<Config>` 参数（该类不属于公开 API）。
- **breaking**：移除内置扩展 `extensions/aifootball`（AI-Football SDK、离线 demo、Python
  touch-evaluation 工具链）；`-DNEXUSFLOW_EXTENSIONS=aifootball` 现在在配置阶段
  `FATAL_ERROR`，`extensions/` 只保留扩展机制与文档。
- **breaking**：删除无参 `PipelineBuilder::Build()`（标记为 `= delete`）；此前该重载仅在
  运行期打日志并返回 `nullptr`，现在在编译期直接要求传入正数边容量 `Build(capacity)`。
- **breaking**：删除 `ErrorCode::FAILED_ALREADY_START`，改名为
  `ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE`（仅在上轮 worker 尚未退出时返回；对运行中的
  pipeline 再次 `Start()` 仍是幂等 `SUCCESS`）。

### Added

- 新增 `ErrorCode::FAILED_PIPELINE_NOT_STOPPED`：`DeInit()` 在 Pipeline 仍在运行、Worker
  未退出或上次 `Stop()` 未成功完成时返回该错误，不隐式 Stop、不调用 `Module::DeInit()`、
  不释放初始化资源；成功时按反拓扑顺序 Sink → Source 执行 `Module::DeInit()` 并释放运行时资源。
- 新增公开 `nexusflow::ToString(ErrorCode)`（`include/nexusflow/ErrorCode.hpp`）：返回错误码的
  可读名称；越界值返回 `"UNKNOWN_ERROR_CODE"`，不返回 `nullptr`。
- 新增 `Nexusflow.hpp` 伞头文件对 `Version.hpp` 与 `common/SpscQueue.hpp` 的包含，下游包含
  `nexusflow/Nexusflow.hpp` 后可直接使用 `ReleaseVersion()` 与 `SpscQueue`。
- 新增 `PipelineSnapshot::code` / `msg` 表达本轮执行结果（`Start()` 重置，首个失败的
  Module 调用记录模块名与原因）；`Stop()` 返回值只表示停止操作本身是否完成，Stop 丢弃
  backlog 不判定执行失败。
- 新增 `ModuleSnapshot::SucceededTotal()`：成功 `Process` 调用数（`processTotal - failedTotal`，
  活快照下钳到 0）。`processTotal` 与 `failedTotal` 仍是两个独立计数器，写入顺序是
  `processTotal` 先、`failedTotal` 后，快照已改为先读 `failedTotal`；精确的成功数只在管线
  静默时成立——`Stop()` 返回 `SUCCESS` **且**所有 worker 已退出（某个模块停止失败时
  `StopInternal()` 会继续停完其余模块并返回失败码，推迟清队列直至重试成功，仅「从 `Stop()` 返回」不构成静默）。
- 新增公开扩展点 `nexusflow::CloneAble<T>`：copy-constructible 类型默认以拷贝构造实现
  `Clone`，不可复制类型默认不支持；特殊资源类型通过显式特化提供
  `static T Clone(const T&)`。
- 新增编译期检测器 `nexusflow::IsCloneAble<T>`：仅接受精确签名 `T (*)(const T&)`
  （C++14 SFINAE，经 `static_cast<T (*)(const T&)>`）。返回 `bool` / `T&`、参数不是
  `const T&`、非静态成员函数均不通过；存在重载时只有匹配的重载有效。
- 新增 `Message::IsCloneable()`：空 Message 返回 `false`。`Message::Clone()` 改为显式克隆，
  经 `CloneAble<T>` 产生新 Payload Holder 并复制 `MessageMeta`；不可克隆类型抛
  `std::logic_error`。空 Message 的 `Clone()` 返回空 Message。
- move-only Payload 现在可以被 Message 持有、普通复制和访问；只有 `Clone()` 不可用。
- copy-only Payload（显式删除移动构造、保留拷贝构造）同样可以被持有、普通复制、访问，
  并且默认可克隆：默认策略从 lvalue 拷贝构造返回对象，不需要移动构造。它与其他
  copy-constructible 类型走同一条默认路径。
- 新增示例 `8-resource-payload` 与 `9-device-memory-payload`：前者用 move-only 的
  `FrameBuffer` Payload 演示「复制共享 Holder、`CloneAble<T>` 显式克隆出独立 buffer」与资源只释放
  一次；后者演示 Payload 通过 `shared_ptr` 指向设备内存时，「复制 Payload 只复制指针、设备内存仍
  共享」，并由 `CloneAble<T>` 特化执行真正的设备拷贝。
- 新增示例 `10-payload-lifetime` 与 `11-restart-semantics`：前者让 move-only Payload 跨真实
  pipeline 边传递，演示 fan-out 共享 Holder、分支 `Clone()` 独立写入、以及每个 buffer 只释放
  一次；后者在同一 pipeline 上执行 `Start -> Stop -> Start`，演示停止报告按 run 重置、
  `*Total` 跨重启不回退、`ResetWatermarks()` 只清 water mark。
- 新增示例 `12-strict-lifecycle`、`13-stop-waits-for-process`（初建为 `13-stop-token`，后按
  ADR-0012 重写）、`14-try-push`、`15-observability`、`16-error-paths`：分别演示严格生命周期
  认证与拒绝、同步 `Stop()` 等待已进入 `Process()` 并丢弃 backlog、`TryPush` 非阻塞注入与
  `Push` 背压、per-pipeline 日志 sink 与 `GetMetrics()` 的 p95/p99、以及 `Init` 回滚/`Start`
  拒绝/缺失与环路 YAML。
- 扩展示例 `3-vision-join` 与 `4-lifecycle-hooks`：前者用 `dropEvery` + `joinTimeoutMs`
  演示 `kJoinTimeout` / `joinExpiredTotal` / `OnDropped`；后者新增
  `--queue-full block|drop|drop-oldest`，分别演示阻塞、丢弃当前消息与驱逐最旧消息。
- 微基准新增 `BM_MessageCopy` / `BM_MessageBorrow` / `BM_MessageMut` / `BM_MessageClone` /
  `BM_MessageCloneCustom`（64 B / 1 KB / 1 MB），并用载荷拷贝计数器断言 Copy 与 Mut 不复制
  Payload。
- 新增公开 `nexusflow::Metrics` 单类（`include/nexusflow/Metrics.hpp`）：计数器
  `IncrementCounter()` / `GetCounter()` / `GetAllCounters()`（`CounterSnapshot`）；
  样本 `AddSample()` / `GetSamples()` / `GetSummary()` / `GetAllSummaries()`（`Summary`）；
  计时 `StartTimer()` / `EndTimer()` / `ScopeTimer()` / `IncrementTimerItems()` 与
  `TimerPrintPolicy` / `TimerScope`，保留 p95/p99 滑窗、打印策略与 `Reset()`。
  `PipelineContext::GetMetrics()` 返回当前 pipeline 的 `Metrics` 实例；无 pipeline 上下文时
  回退到进程级 `Metrics::Instance()`。启用 `moduleMetrics` 的模块自动记录 `<MODULE>_PROCESS` /
  `<MODULE>_WAIT` 计时及 `<MODULE>_DROPPED` / `<MODULE>_FAILED` / `<MODULE>_JOIN_EXPIRED`
  累计计数，不进入样本序列。
- 新增 `Metrics(std::size_t recentCapacity = kDefaultRecentCapacity)` 构造参数与常量
  `kDefaultRecentCapacity`（1024），允许按实例配置 p95/p99 滑窗样本容量。
- 新增 `PipelineSnapshot::AppendTo(std::string&)`，可将单行快照直接追加到调用方已有缓冲，
  `ToString()` 复用同一实现。
- 新增 `SendResult`（`include/nexusflow/ModuleTypes.hpp`：`kOk` / `kUnknownPort` /
  `kQueueFull` / `kClosed`），用于区分 `Module::SendTo()` 的四类结果。
- 三处工厂方法新增可选错误码出参 `ErrorCode* outCode = nullptr`：
  `Pipeline::CreateFromYaml()`、`PipelineBuilder::Build()`、`ModuleFactory::CreateModule()`。
  成功时不修改 `*outCode`，返回 `nullptr` 时写入具体失败原因（如
  `FAILED_TO_OPEN_FILE`、`UNINITIALIZED_ERROR`、`Configure()` 返回码或 `FAILURE`）。

### Changed

- （ADR-0012）`ConcurrentQueue` 与 `SpscQueue` 的 `shutdown()` 现在拒绝新的消费：shutdown 后
  `waitAndPop` / `waitAndPopFor` / `tryPop` 不再弹出 backlog，未消费消息保留至 `clear()`
  计入 `discardedTotal`；阻塞中的 Push/Pull 仍会被唤醒。
- （ADR-0012）`Stop()`/`Start()`/`DeInit()` 由同一把非递归 `controlMutex` 完整串行化；
  `ModuleRuntime::Stop()`（原 `ModuleActor::Stop()`）在 ThreadPool 模式下等待退出状态而不 join 池线程；
  执行循环观察到停止标记或负责队列关闭后统一退出。
- （ADR-0012）示例 `13-stop-token` 重命名为 `13-stop-waits-for-process` 并重写；
  `4-lifecycle-hooks`、`10-payload-lifetime`、`11-restart-semantics`、`12-strict-lifecycle`、
  `14-try-push` 与 README/示例文档同步迁移。
- `README`、`AGENTS.md`、`benchmarks/README.md` 与性能博客不再把 `Message` 描述为 COW 容器。
  `MessageMeta::messageTimingMs` 的 map-level COW 保持不变，与本变更无关。
- 示例 1（`1-basic-graph`，原 `1-how-to-use`）与示例 3（`3-vision-join`，原
  `3-joined-vision-pipeline`）的分叉分支改为先取独立载荷再写入；此前它们依赖 `Mut` 的隐式 detach，
  去掉 COW 后共享 Payload 会互相污染。
- 示例目录与命名统一：`1-basic-graph` / `2-vision-linear` / `3-vision-join`，可执行目标改为
  `nexusflow_basic_graph` / `nexusflow_vision_linear` / `nexusflow_vision_join`；模块类去掉
  `My`/`Mock` 前缀（`InputModule`、`ProcessModule`、`FrameDecoderModule`、`PersonDetectorModule`
  等），YAML `class:`、README 同步。示例 1 的 `PipelineMessage` 删除了无用的 mutex 与手写拷贝操作，
  Payload 改为按值持有。
- 内部执行类合并：`ModuleActor` 与 `core::Worker` 合并为 `ModuleRuntime`
  （`src/module/ModuleRuntime.{hpp,cpp}`），一个 Module 对应一个 Runtime。Runtime 自己持有
  专属线程或注册到 `ThreadPool` 槽位，生命周期、停止顺序与执行语义不变；`Module::m_worker`
  （`core::Worker*`）改为 `m_runtime`（`ModuleRuntime*`），`PipelineContext` 的 friend 同步
  收敛为 `ModuleRuntime`。两个旧类均为 `src/` 内部实现，不属于公开 API。
- 执行入口改名并明确返回值语义：`WorkLoop()` → `RunLoop()`（`void`），`StepOnce()` →
  `RunStep()`（`bool`，`true` 表示本轮至少推进一个工作单元）。`ThreadPool` 直接使用返回值
  决定是否跳出当前槽的 turn 预算，不新增状态查询接口；`kStepTurns` / `kTurnBudget` 数值不变。
- **breaking**：模块级 profiling 标签改为模块名在前的大写形式：`Worker.Process.<module>` →
  `<MODULE>_PROCESS`、`Worker.Wait.<module>` → `<MODULE>_WAIT`。模块名按 ASCII 标识符规则
  规范化，`Pipeline::Init()` 预检启用 `moduleMetrics` 的模块标签冲突。
- `ModuleRuntime` 保留为门面与宿主（接线、生命周期、线程归属、退出处理、查询转发），
  执行内核拆为唯一有状态内部类 `ModuleExecutor`；配置解析结果和计数器降为纯值对象
  `ModuleRunOptions`、`ModuleCounters`。模块侧聚合计时收敛为内部 `ModuleMetrics`
  （`PROCESS`/`WAIT` 与计数器镜像）；逐消息 timing map 合并进 `Module` 私有实现，
  不再单独成类。
  `RunStep()` 返回 `PoolStepResult{didWork, blocked}`，取代 `RunStep()` +
  `BlockedOnOutputs()` 的成对协议；`ThreadPool` 在轮次内聚合阻塞状态。以上均为
  `src/` 内部实现，`Process(Message&)` 签名与线程模型不变。
- **breaking**：逐消息计时与模块计时开关统一改名：
  `MessageMeta::moduleTimingMs` / `GetModuleTimings()` / `MutableModuleTimings()` /
  `SetModuleTimingMs()` → `messageTimingMs` / `GetMessageTimings()` /
  `MutableMessageTimings()` / `SetMessageTimingMs()`；
  `PipelineContext::EnableModuleTimings()` / `ModuleTimingsEnabled()` →
  `EnableMessageMetrics()` / `MessageMetricsEnabled()`；
  删除模块级逐消息计时方法 `Module::SetModuleTimingsEnabled()` /
  `ModuleTimingsEnabled()` / `CapturesModuleTimings()`，逐消息计时只由 pipeline 级
  `PipelineContext::EnableMessageMetrics()` 控制；
  `Module::NoteBlockedWait()` → `ReportBlockedWaitEnded()`，
  `Module::DiscardPendingOutputs()` → `ResetInterruptedInvocation()`。
  配置键 `profileTimers` 改为 `moduleMetrics`；仍使用旧键 `profileTimers` 或
  `moduleProfiler` 的模块在启动配置检查时直接报错并提示改用新键，不会静默关闭。
- **breaking**：Process 统计改为按调用次数：`ModuleSnapshot::processTotal`（原 `processedTotal`）统计全部
  `Process` 调用，成功与失败都计入，Source 空输出与 Join 调用同样算一次；`failedTotal` 是
  它的子集，成功数由两者相减得出。删除内部手工记账入口 `RecordFailed()`：失败只由真实
  `Process` 执行路径计数，不再提供脱离调用的失败上报。`benchmarks` 的 `cov,` 行不再用模块
  调用数推断消息覆盖率，改用边计数。
- **breaking**：边统计按「谁观察到事件」拆开记账：队列计数器改名为 `QueueStats`，字段固定为
  `size` / `capacity` / `maxSize` / `pushedTotal` / `poppedTotal` / `evictedTotal` /
  `closedPushRejectedTotal` / `clearedTotal`（删除含义模糊的 `discardedTotal`，并对
  `highWaterMark`/`pushed`/`popped` 按 `AGENTS.md §5` 统一命名）。队列只记
  客观事实：`push`/`tryPush`/`pushEvictOldest` 保留 `bool`，`clear()` 保留 `void`。
- **breaking**：`EdgeSnapshot` 新增 `droppedTotal`，并重新定义 `discardedTotal`：
  `droppedTotal = kDropCurrent 拒收 + kDropOldest 淘汰`，
  `discardedTotal = 队列关闭后拒收的推送 + Stop 清理的 backlog`。两者都由队列/分发器的
  原始事实派生，Edge 不维护第二份递增计数器。
- **breaking**：模块 `droppedTotal` 只保留无法归属到某条输出边的内部丢弃（Join 超时/Stop 缓存清理、
  Pull 后观察到 Stop），不再汇总任何输出边上的丢弃。
- **breaking**：`kDropCurrent` 改为逐边独立发送：满边只拒收该边这一份并记该边 `droppedTotal`，其余边
  正常收到消息；不再「任一满边即整条丢弃」。扇出到 Join 时允许出现不完整输入组，由现有
  Join timeout 清理，不增加 Join 专用例外。
- **breaking**（ADR-0013）：`Module::IsPassiveSource()` 与 `QueueFullPolicy` 的判定从运行期重复读取
  改为「`Pipeline::Start()` 在全部 `Module::Init()` 之后、任何 worker 启动之前统一求值并冻结」。
  依赖 `Init()` 中写入状态的重写仍然正确；运行期再翻转 `IsPassiveSource()` 或调用
  `PipelineContext::WithQueueFullPolicy()` 只对下一次 `Start()` 生效，不再生效于当前 run。
- `SpscQueue` 构造函数在分配 payload 块前检查 `slotCount * stride + alignment - 1` 是否溢出
  `size_t`，溢出时抛 `std::length_error`。触发条件是 32 位构建 + 64 字节步长 + 大容量
  （容量超过 2^26 量级）的组合。与之前的行为差异：乘积回绕后分配的块过小，而 `ElementAt()`
  仍按完整步长推进，属于堆越界（未定义行为），不是一次可捕获的分配失败。
- **breaking**：`ErrorCode` 由非限定 `enum` 改为强类型 `enum class ErrorCode`，不再隐式转
  `int`；`FAILED_ALREADY_START` 改名为 `FAILED_PREVIOUS_RUN_ACTIVE`。
- **breaking**：`Optional<T>` 与 `nullOpt`（`include/nexusflow/common/Optional.hpp`）移入
  `namespace nexusflow`，不再污染全局命名空间。
- **breaking**：`Pipeline::Stop()` 在已停止状态下由返回 `ErrorCode::FAILED_ALREADY_STOP`
  改为幂等返回 `ErrorCode::SUCCESS`（与 `Start()` 在运行中返回 `SUCCESS` 的对称口径一致）。
- **breaking**：`Pipeline::ResetMetrics()` 改名为 `Pipeline::ResetWatermarks()`，只重置水位线
  `maxSize`（重置基线为当前队列深度），避免与清空全部计数器/样本的 `Metrics::Reset()` 同名混淆。
- **breaking**：`Message::Borrow<T>()` 与 `Message::Mut<T>()` 在空消息或类型不匹配时改抛
  `std::logic_error`（原 `std::runtime_error`），与 `Clone()` / 单输出契约异常统一。
- **breaking**（ADR-0014）：`Module::SendTo()` 返回值由 `bool` 改为 `SendResult`（区分 `kUnknownPort`、
  `kQueueFull` 与 `kClosed`）。在 `Process()` 内发送是暂存后提交：未知输出端口同步返回
  `kUnknownPort`，满队列/关闭的最终结果在暂存提交阶段通过 `OnDropped()` 与边计数观察。
- **breaking**：`Summary::count` 改名为 `Summary::itemsTotal`（`include/nexusflow/Metrics.hpp`），
  按 `AGENTS.md §5` 区分累计 item 数与窗口样本数 `windowSamples`。
- `Pipeline::GetThreadPoolStats()` 在 `Stop()` 之后保留本轮最终线程池计数（此前 `Stop()`
  销毁线程池后恒返回全零），下一次 `Start()` 时清零。
- **breaking**：`ThreadPoolSnapshot` 的四个累计计数按 `AGENTS.md §5` 改为带 `*Total` 后缀：
  `rounds` / `turns` / `blockedRounds` / `idleRounds` → `roundsTotal` / `turnsTotal` /
  `blockedRoundsTotal` / `idleRoundsTotal`。
- `StopInternal()` 在某个模块 `Stop()` 失败后不再提前返回丢下其余健康模块，改为继续停完
  所有其余模块与共享线程池、清 `running = false`（防止后续 `Start()` 误走幂等快路径放行半停机
  状态）并返回首个失败错误码，同时推迟 `queue->clear()` 至重试 join 全部 worker 后执行；
  `Stop()` / `DeInit()` / `~Pipeline()` 均直接检查活跃 worker 与线程池，确保重试安全且避免
  并发清队列 UB。
- 外部注入路径（`Pipeline::Push()` / `TryPush()`）在 `QueueFullPolicy::kDropCurrent` 下因边满
  拒收时，现在计入对应边的 `EdgeSnapshot::droppedTotal`，与模块 `Dispatcher` 路径口径统一；
  `kBlock` 下 `TryPush()` 返回 `kQueueFull` 属于调用方主动不等待，不计入 `droppedTotal`。

### Performance

- （ADR-010）`SpscQueue` 的槽位拆成「payload 环 + `SlotMeta[]`」：payload 按 64 B 手工对齐
  （C++14 无 aligned new，超额分配后对指针取整），`sizeof(T) > 32` 才补齐到 64 B，小载荷
  保持紧凑步长。此前 `Slot` 为 72 B 且只保证 16 B 对齐，`Message` 每次入队/出队跨两条
  cache line。实测（两台机器各 5 轮交替）：linear 6 / cap 8 +8.8% / +9.7%，linear 6 /
  cap 64 +7.2% / +4.1%，diamond 2 / cap 64 +5.9% / +5.7%。代价：`Message` 档每槽
  72 → 80 B。
- （ADR-011）`Pipeline::Push()` 的准入从「两次 `pushMutex` 进出」改为单个原子字（bit0=关闭，
  其余位=在飞计数，仅在关闸且归零时通知 `Stop()`），名字解析改为 `Start()` 建好的不可变
  记录（命中只需一次 acquire load + 一次字符串比较）。实测：inject / `block` +19.1% /
  +12.0%，inject / `try` +18.4% / +14.1%（台式机 / 测试机）。
- `Dispatcher::GetOutputQueues()` 改为返回 const 引用，边列表在装配期填好；此前
  `Pipeline::Push()` 每条消息重建一次 `std::vector`。实测 inject / `block` +33%、
  inject / `try` +19%。
- `ThreadPool::Loop()` 的 `blocked`（输出边满）分支改为「前 4096 轮 `Pause()`，超过后
  `std::this_thread::yield()`」，避免 Windows 满核/SMT 争抢下上游自旋饿死被抢占的下游消费者。
  实测（Windows 11 / i7-14700KF / MSVC Release，18 模块 `C1-s16` / `--cpus 8` / `--pool-size 8`）：
  吞吐由 `65.9 k` 恢复至 `1.42–1.83 M msg/s`（+27.8×），P99 由 `104.9 ms` 降至 `1.18 ms`；
  WSL2 两侧无回归且 P99 略降（详见 `benchmarks/PERFORMANCE.zh-CN.md` §2.3）。

### Fixed

- 修复 `SpscQueue(0)` 无界回退路径的 `waitForRoom()` / `Full()` 误判队列已满的问题。
- 修复 `ModuleRuntime::~ModuleRuntime()` 未解绑 `Module` 反向指针导致 `Pipeline::DeInit()` 后悬空访问的问题（仅在 `m_module->m_runtime == this` 时解绑，避免旧 runtime 延迟析构误清新绑定）。
- 修复逐消息计时在 `Process()` 替换或清空输入消息时可能解引用已释放 timing map 的 UAF（改为持有 `shared_ptr` 共享快照）。
- 修复 `benchmarks/pipeline_benchmark.cpp` 覆盖率对账未按 `drop-oldest` 计入边 `droppedTotal` 导致误报 `COVERAGE MISMATCH` 的问题。
- Quick Start 的 YAML 示例补上必填的 `graph.messageQueueCapacity`，`PipelineBuilder`
  示例改用 `Build(64)`。
- 仅初始化、未启动的 pipeline 在析构时不再误报 `Worker ... is still running` WARN；
  YAML 标量解析不再把裸 `+`/`-` 当作整数。
- 边容量不再溢出成负数：`messageQueueCapacity + kPeerGroupHeadroom` 在接近 `int` 上限时
  钳到 `std::numeric_limits<int>::max()`；此前回绕成负值会让该边静默退化成无界队列。
  用户可见入口是 YAML `graph.messageQueueCapacity` 与 `PipelineBuilder::Build(capacity)`。
- 修复 `Pipeline::GetSnapshot()` / `ResetWatermarks()` / `GetContext()` 与 `Pipeline::DeInit()`
  并发时的潜在堆 UAF：`Init()` 发布不可变 `SnapshotView`（持有队列、运行时与上下文的
  `shared_ptr`），`DeInit()` 仅撤回指针，旧读者读完自然释放；同时以原子访问保护 `threadPool`
  指针，避免 `GetThreadPoolStats()` 与 `Stop()` 竞态。
- 修复 `SpscQueue::GetStats()` 与 `clear()`/`restart()` 并发读写 `m_pushedBase`/`m_poppedBase`/
  `m_evictedBase` 的数据竞争，并以冷路径 seqlock 同步 `DiscardBufferedLocked()` 与
  `PutEvictOldest()` 的 `(m_evictedTotal, m_head)` 更新，确保并发采样下所有 `*Total` 严格单调。
- 修复 `Module::CommitStagedOutput()` 在 `SendTo()` 遇 `kQueueFull` 丢弃时逐条打印 `LOG_WARN`
  的问题（遵守 `HARNESS.md §2.3`，高频丢弃只计数与通知 `OnDropped()`，不逐条打日志）。
- 修复 `Dispatcher::Deliver()` 在 `kDropCurrent` 下对已关闭满队列误判为 `kQueueFull` 的问题，
  现正确归类为 `kClosed` 并计入 `EdgeSnapshot::discardedTotal`。
- 修复 `Pipeline::CreateFromYaml()` 未透传模块 `Configure()` 返回错误码的问题，失败时通过
  `ErrorCode* outCode` 返回具体错误码。

### Migration

- `Pipeline::Cancel()` → `Pipeline::Stop()`（立即停止，不再 Drain；未处理消息计入边
  `discardedTotal`，Join 私有缓存计入对应模块 `droppedTotal`）。
- `Pipeline::DeInit()` 前必须先调用 `Stop()` 并确认返回 `SUCCESS`；否则返回
  `FAILED_PIPELINE_NOT_STOPPED`。
- 删除 `OnStop()` / `HasStopWork()` / `ModuleStopKind`：业务模块不再有停止回调，需要释放的
  自有资源由模块所有者或析构路径负责（示例 10 改为显式 `ReleaseHeld()`）。
- 删除 `PipelineContext::StopRequested()` 等停止 token：`Process()` 不轮询停止状态；
  `Stop()` 会等待已进入的 `Process()` 返回。
- 快照执行结果：`reason/drainComplete/executionSucceeded/errorModule/errorCode` →
  `PipelineSnapshot::code` / `msg`；`drainInputsMs` 已删除，保留 `stopPipelineMs` /
  `ModuleSnapshot::exitLoopMs`。
- `ModuleSnapshot::processedTotal` → `processTotal`，语义从「处理完成的消息数」改为
  「`Process` 调用次数」：成功、失败、Source 空转都算一次，成功数 = `processTotal - failedTotal`。
  原先把 `processedTotal` 当消息量用的调用方，要么改用 `processTotal - failedTotal` 表示成功
  调用数，要么改用边计数（`pushedTotal` / `poppedTotal`）表示消息量；`benchmarks` 的 `cov,`
  行已按此把 processed 列改为边 `poppedTotal`。
- 模块级 profiling 标签迁移：`Worker.Process.<Module>` → `<MODULE>_PROCESS`、
  `Worker.Wait.<Module>` → `<MODULE>_WAIT`。模块名规范化规则固定为：仅保留 ASCII 字母、
  数字与下划线，小写转大写，其余字符逐一替换为 `_`（按 UTF-8 码点计，一个非 ASCII 字符
  对应一个 `_`），数字开头补 `_`。依赖旧键的看板或脚本需要按新键改名；若两个模块规范化
  后同名，`Pipeline::Init()` 返回 `FAILURE` 并打印这两个模块名与冲突标签，此时需改名
  其中一个模块。
- 边丢失统计迁移：`EdgeSnapshot::discardedTotal` 不再包含 `kDropOldest` 淘汰，淘汰改记在新增
  的 `EdgeSnapshot::droppedTotal`（与 `kDropCurrent` 拒收共用）。读旧字段统计淘汰的看板/脚本
  需改读 `droppedTotal`；`discardedTotal` 现在只表示停机丢失（Stop 清理的 backlog 与关闭后
  拒收的推送）。因为拒收与关闭拒绝从未进入 `pushedTotal`，总账恒等式是
  `poppedTotal + size <= pushedTotal <= poppedTotal + size + droppedTotal + discardedTotal`，
  不再是单一等式。
- **breaking**（`include/nexusflow/common/`）：队列计数器 `QueueCounters` → `QueueStats`，
  `discardedTotal` 拆为 `evictedTotal`（淘汰）/ `closedPushRejectedTotal`（关闭后拒收）/
  `clearedTotal`（`clear()`/`restart()` 销毁）。直接读该结构的代码按事件类型改读对应字段。
- `kDropCurrent` 由「任一输出边满即整条丢弃」改为「逐边独立拒收」：未满的边仍会收到消息。
  依赖旧「全有或全无」语义的业务需在模块内自行判断，或改用 `kBlock`。
- 模块 `droppedTotal` 不再包含任何输出边上的丢弃（`kDropCurrent`/`kDropOldest`/关闭拒收），
  只保留 Join 超时、Stop 缓存清理与 Pull 后观察到 Stop 这几类内部丢弃。
- 删除的公开符号没有等价替代：`#include <nexusflow/TypeTraits.hpp>` 与
  `nexusflow::is_any_of<T, Ts...>` → 在自己的代码里用 `std::is_same` 组合递归特化
  （与删除前的定义相同，可照抄到本地头文件；`std::disjunction` 是 C++17，本项目
  保持 C++14 不可用）；`OS_SEP` → 无需路径分隔符宏（日志内部 `FileName()`
  同时处理 `/` 与 `\\`）；`SpscQueue::IsOverwriteOldest()` → 由调用方在自己的
  配置/状态里记录；`SpscQueue::isEventDriven()` → 生产者直接用
  `waitForRoom()` 做超时等待，不再查询消费者是否阻塞。
- 计时 API 与配置迁移：`MessageMeta::moduleTimingMs` → `messageTimingMs`，
  `GetModuleTimings()`/`MutableModuleTimings()`/`SetModuleTimingMs()` →
  `GetMessageTimings()`/`MutableMessageTimings()`/`SetMessageTimingMs()`；
  `PipelineContext::EnableModuleTimings()`/`ModuleTimingsEnabled()` →
  `EnableMessageMetrics()`/`MessageMetricsEnabled()`；
  删除模块级逐消息计时方法 `Module::SetModuleTimingsEnabled()`/
  `ModuleTimingsEnabled()`/`CapturesModuleTimings()`，只保留 pipeline 级
  `PipelineContext::EnableMessageMetrics()`；
  `Module::NoteBlockedWait()` → `ReportBlockedWaitEnded()`，
  `Module::DiscardPendingOutputs()` → `ResetInterruptedInvocation()`；
  YAML/`Config` 的 `profileTimers` → `moduleMetrics`（旧键 `profileTimers` 或
  `moduleProfiler` 会使模块启动失败并提示新键名）。
- Metrics API 迁移：`profiling::MetricsCollector` → `nexusflow::Metrics`；
  `MetricsCollector::Instance()` → `Metrics::Instance()`，`StartAverage()`/`EndAverage()` →
  `StartTimer()`/`EndTimer()`，`Intern()`/`AddItems()`/`GetStats()`/`Snapshot()` →
  `AddSample()`/`GetSummary()`/`GetAllSummaries()`，`Scope()` → `ScopeTimer()`（返回
  `TimerScope`），`CounterSnapshots()` → `GetAllCounters()`；`MetricSamples` → `Summary`
  （`MetricSamples::windowItems` → `Summary::windowSamples`，后者计数的是窗口内样本记录数）；
  删除 `TimerHandle`/`CounterHandle` 以及 `PipelineContext` 的 `Profiler()`、`Intern()`、
  `Record()`、`GetReportedMetrics()`、`GetReportedMetricCount()`、`FindMetric()`、
  `ForEachMetric()`，改用 `PipelineContext::GetMetrics()`。
- `TIMER_*` 宏 → 显式 `Metrics` 调用：`TIMER_START`/`TIMER_STOP` →
  `metrics.StartTimer(name, TimerPrintPolicy::EachCall())` / `metrics.EndTimer(name)`；
  `TIMER_SCOPE` → `auto t = metrics.ScopeTimer(name, TimerPrintPolicy::EachCall())`；
  `TIMER_START_AVERAGE_MS`/`TIMER_STOP_AVERAGE`、`TIMER_START_AVERAGE_N`、
  `TIMER_START_INTERVAL`/`TIMER_STOP_INTERVAL` → 对应的
  `StartTimer(name, TimerPrintPolicy::...)` / `EndTimer(name)`；`TIMER_INCREMENT_AVERAGE` →
  `IncrementTimerItems(name, items)`；`TIMER_ADD_ITEMS` → `AddSample(name, ms, items)`。
  `metrics` 取自 `GetContext()->GetMetrics()`（per-pipeline）或 `Metrics::Instance()`（进程级）。
- 隐式 COW → 显式副本：`msg.Mut<T>()` / `msg.MutPtr<T>()` 不再在 Holder 被共享时 detach 出
  独立载荷，而是直接写当前共享 Payload，所有共享同一 Holder 的 Message 别名都能观察到修改。
  需要独立数据时先 `msg.Clone()`；先用 `msg.IsCloneable()` 判断该 Payload 类型是否可克隆，
  不可克隆类型调用 `Clone()` 会抛 `std::logic_error`。原先依赖「`Mut` 自动隔离」的分叉分支
  必须改成先 `Clone()` 再写。
- `-DNEXUSFLOW_EXTENSIONS=aifootball` → 无框架侧替代：该扩展已删除，从 1.0.x 迁出的用户需在
  自己的仓库里维护这份代码；框架侧的 `add_subdirectory(extensions/<name>)` 机制与
  `-DNEXUSFLOW_EXTENSIONS=<name>` 选项不变，自有扩展放回 `extensions/<name>/` 即可。
- `ErrorCode` 强类型与改名：裸枚举值（如 `SUCCESS`、`FAILED_ALREADY_START`）→ 作用域写法
  `ErrorCode::SUCCESS`、`ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE`；需要整数值时显式
  `static_cast<int>(code)`，打印名称改用 `nexusflow::ToString(code)`。
- `Pipeline::Stop()` 幂等口径：对未运行/已停止的 pipeline 调用 `Stop()` 不再返回
  `ErrorCode::FAILED_ALREADY_STOP`，改为返回 `ErrorCode::SUCCESS`。依赖旧返回码判断
  「是否已停止」的调用方请改为跟踪自身状态或检查 `GetSnapshot()`。
- `PipelineBuilder::Build()`（无参）→ `Build(edgeQueueCapacity)`（必填正数边容量；无参重载已
  `= delete`）。
- `Pipeline::ResetMetrics()` → `Pipeline::ResetWatermarks()`（仍只重置水位线 `maxSize`；重置基线为
  当前队列深度，`*Total` 不回退）。
- `ThreadPoolSnapshot` 字段改名：`rounds` / `turns` / `blockedRounds` / `idleRounds` →
  `roundsTotal` / `turnsTotal` / `blockedRoundsTotal` / `idleRoundsTotal`。
- 全局 `Optional<T>` / `nullOpt` → `nexusflow::Optional<T>` / `nexusflow::nullOpt`。
- `Message::Borrow<T>()` / `Mut<T>()` 异常类型：`catch (const std::runtime_error&)` →
  `catch (const std::logic_error&)`（或共同基类 `std::exception`）。
- `Module::SendTo()` 返回值：`if (SendTo(...))` → `if (SendTo(...) == SendResult::kOk)`，
  并可区分 `SendResult::kUnknownPort` / `kQueueFull` / `kClosed`。在 `Process()` 内暂存发送时，
  未知端口同步返回 `kUnknownPort`，满/关闭在暂存提交时通过 `OnDropped()` 与边计数观察，不会作为
  `SendTo()` 返回值出现。
- 指标与队列统计字段改名：`Summary::count` → `Summary::itemsTotal`；`QueueStats::highWaterMark` /
  `pushed` / `popped` → `maxSize` / `pushedTotal` / `poppedTotal`。

## [2.0.0-preview.1] - 2026-12-04

2.0.0 收敛执行契约与停机语义：一条消息一次 `Process`，模块获得可冲刷、可清理的停止钩子。

### Removed

- **breaking**：删除公开虚函数 `Module::ProcessBatch` 与框架自动攒批。执行契约统一为
  `一个 Message → ProcessTimed → 一次 Process → 0/1 个逻辑输出`；Join 的整组仍包装成一条
  Message，Join 不是 batch。业务批处理改为用 Message payload 表达（如 `Message<FrameBatch>`）。
- **breaking**：删除框架级 `maxBatchSize` / `batchTimeoutMs` 配置读取。仍配置这些键的模块会在
  `Start()` 时显式失败并给出迁移提示，不再静默忽略。
- **breaking**：删除从未发布的 `PipelineContext::WithMaxOutputsPerInvocation()`；输出上限由单输出
  契约固定为 1。
- 基准侧删除 `--batch` 参数（框架已无攒批，历史 `batch=N` 结果保留旧口径）。
- **breaking**：`MessageMeta::sourceName` 的类型由 `std::string` 改为 `SourceName`
  （共享只读字符串，用来把 `Message` 压到 56 字节，小于一个 64 字节 cache line）。`SourceName` 只覆盖 assign、比较、
  `str()`、`c_str()`、`empty()`、`size()`、流输出与到 `std::string` 的隐式转换；
  依赖 `find`、`substr`、`clear`、`append` 等 string 成员的下游代码，需要先取 `str()`
  或 `std::string(sourceName)` 再操作。

### Added

- 新增模块生命周期钩子（见 ADR 0006）：
  `Module::OnStop(ModuleStopKind)`（每次运行至多一次：`kNormal` 在正常 Stop 时于模块工作线程、
  输出关闭前冲刷尾批，仍受单输出契约约束；`kCancelled` 在 Cancel 时清理缓存、禁止发送。
  两种 kind 互斥，实现无需幂等）、
  `OnError(const ModuleError&)`（每次 `Process`/`OnStop` 失败后立即调用、禁止发送）与
  opt-in 的 `OnDropped(const DropInfo&)`（`HasDropEvents()` 默认关闭；覆盖
  `kQueueFull`/`kQueueClosed`/`kJoinTimeout`/`kEvicted`，按每轮汇总、Join 一轮可 `count > 1`）。
  `HasStopWork()==true` 的模块在共享线程池下启动会被明确拒绝，不再静默漏回调。
- 新增可选的队列满策略 `QueueFullPolicy::kDropCurrent`（`PipelineContext::WithQueueFullPolicy`；
  2.0 开发期的 `kDrop` 是未发布旧名，正式 API 只有 `kBlock` / `kDropCurrent` / `kDropOldest`）：
  输出队列满时丢弃整条消息而不是阻塞（拒收发生在模块发送路径，队列里的旧消息不会被驱逐），丢弃数计入 `ModuleSnapshot::droppedTotal`；默认仍是 `kBlock`。
  基准侧新增 `--queue-full block|drop`，`cov,` 行在 drop 下把策略丢弃记为预期结果。
- 新增 `QueueFullPolicy::kDropOldest`：边队列满时**驱逐队首**（最旧、未被消费的那条）并立刻放入新消息，保最新帧而不施加背压。被驱逐的消息计入该边的 `EdgeSnapshot::discardedTotal`（不计模块 `droppedTotal`），`pushed == popped + size + discarded` 不变。有界边才触发。实现上 `SpscQueue` 为覆盖式写入增加了每槽 `seq`/`claim` 标签，消费端读取前 CAS 认领槽位，避免生产者推进 head 时撕裂正在拷贝的帧；该路径仅在策略为 kDropOldest 时启用，`kBlock` 热路径零改动。
  基准侧 `--queue-full` 接受 `drop-oldest`，并新增 `--slow-stage N --slow-us X` 构造单点瓶颈的过载用例（`capacity 64`、stage_1 每帧 2 ms）。
- **breaking**：`Timer.hpp` 重做。`Timer` 移入 `nexusflow::time`，只保留模板接口
  `Elapsed<Duration>()` / `ElapsedCount<Duration>()`，并新增 `time::Ns/Us/Ms/S/Min/H`
  与浮点 `*F` 时长别名；删除 `time::NowMs`、`time::ElapsedMs`、`time::ElapsedMsF` 以及
  `Timer::ElapsedMs()/ElapsedMsF()`。

### Changed

- **breaking**：Remove the built-in `timestamp` field from `MessageMeta`. Message timestamps are application-specific
  metadata and should be defined in user-provided data structures rather than imposed by the framework.
  This avoids introducing unnecessary storage and maintenance overhead for every message, while keeping
  the core message abstraction lightweight and flexible. A new example demonstrates how to attach
  timestamps to custom data structures and propagate them through a pipeline.
- **breaking**：框架里“汇合”这套概念统一改名为 join，与公开头文件注释和示例目录一致：
  `Worker::RunJoin()`、`Worker::HasJoinInputs()`、`ModuleSnapshot::joinExpiredTotal`、
  `Worker::AddJoinExpired()`、`Worker::m_joinTimeout`；旧名 `fusion*` 全部移除。
  配置键优先读 `joinTimeoutMs`，同时兼容旧拼写 `fusionTimeoutMs`（保留一个版本）。
- 基准文档 §14.5 的池化对比改用 60 s 窗口重测：此前 5 s 窗口在 WSL2 上量到的是进程/虚拟机启动后的爬坡段，非池化吞吐被低估约 2 倍；同时把“跨平台 p0 数字至少用 60 s 窗口”写进测量协议。

### Performance

- Message 布局：`sourceName` 由 32 字节 `std::string` 改为 16 字节 `SourceName`，并删除内置
  timestamp，`Message` 从 80 字节降到 56 字节（`78c1f81` 当时为 80→64，随后删除 timestamp
  再降到 56），从必然跨两条 cache line 变为通常只占一条。`78c1f81` 的 A/B（WSL2 Ubuntu 20.04、
  g++ 11 `-O3 -DNDEBUG`、`--cpus 8`、linear 6 模块、capacity 64、10 s + 1 s 预热、3 次取中位）
  空链 3.59→4.03 M msg/s（+12%），compute 不变；该数字对应 80→64 阶段，56 字节没有单独 A/B。
- 2.0 热路径收尾（`perf/round2`）：SPSC 队列在 2 的幂容量时用位掩码代替取模，自旋轮询拆分并降频，
  自旋重试时延迟刷新 cached head；消息 id 改为每线程按 64 个一块领取；单输入边跳过候选扫描；
  单订阅者广播跳过 `unordered_map` 遍历。公开 API 不变。空链吞吐 +4.8%（A/B 3/3 轮同向），
  compute 的差值在 −0.8% ~ +3.2% 之间翻转，按噪声处理、不宣称提升；数据与口径见
  `benchmarks/PERFORMANCE.zh-CN.md` §17。
- 线程池空闲退避改为“4096 轮 PAUSE → 4096 轮 yield → 1 ms 停泊”，修复 MSVC 把
  `sleep_for(10us/50us)` 向上取整成 `Sleep(1)` 并按系统 tick 醒来导致的 tick 级停顿
  （实测 1.9 ms，默认分辨率下 15.4 ms）。MSVC 上 pool4 由 pool0 的 63–68% 回到 93.6%，
  L16cap8 p4 提升 44%；机制与 API 对照见 `benchmarks/TIMERS.md`。

### Fixed

- 启动前校验所有模块的旧 batch 配置和池化停止钩子限制，避免上游已开始工作后才拒绝下游；
  启动失败回滚先通知取消并唤醒队列，再等待线程退出，清理所有 actor 的线程池关联，允许修正配置后重试。
- 修复 `SendTo()` 丢弃通知的目标边名引用：暂存输出清空后，`OnDropped()` 仍收到正确的 `to`。
- 修复 `SpscQueue` 的热字段布局：消费者写的 `m_cachedTail` 原本与生产者写的 `m_tail`
  同处一个 cache line，轻载/限速时空队列转换会让生产者的行反复失效。现在 `m_cachedTail`
  归入 consumer 行，producer/consumer padding 按成员实际大小计算，并新增布局回归测试。
- 恢复可选逐跳计时的关闭路径：`Process()` 和 `OnStop()` 不需要计时时不读取时钟。

### Migration

- `Module::ProcessBatch` → `Module::Process`：框架不再自动攒批；需要批次时把一批数据放进
  payload（如 `Message<FrameBatch>`）。`maxBatchSize` / `batchTimeoutMs` 删除，保留会在
  `Start()` 时失败。
- `MessageMeta::timestamp` → 自定义 payload 字段；示例见
  `examples/7-business-timestamp`。
- `MessageMeta::sourceName`（`std::string`）→ `SourceName`；需要 string 成员操作时先取
  `.str()` 或 `std::string(sourceName)`。
- `nexusflow::Timer` / `time::NowMs` / `time::ElapsedMs` / `time::ElapsedMsF` →
  `nexusflow::time::Timer::Elapsed<Duration>()` / `ElapsedCount<Duration>()`，单位别名用
  `time::Ms`、`time::MsF` 等。
- `fusionTimeoutMs` → `joinTimeoutMs`（旧拼写兼容一个版本）；对应统计字段为
  `joinExpiredTotal`。
- 2.0 开发期的 `QueueFullPolicy::kDrop` → `kDropCurrent`（旧名从未发布；默认仍为 `kBlock`）。
- `PipelineContext::WithMaxOutputsPerInvocation()` → 无对应 API；一次 `Process` 至多一条
  逻辑输出。

## [1.0.2] - 2026-11-23

性能补丁：不改 API、不改行为，只把热路径上的两次时钟读取挪到“有人开启模块计时”之后。

### Fixed

- `Module::ProcessTimed()` 原先每条消息无条件调两次 `std::chrono::steady_clock::now()`，
  即使没有任何模块开启计时。现在开启与否由 `CapturesModuleTimings()` 决定，未开启时
  `elapsedMs` 直接为 0。同机实测（5 s × 3 中位）：3 模块 MSVC 3.287→3.698 M msg/s（+12.5%）、
  WSL2 3.292→3.563 M（+8.2%）；16 模块 MSVC +11.7%。测量口径与复现命令见后续版本的
  `benchmarks/PERFORMANCE.zh-CN.md` 第二部分 §16。

## [1.0.1] - 2026-11-20

补测量口径与 cycles/消息指标，不改库代码。

### Added

- 基准新增 `cycles_per_msg` 列（`benchmarks/TscClock.hpp`，TSC 三窗校准）：
  `cpu/msg × TSC 频率`，去掉主频差异；非 x86 上该列为 0，不伪造。
- `benchmarks/README.md` 的「测量协议」§4 重写指标口径：交付吞吐 / CPU 归一吞吐 /
  每消息 CPU / 每消息周期 四条定义、三条恒等式，以及"Google Benchmark 的
  `items_per_second` 是 CPU 口径"这一常见坑。
- `benchmarks/PERFORMANCE.zh-CN.md` 第二部分 §1.2 记录 3/4/16 模块的 cycles/消息
  （2,954 / 4,152 / 23,257），给出浅链每跳约 1,477–1,550 cycles 的读法。

## [1.0.0] - 2026-11-19

首个稳定版本。

### Added

- 外部输入 API：`Pipeline::Push()` / `Pipeline::TryPush()`、`PushResult`，以及
  `Module::IsPassiveSource()`。passive source 的边队列由外部生产者填充，`Push`
  在满时阻塞、`TryPush` 立即返回 `kQueueFull`；`Stop()` 会排水并在停机后拒绝新输入。
  配套 6 个单测（`tests/test/PipelinePushTest.cpp`）与 README
  "Feeding a Running Pipeline" 一节。
- 基准工具链：`benchmarks/README.md` 的「测量协议」节（测量规则与维度）、`benchmarks/RawPipeline.hpp`
  （裸线程基线）、按机器分开的性能报告（现合并为
  `benchmarks/PERFORMANCE.zh-CN.md`，基准机数据在第二部分）。`pipeline_benchmark` 新增 workload
  （delay / compute / memory）、inject 拓扑、`--cpus`、`--timings`、RSS 与停机采样、
  以及每次运行的覆盖率断言；CSV 扩到 37 列。
- 可选扩展：`extensions/aifootball`（AI-Football SDK、离线 demo、Python
  touch-evaluation 工具链），通过 `-DNEXUSFLOW_EXTENSIONS=aifootball` 构建。
- CI：GitHub Actions，Linux/GCC Release 与 Windows/MSVC Release 双平台，
  构建并运行 `nexusflow_tests`（167 个用例 / 27 个 suite）。
- 安装/导出：`cmake --install` 产出 `NexusflowConfig.cmake`，导出
  `Nexusflow::nexusflow` 与 `Nexusflow::nexusflow_common`，下游可用
  `find_package(Nexusflow CONFIG)` 消费。

### Changed

- 每消息日志降为 TRACE，默认日志级别 INFO；逐跳计时链默认关闭，用
  `PipelineContext::EnableModuleTimings()` 按需打开。
- `pipeline_benchmark` 默认 `--capacity 4`；wall/CPU 计时包含 `Stop()` 的排水区间，
  吞吐的分母与计数覆盖同一段时间。

### Fixed

- yaml-cpp pin 由 0.7.0 升到 0.8.0，修复嵌套 FetchContent 下导出集缺失导致的
  CMake 配置失败。
- `SpscQueue::restart()` 先析构 `[head, tail)` 的残留元素再归零索引，并把上一轮索引
  折进 base，`*Total` 不再回退。
- `GetSnapshot()` 改为先填 modules 再填 edges，与 `Stats.hpp` / AGENTS §5 的契约一致。
- `Worker` / `Dispatcher` 计数器改为 `std::atomic<uint64_t>`（relaxed add/load）；
  `RecordDropped` / `RecordFailed` 的多写者检测改用 compare-exchange。
- `Start()` 拒绝在上一轮被放弃的活线程上重启；`~ModuleActor` 只等待并报错，不 detach。
- 台式机基准报告的拐点结论更正：2026-11-20 同机同参复测显示 18 模块只比 16 模块低
  2.6%（1.697 vs 1.742 M msg/s），真正的塌陷在 28 模块（0.856 M，−51%）；原报告的
  「16→18 −41%（拐点）」与 P/E 归因不再作为结论引用（详见
  `benchmarks/PERFORMANCE.zh-CN.md` 第二部分 §1.1）。
- `RunFusion()` 的分组 key 由 `MessageMeta::sourceName` 改为输入边名，修复多路输入
  永远凑不齐、最终按 60 s 超时静默丢弃的问题。
- `PullBatchMessage()` 在所有输入边 shutdown 时提前返回；`waitForRoom()` 在 park 前
  登记生产者等待；`CollectDownstream()` 先插入再递归。
- `PipelineBuilder` 与 YAML 建图拒绝无边模块（原先返回 SUCCESS 但静默不建 actor）。
- `Pipeline::Impl::started` 改为 `std::atomic<bool>`，避免 `Push()` 与并发 `Stop()`
  读写普通 bool 的 data race。

### Known limitations

- 模块线程数跨过 P 核线程容量后吞吐断崖：台式机 16→18 模块 −41%（8.755 → 12.622 µs/消息），
  18–28 模块区间在混合 P/E 核调度下不可稳定测量。见 `NEXT-VERSION.md` §3.4 的 P0。
- 单消息框架成本约为裸线程基线的 3×（按 1.0.0 台式机数据）。
- 低速率/空闲路径仍受 Windows 定时器影响：框架内的 `sleep_for(1ms)` / 条件变量超时在
  长跑中可能被合并到 15.6 ms，16 模块的 `stopMs` 约 15.6 ms（浅链约 0.2 ms）。基准工具
  的 delay workload 已用高精度 waitable timer 绕过，框架本身尚未修改。
- `Push` 目前只支持 passive source 与单生产者线程；fan-out / fusion 的每帧成本较高，
  见 `benchmarks/PERFORMANCE.zh-CN.md` 第二部分 §7。
- 三维以上（深度、扇出、容量、batch、payload）的完整矩阵与 soak 测试尚未进入 CI。

[2.2.0]: https://github.com/yangzeelong/Nexusflow/compare/v2.1.0...v2.2.0
[2.1.0]: https://github.com/yangzeelong/Nexusflow/compare/v2.0.0...v2.1.0
[2.0.0]: https://github.com/yangzeelong/Nexusflow/compare/v2.0.0-preview.1...v2.0.0
[2.0.0-preview.1]: https://github.com/yangzeelong/Nexusflow/compare/v1.0.2...v2.0.0-preview.1
[1.0.2]: https://github.com/yangzeelong/Nexusflow/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/yangzeelong/Nexusflow/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/yangzeelong/Nexusflow/releases/tag/v1.0.0

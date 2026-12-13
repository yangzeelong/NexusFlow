# Changelog

本文件记录 NexusFlow 的对外变更。格式参考
[Keep a Changelog](https://keepachangelog.com/)，版本号遵循
[Semantic Versioning](https://semver.org/)。v1.0.0 起，公开头文件
(`include/nexusflow/`) 中的 API 按 semver 承诺。

## [2.0.0-rc.1] - 2026-12-14

Message 不再承担 Copy-on-Write（ADR-005）：复制共享 Payload Holder，可变访问直接写共享
Payload，独立副本只能通过显式 `Clone()` 取得。

### Removed

- **breaking**：移除 `Message` 的隐式 Copy-on-Write。`Mut<T>()` / `MutPtr<T>()` 不再在 Holder
  被共享时 detach 或复制 Payload，它们直接修改当前共享 Payload；所有共享同一 Holder 的
  Message 别名都能观察到修改。需要独立数据时先调用 `Message::Clone()`。
- 删除仅为 Payload COW 服务的 `detach_if_shared()` 与 `Model<T>` 的 copy-constructible
  `static_assert`。依赖「`Mut` 自动隔离」的代码必须改为显式 `Clone()`。

### Added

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
  `*Total` 跨重启不回退、`ResetMetrics()` 只清 water mark。
- 新增示例 `12-strict-lifecycle`、`13-stop-token`、`14-try-push`、`15-observability`、
  `16-error-paths`：分别演示严格生命周期认证与拒绝、`StopRequested`/`InputStopRequested`/
  `CancelRequested` 的协作停机、`TryPush` 非阻塞注入与 `Push` 背压、per-pipeline 日志
  sink 与 `Profiler()` 的 p95/p99、以及 `Init` 回滚/`Start` 拒绝/缺失与环路 YAML。
- 扩展示例 `3-vision-join` 与 `4-lifecycle-hooks`：前者用 `dropEvery` + `joinTimeoutMs`
  演示 `kJoinTimeout` / `joinExpiredTotal` / `OnDropped`；后者新增
  `--queue-full block|drop|drop-oldest`，分别演示阻塞、丢弃当前消息与驱逐最旧消息。
- 微基准新增 `BM_MessageCopy` / `BM_MessageBorrow` / `BM_MessageMut` / `BM_MessageClone` /
  `BM_MessageCloneCustom`（64 B / 1 KB / 1 MB），并用载荷拷贝计数器断言 Copy 与 Mut 不复制
  Payload。

### Changed

- `README`、`AGENTS.md`、`benchmarks/README.md` 与性能博客不再把 `Message` 描述为 COW 容器。
  `MessageMeta::moduleTimingMs` 的 map-level COW 保持不变，与本变更无关。
- 示例 1（`1-basic-graph`，原 `1-how-to-use`）与示例 3（`3-vision-join`，原
  `3-joined-vision-pipeline`）的分叉分支改为先取独立载荷再写入；此前它们依赖 `Mut` 的隐式 detach，
  去掉 COW 后共享 Payload 会互相污染。
- 示例目录与命名统一：`1-basic-graph` / `2-vision-linear` / `3-vision-join`，可执行目标改为
  `nexusflow_basic_graph` / `nexusflow_vision_linear` / `nexusflow_vision_join`；模块类去掉
  `My`/`Mock` 前缀（`InputModule`、`ProcessModule`、`FrameDecoderModule`、`PersonDetectorModule`
  等），YAML `class:`、README 同步。示例 1 的 `PipelineMessage` 删除了无用的 mutex 与手写拷贝操作，
  Payload 改为按值持有。

### Fixed

- Quick Start 的 YAML 示例补上必填的 `graph.messageQueueCapacity`，`PipelineBuilder`
  示例改用 `Build(64)`；`PipelineBuilder::Build(int)` 的注释不再声称无参重载是编译错误。
- 仅初始化、未启动的 pipeline 在析构时不再误报 `Worker ... is still running` WARN；
  YAML 标量解析不再把裸 `+`/`-` 当作整数。

### Lifecycle（Pipeline 生命周期重构）

- **breaking**：公开生命周期 API 统一为 `Init / Start / Stop / Abort / DeInit`，删除
  `Pipeline::Cancel()`，由 `Pipeline::Abort()` 取代。`Stop()` 是 Graceful Stop（停止收新输入并
  排空已接收数据），`Abort()` 是 Immediate Abort（阻止后续调度、丢弃未处理数据并等待 Worker 退出）。
- **breaking**：`Module::OnStop(ModuleStopKind)` 改为 `Module::OnStop(StopMode)`；删除
  `ModuleStopKind`，统一使用 `StopMode{kNone, kGraceful, kAbort}`。
- **breaking**：`PipelineContext` 的 `RequestStop()` / `StopRequested()` / `RequestInputStop()` /
  `InputStopRequested()` / `RequestCancel()` / `CancelRequested()` 收敛为
  `RequestStop(StopMode)` / `GetStopMode()`；停止模式只允许单向升级（`kNone -> kGraceful -> kAbort`）。
- **breaking**：`StopReason::kCancelled` 改为 `StopReason::kAborted`。
- **breaking**：删除 `PipelineContext::EnableStrictLifecycle()` / `StrictLifecycleEnabled()` 及
  `Start()` 的 Strict Lifecycle 拓扑准入校验；`Stop()` 对所有支持的拓扑统一执行 Graceful Drain。
  ThreadPool 对 `HasStopWork()` 模块的执行能力限制保留，错误码
  `FAILED_STRICT_MODE_UNSUPPORTED` 改为 `FAILED_UNSUPPORTED_CONFIGURATION`。
- 新增 `Stop -> Abort` 升级：Graceful Stop 进行期间调用 `Abort()` 会发布升级、唤醒 Worker/Queue，
  并等待同一停止流程完成；已开始的 `OnStop(kGraceful)` 继续完成，不重复回调。
- 新增 `SpscQueue::waitUntilEmptyOrShutdown()` / `ConcurrentQueue::waitUntilEmptyOrShutdown()`，
  使 Drain 等待可被 Abort 中断。
- `DropReason` 新增 `kAborted`（`ReasonName()` 返回 `"aborted"`）：`Abort()` 丢弃缓存的 Join 组时
  通过 `OnDropped()` 报告这个原因，而不是误报 `kJoinTimeout`；此时 `joinExpiredTotal` 不增加。
- 示例 `12-strict-lifecycle` 改为 `12-lifecycle-modes`（目标 `nexusflow_lifecycle_modes`），演示
  统一生命周期；`13-stop-token` 改用 `GetStopMode()`。

### Migration

- **`Message` 的隐式 COW**：依赖 `Mut<T>()` 自动隔离的代码，改为先显式取独立副本。

  ```cpp
  // 旧：Mut() 在 Holder 被共享时自动复制 Payload
  message.Mut<Frame>().id = 1;

  // 新：Clone() 得到独立 Payload，再写入
  Message copy = message.Clone();
  copy.Mut<Frame>().id = 1;
  ```

  不可复制的 Payload 需要 `Clone()` 时，特化 `CloneAble<T>`（`static T Clone(const T&)`）；
  没有特化的不可复制类型仍可持有、复制、读取，只有 `Clone()` 抛 `std::logic_error`。

- **`Pipeline::Cancel()` → `Pipeline::Abort()`**：`Abort()` 是立即停止（阻止新的 `Process()`
  调度、丢弃未处理数据、等待正在执行的 `Process()`/`OnStop()` 返回），不再有 `Cancel` 这个名字。
  语义上 `Cancel()` 的旧行为与 `Abort()` 一致，调用点可直接改名。

- **`Module::OnStop(ModuleStopKind)` → `Module::OnStop(StopMode)`**：`kNormal` → `kGraceful`，
  `kCancelled` → `kAbort`，`ModuleStopKind` 整个枚举删除。

- **停止令牌收敛**：`PipelineContext::RequestStop()` / `StopRequested()` / `RequestInputStop()` /
  `InputStopRequested()` / `RequestCancel()` / `CancelRequested()` 改为
  `RequestStop(StopMode)` / `GetStopMode()`。

  ```cpp
  // 旧
  if (context->CancelRequested()) { /* 立即退出 */ }
  if (context->InputStopRequested()) { /* 停止产出，处理完已收到的消息 */ }

  // 新
  const StopMode mode = context->GetStopMode();
  if (mode == StopMode::kAbort) { /* 立即退出 */ }
  if (mode == StopMode::kGraceful) { /* 停止产出，处理完已收到的消息 */ }
  ```

- **`StopReason::kCancelled` → `StopReason::kAborted`**：读取 `PipelineSnapshot::reason` 或
  `StopReport` 的代码需要改名；`drainComplete` 仍为 `false`。

- **删除 Strict Lifecycle 开关**：`PipelineContext::EnableStrictLifecycle()` /
  `StrictLifecycleEnabled()` 与 `Start()` 的拓扑准入校验都已删除，`Stop()` 对所有受支持拓扑
  统一执行 Graceful Drain。原本为了启用严格模式而设置该开关的调用直接删除即可。
  ThreadPool 对声明了 `HasStopWork()` 的模块的执行限制保留，拒绝时的错误码由
  `FAILED_STRICT_MODE_UNSUPPORTED` 改为 `FAILED_UNSUPPORTED_CONFIGURATION`。

- 2.0.0-preview.1 的 API 迁移（`ProcessBatch` 与自动攒批、`MessageMeta::timestamp`、
  `MessageMeta::sourceName`、Timer、fusion → join、队列满策略命名）见下方
  `[2.0.0-preview.1]` 的 Migration 节。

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

[2.0.0-rc.1]: https://github.com/yangzeelong/Nexusflow/compare/v2.0.0-preview.1...v2.0.0-rc.1
[2.0.0-preview.1]: https://github.com/yangzeelong/Nexusflow/compare/v1.0.2...v2.0.0-preview.1
[1.0.2]: https://github.com/yangzeelong/Nexusflow/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/yangzeelong/Nexusflow/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/yangzeelong/Nexusflow/releases/tag/v1.0.0

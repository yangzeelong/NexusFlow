# 公开 API 行为契约

本文只写**使用者可以依赖的保证**，以及明确不保证的部分。实现细节见 `src/`，指标口径见
[`telemetry.md`](telemetry.md)，停机实现见 [`../adr/0006-module-lifecycle-hooks.md`](../adr/0006-module-lifecycle-hooks.md)。

原则：使用者不应需要读内部实现才能判断“这个调用能不能并发”“这份数据归谁”
“回调在哪个线程跑”。凡是本文件没写的人，都不算契约。

---

## 1. 线程安全矩阵

| 对象 / 方法 | 保证 |
| --- | --- |
| `Pipeline::Start()` / `Stop()` / `Abort()` / `DeInit()` | 互相串行化（内部 `controlMutex`）。多个线程同时调用不会破坏内部状态，但**返回值不表示“谁赢了”**：已经停过再调 `Stop()`/`Abort()` 返回 `FAILED_ALREADY_STOP`。 |
| `Pipeline::Init()` | **不与上面四个方法串行化**：`Init()` 不获取 `controlMutex`。它必须在任何 `Start()`/`DeInit()` 之前完成；与它们并发调用是未定义行为（会竞争 `initialized` 与 actor 初始化状态）。初始化完成后再并发调用上面那组是安全的。 |
| `Pipeline::Stop()` 与 `Pipeline::Abort()` 并发 | 支持。`Abort()` 可以打断正在 Drain 的 `Stop()`，并等待**同一个**停止流程结束；不允许反向把 `Abort` 降级为 `Stop`。 |
| `Pipeline::Push()` / `TryPush()` | **同一时刻只允许一个线程调用**（契约要求，不是运行时检查）。边是单生产者队列，并发调用是数据竞争。 |
| `Pipeline::GetSnapshot()` / `GetThreadPoolStats()` | 运行期间可调用。读的是 relaxed 原子计数器，**跨计数器的组合是近似的**：可能读到“从未同时出现”的组合（例如边已 +1 而模块计数还没跟）。要严格的一致视图请先 `Stop()`。 |
| `Pipeline::ResetMetrics()` | 只清 water mark（`maxSize`）。累计计数不回退，可在运行期间调用，但结果会与并发的 push 竞争。 |
| `PipelineContext` | 整条 pipeline 共享；`Intern` / `Record` 可从任意模块线程调用。自定义指标名必须带模块名前缀（`"detect.frames"`），否则不同模块会串味。 |
| `Message` 的读取 | **不同的 `Message` 对象**（包括共享同一 Payload Holder 的拷贝）可以并发只读同一 Payload，前提是没有线程在写它。对**同一个 `Message` 对象**的并发访问（读或写）框架不做承诺——这与 [`Message.hpp`](../../include/nexusflow/Message.hpp) 的线程安全说明一致。 |
| `Message::Mut<T>()` / `MutPtr<T>()` | **写共享 Payload，不做线程安全保护**。多个 Message 别名同时写同一 Payload 是数据竞争，调用方自己串行化。 |
| `Module::Process()` / `OnStop()` / `OnError()` / `OnDropped()` | 都由框架在该模块自己的 worker 线程上调用；同一模块的调用不并发。不同模块之间并发。 |

---

## 2. `Message` / Payload / `SourceName` 的所有权与生命周期

- 复制 `Message` 只复制 **Holder 引用**，不复制 Payload。`Borrow<T>()` 返回的引用在读的同时
  必须保证该 Message（或它的任一别名）还活着。
- `Mut<T>()` / `MutPtr<T>()` 直接写共享 Payload，**所有共享同一 Holder 的 Message 都能看到修改**。
  需要独立数据时显式 `Message::Clone()`。
- `Clone()` 经 `CloneAble<T>` 产生新的 Payload Holder，并复制 `MessageMeta`：
  - copy-constructible 类型默认可用（拷贝构造）；
  - 特殊资源类型由使用者特化 `CloneAble<T>`（`static T Clone(const T&)`）；
  - 不可复制且未特化的类型：持有、复制、读取都正常，只有 `Clone()` 抛 `std::logic_error`；
  - 空 Message 的 `Clone()` 返回空 Message，`IsCloneable()` 返回 `false`。
- move-only Payload 可以被 Message 持有、普通复制（共享 Holder）和读取；只有 `Clone()` 不可用。
- `SourceName` 是共享只读字符串。它只提供 `assign`、比较、`str()`、`c_str()`、`empty()`、
  `size()`、流输出与到 `std::string` 的隐式转换；需要 `find`/`substr`/`clear`/`append` 时先取 `str()`。
- 框架**不**给消息打时间戳、不生成帧号，也不改写 `MessageMeta` 之外的业务字段。这些由 payload 承载。

---

## 3. 生命周期状态机

```
Init() ──> (已初始化) ──Start()──> (运行中)
                                  │
                   ┌──────────────┴──────────────┐
                Stop()                        Abort()
                   │                              │
              (Drain 中) ──Abort()──> (Abort 收尾) ┘
                   │                              │
                   └──────────> (已停止) <────────┘
                                  │
                               Start()  可再次运行
                                  │
                              DeInit() ──> (已释放)
```

- `Stop()` 与 `Abort()` 都是**同步**接口：返回时相关 Worker 已退出、停止收尾已完成。
- `Stop()` 停止接收新输入，按生产者优先顺序排空已接收数据；`Abort()` 阻止新的 `Process()`
  调度并丢弃未处理数据。
- 两者都**不强杀线程**：正在执行的 `Process()` / `OnStop()` 会先返回。用户代码阻塞在外部 I/O
  时，`Abort()` 只能等它返回。
- `Stop()` 返回 `SUCCESS` 只表示**停止控制流程**成功，不表示这次运行没有模块错误。运行结果看
  `PipelineSnapshot::reason` / `drainComplete` / `executionSucceeded` 与 `StopReport`。
- 停止完成后报告是终态：迟到的 `Abort()` 返回 `FAILED_ALREADY_STOP`，且不修改已提交的报告。
- 停止模式单向升级：`kNone → kGraceful → kAbort`。`Start()` 建立新运行周期时重置为 `kNone`。
- `DeInit()` 负责资源销毁，并保证在停止完成之后才释放。

---

## 4. 回调契约

| 回调 | 触发时机 | 线程 | 次数 | 能否发送 |
| --- | --- | --- | --- | --- |
| `OnStop(StopMode)` | 循环退出后、当前 `Process()` 返回后、输出关闭前 | 模块自己的 worker 线程 | 每次运行至多一次，且仅当 `HasStopWork()` 为 true | `kGraceful` 可发 0/1 条尾消息（受单输出契约约束）；`kAbort` 禁止发送，违反会抛 |
| `OnError(const ModuleError&)` | `Process()` / `OnStop()` 抛异常后立即 | 同上 | 每次失败调用一次 | 禁止发送；钩子自身抛异常只记录，不再递归 |
| `OnDropped(const DropInfo&)` | 发生丢弃时 | 同上 | **opt-in**（`HasDropEvents()`）；框架会合并：一次调用内的一次拒弃只报一次，一次 Join pass 报一次并带 `count` | 禁止发送 |

- `OnStop` 的模式一旦开始执行就不再改变：`Abort` 到达时已经在跑 `kGraceful` 的模块会把这次
  回调做完，不会补一次 `kAbort`；尚未确定模式的 worker 使用最新的 `kAbort`。
- 声明了 `HasStopWork()` 的**非 Join** 模块**不能**被放进共享线程池：池化 worker 没有独立的退出点。
  `Start()` 会以 `FAILED_UNSUPPORTED_CONFIGURATION` 拒绝，而不是静默漏回调。Join 模块
  （`syncInputs: true`）始终使用独立线程，不受该限制，`OnStop` 正常执行。
- 一次 `Process()` 至多产生一条逻辑输出。第二次 `Broadcast`/`SendTo` 会让该次调用失效
  （即使捕获异常也不提交），`OnStop` 的尾消息同样受此约束。

---

## 5. `Push()` / `TryPush()` 的返回语义

两者都只能作用于 **passive source**（`IsPassiveSource()` 为 true 的源模块）。

| 状态 | `Push()` | `TryPush()` |
| --- | --- | --- |
| 尚未 `Start()` / 已经停止 | `kNotRunning` | `kNotRunning` |
| 模块名不存在 | `kUnknownModule` | `kUnknownModule` |
| 目标模块有输入（不是边界源） | `kNotSource` | `kNotSource` |
| 目标源自己会产出（不是被动源） | `kNotPassiveSource` | `kNotPassiveSource` |
| 输出边已关闭（正在停止） | `kClosed` | `kClosed` |
| 输出边已满（`kBlock`，默认） | 阻塞等待空间，期间可被停止唤醒为 `kClosed` | `kQueueFull`，不等待 |
| 输出边已满（`kDropCurrent`） | `kQueueFull`：推送前预检拒绝，这条消息不投递 | `kQueueFull` |
| 输出边已满（`kDropOldest`） | `kOk`：驱逐该边最旧的一条再放入 | `kOk` |
| 全部接受 | `kOk` | `kOk` |

- 只有 `kOk` 表示这条消息完整投递。
- `kDropCurrent` 下 `Push()` / `TryPush()` 走**前置预检**并返回 `kQueueFull`：消息没有被投递，
  也**不计入**任何模块的 `droppedTotal`、不触发 `OnDropped()`，由调用方决定重试还是放弃。
  “按策略丢弃并计数”指的是模块内部 `Broadcast()` / `SendTo()` 的发送路径，不适用于本节的
  `Pipeline::Push()` / `TryPush()`。
- `kDropOldest` 下 `Push()` / `TryPush()` 总是返回 `kOk`；被驱逐的消息计入该**边**的
  `EdgeSnapshot::discardedTotal`，不计模块 `droppedTotal`，也不触发 `OnDropped()`。
- 多输出（fan-out）的投递是**全有或全无**的前置预检：不会出现“前一条边投了、后一条边拒了”
  的半投递。停止竞态下仍可能报 `kClosed`，此时调用方应把该帧当作未完整投递。

---

## 6. `QueueFullPolicy` 语义

下表描述**模块内部发送**（`Broadcast()` / `SendTo()`，即 worker 线程上的生产）的行为；
`Pipeline::Push()` / `TryPush()` 的差异见 §5。

| 策略 | 生产者行为 | 计数归属 |
| --- | --- | --- |
| `kBlock`（默认） | 阻塞等待队列有空位；停止时可被唤醒 | 不丢消息 |
| `kDropCurrent` | 推送前检查**所有**输出边，任一满则整条丢弃 | 计入该模块的 `droppedTotal`，并通过 `OnDropped` 报告 |
| `kDropOldest` | 队列满时驱逐最旧的一条，再放入新的 | 计入该**边**的 `EdgeSnapshot::discardedTotal`，不计入模块 `droppedTotal` |

- 丢弃编号口径：生产者已经把它算作 processed + pushed，所以不能再记一次模块丢弃。
- 边的恒等式恒成立：`pushedTotal == poppedTotal + size + discardedTotal`。
- `kDropOldest` 保持队列顺序：新消息入队尾，驱逐发生在队头，不重排剩余元素。
- 多分支拓扑下，`kDropCurrent` 的全有或全无保证同样适用；`kDropOldest` 的驱逐按边独立发生，
  因此不同分支可能在不同帧上各丢一条。

---

## 7. 明确不保证的部分

- **跨计数器快照的一致性**：见 §1，`GetSnapshot()` 是近似视图。
- **停止耗时上界**：`Stop()` 没有超时参数。下游不消费、用户 `Process()` 阻塞，都会让 `Stop()`
  等下去；需要强行脱离时用 `Abort()`（但它等待正在执行的调用返回）。
- **`Abort()` 中断用户代码**：它不会杀线程，也不会向 `Process()` 注入异常。
- **`Process()` 内部的发送顺序**：一次调用只能发一条，但这条消息何时被下游处理取决于队列与调度。
- **共享线程池下模块的线程亲和漂移**：池按配置映射调度，不承诺某模块总在同一物理核上。
- **跨版本 ABI 稳定性**：2.x 遵循 SemVer 约束源码级 API，但**不承诺稳定 ABI**。升级版本后，
  链接静态库或依赖二进制接口的消费者需要重新编译；不存在额外的 ABI 兼容层。

---

## 8. 与文档一致的检查

- 公开头文件中的注释是契约的第一来源；本文件与注释冲突时以头文件为准，并应提交修正。
- 示例只演示用法，不构成额外保证。
- `README.md` 的 “Stopping a Pipeline”“Push / TryPush” 章节与本文重复时，以本文为准。

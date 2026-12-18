# 0006. 模块生命周期钩子：OnStop / OnError / OnDropped

- 状态：部分被取代（OnStop / HasStopWork / ModuleStopKind 及停止 token 已被 ADR-0012 删除；OnError / OnDropped 保留）
- 日期：2026-11-30
- 目标版本：2.0.0
- 实现状态：OnError / OnDropped 已实现并保留；OnStop 系列已删除（见 [ADR 0012](0012-single-synchronous-stop-contract.md)）。下方关于 OnStop 的决定保留为历史记录。

## 背景

取消框架自动攒批后（ADR 0004），业务需要一种受控方式在正常停机时冲刷自己的缓存
（例如把最后不足 N 条包装成一个尾批），并在取消时释放缓存而不发送。同时，现有框架对
一次调用的失败只有计数（`failedTotal`），模块无法就地感知；丢弃也只有计数，
`kDropCurrent` 与 Join 超时这类高频事件没有可控的通知入口。

参考 [ai-pipe](https://github.com/yangzeelong/ai-pipe) 的管线级观察者：它提供
`onExecutionFailed(const Error&)` 这类钩子，但节点层只有 `process()`。NexusFlow 需要的是
**模块级**钩子，并且不能把高频丢弃变成逐条回调。

## 决定

1. `Module` 新增三个钩子，默认全部无操作：
   - `OnStop(ModuleStopKind)`：一次运行至多调用一次，在模块工作线程上、循环退出后、
     输出关闭前执行；只有 `HasStopWork()` 为 true 时才会被调用。
     - `kNormal`（正常 Stop）：上游写端已关闭、本模块输入已读尽、当前 `Process()` 已
       返回。输出写端仍开放，可以发送 0/1 条尾消息，仍受单输出契约约束（第二次发送
       使调用无效）。
     - `kCancelled`（Cancel）：队列已关闭，禁止发送（抛契约错误）；实现应释放缓存。
     两种 kind 互斥，因此**不存在“drain 后再 cancel”**，实现不需要幂等。
   - `OnError(const ModuleError&)`：`Process()`/`OnStop()` 抛异常后立即在同一线程调用，
     禁止发送；钩子自身抛出的异常只记录，不再递归。
   - `OnDropped(const DropInfo&)`：**opt-in** 的丢弃通知，`HasDropEvents()` 默认 false。
2. `HasStopWork()` 声明“需要终回调”，默认 false，两种 kind 共用这一个开关。池化 worker
   没有自己的循环退出点，因此 `HasStopWork()==true` 且 pipeline 使用共享线程池时 Start
   返回 `FAILED_STRICT_MODE_UNSUPPORTED`，而不是静默漏回调。Join 仍保留独立线程，可在其
   线程上执行 OnStop。
3. 停止模式随 `RequestStop` 一起发布：正常 Stop 用 `RequestStopWithDrain()`，Cancel 用
   `RequestStopWithCancel()`；worker 在循环退出后、输出关闭前把模式映射为
   `kNormal`/`kCancelled` 执行一次。`Start()` 前重置为普通停止，保证 Stop/Cancel 后可重启。
4. `DropInfo{from, to, reason, count}`：`from` 是发送方模块名，`to` 是输出边名
   （Join 超时为空），`reason` 为 `DropReason` 枚举，`ReasonName()` 给出稳定字符串。
   覆盖 `kQueueFull`、`kQueueClosed`、`kJoinTimeout`、`kEvicted` 四种来源。
5. 丢弃通知按“每次调用汇总一次”投递：单输出契约下一次 `Process()` 最多一条输出，
   因此模块级队列丢弃每次调用最多一条通知；Join 超时在一轮迭代末尾把多组合并成
   `count > 1` 的一次通知。默认关闭时热路径只多一次可预测分支，不调虚函数、不分配。
6. 回调失败计入本轮 `failedTotal`，停止报告为 `kFailed`；回调异常不改变计数口径，
   也不影响后续调用。

## 后果

- 买到：一个回调同时覆盖“正常冲刷”和“取消清理”，用户只需按 kind 分流；没有幂等
  契约；池化拒绝规则与唯一的 opt-in 一致。
- 付出：没有声明 `HasStopWork()` 的模块在停机时不会被调用；清理逻辑必须显式声明。
- 付出：池化暂不支持终回调；需要 OnStop 的模块在 2.0 首版必须使用独立线程。
- 边界：不提供逐条 `OnDrop`，也不提供管线级观察者；需要聚合视图时读
  `PipelineSnapshot`。

## 备选

- **保留 `OnDrain`/`OnCancel` 两个钩子**：否决。两者在一次运行里互斥，旧契约却要求
  “OnDrain 之后仍可能调用 OnCancel，因此必须幂等”，用户被迫在两个钩子里重复清理
  逻辑。2.0.0 尚未发版，收敛成本最低。
- **逐条 `OnDrop`**：否决。`kDropCurrent` 与 Join 超时在过载时是高频事件，逐条回调会把
  丢弃路径变成业务代码的执行点。
- **管线级 `PipelineObserver`**：暂不采纳。`PipelineSnapshot` 已提供 Start/Stop 与错误
  汇总；异步观察需求出现时另开 ADR。
- **在池化中保留待提交输出以支持 OnStop**：推迟到 D2，不在 2.0 首版扩大调度器状态。

## 什么时候该重看

- 池化需要支持 OnStop（D2 完成待提交输出续传后）；
- 出现必须在模块内逐条观察丢弃的诊断场景，且 `DroppedTotal` + OnDropped 的聚合不够；
- 业务需要区分“正常停机但本轮已有失败”的第三种 kind（当前只有 kNormal/kCancelled）。

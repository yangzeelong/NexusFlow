# 0004. 一次 Process 至多一个逻辑输出，并取消自动攒批

- 状态：已接受
- 日期：2026-11-29
- 目标版本：2.0.0
- 实现状态：已实现（单槽、二次发送失效、删除 `ProcessBatch`/旧 batch 配置）；`OnError` 与
  opt-in 丢弃通知 `OnDropped` 见 [ADR 0006](0006-module-lifecycle-hooks.md)，停止回调
  `OnStop` 已被 [ADR 0012](0012-single-synchronous-stop-contract.md) 删除。

## 背景

`Module::Process()` 目前是 `void`，输出通过 `Broadcast()`/`SendTo()` 进入 `m_pendingOutputs`，等 `Process()` 返回后再补 `MessageMeta` 的逐跳耗时并投递。这个暂存区最早由 `33afcd7`（AI-Football TensorRT 接入）引入，原因写在当时的头文件注释里：输出先留住，返回后才能写入本次调用的完整耗时。

它带来两条现有语义：

1. 同一次调用的所有输出带同一个完整耗时；
2. `Process()` 抛异常时清空暂存，下游看不到这次失败调用的任何消息。

代价是暂存区原本无界，且 `ProcessBatch`/自动攒批让“一次调用”与“一条输入”不再一一对应，框架里存在两套调用入口。用户提出的目标是：**每次 `Process()` 最多发一条消息，`Broadcast`/`SendTo` 就是末尾**。

## 决定

框架统一为：

```text
一个 Message -> ProcessTimed -> 一次 Process -> 0 或 1 个逻辑输出
```

1. 一次调用允许零输出（早退、过滤、sink 都正常）；一次 `Broadcast` 对 N 条下游边仍算一个逻辑输出。
2. `m_pendingOutputs` 从 vector 收成固定单槽。
3. `Broadcast(const&)`、`Broadcast(&&)` 与 `SendTo()` 共用同一检查：同一次调用里的第二次发送抛契约异常，并把本次调用标记为无效；即使业务 `catch` 后正常返回，提交前仍拒绝该无效调用。
4. `Process()` 正常返回后才提交单槽；抛异常则清槽。可选计时仍覆盖完整 `Process()`，关闭时不读时钟。
5. 删除 `ProcessBatch` 公开虚函数与所有 Worker 调用点；Join 的“整组包装成一条 Message”保留，Join 不是 batch。
6. 删除 `WithMaxOutputsPerInvocation()` 及相关字段、校验；上限由契约固定为 1，不再是可配置参数。
7. 业务批处理通过 Message payload 表达（如 `Message<FrameBatch>`），由业务模块自己做有界缓存与成批；框架只统计 Message 数。
8. （已由 ADR-0012 取代）原计划通过受控的 `OnStop(ModuleStopKind)` 生命周期钩子完成可靠拼批的
   尾部排空；2.0.0 删除了 `OnStop` 与停止回调，业务批处理仍由 payload 表达，需要释放/冲刷的
   数据由模块所有者或析构路径负责，不作为第二套批处理入口。

## 后果

- 买到：单槽天然有界；异常时整次调用零输出（发送前的输出不会泄漏）；完整 `MessageMeta` 耗时；调用入口只剩一个。
- 付出：一次输入确实需要产出多条消息的模块无法再表达，必须改为返回一条 payload 聚合消息，或等将来的显式多输出接口。
- 付出：删除 `ProcessBatch` 是编译期破坏性变更，仓内覆盖实现、示例、测试与基准需要一起迁移；旧 `maxBatchSize`/`batchTimeoutMs` 配置要显式拒绝并给迁移提示，不能静默忽略。
- 边界：该保证只作用于尚未提交的输出，不撤回外部副作用、已提交的前一条消息或部分广播。

## 备选

- **直发（Broadcast 立即写队列）**：否决。耗时只能取到“发送时刻”的半截值；发送之后抛异常时下游已收到失败调用的产物，无法撤回。
- **保留无界 vector，只删参数**：否决。违反契约的模块仍可把暂存区撑大，且没有可验证的失败信号。
- **API 级强制（`Optional<Message> ProcessOnce(Message&)`，框架负责补耗时并发送）**：未采纳为首版。它能从签名上杜绝二次发送，但命名输出（`SendTo`）与扇出需要额外的返回类型，且所有模块与测试都要迁移；单槽 + 运行时检查以更小的改动得到同样的可验证性。若将来需要更强的编译期保证，可作为下一个 ADR。

## 什么时候该重看

- 出现真实的“一输入多输出”需求，且 payload 聚合无法表达（例如一次解码出多帧、每帧走不同下游边）；
- 或运行时抛错在实践中难以被业务正确处理，需要改为编译期接口；
- 或业务批处理导致 Message 数统计严重失真，需要区分成员数。

# 0014. Process() 内 SendTo 同步校验端口，队列结果提交期报告

- 状态：已接受
- 日期：2026-12-19
- 目标版本：2.0.0
- 基线：`master` `f6e6c01`（补充 ADR-0004 的单输出暂存契约）

## 背景

ADR-0004 规定一次 `Process()` 至多一个逻辑输出，输出在 `Process()` 返回后才提交。2.0 将
`Module::SendTo()` 返回值从 `bool` 改为 `SendResult`（`kOk` / `kUnknownPort` / `kQueueFull` /
`kClosed`），但暂存路径无条件返回 `kOk`：拼错的输出端口在 `Process()` 内不报错，直到提交时
只打日志/`OnDropped`；而真正的队列满/关闭也只能在提交时才知道。迁移文档却让调用方用返回值判断
`kUnknownPort` / `kQueueFull` / `kClosed`，与实现不符。

## 决定

1. `Broadcast()`/`SendTo()` 在 `Process()` 内仍只暂存（保留 ADR-0004 的“调用返回后统一提交、
   完整计时、异常零输出”保证），不改成直发。
2. `SendTo()` 在暂存前同步检查输出端口名：该端口不存在时返回 `SendResult::kUnknownPort`，
   不占用单输出槽位，也不标记契约违规；端口存在时暂存并返回 `kOk`。
3. 暂存输出在 `Process()` 返回后的提交阶段才接触真实队列；此时产生的 `kQueueFull` / `kClosed`
   不反传给 `Process()` 的 `SendTo()` 返回值，而是通过 `OnDropped()` 通知与边
   `droppedTotal` / `discardedTotal` 账本报告。
4. 单次调用第二次 `SendTo()` 仍优先触发单输出契约异常（即使端口名不存在），保持 ADR-0004 的
   契约违规标记不可被业务 `catch` 吞掉。

## 后果

- 买到：端口拼写错误在 `Process()` 内同步暴露为 `kUnknownPort` 且不悄悄消耗单输出槽；
  调用方读到 `kOk` 时明确知道“已暂存”，不会误以为消息已经入队。
- 付出：`SendTo()` 的返回值在 `Process()` 内不能完整代表最终投递结果；需要观察满/关闭的模块
  必须实现 `OnDropped()` 或读边计数。
- 边界：在生命周期钩子（`OnError` / `OnDropped`）内调用任何发送仍抛 `std::logic_error`；
  独立调用（非 `Process()` 上下文）仍直接返回 Dispatcher 的真实结果。

## 备选

- **改成直发，立即返回完整 SendResult**：否决。会回退 ADR-0004，丢失完整计时与异常零输出保证。
- **提交期失败通过返回值/异常反馈到 Process()**：无法在 `Process()` 已返回后回传，除非把提交移入
  `Process()` 内（同直发），或让 `Process()` 重入/重试，均不可接受。

## 什么时候该重看

- 出现同步投递语义需求且能接受放弃“异常零输出/完整计时”的单输出契约；
- 或需要 `Process()` 内即时得知队列满/关闭并在调用内重试的业务场景。

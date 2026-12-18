# 0012. 单一同步立即停止契约：删除 Cancel、Drain 与停止 token

- 状态：已接受
- 日期：2026-12-18
- 目标版本：2.0.0
- 实现状态：已实现（`Pipeline::Stop()` 为唯一停止入口；`OnError`/`OnDropped` 保留，`OnStop` 已删除）。

## 背景

2.0 之前存在两套停止语义：`Stop()` 的排空（Graceful Drain）与 `Cancel()` 的取消，模块还可以
通过 `OnStop(ModuleStopKind)`、`PipelineContext` 的停止 token 与 `PipelineSnapshot` 的排水字段
观察和干预停止过程。两套语义让业务代码被迫处理幂等、部分排水和竞态，也让停机时的队列清理与
计数归属变得模糊。

## 决定

1. `Pipeline::Stop()` 是唯一公开停止入口，采用单一的同步立即停止语义：关闭外部 Push 入口，
   shutdown 全部边队列唤醒阻塞的 Push/Pull，等待已进入的 Push 退出，按 Source → Sink 拓扑顺序
   同步等待 Actor/Worker 退出，停止并 join ThreadPool，最后清理队列 backlog。
2. 停止时队列 backlog 的销毁计入 `EdgeSnapshot::discardedTotal`；Join 私有缓存清理与 Pull 后
   观察到 Stop 的消息计入对应模块 `droppedTotal`；不再提供任何模块停止回调。
3. 删除 `Pipeline::Cancel()`、Graceful Drain、`Module::OnStop()`/`HasStopWork()`/
   `ModuleStopKind`、`PipelineContext` 的全部停止 token（`RequestStop*`/`StopRequested()`/
   `RequestCancel*`/`CancelRequested()` 等），以及 `PipelineSnapshot` 的旧排水字段
   （`drainComplete`/`reason`/`executionSucceeded`/`errorModule`/`errorCode`、
   `ModuleSnapshot::drainInputsMs`）；本轮执行结果用 `PipelineSnapshot::code`/`msg` 表达并由
   `Start()` 重置。
4. `Stop()` 对未运行或已停止的 pipeline 幂等返回 `ErrorCode::SUCCESS`，与 `Start()` 对称；
   单个模块停止失败时继续停完其余模块并保留重试 `Stop()` 的能力；`DeInit()` 要求先成功
   `Stop()`，否则返回 `FAILED_PIPELINE_NOT_STOPPED`。
5. 业务模块需要释放的资源由模块所有者或析构路径负责；`OnError` 与 `OnDropped` 生命周期钩子
   保留（见 ADR-0006），但停止过程不调用任何模块回调。

## 后果

- 买到：停止行为单一、可预期、同步；调用方只检查一次 `Stop()` 返回值即可知道停机是否完成，
  不再需要跟踪 stop token 或处理多次回调幂等。
- 付出：`Stop()` 不打断已经进入的 `Process()`，模块的 `Process()` 永久阻塞会让 `Stop()` 永久
  等待；需要尾批冲刷的模块不能依赖停止回调，必须由业务在 `Process()` 内或所有者侧处理。
- 删除的公开 API 无法编译，迁移映射见 `CHANGELOG.md` 的 `Migration` 节。

## 备选

- **保留 Cancel 与 Graceful Drain 两条路径**：否决。两者都会关闭入口与队列，差别只在是否等待
  backlog 排空与回调时机，却让所有模块和调用方都要处理两套契约。
- **保留停止 token 让模块协作退出**：否决。token 只提供轮询信号，不能改变同步等待已经进入的
  `Process()` 的事实，反而引入额外的状态同步面。

## 什么时候该重看

- 出现必须优雅冲刷大量缓存、且无法在 `Process()` 内或所有者侧完成的真实业务场景；
- 或需要停止时中断已进入的 `Process()`（需要新的可中断执行模型，而非回到旧 Stop 契约）。

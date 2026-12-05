# 03 - Runtime Engine & Runtime Service

提供统一的 Pipeline 构建、运行、停止、状态查询和事件管理能力，并以独立进程服务作为主要 Runtime Backend。

## 已确认决策

- Runtime Backend 采用独立进程服务。
- Python SDK 仍需支持进程内调用，因此 Runtime Engine 也要能被 Embedded Host 使用。
- Embedded 与 Service 共用 Runtime Engine。

## 建议组件

- Runtime Engine：Pipeline 构建与执行。
- Runtime Manager：管理多个 Pipeline Instance。
- Validator：基于 Schema 与 Registry 做结构和语义校验。
- Builder：将 Validated Model 转换为可执行 Pipeline。
- API Server：向远程客户端暴露控制接口。
- Event / Metrics：提供状态变化、错误、统计指标。

## 生命周期建议

Draft -> Validated -> Built -> Running -> Stopped / Failed。

编辑草稿不应隐式修改运行实例；更新运行中的 Pipeline 应采用明确的替换或重建流程。

## 通信边界

HTTP API 用于控制操作和查询；WebSocket 用于状态事件、日志或指标推送。视频帧、Tensor、大型 Payload 和 GPU Device Memory 不应默认经由 HTTP / WebSocket 传输。

## 待讨论

- API 协议与版本策略。
- Pipeline 的并发启停、异常恢复和资源回收。
- 多 Pipeline 的隔离与资源限制。
- 日志、指标、追踪的统一模型。
- Service 进程崩溃后的状态恢复策略。

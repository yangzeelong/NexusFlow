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


## Python Module Runtime 接入

Python Module 是 Runtime 的一种 Module 实现，不建立第二套 Pipeline 或调度引擎。

### 第一版：进程内 Adapter

- 在 Runtime 内增加 Python Module Adapter / Python Runtime Host。
- Runtime Manager 仍统一管理 Pipeline Instance；Python Host 负责管理 Python Module 对象和回调生命周期。
- C++ Worker 通过 Adapter 调用 Python `process()`，并将返回值转换回 Runtime Message。
- Python Module 与 C++ Module 可在同一 Pipeline 中连接和执行。
- 第一版不创建 Python 子进程，不引入 IPC。

### Python Worker Host 的逻辑边界

第一版即建立 Host / Host Manager 抽象，但 Host 运行在 Runtime 当前进程中。一个逻辑 Host 管理一组 Python Module。未来进程隔离时，计划以一个 Worker Host 承载一组 Python Module 为隔离粒度，将 Host 执行载体迁移到独立进程。

### 生命周期和错误处理

- Python 回调开始前获取 GIL，回调完成后释放。
- Python 对象引用由 Host / Adapter 持有，保证 Module 生命周期内有效。
- Stop / Cancel / DeInit 必须等待或安全协调正在执行的回调，禁止对象释放后仍发生回调。
- Python Exception 映射为统一 ModuleError，并保留可诊断信息。
- 进程内 Python 崩溃可能导致 Runtime 整体退出；第一版明确接受这一故障域，不宣传进程隔离保证。
- Python Module 的并发、重入、消息转换和解释器终止策略必须形成明确契约。

### Remote Runtime

Remote 客户端通过 Schema 引用服务端已注册的 Python Module。Python 扩展包第一版由服务端预安装 / 受控部署；不通过 HTTP 传递客户端 Python 对象或任意源代码。

### 后续隔离扩展

后续版本可引入 Host Process Manager 和 IPC，将逻辑 Host 部署为独立 OS 进程。该工作需要单独设计控制通道、数据通道、Buffer 所有权、背压、崩溃恢复和 OS 权限限制，不属于第一版实现范围。

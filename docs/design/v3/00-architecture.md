# 00 - 总体规划与架构

NexusFlow 3.0 定位为面向实时数据流处理的可视化、可编程 Pipeline 框架，兼具通用 Pipeline 框架能力。AI 推理作为可选扩展，不进入 Core。

## 已确认决策

- Schema 同时支持 YAML 和 JSON。
- Runtime Backend 采用独立进程服务。
- Python SDK 同时支持进程内和远程接入。
- Web Editor 是独立 Web 应用。

## 总体架构原则

1. C++ Core 保持轻量、稳定，不依赖 Python、Web 或 AI 框架。
2. Embedded 与 Service 共用 Runtime Engine，不形成两套执行引擎。
3. YAML / JSON 统一转换为内部 Pipeline Model。
4. Pipeline 描述对象与运行实例分离。
5. Control Plane 与 Data Plane 分离。
6. Module 元数据由统一 Registry 提供，供 Validator、SDK 和 Editor 共用。

## 建议的逻辑分层

- Core：Pipeline、Module、Message、Queue、Worker、Dispatcher。
- Schema：YAML / JSON 解析、序列化与结构校验。
- Registry：Module、Port、参数元数据。
- Runtime：Validator、Builder、Engine、Manager、API Server。
- Python SDK：Embedded / Remote。
- Web Editor：独立前端应用。
- Extensions：GPU、AI、Video、Python Module 等可选能力。

## 设计建议（尚非最终决策）

- Runtime Manager 内部采用 PipelineId 到 PipelineInstance 的映射，为多 Pipeline 做结构准备。
- Server Mode 设计认证与授权；本机模式可允许用户选择是否启用认证。
- Pipeline 生命周期与服务进程生命周期分开管理。

## 待讨论

- 多 Pipeline 的并发、资源隔离和配额策略。
- Runtime Service 的部署形态、配置文件与进程管理。
- 认证、授权、租户与远程访问边界。
- 3.0 首个可交付版本的功能范围。


## Python Module 架构决策

Python Module 是 NexusFlow 3.0 的正式能力。第一版采用进程内执行，由 C++ Runtime 通过 Python Module Adapter 调用用户实现的 Python `process()`；不启动独立 Python 子进程，不引入 IPC。

架构上保留 Python Worker Host / Host Manager 抽象。第一版 Host 是 Runtime 进程内的逻辑对象，一个 Host 管理一组 Python Module。未来如引入进程隔离，已选择一个 Worker Host 承载一组 Python Module 作为隔离粒度，而不是每个 Module 一个进程。

进程内执行的代价是 Python Module 与 Runtime 共享故障域。Python Exception 可映射为 ModuleError，但原生扩展崩溃或内存破坏仍可能终止 Runtime。进程隔离和安全沙箱均不属于第一版交付范围。

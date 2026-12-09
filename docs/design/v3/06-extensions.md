# 06 - Extensions 扩展体系

在不污染 Core 的前提下，为 GPU、AI 推理、视频处理和用户自定义能力提供可选扩展。

## 当前设计方向

第一阶段继续采用源码级可选扩展和独立 CMake 子项目，不引入动态插件加载。

## 建议扩展类别

- GPU：设备内存、异步执行及硬件相关能力。
- AI：模型推理与前后处理封装。
- Video：视频源、解码、图像处理和输出。
- Custom Modules：领域业务模块。
- Python Module：由 NexusFlow 执行 Python 自定义模块，作为 3.0 正式能力。

## Python 扩展边界

`extends/python` 与 `bindings/python` 分离。Python Module 需要单独处理 GIL、Message 转换、异常传播、生命周期和多 Worker 并发。

Remote Runtime 不应假设客户端 Python 对象可以直接传给服务端执行；第一版采用服务端预安装 / 受控部署机制。

## 待讨论

- Extension ABI / API 稳定边界。
- 扩展依赖检测和构建选项。
- 扩展元数据如何注册到 Registry。


## Python Module 执行架构：正式纳入 3.0

Python Module 是 3.0 的正式扩展能力。它与 Python SDK Binding 是两个独立层次：

- `bindings/python`：Python 调用 NexusFlow。
- `extends/python`：NexusFlow Runtime 执行 Python 自定义 Module。

### 第一版已确认方案：进程内执行

第一版只实现 In-Process Python Module：

- Python Module Adapter 位于 Runtime 进程内。
- Python 回调由 C++ Runtime Worker 触发，通过 Adapter 调用 Python `process()`。
- Python Module 与原生 C++ Module 共用 Pipeline、调度、连接、生命周期和错误管理体系。
- Python 代码与 Runtime 共享进程地址空间和故障域。
- 不启动 Python 子进程，不实现 IPC，不宣称具备进程级故障隔离。

### Worker Host 抽象与未来隔离粒度

虽然第一版不启动独立进程，仍建议引入逻辑上的 Python Worker Host / Host Manager：

- 一个 Worker Host 管理一组 Python Module，而不是每个 Module 默认一个 Host。
- 第一版 Host 是 Runtime 进程内的逻辑对象，负责 Module 实例、Python 对象引用、回调入口和生命周期。
- 未来进程隔离的目标粒度已确定为“一个 Worker Host 承载一组 Python Module”。
- 后续可以将 Host 的执行载体从进程内对象迁移为独立 OS 进程，并通过 IPC 与 Runtime Adapter 通信。
- Host 分组策略（按 Pipeline、信任域、资源组或部署单元）尚未定案，需要结合故障域和资源管理需求设计。

### 第一版必须解决的运行时问题

- GIL 获取 / 释放与 Python 回调线程安全。
- 同一 Module 实例是否串行执行、跨实例并发及重入约束。
- Python 对象引用与 C++ Module 生命周期一致。
- Python Exception 到统一 ModuleError 的转换。
- Message 输入输出转换、所有权和资源释放。
- Runtime Stop / Cancel / DeInit 与正在执行的 Python 回调协调。
- Python 解释器初始化、终止及多 Runtime 实例的约束。
- Python 回调耗时、失败次数和边界转换成本的可观测性。

### Remote 部署约束

Remote 客户端不能把本地 Python 类对象直接交给服务端执行。第一版采用服务端预安装 / 受控部署：

1. 服务端安装 Python 扩展包及其依赖。
2. 服务端 Python Module Host 注册模块描述信息到统一 Module Registry。
3. Remote 客户端查询 Registry，构建引用已注册 Module 的 Pipeline Model。
4. Runtime Service 校验模块标识和参数后，在服务端进程内执行 Python Module。

第一版不提供任意代码上传、远程 pip 安装或动态热加载。

### 后续进程隔离演进（非第一版交付）

后续版本可以把一个 Worker Host 作为独立进程运行，以隔离 Python 崩溃、依赖和资源。届时需要新增：

- Host Process Manager：启动、停止、监控和回收子进程。
- IPC Control Channel：创建、配置、心跳、错误、停止和生命周期控制。
- IPC Data Channel：Message 传输、Buffer 所有权、背压和大 Payload 通道。
- Worker 故障语义：正在执行消息的处理结果、重启策略、状态恢复和重复执行风险。
- OS 级资源限制和权限隔离。

独立进程不是安全沙箱；安全隔离仍需单独的操作系统能力和部署策略。

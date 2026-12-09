# 04 - Python SDK

提供 Python 侧的 Pipeline 构建、配置、运行控制和状态访问接口。

## 已确认决策

Python SDK 同时支持两种模式：

1. Embedded：在 Python 进程内通过 Binding 直接调用 C++ Runtime。
2. Remote：通过网络连接独立 Runtime Service。

## 设计边界

- Embedded 不应暗中启动 Runtime Service 再走 HTTP；应直接绑定 C++ Runtime。
- Remote SDK 面向服务端 Pipeline 的创建、启停、查询和事件订阅。
- 两种模式尽可能提供一致的高层 API，但明确暴露模式差异和能力限制。
- Python SDK 负责调用 NexusFlow，不等同于让 NexusFlow 执行用户 Python Module。

## Python Module 的区分

`bindings/python`：Python 调用 NexusFlow。

`extends/python`：NexusFlow 执行 Python 自定义 Module。两者职责不同，后者属于独立扩展能力。

## 设计风险

- Embedded Binding 的对象生命周期与异常映射。
- C++ / Python Message 转换成本。
- GIL 与多 Worker 并发。
- Remote 模式不能直接把本地 Python 类传到远端执行；服务端需要安装扩展包或受控部署流程。

## 待讨论

- Binding 技术选型与打包分发。
- Embedded / Remote API 的统一程度。
- Async API、事件订阅和回调模型。
- Python 支持版本与平台矩阵。


## Python Module：3.0 正式支持范围

Python Module 是 NexusFlow 3.0 的正式能力，不再作为“根据实际需求评估”的可选事项。需要明确区分两种能力：

- `bindings/python`：Python 应用调用 NexusFlow，包括创建 Pipeline、查询 Registry、配置和连接已有 C++ Module，以及控制运行实例。
- `extends/python`：NexusFlow Runtime 执行用户用 Python 编写的自定义 Module。

两者职责不同，不能用 pybind11 Binding 代替 Python Module 执行桥接层。

### 已确认的第一版执行决策

- 第一版只支持进程内执行（In-Process）。Python Module 在 Runtime 所在进程中运行，不启动独立 Python 子进程。
- 进程隔离不属于第一版交付范围，但架构设计需要保留后续扩展空间。
- 后续如引入进程隔离，隔离粒度采用一个 Worker Host 承载一组 Python Module，而不是默认每个 Module 一个进程。
- Worker Host 应先作为逻辑运行时边界设计；第一版它运行在当前进程内，未来可将同一 Host 抽取到独立进程。
- 进程内执行意味着 Python Module 与 Runtime 共享故障域。Python 异常可以转换为 ModuleError，但段错误、原生扩展崩溃或内存破坏仍可能导致整个 Runtime 进程退出。
- 进程隔离不等于安全沙箱。未来即使采用独立进程，也仍需单独设计文件、网络、系统权限和资源限制。

### Python Module API 与执行流程

用户可以通过 Python 基类实现自定义 Module，例如：

```python
from nexusflow import Module

class MyModule(Module):
    def __init__(self, threshold=0.5):
        super().__init__()
        self.threshold = threshold

    def process(self, message):
        value = message.get("value")
        if value > self.threshold:
            return {"result": value}
        return None
```

预期执行流程：

1. Python SDK 创建 Python Module 对象并提供配置。
2. Python Module Adapter 将 Python 对象注册到 Runtime 管理的逻辑 Host。
3. Runtime 按统一 Module 生命周期创建、启动、停止和销毁实例。
4. C++ Worker 调度到 Python Module 时，通过 Adapter 调用 Python 的 `process()`。
5. Adapter 负责 Message 转换、返回值处理和异常映射。
6. Python Module 的输出重新进入统一 Runtime 数据流，可连接 C++ Module 或其他 Python Module。

上面是目标 API 形态，具体签名、输入输出类型和异步语义仍需在接口设计阶段确定，不应将示例视为已冻结 ABI。

### GIL、并发和生命周期约束

- C++ Worker 进入 Python 回调前必须获取 GIL，离开回调后按约定释放。
- 多个 Worker 可以调度 Python Module，但在常规 CPython GIL 下，Python 字节码执行并不因此获得真正的多核并行。
- 第一版应明确 Python Module 的并发策略：同一实例是否串行执行、不同实例是否允许并发回调，以及回调是否允许重入。
- Python 对象引用必须由 Adapter / Host 持有；不能依赖临时局部引用。
- Module 销毁前必须确保没有正在执行的 Python 回调；Runtime 停止、取消和析构流程必须与 Python 对象释放顺序协调。
- Python Exception 转换为统一 ModuleError，保留异常类型、消息和必要的 traceback 信息。
- Message 转换必须有明确所有权规则。第一版优先定义安全、可验证的转换方式，不提前承诺任意 Payload 零拷贝。
- Python 解释器初始化、终止和多 Runtime 实例共存策略需要单独定义；不得在仍有回调或 Python 对象存活时终止解释器。

### Embedded / Remote 边界

- Embedded：Python SDK 通过 Binding Facade 直接访问本地 C++ Runtime；Python Module 在同一进程内执行。
- Remote：客户端 Python SDK 仍通过 HTTP / JSON 提交 Pipeline Model 和控制请求。客户端 Python 类对象不能通过 HTTP 直接传到服务端执行。
- Remote Runtime 如需运行 Python Module，必须在服务端部署并注册对应 Python 扩展包；Pipeline Schema 只引用已注册的 Module 标识和配置，不传输任意 Python 源码。
- 第一版不实现远程动态上传、安装和热加载 Python 包；部署方式先采用服务端预安装 / 受控部署。
- Embedded / Remote 的高层 Pipeline API 尽量一致，但 Python Module 的代码部署位置和可用 Registry 属于明确的模式差异。

### 第一版不包含的能力

- 独立 Python 子进程、Worker Host 进程管理和 IPC。
- 每个 Module 独立进程或每条 Pipeline 独立进程。
- 任意客户端 Python 代码远程上传执行。
- 安全沙箱、OS 级权限隔离和强制资源配额。
- 未经验证的跨进程大 Payload / Tensor 零拷贝协议。

这些内容保留为后续演进方向，不应混入第一版验收范围。

### Python Module 执行线程模型（已确认）

第一阶段，Python Module 仅支持独立线程执行模式，不支持 ThreadPool 模式。

- C++ Module：继续支持现有的独立线程模式和 ThreadPool 模式。
- Python Module：仅支持独立线程模式；每个 Python Module 使用 Runtime 当前独立线程执行模型。
- Python Module 配置为 ThreadPool 模式时，必须在配置或启动阶段明确报错，不得静默退化为独立线程模式。
- 该限制仅适用于 Python Module，不改变 C++ Module 的调度能力，也不要求修改 Runtime 的整体 ThreadPool 架构。
- 多个 Python Module 仍可分别运行在不同线程中，并共用宿主 CPython Interpreter；进入 Python 回调时仍需遵循 GIL 管理规则。

该决策用于降低第一阶段 Python Module 与共享线程池调度、生命周期及并发交互的复杂度。ThreadPool 支持可作为后续独立议题评估。

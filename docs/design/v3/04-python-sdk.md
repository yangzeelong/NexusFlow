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

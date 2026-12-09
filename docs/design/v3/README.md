# NexusFlow 3.0.0 — 完整规划

> 本目录按 Notion「Project / NexusFlow 3.0.0 / V3.0.0-Plan」逐页迁移。
> 内容原则：保留原页面中的完整说明、决策、设计建议、待讨论事项和阶段路线；不把候选方案写成已确认决策。
> Notion 项目：[NexusFlow 3.0.0](https://app.notion.com/p/42d4b017060681ce9fcef1c8592aa6ca)

## 目标定位

NexusFlow 是一个面向实时数据流处理的可视化、可编程 Pipeline 框架。以 C++ Core 为执行引擎，以统一 Pipeline Schema 描述数据流，以 Runtime Service 管理运行实例，并通过 Python SDK、Web Editor 和 Extensions 扩展使用方式与业务能力。

## 已确认的架构决策

| 主题 | 决策 |
| --- | --- |
| Schema | YAML 和 JSON 都支持 |
| Runtime Backend | 独立进程服务 |
| Python SDK | 进程内和远程两种模式都支持 |
| Web Editor | 独立 Web 应用 |

## 总体架构原则

- **Core 保持独立**：不将 AI、Python 或 Web 依赖引入 Core。
- **统一执行引擎**：Embedded 与 Service 是 Runtime 的不同接入/宿主模式，不建设两套执行引擎。
- **统一内部模型**：YAML、JSON 都解析为统一 Pipeline Model。
- **控制面与数据面分离**：HTTP/WebSocket 用于控制、状态、事件和指标；不默认通过它们传输视频帧、Tensor 或大型 Payload。
- **描述与实例分离**：Draft、Validated Model 与运行中的 Pipeline Instance 分离，编辑草稿不直接修改运行实例。
- **扩展按需加载**：第一阶段采用源码级可选扩展和独立 CMake 子项目，暂不引入动态插件加载。

## 模块导航

- [00 - 总体规划与架构](00-architecture.md)
- [01 - Pipeline Schema](01-pipeline-schema.md)
- [02 - Module Registry](02-module-registry.md)
- [03 - Runtime Engine & Runtime Service](03-runtime.md)
- [04 - Python SDK](04-python-sdk.md)
- [05 - Web Editor](05-web-editor.md)
- [06 - Extensions 扩展体系](06-extensions.md)
- [07 - Data Plane & Control Plane](07-data-plane-control-plane.md)
- [08 - 开发阶段与实施路线](08-implementation-roadmap.md)
- [09 - 性能基线与优化计划](09-performance-roadmap.md)

## 规划边界

本目录用于沉淀 3.0.0 的架构决策、模块设计、接口边界和实施路线。页面中的内容会明确区分“已确认决策”“设计建议”和“待讨论问题”，避免将提案误记为最终决定。

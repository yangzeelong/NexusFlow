# 08 - 开发阶段与实施路线

先建立可运行、可验证的最小闭环，再逐步扩展编辑体验和扩展能力。以下是建议路线，不代表已确认排期。

## 阶段建议

### Phase 1：Schema 与 Registry 基础

- 定义 Pipeline 内部模型。
- 支持 YAML / JSON 解析和序列化。
- 建立 JSON Schema 与语义 Validator。
- 建立 Module Registry 和 Descriptor。

### Phase 2：Runtime Engine / Service

- 实现统一 Runtime Engine 接口。
- 实现 Runtime Manager 与 Pipeline Instance 管理。
- 实现独立 Runtime Service。
- 提供基础 HTTP 控制 API 与事件推送。

### Phase 3：Python SDK

- 先打通 Embedded Binding。
- 再实现 Remote Client。
- 验证两种模式的核心 API 一致性和边界。

### Phase 4：Web Editor

- 连接 Registry 获取节点元数据。
- 完成画布、配置面板和 Schema 校验反馈。
- 完成 Runtime 连接与基本运行控制。

### Phase 5：扩展能力

- 引入 GPU / AI / Video 可选扩展。
- 将 Python Module 作为 3.0 正式能力：第一版进程内执行，后续保留 Worker Host 分组进程隔离演进。
- 完善部署、权限和可观测性。

## 建议的阶段验收标准

- 同一个 Pipeline 描述可通过 YAML 与 JSON 表达，并得到相同内部模型。
- Validator 能报告结构错误和 Module / Port 语义错误。
- Runtime Service 能创建、启动、停止和查询 Pipeline。
- Embedded 与 Remote Python SDK 都能完成基本控制流程。
- Web Editor 能读取 Registry、编辑 Draft、校验并控制 Runtime。

## 待讨论

- 3.0.0 首个 Preview 的最小范围。
- 各阶段依赖关系和验收用例。
- CI、多平台构建与发布策略。
- 文档、示例和迁移指南。


## Python Module 专项实施路线（正式范围）

Python Module 是 NexusFlow 3.0 的正式能力。第一版先完成进程内执行；进程隔离作为后续演进，不能把它写成第一版交付。

### Phase 3A：Python Binding 与 C++ Module 构建

- 使用 pybind11 和独立 Binding Facade（技术实现建议，最终 API 以接口评审为准）。
- Python 查询 Module Registry、创建和配置已有 C++ Module。
- Python 构建 Pipeline Model，并完成 Port / Connect / Validate / Build。
- Embedded 与 Remote 使用统一的高层 Pipeline API；Remote 使用 Schema / JSON。

### Phase 3B：Python Module In-Process

- 定义 Python Module 基类、输入输出接口和 `process()` 契约。
- 实现 Python Module Adapter、逻辑 Python Worker Host 和 Host Manager。
- 允许 C++ Module 与 Python Module 混合组成同一 Pipeline。
- 实现 GIL 管理、Python 对象引用管理、异常映射、Message 转换和生命周期协调。
- 明确同实例并发、跨实例并发和回调重入语义。

### Phase 3C：Remote 服务端执行与部署

- 服务端预安装 Python 扩展包。
- 将 Python Module 描述信息注册到服务端 Module Registry。
- Remote Pipeline Schema 只引用服务端已注册模块及配置。
- 验证未安装模块、版本不匹配和参数错误的诊断。
- 第一版不支持任意代码上传、远程安装和热加载。

### Phase 3D：后续进程隔离（不纳入第一版验收）

- 保留 Worker Host 与 Runtime Adapter 的稳定边界。
- 未来以一个 Worker Host 承载一组 Python Module，迁移到独立 OS 进程。
- 设计 IPC Control / Data Channel、Buffer 所有权和背压。
- 增加崩溃检测、重启策略、资源限制和权限隔离。
- 明确进程异常时在途消息的交付语义。

### Python Module 第一版验收标准

- 一个 Python Module 可以实现并执行 `process()`。
- Python Module 能与 C++ Module 在同一 Pipeline 中连接。
- 正常 Stop / Cancel / DeInit 时无回调悬空、引用泄漏或释放后访问。
- Python Exception 能转换为可观测的 ModuleError。
- GIL 与并发契约有测试覆盖。
- Embedded 可运行本地 Python Module；Remote 可运行服务端预安装的 Python Module。
- 不将独立进程、IPC 或安全沙箱列为第一版验收条件。

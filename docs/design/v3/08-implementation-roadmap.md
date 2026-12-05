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
- 根据实际需求评估 Python Module。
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

# 01 - Pipeline Schema

定义可读、可校验、可版本化的 Pipeline 描述格式，作为 Web Editor、Python SDK 和 Runtime 之间的统一契约。

## 已确认决策

- 同时支持 YAML 和 JSON。
- 两种格式表达同一套 Pipeline 语义，而不是两套不同 Schema。

## 设计建议

- YAML / JSON 解析后统一进入内部 Pipeline Model。
- 对外提供 JSON Schema 做结构校验。
- Module、Port、参数类型及连接关系等语义校验由 Registry + Validator 完成。
- `schema_version` 独立于 NexusFlow 软件版本。
- Pipeline Draft、Validated Model、运行 Instance 分层；修改 Draft 不直接影响运行中的 Instance。
- 序列化应支持稳定格式、默认值策略和向前/向后兼容规则。

## 待讨论

- 节点、端口、边、参数和 Pipeline 元数据的正式字段定义。
- 参数默认值、必填项、敏感字段与环境变量引用。
- Schema 迁移策略和弃用周期。
- 自定义 Module 配置如何声明复杂类型。

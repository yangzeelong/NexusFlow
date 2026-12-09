# 02 - Module Registry

建立统一的 Module 元数据注册与查询机制，使 Runtime Validator、Python SDK 和 Web Editor 使用一致的节点、端口和参数定义。

## 设计建议

Module / Extension 在 C++ 侧提供描述信息，例如：

- Module 类型标识、名称、版本与说明。
- 输入 / 输出 Port 名称、数据类型及约束。
- 参数名称、类型、默认值、范围、枚举和说明。
- 能力标签、可视化分组及扩展来源。

Registry 汇总已注册 Module 的 Descriptor，并提供查询接口。Validator 使用它检查 Pipeline；Web Editor 用它生成节点面板和配置表单；Python SDK 用它发现可用模块。

## 边界原则

- 元数据的权威来源是 C++ Module / Extension。
- 不在前端、Python SDK 和 C++ 各自维护重复定义。
- Registry 元数据描述的是可配置契约，不应泄漏内部实现细节。

## 待讨论

- Descriptor 的 C++ API 和稳定性。
- Registry 的静态注册、显式注册及扩展注册顺序。
- Module 版本兼容与能力发现。
- 参数元数据是否需要支持条件显隐、动态选项和复杂嵌套结构。


## Python Module Registry

Python Module 的描述信息也必须进入统一 Module Registry，避免 Python SDK、Validator 和 Web Editor 分别维护一套元数据。

- Python 扩展在服务端 / Embedded Runtime 初始化时注册 Module Descriptor。
- Descriptor 至少描述稳定的 Module 标识、版本、输入输出 Port、参数 Schema 和扩展来源。
- Pipeline Schema 只引用 Registry 中可用的 Module 标识和配置，不序列化 Python 类对象。
- Remote Runtime 只允许 Pipeline 引用服务端已安装并注册的 Python Module；客户端本地定义的类不会自动出现在服务端 Registry。
- Registry 应区分原生 C++ Module 与 Python Module 的实现来源，但对 Validator 和 Pipeline Model 提供统一查询契约。

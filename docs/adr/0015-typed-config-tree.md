# 0015. 类型化 Config 树替代 Any map

- 状态：已接受
- 日期：2027-01-01
- 实现状态：已实现（`include/nexusflow/Config.hpp`、`include/nexusflow/ConfigSerde.hpp`、`src/base/GraphUtils.cpp`；PR #106）。

## 背景

`nexusflow::Config` 原先是 `unordered_map<string, Any>`，只有 `GetValueOrDefault<T>`：类型不匹配时
WARN 并回退默认值，键只能扁平查找，无法表达嵌套路径、动态键子表与结构体声明式解析。YAML 先猜
标量类型存入 `Any`（小数统一窄化为 `float`，引号数字也会被猜成数字），扩展模块只好各自维护读取
器并在 `Any` 上做二次转换。

## 决定

1. `Config` 改为类型化配置树：节点类型为 Null / Bool / Int(64) / UInt(64) / Double / String /
   Array / Map，嵌套 map 与数组都是一等节点；点分路径永远表示嵌套。
2. 读取使用 `bool Get<T>(path, T& out)`：成功返回 `true` 并写入 `out`；key 缺失、值为 null、
   类型不符、数值越界或 serde 必填字段缺失都返回 `false`，且不修改 `out`，调用方保留自己的默认值。
   整型可拓宽到浮点，浮点不收窄到整型；`GetOr<T>(path, fallback)` 作为先放默认值再 Get 的便捷封装。
   `Get<T>` 支持标量、`std::vector<T>` 与经
   `NEXUSFLOW_SERDE` / `NEXUSFLOW_SERDE_REQUIRED` 注册的结构体（`include/nexusflow/ConfigSerde.hpp`）。
3. `GraphUtils` 直接将 YAML 节点转为类型化 `Config`：引号/块标量保持字符串，整数精确保留到 64
   位，超出 64 位的整数与十六进制浮点保留为字符串，十进制小数保存为 double。
4. 删除 `Reset` / `Add` / `GetValueOrDefault` / `GetConfigMap`；新增 `Set` / `Has` / `IsMap` /
   `Section` / `Keys`（直接子键，字典序）。默认构造的 Null 根视为空配置。

## 后果

- 买到：配置语义集中到 NexusFlow 核心一份实现，YAML 类型保真，扩展模块可以只声明结构体
  （动态键遍历、列表、嵌套子段）而不再手写读取器，常用读取只需先赋默认值再 `Get(key, value)`。
- 付出：**breaking** 公开接口变更，所有下游（`Nexusflow-gpu` 等）需同步迁移；没有类型错误
  诊断——配置类型写错与缺失同样返回 `false` 并保留默认值，排查只能靠 `Has()` 或类型日志；
  没有 Optional 返回值，调用方需要默认值时先初始化出参。
- 未做：`Set` 没有删除键的 `Erase`；结构体注册宏限于 32 字段且必填/可选粒度是整套结构体；
  YAML 显式 `!!str` 标签仍按无标签规则推断（沿用旧行为）。

## 备选

- **返回 `ConfigResult<T>` + 错误码/字段路径**：已实现并评审后删除。每个最简单值读取都要处理
  错误分支或出参，样板比原 `GetValueOrDefault` 更长；需求侧只需要“读不到就用默认值”。
- **返回 `nexusflow::Optional<T>`**：短暂采用后删除。虽然省掉出参，但引入了新的返回类型与
  `orElse` 用法，需求方明确不希望配置读取引入 Optional。
- **返回 `T*`**：否决。只有节点里原样存着 `T` 才能返回稳定指针，无法覆盖类型拓宽、vector 与
  serde 构造；`const` 方法也不能返回可写 `T*`。
- **在 bb-core 提供共享 `bbcore::Config`**：暂缓。配置读取集中在 NexusFlow 及扩展层，先由框架
  核心统一模型与语义，避免跨仓库耦合与额外抽象。

## 什么时候该重看

- 出现 NexusFlow 之外的独立配置消费者（例如非 C++ 工具共用同一份配置语义），或需要独立
  发版/可选格式后端时，再评估把配置模型下沉到 bb-core 或独立库。
- 结构体字段需要逐字段混用必填/可选、或字段数超过 32 时，再引入显式字段描述机制替代宏列表。
- 需要配置写错类型时立即报错/定位字段，再加回一个独立的严格校验入口（例如启动期 schema 校验），
  不要污染单值读取 API。

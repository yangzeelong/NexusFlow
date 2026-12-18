# 0013. Start() 冻结每轮运行策略与源判定

- 状态：已接受
- 日期：2026-12-19
- 目标版本：2.0.0
- 基线：`master` `f6e6c01`（ADR-0011 的后续收敛）

## 背景

`Module::IsPassiveSource()` 在 `Pipeline::Start()` 中冻结（ADR-0011），但慢路径
`ResolveInjectTarget()` 仍会重新调用虚函数，且冻结发生在 worker 启动之后、Push 入口关闭之前
存在窗口。`PipelineContext::GetQueueFullPolicy()` 也在运行期被 `PushToSource()`、
`OutputRoom()` 与 `ModuleRuntime::Start()` 分别实时读取：一个线程调用
`WithQueueFullPolicy()` 会让 Dispatcher、输出 room 判断与外部 Push 看到不同策略，甚至让
`kBlock` 的模块在 `kDropCurrent/kDropOldest` 下放大输出或反之。

## 决定

1. 每轮 `Pipeline::Start()` 在全部 `Module::Init()` 之后、任何 worker 启动之前完成冻结：
   - 对每个 actor 调用一次 `Module::IsPassiveSource()` 并保存冻结值；`BuildInjectTargets()` 与
     `Push()` 慢路径只读冻结值，不再调用虚函数。
   - 读取一次 `PipelineContext::GetQueueFullPolicy()` 存入 `Pipeline::Impl::frozenQueuePolicy`；
     `PushToSource()` 使用该值，`ModuleRuntime::Start()` 把同一值写入
     `m_queueFullPolicy` 并设置 Dispatcher，`OutputRoom()` 读取运行期冻结值。
2. `ModuleRuntime::Stop()` 清除冻结的 source 判定，使独立 `ModuleRuntime` 下一次 `Start()` 重新求值；
   `Pipeline::Start()` 每次显式重新冻结。
3. 运行期修改 `WithQueueFullPolicy()` 不再改变当前 run 内任何路径的策略，只影响下一次 `Start()`。

## 后果

- 买到：一轮运行内 Dispatcher、OutputRoom 与外部 Push 看到同一策略；即使 `IsPassiveSource()`
  翻转，注入慢路径与缓存也不会放行第二个生产者，SPSC 单生产者前提不再依赖虚函数实现自律。
- 付出：运行期动态切换队列满策略或 passive source 判定不再生效；需要切换的模块/调用方必须在
  `Init()`/`Start()` 边界之前设定，或停止后重启。
- 边界：`Pipeline::Init()` 阶段的严格模式校验仍可在初始化期查询 `IsPassiveSource()`；它不参与
  运行期判定。

## 备选

- **运行期修改策略时同步更新所有队列与 Dispatcher**：需要锁住所有 worker 或让每条热路径加锁，
  代价远大于收益，且与 `SpscQueue`/Dispatcher 的启动期配置约定冲突。
- **只冻结 IsPassiveSource、继续实时读取策略**：会保留模块自锁（kBlock 模块在 drop 策略下输出
  room 无限放大）与注入路径策略不一致的缺陷。

## 什么时候该重看

- 出现必须在单次 run 内热切换队列满策略或 source 角色而不重启的真实需求；
- 或 Push 准入与输出策略需要拆成不同运行模式（另开 ADR 定义生命周期）。

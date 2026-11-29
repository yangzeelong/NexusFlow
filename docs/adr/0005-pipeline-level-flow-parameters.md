# 0005. 交付参数收敛到 pipeline 级，不引入每边模式枚举

- 状态：已接受
- 日期：2026-11-29
- 目标版本：2.0.0
- 实现状态：已实现（pipeline 级容量与队列策略、YAML `graph.queueFullPolicy`、入口与内部发送共用同一策略）。

## 背景

D1 曾尝试过“每边配置”：每条边单独声明容量与队列满策略，并额外引入一个模式枚举，通过 `Connect` 重载和 YAML 的边字段配置。**该尝试已回撤，没有进入主干。** 用户明确否定了这个方向：**系统行为应由初始化时传入的参数决定，而不是再声明一个模式枚举。**

同时，现有框架已经有三处参数来源：

- 边容量：`PipelineBuilder::Build(capacity)` 或 YAML `graph.messageQueueCapacity`；
- 队列满策略：`PipelineContext::WithQueueFullPolicy()`；
- 模块批量参数：`Config::maxBatchSize` / `batchTimeoutMs`。

问题不是“没有参数”，而是这些参数分散且语义不清；“Latest”被误当成一个需要额外开关的模式。

## 决定

1. 不提供每边配置：没有每边 `capacity`/`policy`，也不引入任何交付模式枚举。
2. 容量由 `Build(capacity)` 或 YAML `graph.messageQueueCapacity` 决定；队列满策略由 `PipelineContext::WithQueueFullPolicy()` 或 YAML `graph.queueFullPolicy` 决定，YAML 取值 `block` / `drop` / `dropOldest` 分别对应枚举 `kBlock` / `kDropCurrent` / `kDropOldest`。
3. `Dispatcher`、`Pipeline::Push`/`TryPush`（`PushToSource`）与 `Worker` 的输出空间检查必须读取同一份在启动前冻结的实际策略，不能出现“入口阻塞、内部直发”或反过来的不一致。因此策略必须在 `Start()` 之前设置：`Dispatcher` 与队列的淘汰标志在 `Start()` 时冻结，运行中再改 `WithQueueFullPolicy()` 不受支持。
4. Reliable/Latest 只是**行为描述**，不是枚举：
   - Reliable = 有界容量 + `kBlock`；
   - Latest = 单流容量 1 + `kDropOldest`；
   - 容量大于 1 的 drop-oldest 只能叫短缓冲，不宣称“严格最新值”。
5. 删除框架的 `maxBatchSize` / `batchTimeoutMs` 业务配置；batch 由业务 payload 表达（见 ADR 0004），不再用“Latest 必须 batch=1”这类额外开关。
6. 严格模式继续拒绝非 `kBlock` 策略与池化/Join/扇出；单次输出上限由 ADR 0004 固定为 1，不再单独配置。

## 后果

- 买到：公开配置面小；同一份参数决定整条 pipeline 的行为；不会出现“某条边是 Latest、某条边是 Reliable”的隐式混合语义；YAML 与 Builder 走同一套参数。
- 付出：无法在一条 pipeline 内对个别边使用不同策略。需要混合 Reliable/Latest 的场景只能拆成两条 pipeline，或在 D2 之后再评估。
- 付出：`kDropOldest` 是 pipeline 级开关，开启后所有边都采用淘汰语义；需要精确控制时只能单独建 pipeline。
- 边界：`kDropOldest` 与严格模式互斥；严格模式仍要求 `kBlock`。

## 备选

- **每边配置 + 模式枚举**：否决。引入了一个用户不想要的枚举抽象，公开 API 面变大，且与“初始化参数决定系统”的方向相反。
- **只有 `Build(capacity)`**：否决。没有地方表达满载时是阻塞、拒弃还是淘汰；`kDropOldest` 的实时语义无法启用。
- **pipeline 级默认 + 每边覆盖**：暂不采纳。灵活性最高，但正是本次要收敛的复杂度；等出现真实混合需求再评估。

## 什么时候该重看

- 出现同一条 pipeline 内必须混用 Reliable 与 Latest 的真实场景（例如一路录像、一路实时预览），且拆 pipeline 的成本不可接受；
- 或 YAML 需要表达更细的边级差异，而 `graph.queueFullPolicy` 的全局粒度成为阻碍。

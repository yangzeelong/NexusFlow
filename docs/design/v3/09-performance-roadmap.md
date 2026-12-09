# 09 - 性能基线与优化计划

## 定位与目标

性能工程是 NexusFlow 3.0.0 的贯穿性工作，不是版本末尾的一次性优化。3.0 增加 Schema、Runtime Service、Python SDK 和 Web Editor 后，必须保证生态层不会无意中侵蚀 C++ Core 的实时数据流处理能力。

基本原则：

- **Core 优先**：Core 数据面吞吐、延迟和资源效率是第一优先级。
- **控制面与数据面分离**：HTTP / WebSocket 用于控制、状态、事件和指标，不默认承载视频帧、Tensor 或大 Payload。
- **同一执行引擎**：Embedded 与 Service 是 Runtime 的不同 Host / 接入方式，不维护两套执行引擎。
- **边界成本可见**：Schema、Runtime 管理、IPC/RPC、Python binding、遥测分别测量。
- **数据驱动优化**：优化前后使用同机、同拓扑、同配置、同观测模式对比；没有可复现数字，不算完成。
- **正确性优先**：不能为了吞吐牺牲消息语义、背压、生命周期、排空和错误处理保证。

## 现有基准资产：不从零开始

NexusFlow 仓库已经有较完整的性能评测设施，因此第一步不是重写 Benchmark，而是冻结当前 2.x Core 的基线快照：

- benchmarks/pipeline_benchmark.cpp：端到端拓扑、吞吐、延迟、资源与队列行为扫描。
- benchmarks/BenchmarkMessage.cpp：Message 微基准。
- benchmarks/RawPipeline.hpp：裸线程 / SPSC 对照，拆分机器、分配、Message 和框架调度成本。
- benchmarks/README.md：参数说明、CSV 字段和测量协议。
- benchmarks/PERFORMANCE.zh-CN.md / benchmarks/PERFORMANCE.md：当前机器的正式实测记录。
- NEXT-VERSION.md：现有 Core 性能问题、候选优化和已记录的验收目标。

**阶段 0 的任务是确认现有性能报告对应的源码 commit，并复跑关键用例，形成可复现的 2.x 基线快照。** 不要重复造一套测量协议。

测量规则沿用仓库 benchmarks/README.md：

- 同机器、同 commit、同拓扑、同 batch、同观测模式比较。
- 每档至少 3 次，报告中位数和范围；异常点复测。
- 记录机器名和 commit，不跨机器比较绝对值。
- cov 覆盖率断言必须通过；不正确或丢失数据的高吞吐没有意义。
- 性能优化必须附优化前后数据。

## Core 架构演进：3.0 要调整什么

这部分是 3.0 的实际架构工作，不等同于新增 Runtime / SDK / Editor。目标是在保留 2.x 已有正确性和生命周期保证的基础上，演进通用并发与调度基础设施，使其能支撑实时流处理、可靠处理和多 Pipeline。

以下是需要进入 3.0 设计评审的工作项；具体实现方案必须经过 Benchmark 和正确性验证，不预先认定某一种调度算法一定更好。

### 1. Worker / Dispatcher 调度模型

- 多输入 Worker 的公平性：评估轮转、加权轮转和动态调度，避免单一高流量输入长期占用处理机会，也避免低流量输入产生过高等待延迟。
- 调度优先级：评估是否需要优先级能力，以及优先级是否会导致低优先级输入饥饿。
- Worker 空闲协作：评估空闲 Worker 是否可以协助其他 Worker 处理任务。
- 跨 Pipeline 调度：多个 Pipeline 共用执行资源时，需要明确资源隔离、公平性和相互影响边界。
- Work Stealing：作为候选方案，通过对照实验决定是否引入，不作为预设结论。

### 2. ThreadPool / 执行资源模型

- 对比 Global Queue 与 Per-Worker Queue，评估队列竞争、负载均衡和任务迁移成本。
- 评估 Worker 唤醒与空闲策略：Spin、Yield、Sleep 及其组合，兼顾高负载吞吐和低负载尾延迟。
- 明确线程池与 Pipeline 的关系：共享线程池、独立线程池或分组资源池分别适用什么场景。
- 明确线程数与 CPU 核数的关系，并评估多 Pipeline 并发时的资源争用。
- 不因引入多 Pipeline 就默认创建大量线程；线程资源应可控、可观测。

### 3. Queue 与可靠性语义

NexusFlow 的定位需要兼顾实时处理和不丢数据，不能只追求“最新数据优先”的低延迟。

- Reliable 语义：队列满时通过背压 / 阻塞控制上游，不静默丢弃已接受消息；正常 Stop 应排空已接受的消息。
- Latest 语义：面向允许丢旧数据的实时场景，可选择丢弃旧消息以优先处理新消息；丢弃数量和原因必须可观测。
- Cancel 与 Stop 区分：Stop 负责按既定语义完成排空；Cancel 可以中止并放弃尚未处理的工作，放弃行为需要可统计。
- 队列策略、阻塞行为、丢弃策略和停止语义必须在 API / Schema 中表达清楚，不能由实现细节隐式决定。
- 本计划讨论的是进程运行期可靠性，不承诺进程崩溃、断电后的持久化恢复；持久化能力属于独立设计问题。

### 4. 多 Pipeline 运行时隔离

- Runtime 内部按 Pipeline 实例管理执行资源，不把架构限制为单 Pipeline 全局状态。
- 明确 Pipeline 之间的线程、队列、指标、停止和错误隔离边界。
- 验证一个 Pipeline 的阻塞、积压或高负载不会无边界地影响其他 Pipeline。
- 对共享线程池方案，必须有跨 Pipeline 公平性与资源争用测试。

## Core 性能优化：明确的热点与候选措施

下面这些是已经识别出的具体优化方向。它们应逐项建立微基准或端到端基准，再决定是否修改；不是要求不经测量全部重写。

| 位置 | 已识别的潜在成本 | 优化方向 / 验证方法 |
| --- | --- | --- |
| Queue Push / Pop | 原子读改写、缓存行争用、队列状态检查成本 | 分析原子操作次数和内存序；检查是否存在可合并的状态更新；对比不同队列容量和生产者/消费者数量 |
| Worker 状态与统计 | 多线程写入相邻字段导致 False Sharing；统计更新引入缓存一致性流量 | 检查对象布局与 cache line；评估按 Worker 本地统计、分离热点字段、批量汇总 |
| Dispatcher 多输出 | 多订阅者路径上的锁竞争、逐输出分发成本 | 对比单输出与多输出路径；分析锁持有时间；评估快照订阅列表或减少共享锁访问的方案 |
| ThreadPool | Global Queue 竞争、任务窃取/迁移和唤醒成本 | 对比 Global / Per-Worker Queue；测量不同 Worker 数量下吞吐、P99 和 CPU 消耗 |
| Message | move、引用计数、内存分配与释放、Payload 生命周期成本 | 分离 Message 本体与 Payload 成本；检查热路径拷贝和引用计数；通过微基准验证对象池等方案是否值得引入 |
| Fan-out / Join | 广播、聚合过程中的同步和计数成本 | 分别测量单分支、多分支和不同 Join 规模，确认成本来自分发、等待还是聚合 |
| Telemetry / Metrics | 高频计数器更新造成原子操作和缓存一致性流量 | 比较开启/关闭指标的性能差异；评估本地累积、采样和低频聚合 |

### 优化实施方法

每个优化点遵循同一流程：

1. **定位热点**：使用现有 Benchmark、Profiler 和必要的硬件计数器确定成本来源。
2. **建立最小复现**：为 Queue、Worker、Dispatcher、ThreadPool、Message 等路径建立可重复的微基准，并保留端到端基准。
3. **分析实现成本**：检查汇编、原子指令、锁竞争、缓存行迁移和内存分配；不能仅凭源码表面判断开销。
4. **提出最小改动**：一次聚焦一个瓶颈，避免多个改动混在一起无法归因。
5. **前后对比**：同机器、同编译器、同配置比较吞吐、P50/P95/P99、CPU、内存和正确性。
6. **保留或回退**：收益不稳定、只改善微基准却损害端到端表现，或引入复杂度但没有可测收益的改动，不应合入。

特别注意：memory_order_relaxed 只放宽内存顺序约束，不代表原子操作没有成本；例如 x86 上的原子读改写仍可能生成带锁前缀的指令。必须结合目标平台生成代码和实测判断。

### 架构与优化的优先顺序

1. 先冻结 2.x Core 基线，确保比较基准可信。
2. 先明确 Reliable / Latest、Stop / Cancel、多输入公平性和多 Pipeline 隔离等语义边界。
3. 再评估 Worker / Dispatcher / Queue / ThreadPool 的架构方案，避免先选定 Work Stealing 或 Per-Worker Queue 再寻找理由。
4. 按热点逐项优化 Queue、Worker 统计、Dispatcher、ThreadPool 和 Message 热路径。
5. Runtime、Python SDK 和 Web Editor 的新增开销独立测量，不能把 Core 优化和集成层开销混在一起归因。

## 实施阶段

### 阶段 A：现在——冻结 2.x Core 基线

在 3.0 Runtime 大规模实现前完成。

- [ ] 选定并记录 2.x 基准 commit，确认现有报告与源码状态的对应关系。
- [ ] 复跑关键用例：浅线性链、深链、fan-out / join、队列容量、batch、raw 对照。
- [ ] 保留吞吐、P50/P95/P99、CPU/消息、RSS 峰值、队列积压和 Stop 耗时等适用指标。
- [ ] 标记不稳定档位，不把不可靠数据作为验收基准。
- [ ] 输出基线快照、环境说明和复现命令。

交付物：基准 commit、环境说明、复现命令、基线报告链接。

### 阶段 B：架构设计时——设置性能边界

接口和数据路径设计时同步评审，不等到性能测试才发现架构成本。

| 架构区域 | 性能关注点 |
| --- | --- |
| Schema | YAML / JSON 解析与语义校验耗时；不能进入稳态消息热路径 |
| Validator / Builder | Pipeline 校验、构建、资源分配和启动耗时；与稳态吞吐分开 |
| Runtime Engine | 避免额外调度层、消息复制和跨线程同步；Embedded / Service 共用引擎 |
| Runtime Service | API / WebSocket 控制开销；控制请求不能阻塞数据面热路径 |
| Telemetry | 状态、事件、指标采集的额外开销和采样策略 |
| Python Embedded | C++ / Python 调用、对象转换、GIL 和生命周期成本 |
| Python Remote | RPC 往返、序列化和服务端排队成本；不用于传输大 Payload |
| Web Editor | 大型 Pipeline 的加载、布局、编辑、校验反馈和保存耗时 |

架构评审需要明确：数据是否发生额外复制？热路径是否引入锁或分配？控制面是否可能阻塞数据面？跨语言边界发生在每条消息还是 Pipeline 管理操作？

### 阶段 C：Runtime 首个端到端版本——分层测量

在 Schema → Validator → Builder → Runtime Engine → Runtime Service 首条完整链路跑通后进行。

- Schema 解析、结构校验和 Module 语义校验。
- Pipeline 构建、启动、停止和销毁耗时。
- Runtime Engine 稳态吞吐、端到端延迟和资源占用。
- Service 控制 API / WebSocket 请求延迟、并发能力和资源开销。
- 多 Pipeline 并存时的吞吐干扰、内存和线程增长。
- 遥测开启与关闭时的数据面差值。

至少分成两类结果：**管理面耗时**（解析、校验、构建、启动、控制请求）和**数据面性能**（稳态吞吐、延迟、资源），不能混成一个指标。

### 阶段 D：SDK / Editor 开发期间——测量集成边界

- Embedded SDK：与直接 C++ 调用对照，测量 binding 调用和数据转换成本。
- Remote SDK：测量本地到服务端的控制请求往返延迟，不用它推断 Core 消息处理吞吐。
- Python Module：单独测量 GIL、对象转换、跨语言调度和多 Worker 行为；第一版进程内执行，不测量 IPC 成本。
- Web Editor：用不同规模 Pipeline 测量加载、编辑、校验反馈和保存耗时。

每增加一个跨语言或进程边界，都要明确它位于控制路径还是数据路径，并给出对应的对照测试。

### 阶段 E：架构稳定后——专项优化与发布验收

根据阶段 A–D 的 Benchmark 和 Profiling 结果排序，优先处理端到端收益最大、证据最充分的瓶颈。候选方向：

- Worker / Dispatcher 调度与线程模型、线程数扩展性。
- Queue 等待、唤醒、背压和低速率场景尾延迟。
- Message 分配、复制与对象生命周期成本。
- fan-out 广播和 join 聚合路径。
- 遥测采集与状态快照开销。
- Runtime 多 Pipeline 管理开销。

这些是候选方向，不代表全部都必须重写。**现有 Core 性能问题和 2.x 版本内优化优先级继续以** [NEXT-VERSION.md](../../../NEXT-VERSION.md) **及对应 PR 为准**，不要把已有待办重复登记成 3.0 新需求。

## 指标与验收原则

| 类别 | 指标 |
| --- | --- |
| Core 数据面 | delivered msg/s、P50/P95/P99、CPU/消息、cycles/消息（适用平台） |
| 资源 | 进程 CPU、RSS / 峰值内存、线程数、队列积压 |
| 生命周期 | Parse / Validate / Build / Start / Stop / DeInit 耗时 |
| Runtime Service | 控制 API / WebSocket 延迟、并发控制请求、服务资源占用 |
| 多 Pipeline | 实例数增长、内存增长、实例间吞吐干扰 |
| Python SDK | Embedded 调用开销、Remote 往返延迟、转换成本 |
| Web Editor | 不同 Pipeline 规模下的加载、编辑、校验和保存耗时 |

验收原则：

- **先有基线，再定阈值**：不在缺少数据时预设精确目标；阈值由基线和 3.0 实测确定。
- **不跨机器比绝对值**：跨机器只比较趋势，同机前后对比用于判断收益。
- **区分稳态与冷启动**：解析、构建、启动耗时不能代替稳态吞吐。
- **区分控制面与数据面**：RPC/API 延迟不能代替 Message 处理延迟。
- **保证覆盖率与正确性**：覆盖率断言、消息计数、错误计数和生命周期用例必须通过。
- **优化必须可复现**：PR 附运行命令、优化前后结果和 Profiling 证据。
- **避免噪声门禁**：初期 CI 只记录结果，不用托管 Runner 的不稳定绝对阈值阻断合并。

## 近期执行清单

**现在**

- [ ] 确认当前 2.x 基准报告与源码 commit 的对应关系。
- [ ] 复跑关键 Core 基准，冻结 3.0 对照基线。
- [ ] 将已知 Core 性能问题与 2.x 版本待办对齐，避免重复建项。

**Runtime 首个端到端版本**

- [ ] 增加 Schema / Validate / Build / Start 耗时测试。
- [ ] 建立 Runtime Engine 与现有 Core 的同机对照。
- [ ] 测量 Service 控制操作和遥测开销。
- [ ] 增加多 Pipeline 并存与互相干扰测试。

**SDK / Editor 集成阶段**

- [ ] 建立 Embedded C++ 对照测试。
- [ ] 建立 Remote API 往返延迟测试。
- [ ] 对 Python Module 单独测量跨语言成本。
- [ ] 建立大规模 Pipeline 的 Web Editor 响应测试。

**发布前**

- [ ] 汇总同机性能回归报告。
- [ ] 对已知回归逐项给出接受、修复或延期理由。
- [ ] 验证正确性、生命周期和可靠性测试没有因优化退化。

## GitHub 对应文档

本页为 Notion「09 - 性能基线与优化计划」的 GitHub 文档版本。


## Python Module 性能与边界成本

第一版 Python Module 采用进程内执行，不引入 IPC。性能测试必须将 C++ / Python 边界成本与 Core 本身成本分开：

- Python 回调单次调用开销：测量 Adapter 调用、GIL 获取 / 释放和参数封装成本。
- Message 转换成本：分别测量小对象、普通 Payload 和较大数据对象的转换、复制与释放成本。
- GIL 竞争：比较单 Worker、多 Worker 和多个 Python Module 实例下的吞吐与 P95/P99 延迟。
- 混合 Pipeline：比较 C++ -> C++、C++ -> Python -> C++、Python -> Python 拓扑。
- 生命周期成本：测量 Python Module 创建、初始化、停止和销毁耗时。
- 内存成本：测量每个 Python Module 实例和逻辑 Worker Host 的额外 RSS。
- 故障与异常路径：测量 Python Exception 转换成本，但不将进程内异常捕获等同于原生崩溃隔离。

未来进程隔离启用后，再单独增加 IPC 往返、序列化、共享内存、Buffer 生命周期、Host 数量和子进程资源开销基准。不得将未来 IPC 成本计入第一版进程内执行的基准。

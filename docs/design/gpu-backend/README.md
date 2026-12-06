# GPU Backend 设计文档

> 状态：Draft / In Progress。本文档集是 GPU Backend 的工程设计入口，不是已经冻结的最终 API 规范。

## 文档导航

- [01-current-architecture.md](01-current-architecture.md)：现有 Message、Worker、Pipeline、Dispatcher 与扩展机制。
- [02-buffer-contract.md](02-buffer-contract.md)：BufferHandle / Storage / Descriptor 的职责、所有权与内存访问契约。
- [03-execution-lifecycle.md](03-execution-lifecycle.md)：同步执行 MVP、设备任务完成、Stop / Cancel、异常与资源回收。
- [04-cuda-extension-build.md](04-cuda-extension-build.md)：CUDA 扩展边界、CMake、安装导出与 CPU-only 兼容。
- [05-test-strategy.md](05-test-strategy.md)：Mock、CPU-only、真实 CUDA、生命周期与集成测试矩阵。
- [06-implementation-roadmap.md](06-implementation-roadmap.md)：分阶段实施顺序、阶段门禁、交付物和验收标准。

## 目标

1. Core 定义最小、稳定、厂商无关的 Buffer / Memory 契约。
2. CPU-only 用户不安装 CUDA Toolkit，也能配置、构建、安装和消费 NexusFlow Core。
3. CUDA 能力作为独立可选扩展接入，不把 CUDA 头文件、类型或链接依赖泄漏到 Core 公共 API。
4. Message 复制、Dispatcher fan-out 和队列传递不会隐式复制设备数据。
5. 明确设备操作完成与 Message / Buffer 生命周期之间的关系。
6. 先实现可验证、可调试的同步最小闭环，再依据数据评估是否引入异步执行。

## 第一版非目标

- 多厂商统一抽象和自动后端选择。
- 多 GPU 自动调度、跨进程显存共享。
- CUDA Graph、复杂 Stream 池、自动显存池。
- 未经测量的零拷贝、Pinned Memory 或隐式数据迁移。
- Process 返回后仍由设备异步访问 Buffer 的通用异步执行模型。
- 将 TensorRT 类型放入 Core 公共 API。

## 设计原则

1. 先定义语义，再定义 API。
2. Core 最小化，只表达跨后端必需概念。
3. 数据复制、Host/Device 传输、同步等待都应显式。
4. 所有权与设备完成性分离。
5. 最后一个引用可在任意线程释放。
6. 测试先行：先用 Mock 验证 Core 生命周期，再接真实 CUDA。
7. CPU 默认行为不变；新机制默认关闭。

## 决策状态

- **Accepted**：维护者已确认，可作为开发依据。
- **Proposed**：当前推荐方案，尚待讨论确认。
- **Open**：存在多个合理选项，需要补充证据或讨论。
- **Not Decided**：尚未研究，不得自行实现。
- **Superseded**：被后续决策替代，保留历史。

未确认的设计不得被开发 Agent 当成最终 API。

## 阶段

| 阶段 | 目标 | 状态 |
|---|---|---|
| P0 | 现状复核、语义与 API 契约定稿 | 进行中 |
| P1 | Core Buffer 抽象与 CPU-only 能力 | 未开始 |
| P2 | 独立 CUDA Backend 同步闭环 | 未开始 |
| P3 | CPU/GPU 混合 Pipeline 集成 | 未开始 |
| P4 | 性能评估与生产化 | 未开始 |

对应 Issues：[#61](https://github.com/yangzeelong/NexusFlow/issues/61)、[#62](https://github.com/yangzeelong/NexusFlow/issues/62)、[#63](https://github.com/yangzeelong/NexusFlow/issues/63)、[#64](https://github.com/yangzeelong/NexusFlow/issues/64)、[#65](https://github.com/yangzeelong/NexusFlow/issues/65)。

## Agent 执行规则

- 开始阶段前阅读根 AGENTS.md、HARNESS.md、本目录相关文档和当前 Issue。
- 先核实当前代码，不得仅凭历史调研描述直接修改实现。
- 若实现需要改变 Accepted 契约，先停止相关实现并提交设计差异。
- 不得把 Proposed / Open / Not Decided 内容当作硬性 API。
- 每个阶段只实现当前 Issue 范围，不提前实现后续阶段功能。
- 测试报告区分 Passed、Failed、Skipped、Not run 和 Blocked。
- 不自行 commit、push、开 PR 或合并；遵守 HARNESS.md。

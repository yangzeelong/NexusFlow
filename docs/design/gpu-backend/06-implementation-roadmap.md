# 06. GPU Backend 分阶段实施路线

> 状态：Proposed。阶段划分已建立，具体技术门禁待 P0 讨论确认。

## 总览

```text
P0 Research & Contract
  ↓ 设计契约 Accepted、ADR 完成
P1 Core Buffer
  ↓ CPU-only Core / package / tests 全通过
P2 CUDA Sync Backend
  ↓ allocation / copy / kernel / RAII 闭环
P3 Runtime Integration
  ↓ CPU-GPU-CPU Pipeline / Stop / Cancel / backpressure
P4 Performance & Hardening
  ↓ 可复现 benchmark / 安装兼容 / 生产化文档
```

## P0 — 现状调研与契约定稿（Issue #61）

目标：源码级复核现有架构，冻结 Buffer、执行完成性、错误处理和构建边界。

工作包：
1. 复核 Message 类型擦除、COW、Clone 和 payload 限制。
2. 复核 Process / Dispatcher / Worker 输出提交顺序。
3. 复核 Stop / Cancel / queue drain / backlog clear。
4. 复核 Worker / ThreadPool 线程与执行语义。
5. 复核 CUDA Context / allocation / Stream 资源模型。
6. 比较 BufferDesc / BufferStorage / BufferHandle API。
7. 确认 Device identity、Host allocator、MemoryKind、空句柄和错误语义。
8. 确认同步 MVP 的 Process 返回完成边界。
9. 确认 CUDA extension target / install / export 方案。
10. 更新设计文档并按最终决策创建 ADR。

交付物：架构事实清单（含源码位置）、最终 Buffer API、设备完成性与 Stop / Cancel 设计、CMake / package 设计、测试矩阵、ADR。

门禁：关键问题均有决定或延期理由；没有未解释的设备内存释放窗口；CPU-only 边界明确；维护者确认后进入 P1。

## P1 — Core Buffer 与 CPU-only 基础能力（Issue #62）

目标：实现厂商无关 Buffer 所有权模型，不依赖 CUDA。

工作包：实现 Accepted Descriptor / Storage / Handle；明确 Host Buffer 位置；实现共享所有权和任意线程安全释放；验证 Message 复制、fan-out、队列传递不深拷贝；补充异常、队列丢弃、Cancel 测试；更新 API 文档和 CHANGELOG；验证安装导出与独立 CPU consumer。

不包含 CUDA Runtime、Stream / Event / Kernel、自动数据传输、异步 Process、多 GPU。

门禁：无 Toolkit 环境 configure / build / tests / install 成功；CPU consumer 无 CUDA 依赖；生命周期测试全通过；现有测试无回归；API 与 P0 Accepted 设计一致。

## P2 — 独立 CUDA Backend 同步最小闭环（Issue #63）

目标：实现设备内存管理和同步数据操作。

工作包：Backend / Device 状态；CUDA Storage；allocation / release；H2D / D2H / D2D；最小 Kernel 示例；同步完成；错误转换与 RAII；多线程释放和异常提前返回验证；CUDA consumer / 示例。

门禁：Toolkit 环境编译成功；GPU 环境真实执行通过；无 GPU 环境明确区分 compile 与 runtime；Core API 无 CUDA 类型；CPU-only 构建成功；资源释放路径可验证。

## P3 — Runtime CPU/GPU 混合 Pipeline（Issue #64）

目标：让 Buffer 在真实 Module / Pipeline 中传递。

工作包：CPU Source / GPU Module / CPU Sink；跨 Module 共享和只读访问；fan-out / fan-in；队列满和 backpressure；Stop drain；Cancel backlog；独立 Worker 与 ThreadPool；异常传播；根据测量评估 GPU in-flight 限制。

门禁：端到端数据正确；Stop / Cancel 无悬空访问；CPU-only 不受影响；不把 ThreadPool turn budget 当 GPU in-flight limit；同步模型吞吐和延迟有可复现数据。

## P4 — 性能评估与生产化（Issue #65）

目标：正确性闭环后测量瓶颈，再按证据优化。

工作包：CPU / CUDA baseline；分别测 allocation、H2D、Kernel、D2H、端到端成本；比较同步等待与 Stream 策略；评估 Buffer Pool、Pinned Memory、异步执行和零拷贝；评估资源复用与多 Module 并发；记录 CUDA / Driver / Compiler 兼容矩阵；完善诊断与故障排查；如同步模型被证明不足，提出异步 Runtime ADR。

门禁：遵守仓库测量协议；记录机器、GPU、Driver、CUDA、编译器和 commit；每项优化有前后数据；正确性和 CPU-only 兼容不回退；未经批准不实现异步模型。

## 跨阶段规则

1. 阶段完成后先 Review 设计、代码、测试和文档，再启动下一阶段。
2. Issue 只描述当前阶段的可执行工作，不要求提前实现未来能力。
3. 设计变化先更新设计文档 / ADR，再改实现。
4. Agent 不得擅自改变 Accepted API 或扩大范围。
5. 每个阶段产出可独立 Review 的 PR；PR 流程遵循 HARNESS.md。

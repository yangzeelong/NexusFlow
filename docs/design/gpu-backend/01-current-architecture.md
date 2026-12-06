# 01. 当前架构与 GPU 接入约束

> 状态：Research Notes / To Be Revalidated。本文记录静态审查结论，不等同于目标 API 设计。修改代码前必须对照当前源码和测试复核。

## 1. Message 与数据所有权

Message 是类型擦除、Copy-On-Write 的通用消息容器，不是媒体 Buffer 容器。

- 复制 Message 通常只复制共享状态句柄，不立即复制 payload。
- 对共享 payload 执行 Mut<T>() / MutPtr<T>() 可能触发 Clone。
- 当前 payload 类型约束要求可复制，不能假设 move-only RAII 对象可直接作为 payload。
- Device Buffer 若直接作为普通 payload，COW 语义可能导致昂贵或错误的 Clone 行为。

GPU Buffer 必须区分句柄复制、真实数据复制、可变访问和设备完成性。Message COW 不得隐式执行 D2D copy。

## 2. Module 与 Worker 执行模型

当前 Module 的核心处理接口是同步 Process(Message&)。Worker 调用 Process，Process 返回后继续处理暂存输出并提交 Dispatcher / 下游队列。当前没有通用 completion token / Future / Fence 回传机制表达“Process 已提交 GPU 工作，但设备稍后完成”。

因此，在不修改 Runtime 契约的第一版中，推荐 GPU 操作在 Process 返回前完成所有可能继续访问本次输入/输出 Buffer 的设备工作。

Worker 存在独立线程和 ThreadPool 执行路径。CUDA Stream 不应简单绑定 Worker OS 线程；ThreadPool 线程会复用执行不同 Module。

## 3. Pipeline 队列与停机

此前静态审查观察到以下行为，实施前必须复核源码：

- Pipeline 每条边有 MessageQueue，由 Pipeline 持有。
- 正容量队列使用 SPSC ring；非正容量路径使用 ConcurrentQueue。
- Shutdown 阻止新入队并唤醒等待方；消费者可 drain 已有消息，关闭且空时返回 false。
- 正常 Stop 按拓扑顺序关闭输出并允许下游 drain；当前没有通用 drain deadline。
- Cancel 关闭队列、停止并 join Worker，之后清理 backlog。
- Cancel 清理 backlog 时，最后一个 Buffer 引用可能在控制线程释放。
- 默认 kBlock 队列满策略会阻塞当前提交线程。

GPU Buffer 被丢弃时，必须确认设备不再访问底层 allocation。队列关闭和 shared_ptr 引用归零本身不足以证明 CUDA allocation 可立即释放。

## 4. Dispatcher 与输出提交

Module 在 Process 期间暂存输出；Process 正常返回后，Dispatcher 同步提交。Dispatcher fan-out 会为订阅者提供 Message 副本。

GPU Buffer 应允许多个下游共享同一底层 allocation，不能因 fan-out 触发显存深拷贝。多个下游并发读取时需明确只读共享语义；写入需要独占或显式复制策略。

## 5. ThreadPool 与背压

ThreadPool 单轮执行预算是调度公平性预算，不是 GPU 任务 in-flight 上限。不能把它当作 GPU 背压机制。

同步 MVP 中，设备工作不越过 Process 返回边界，因此可先不引入异步 in-flight 调度。若未来允许 Process 返回后仍有 GPU 工作，必须独立设计容量、完成通知、取消和资源保活。

## 6. 扩展构建机制

当前扩展通过 NEXUSFLOW_EXTENSIONS 显式加入，属于构建期集成，不是动态插件加载。扩展负责自己的第三方依赖、目标和安装规则；默认 Core 构建不应依赖扩展。

CUDA 扩展必须遵循该原则，不能让 Core 默认查找 CUDA Toolkit 或链接 CUDA Runtime。

## 7. aifootball CUDA 代码的参考价值与局限

aifootball 可用于理解仓库现有 CUDA / TensorRT 使用方式，但不是 Core Buffer abstraction 的现成模板。

此前审查观察到：
- preprocess 与 TensorRT 操作在同一 stream 上排序。
- TensorRT instance 有独立 context / stream / scratch。
- 成功路径在 D2H 后 synchronize，因此不是完整异步 Module 示例。
- 部分提前返回路径需检查：若此前已提交 H2D / Kernel，Host 资源是否仍被使用。
- 资源释放路径需逐项验证是否等待最后一次设备访问。

这些是风险线索，不是已确认缺陷。修复前必须构造决定性复现。

## 8. 设计影响

| 现有事实 | 设计影响 |
|---|---|
| Message COW 可能 Clone payload | Buffer 句柄应共享所有权，不深拷贝 Device 数据 |
| Process 同步返回 | 第一版建议返回前完成设备访问 |
| Cancel 后 backlog 可在控制线程释放 | Storage 析构需支持任意线程 |
| Dispatcher fan-out | 多下游共享只读 Buffer |
| 默认 kBlock | GPU 等待会延长 Process，需要测量 |
| ThreadPool budget 不是 GPU in-flight limit | 异步时必须独立背压 |
| 扩展构建期集成 | CUDA 是可选 extension |

## 9. 实施前复核清单

- [ ] 复核 Message COW、Clone 和 payload 类型约束。
- [ ] 复核 Process、输出暂存和 Dispatcher 提交顺序。
- [ ] 复核 Stop / Cancel / queue drain / backlog clear 顺序。
- [ ] 复核最后引用析构可能发生的线程。
- [ ] 复核 ThreadPool / Join Worker 语义。
- [ ] 复核扩展 CMake、install export 和 package config。
- [ ] 复核 aifootball 已提交 GPU 工作后的所有提前返回路径。

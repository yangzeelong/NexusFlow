# 03. 执行完成性、资源生命周期与停机语义

> 状态：Proposed — 核心架构讨论稿。

## 1. 为什么所有权还不够

shared_ptr 只能说明 Host 侧还有多少对象引用，不能说明 GPU 是否仍在读写 allocation。

例如：Process 提交 H2D 和 Kernel；Process 返回；Message 被下游消费或丢弃；Host 侧最后一个 BufferHandle 释放；但 GPU 可能仍在执行 Kernel。若此时释放 allocation，就可能产生 use-after-free 或隐式同步问题。

必须分别定义 Host 所有权和设备最后一次访问完成。

## 2. 推荐 MVP：同步设备完成边界

Proposed：
- Module 可在 Process 内提交 CUDA 操作。
- Process 返回前，必须等待所有可能访问本次输入 / 输出 Buffer 的设备工作完成。
- Process 返回后，下游按普通同步 Message 语义读取已完成输出。
- 第一版不允许 Process 返回后 Kernel 继续访问这些 Buffer。
- 资源析构仍需支持任意线程释放；同步边界不能替代析构线程安全。

优点：不需要先修改 Worker / Dispatcher / Pipeline 异步协议；Stop / Cancel 不需管理脱离 Worker 的任务；易于 Mock 和真实 CUDA 测试。

代价：Process 延迟包含 GPU 等待；CPU/GPU 重叠有限；未来异步可能需要 completion token、in-flight 计数和取消协议。

## 3. Stream 策略（Open）

| 方案 | 优点 | 风险 / 代价 |
|---|---|---|
| 每次操作创建 Stream | 生命周期直观 | 创建销毁开销 |
| 每个 Module 持有 Stream | 复用简单 | Module 并发与设备归属需定义 |
| Backend 管理 Stream 池 | 统一管理 | 需要租约和并发管理 |
| 默认 Stream | 接入简单 | 隐式同步和全局耦合 |

不能从 Worker 线程推断 Stream 所有权。P0 应结合 Module 并发、ThreadPool 和 CUDA 版本作决定。

## 4. Buffer 最终释放

最低要求：
- 最后一个引用可在任意线程释放。
- Storage 释放不依赖创建它的 Worker 存活。
- 不调用已销毁的 Pipeline / Module。
- 析构函数不抛异常。
- CUDA Context / Device 状态在释放时有效。
- 设备仍有未完成访问时，先完成访问再释放。

Context 生命周期候选：
1. Storage 持有共享 BackendState / DeviceContext。
2. 使用 CUDA Runtime API，并验证跨线程释放语义。
3. 使用专用释放队列，将请求投递到 Backend 管理线程。

推荐先评估共享 BackendState；是否需要释放队列取决于 Context 约束和析构延迟。不要在析构函数里无条件执行可能永久阻塞的复杂工作。

## 5. Stop 与 Cancel

正常 Stop 当前是 drain-oriented。同步 MVP 下，Process 返回前设备工作已完成，输出入队时 Buffer 已可供下游使用，队列 drain 可沿用现有语义。

Cancel 当前会停止 Worker 并清理 backlog。同步 MVP 下，设备工作不应越过 Process 返回边界，因此清队列时不应遗留该 Module 已提交但未完成的工作。

未来异步模型必须明确：
- 等待还是取消设备任务；
- 结果丢弃后如何保留 Buffer；
- 完成通知与释放由谁负责；
- Cancel deadline 和超时报告；
- 设备错误如何回传 Pipeline。

## 6. 错误路径与 RAII

必须考虑：
- H2D 已提交，Kernel launch 失败；
- Kernel 已提交，推理 enqueue 失败；
- D2H 失败或 Host 输出分配失败；
- 任一 CUDA API 失败；
- 用户提前 return / throw；
- Stop / Cancel 与 Process 竞争。

RAII 管理 Host 资源；异常离开 Process 前必须确保已提交设备工作完成，或安全进入延迟回收路径。不能只在成功路径末尾 synchronize 而遗漏提前 return。

## 7. 未来异步模型的门槛

只有同步 MVP 的基准证明等待是实际瓶颈后，才启动异步架构设计。至少需要：
- Process 或独立 API 表达异步提交；
- completion token / Fence 与输入输出 Buffer 引用绑定；
- Worker 保留任务状态直到完成；
- 独立 in-flight 限制与背压；
- Stop drain 等待所有任务完成；
- Cancel 丢弃结果但不提前释放设备仍访问的内存；
- 异步错误回传 Pipeline；
- ThreadPool 调度预算与 GPU in-flight 容量分离；
- 明确跨 Module Stream / Context 并发规则。

## 8. 必须通过的验证

- Process 返回前 Kernel 完成，下游立即读取正确。
- fan-out 多消费者共享同一 Buffer，最后引用释放一次。
- 最后引用分别在 Worker、ThreadPool、Cancel 控制线程释放。
- H2D 后 Kernel launch 失败，资源安全。
- Kernel 已提交后用户代码异常，资源安全。
- Stop drain / Cancel backlog 清理无悬空设备访问。

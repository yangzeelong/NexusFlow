# 05. GPU Backend 测试与验证策略

> 状态：Proposed。

## 1. 测试分层

1. Core 单元测试：无 CUDA，验证 BufferHandle / Storage 所有权与线程安全。
2. Mock Backend 测试：无真实 GPU，模拟设备完成、失败和延迟释放。
3. 真实 CUDA 测试：验证 allocation、copy、Kernel、Stream / Event 和资源释放。
4. Pipeline 集成测试：验证 CPU → GPU → CPU、fan-out、Stop / Cancel、背压与错误传播。

## 2. Core 单元测试矩阵

| 场景 | 验证点 |
|---|---|
| 空句柄 | Valid / Desc 行为符合契约 |
| Host Buffer 创建销毁 | allocation / release 次数正确 |
| Handle 复制 | 引用增加，不发生数据复制 |
| Handle 移动 | 所有权转移正确 |
| Message 复制 | 不触发 Device 数据 Clone |
| Dispatcher fan-out | 多订阅者共享 Storage |
| 最后引用释放 | Storage 只析构一次 |
| 多线程最后释放 | 无 data race / double free |
| 队列 backlog 清理 | Cancel 后资源正确释放 |
| 异常路径 | Process 抛异常后引用正确回收 |

生命周期测试使用确定性同步原语，不依赖 sleep 抢时序。

## 3. Mock Backend 测试

Mock 应记录 allocation / deallocation、copy 类型与字节数、模拟设备任务提交 / 完成、任务未完成时的释放请求、API 错误注入点和释放线程。

重点验证：
- Process 返回前完成设备访问的约束。
- 未完成任务期间不释放底层资源。
- Kernel / copy 失败时无资源泄漏。
- Stop / Cancel 与设备完成边界正确。
- Storage 不依赖 Worker / Pipeline 生命周期。

Mock 只验证控制流、所有权和完成性，不冒充真实 CUDA 性能测试。

## 4. 真实 CUDA 测试

验证：
- Device allocation / deallocation。
- H2D / D2H / D2D 数据正确性。
- 最小 Kernel 读写。
- Stream 内操作顺序与同步保证。
- 多线程创建 / 释放 Buffer。
- Device identity 错误检查。
- CUDA 错误转换与上下文信息。
- 异常 / 提前返回后的资源安全。

报告 GPU 型号、Driver、CUDA Toolkit / Runtime、编译器、commit 和测试命令。

## 5. Pipeline 集成测试

至少覆盖：
1. CPU Source → GPU Module → CPU Sink。
2. CPU → GPU → GPU → CPU。
3. GPU 输出 fan-out 到两个 CPU 消费者。
4. 下游队列满时 backpressure。
5. 正常 Stop drain。
6. Cancel 丢弃 backlog。
7. Process 抛异常。
8. ThreadPool 执行模式。
9. 独立 Worker 线程模式。
10. GPU 完成后 Buffer 最后引用在不同线程释放。

同步模型下，Pipeline 不应观察到 Process 返回后仍运行的 GPU 任务。

## 6. 构建与安装测试

| 环境 | 测试 |
|---|---|
| 无 CUDA Toolkit | Core configure / build / tests / install |
| 无 CUDA Toolkit | 独立 CPU consumer configure / build |
| 有 Toolkit、无 GPU | CUDA configure / compile；运行时测试按能力跳过 |
| 有 Toolkit、有 GPU | CUDA 单测、Pipeline 集成测试 |
| Windows + CUDA | 若列入支持矩阵，执行 configure / build / consumer test |

无 GPU 时跳过真实设备执行不能报告为“CUDA 测试通过”，应标记 Skipped / Not run。

## 7. 失败注入与资源审计

注入 Host / Device allocation、H2D、Kernel launch、Kernel async execution、D2H、Stream / Event 创建、Process 异常、Stop / Cancel 期间释放等失败。

验收检查 allocation / release 平衡、无 double free、无 use-after-free、无永久等待、错误可定位、析构不抛异常。

## 8. Sanitizer 与诊断

候选工具：CPU ThreadSanitizer / AddressSanitizer、CUDA Compute Sanitizer、资源计数和必要的 Nsight Systems。是否纳入 CI 需结合现有 Runner；未执行的工具不得写成已验证。

## 9. 测试结果口径

- Passed：实际执行且通过。
- Failed：实际执行且失败。
- Skipped：执行器明确跳过。
- Not run：没有执行。
- Blocked：环境 / 资源 / 依赖导致无法执行。

阶段验收不能以“编译成功”替代生命周期和数据正确性验证。

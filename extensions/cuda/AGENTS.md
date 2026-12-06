# AGENTS.md — CUDA Extension 开发规程

> 状态：Draft。具体 API 与实现要求以 GPU Backend 设计文档中 Accepted 的内容为准。

本文件是未来 extensions/cuda/ 扩展的专属 Agent 操作手册。仓库通用规则见根 AGENTS.md 与 HARNESS.md；设计入口见 docs/design/gpu-backend/README.md。

## 1. 开始工作前必须阅读

1. 根目录 AGENTS.md。
2. 根目录 HARNESS.md。
3. docs/design/gpu-backend/README.md。
4. 当前 Issue 引用的 GPU Backend 设计文档。
5. 当前阶段对应 Issue（#61–#65）。

先核实代码与文档是否一致。历史调研结论不是免复核事实。

## 2. 扩展边界

- CUDA 代码只放在 extensions/cuda/。
- Core 公共头文件不得 include CUDA 头文件。
- Core target 不得链接 CUDA Runtime。
- CUDA Toolkit 只能在显式启用 CUDA extension 时查找。
- CUDA extension 自己声明依赖、编译选项、目标和安装规则。
- 不得让 CUDA 依赖通过 PUBLIC link / include 泄漏到 CPU-only Core。
- 不得把 TensorRT 作为基础 Buffer 管理能力的强制依赖。
- 不得将 CUDA 类型放入厂商无关的 Core API。

## 3. 设计优先级

实现遵循 GPU Backend 文档中的 Accepted 决策：

- Message / BufferHandle 复制是共享所有权，不是 Device 数据复制。
- 不允许 Message COW 隐式触发 D2D copy。
- 持有 BufferHandle 不代表设备访问已经完成。
- 最后一个引用可能在任意线程释放。
- Storage 释放不得依赖创建它的 Worker / Module / Pipeline。
- 未经批准不得让 Process 返回后仍有 GPU 工作访问输入或输出 Buffer。
- 不得把 Worker 线程与 CUDA Stream 生命周期简单绑定。
- 不得把 ThreadPool 调度轮次预算当作 GPU in-flight 容量。

## 4. 资源管理

- 所有 CUDA 资源必须有明确 RAII 所有者。
- 错误路径与提前 return 必须与成功路径同等处理。
- 提交设备工作后，必须确保相关 Host / Device Buffer 在最后一次设备访问完成前保持有效。
- 析构函数不得抛异常。
- 不得在不明确 Context / Device 状态时跨线程释放资源。
- 资源释放失败必须有可诊断策略。
- 不要在高频路径新增逐条日志；遵守 HARNESS.md。

## 5. 分阶段边界

- P0：只做现状调研和契约设计，不实现 Buffer API 或 CUDA Runtime 功能。
- P1：只实现 Core Buffer 与 CPU-only 能力，不引入 CUDA 依赖。
- P2：实现 CUDA 同步最小闭环，不擅自实现异步 Runtime。
- P3：实现 Pipeline 集成与 Stop / Cancel 验证，不擅自增加 GPU 调度器。
- P4：先测量再优化；Buffer Pool、Pinned Memory、零拷贝、CUDA Graph 和异步执行均需单独论证。

若 Issue 与 Accepted 设计文档冲突，停止实现并报告冲突，不自行选择。

## 6. 测试要求

- Core 生命周期测试可在无 CUDA 环境运行。
- Mock Backend 不能替代真实 CUDA 数据正确性测试。
- 真实 CUDA 测试区分 compile-only 与 GPU execution。
- 覆盖多线程最后引用释放、fan-out、异常、提前 return、Stop 和 Cancel。
- 不依赖 sleep 或概率性时序。
- 报告 GPU 型号、Driver、CUDA Toolkit / Runtime、编译器、commit 和命令。
- 未执行测试标记 Not run；环境不支持标记 Skipped / Blocked，不得称为通过。

## 7. 变更与交付

- 只修改当前 Issue 范围。
- 新增 / 修改公开 API 时更新 API 文档与 CHANGELOG。
- 影响长期架构的决定写入 docs/adr/。
- PR 说明之前 / 之后 / 代价；新增函数逐个说明职责、原因和边界。
- PR 包含测试结果和 Documentation Consistency。
- 不自行 commit、push、开 PR 或合并，遵守 HARNESS.md。

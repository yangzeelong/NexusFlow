# 架构决策记录（ADR）

一个决策一页纸，回答四件事：**当时的处境、决定了什么、代价是什么、什么情况下该翻案**。
PR 描述会过期，ADR 不会——它跟着代码走。

## 格式

```
# NNNN. 一句话标题（决策本身，不是问题）

- 状态：提议 / 已接受 / 已废弃（被 NNNN 取代）
- 日期：YYYY-MM-DD

## 背景
处境、约束、支撑这个决定的数字（带机器与窗口）。

## 决定
一句话能说清的做法。

## 后果
买到了什么、付出什么、留下什么风险。

## 备选
考虑过但否掉的路，以及否掉的原因。

## 什么时候该重看
可观测的翻案条件。
```

## 硬约束

任何 ADR 都不得违反下面几条（违反的那条本身才是要讨论的决策）：

1. **计数器单写者**：每个模块的计数只能有一个写线程（`AGENTS.md` §5）。池化必须让模块固定在一条线程上。
2. **新机制默认关闭**：默认行为等于上一个版本（`threadPoolSize = 0`、`queueFullPolicy = kBlock`）。
3. **不新增逐条日志**：丢弃、超时这类高频事件只计数，不打日志（历史上 1 秒 100 万行 WRN 直接打塌吞吐）。
4. **数字要有出处**：机器名、窗口长度、重复次数、噪声范围，四样缺一不可。
5. **命名跟仓库风格**：公开头文件里的枚举带 `k` 前缀（`PushResult`、`QueueFullPolicy`）。
6. **PR 只能由用户提交**：见 [`HARNESS.md`](../../HARNESS.md) §1.1——这里只留指针，不复述，避免两处定义。

## 索引

| 编号 | 标题 | 状态 |
|---|---|---|
| [0001](0001-thread-pool-off-by-default.md) | 线程池默认关闭，只按需开启 | 已接受 |
| [0002](0002-windows-deep-chain-pool-gap.md) | Windows 深链池化的残余差距记为已知限制 | 已接受 |
| [0003](0003-why-pin-2n-logical-cpus.md) | 测量时池化 N 线程绑到 2N 个逻辑核 | 提议 |
| [0004](0004-single-output-per-process.md) | 一次 Process 至多一个逻辑输出，并取消自动攒批 | 已接受 |
| [0005](0005-pipeline-level-flow-parameters.md) | 交付参数收敛到 pipeline 级，不引入每边模式枚举 | 已接受 |
| [0006](0006-module-lifecycle-hooks.md) | 模块生命周期钩子：OnStop / OnError / OnDropped | 已接受（OnStop 后续被移除，OnError/OnDropped 保留） |
| [0007](0007-message-layout-one-cache-line.md) | Message 布局压到一个 cache line 以内 | 已接受 |
| [0008](0008-message-control-block-pooling-rejected.md) | 不采用跨线程 Message control block 对象池 | 已废弃（试验后回退） |
| [0009](0009-message-shared-payload-explicit-clone.md) | Message 共享 Payload Holder，独立副本只走显式 Clone() | 已接受 |
| [0010](0010-edge-queue-slot-split-by-cache-line.md) | 边队列槽位按 cache line 拆成 payload 环 + 元数据数组 | 已接受 |
| [0011](0011-push-admission-single-atomic-and-name-cache.md) | Push 准入用单原子字，名字解析用 Start() 建好的单槽缓存 | 已接受 |
| [0012](0012-single-synchronous-stop-contract.md) | 单一同步立即停止契约：删除 Cancel、Drain 与停止 token | 已接受 |
| [0013](0013-start-boundary-freeze-for-source-and-queue-policy.md) | Start() 冻结每轮运行策略与源判定 | 已接受 |
| [0014](0014-sendto-sync-port-check-deferred-queue-result.md) | Process() 内 SendTo 同步校验端口，队列结果提交期报告 | 已接受 |
| [0015](0015-typed-config-tree.md) | 类型化 Config 树替代 Any map | 已接受 |

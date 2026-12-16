# 0008. 不采用跨线程 Message control block 对象池

- 状态：已废弃（试验后回退，不采用）
- 日期：2026-12-16
- 关联：[ADR 0007](0007-message-layout-one-cache-line.md)

## 背景

每条 `MakeMessage()` 都会通过 `std::make_shared<Model<T>>` 分配一次 payload Holder
（控制块 + payload）。`NEXT-VERSION.md` 估算每消息分配约占 0.06–0.18 µs，是调度链后的
第二大固定开销，因此评估过给 Message 加 control block 对象池。

流水线里 Message 通常在 source 线程创建、经过中间 stage 复制共享指针，最后在 sink 线程释放
最后一个引用。纯 thread-local 空闲表无法复用：生产者线程只分配，消费者线程只释放。为了
复用尝试了 `std::allocate_shared` + 自定义分配器：

- 每个线程维护本地空闲链表，跨线程通过一个带 `std::mutex` 的共享池按批（32 块）交换；
- 控制块地址来自共享池，同一块内存会从 sink 核心重新交给 source 核心使用。

## 测量

环境：`yang`，WSL2 Linux x86_64（28 逻辑线程），g++ 11.4，Release 构建。窗口 2 s × 3 次，
命令 `pipeline_benchmark --topology linear --modules 3 --capacity 8 --duration 2 --repeat 3`，
所有有效运行 `coverage: ok`。

| 指标 | 无池（优化前） | 对象池（kBatchSize=32） |
| --- | --- | --- |
| throughput 中位 | 4,490,583 msg/s（4,317,970..4,537,842，spread 4.90%） | 3,792,609 msg/s（3,565,875..4,029,627，spread 12.23%，unstable） |
| CPU/消息 中位 | 0.6677 µs | 0.7348 µs |
| p50 / p99 | 1.00781 / 2.01562 µs | 1.00781 / 14.0625 µs |

复测 linear 三次中位吞吐为 3,653,068 / 3,564,797 / 3,484,364 msg/s，均低于无池基线；
p99 从约 2 µs 上升到 9–14 µs。对照的 `diamond --branches 2 --sync-inputs` 中位为
2,577,984 msg/s / CPU 1.5352 µs（无池 2,449,018 msg/s / 1.6326 µs），但该组只有单次
`--repeat 3` 的中位数、未记录区间与 spread，不足以支撑结论；线性端持续回退，
整体判定为负收益。

独立微基准（同一台 WSL2、g++ 11.4、`-O2`，每项 200 万条消息，三次重复）：

- 同线程创建/销毁：无池 19.16–19.22 ns/条，池化 15.48–15.67 ns/条；
- 两线程 `SpscQueue` 传递：无池 215.6–244.9 ns/条，池化 188.4–198.7 ns/条；
- 三线程 relay 模拟（source → relay 复制 → sink）：无池 171.8–219.9 ns/条（中位 178.1），
  池化 196.4–212.4 ns/条（中位 200.3）；把批量调到 256/1024 仍为 170–193 ns，没有稳定收益。

推测原因：池化把已被 sink 释放的控制块再次交给 source，控制块 cache line 在核心间多一次
往返（且中间 stage 的共享指针引用计数也触碰同一行）；共享池的互斥与批量同步贡献了尾延迟。
单纯同线程/两线程微基准看不到中间 stage 的缓存行竞争，真实流水线上因此变差。

## 决定

不采用 Message payload/control block 对象池，恢复 `std::make_shared<Model<T>>`。
保留已有的一次分配（`allocate_shared` 可节省单独的控制块分配，但这里不引入池）。

## 后果

- 保持每消息一次 payload Holder 分配/释放的现状与 `Message` 公开布局；
- 不引入跨线程空闲表、锁、退出析构与内存滞留等复杂度；
- 线性流水线 CPU/消息比池化低约 9%，p99 更低；代价是分配成本仍在，未来若优化需另找方案。

## 备选

- **纯 thread-local 池**：生产者分配、消费者释放，跨线程根本不会命中本地空闲表，无法复用，否掉。
- **无锁 MPMC 空闲表 / tagged pointer**：可消除互斥，但仍无法消除控制块 cache line 跨核
  往返；ABA 与可移植性复杂度高，收益未被证明，暂不采用。
- **自定义 intrusive/shared holder 或 slab**：会改变 `Message` 公开 ABI/布局与所有权模型，
  超出本轮范围；只有在 profile 证明分配占比显著且其它开销已压低后再考虑。
- **按类型独立 arena**：与现方案同样存在跨线程归还问题，且回归风险相同，否掉。

## 什么时候该重看

- 在真实负载 profile 中，Message 分配/释放重新进入前 10% 热点；
- 流水线拓扑变为同线程生产消费占比高，或引入新的所有权/回收机制；
- 出现不引入跨核 cache line 往返、且能证明收益的分配器设计；
- 更换编译器/标准库或升级到 C++17 以上后，`allocate_shared`/分配器实现有实质变化。

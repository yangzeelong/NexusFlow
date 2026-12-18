# 0007. Message 布局压到一个 cache line 以内

- 状态：已接受
- 日期：2026-12-01

## 背景

2.0 之前 `Message` 为 80 字节：`std::shared_ptr<Concept>` 16 B，加上 64 B 的
`MessageMeta`（`messageId` 8 B、`timestamp` 8 B、`std::string sourceName` 32 B、
`std::shared_ptr<map>` 16 B）。x86-64 的 cache line 是 64 字节，80 字节必然横跨两行；
每条边每跳移动一条 Message，6 模块线性链上一次消息要跨核交接 5 次。

`78c1f81` 的 A/B（WSL2 Ubuntu 20.04、g++ 11 `-O3 -DNDEBUG`、`--cpus 8`、
linear 6 模块、capacity 64、10 s 窗口 + 1 s 预热、3 次取中位）显示：空链
3.59→4.03 M msg/s（+12%），compute（iters 500）不变。原文没有记录 spread，
只有 3 次中位；`Message.hpp` 的注释把第二条 cache line 的代价记为约 10% 空链吞吐。

## 决定

把 `sourceName` 从 32 字节的 `std::string` 换成 16 字节的 `SourceName`
（`shared_ptr<const std::string>`，空名不分配），并在 2.0 删除
`MessageMeta::timestamp`。最终 `MessageMeta` 为 40 B、`Message` 为 56 B
（`78c1f81` 当时先做到 80→64；删除 timestamp 后继续降到 56）。
`SourceName` 保留 source name 需要的 assign、比较、`str()`、`c_str()`、
`empty()`、`size()`、流输出与到 `std::string` 的转换。

## 后果

- 买到：`Message` 从必然跨两行变为通常只占一行；空名是常见路径，不产生额外堆分配。
- 代价：非空 `sourceName` 多一次 `shared_ptr` 间接与一次堆分配；依赖
  `find`/`substr`/`clear`/`append` 的下游代码必须先取 `.str()` 或 `std::string(...)`。
- 风险：`Message` 的 `alignof` 是 8，队列槽位不保证 64 字节对齐，部分槽位仍会跨行；
  优化降低的是期望行数，不是数学保证。最终 56 字节没有单独 A/B，+12% 只对应
  80→64 阶段。
- 观测：compute 路径不变，说明瓶颈在计算而不是消息搬运。

## 后续 A/B：对齐到 64（2026-12-04）

协议：WSL2 Ubuntu 20.04、g++ 11.4、`-O3 -DNDEBUG`、`--cpus 8`、linear 6 模块、
capacity 64、10 s 窗口、`--repeat 3`、A/B 交替 3 个 session（A vs B 为 5 个 session）。
数字为 session 中位；同一构建只改 `Message`/`Slot` 对齐与 `-faligned-new`。

| 变体 | 说明 | 空链中位 (M msg/s) | CPU/消息 (µs) |
| --- | --- | ---: | ---: |
| A | 当前 56 B、`alignof` 8 | 4.50 | 1.35 |
| B | `Message alignas(64)`，未开 aligned new | 4.43 | 1.35 |
| D | 无 alignas，`-faligned-new` 对照 | 4.53 | 1.32 |
| B2 | `Message alignas(64)` + `-faligned-new` | 4.90 | 1.23 |
| E | `Slot::storage alignas(64)` + `-faligned-new` | 4.97 | 1.21 |

- B 相对 A：中位 **−1.5%**，5 个 session 中 2 个同向，判为无收益；C++14 的
  `new Slot[]` 不保证 over-aligned new（GCC 会提示需要 `-faligned-new`）。
- B2 相对 D：中位 **+8.0%**，3/3 session 同向，CPU/消息约 **−7.4%**。
- E 相对 D：中位 **+10.1%**，3/3 session 同向，CPU/消息约 **−9.2%**；`Message` 仍是
  56 B、`alignof` 8，只把队列槽位存储对齐到 64。
- 代价：`SpscQueue::Slot` 从约 72 B 按 64 对齐到 128 B，队列内存接近翻倍；E 会影响所有
  `SpscQueue<T>`，B2 还会改变公开的 `alignof(Message)`。
- compute 同协议 A/B（10 s、`--repeat 3`、`--observe full`、500 iters）：A 0.405、
  B2 0.411、E 0.415 M frames/s，相对 A 为 +1.4% / +2.4%；布局与对齐不解释
  2026-12-04 同场复测中 WSL2 compute 的 −3.2% / −8.6%。

结论：对齐本身可以继续提升，但**必须同时保证 over-aligned new**；当前 2.0.0 不采用，
留作独立优化，并先在 MSVC 上复验。E 比 B2 更有吸引力，因为它不改变 `Message` 的公开布局。

## 备选

- 保留 `std::string`：维持 80 字节，每跳必然两行，否掉。
- 完全删除 `sourceName`：能再省 16 字节，但失去来源诊断信息，否掉。
- 内联 `char[N]`：需要固定上限、非空时仍要拷贝且可能截断，否掉。
- `alignas(64)` 或槽位对齐：见上节 A/B。只有开启 aligned new 才有收益；直接给
  `Message` 加 `alignas` 会改变公开 ABI，槽位对齐则让所有 `SpscQueue<T>` 的 Slot 变成
  128 字节。2.0.0 不采用，留作单独优化。

## 什么时候该重看

- `sourceName` 在真实负载中经常非空，或 `SourceName` 的间接访问进入 profile 热点。
- 愿意承担 `SpscQueue::Slot` 128 字节与 over-aligned new 的构建要求时，重新评估槽位对齐。
- 队列槽位对齐方式改变，实测仍有明显的跨行惩罚。
- `MessageMeta` 需要新增热字段，使 `sizeof(Message)` 再次超过 64 字节。

## 更新 2026-12-18：手工超额分配 + 指针对齐（不依赖 aligned new）

上面 2026-12-04 的结论「2.0.0 不采用对齐布局」否掉的是**依赖 over-aligned new**
的做法（C++14 的 `new Slot[]` 不保证给超对齐类型返回对齐地址），并没有否掉对齐本身
的收益。本次换了一条不依赖任何 C++17 特性或编译器开关的路径：

- 新做法：`SpscQueue` 的槽位拆成两个数组。payload 环按 `kPayloadAlignment - 1`
  字节超额分配，构造函数把基址手工上抬到 64 字节边界，释放时仍用原始块指针（所以
  手工对齐不会泄漏或二次释放）；另有一块 `SlotMeta[]`（16 B/槽）只放
  overwrite-oldest 需要的 generation/claim 字。步长上只对可能跨行的载荷做对齐：
  `sizeof(T) > 32`（`kCompactPayloadLimit`）按 64 字节排布，更小的按 `sizeof(T)`
  紧排、只对齐到 `alignof(T)`。
- 与 2026-12-04 的差别：不动 `alignas`、不需要 `-faligned-new`、不要求 C++17 的
  aligned new，`alignof(Message)` 与公开 ABI 都不变。
- 新证据（同机 A/B，协议见 `SpscQueue` 类注释：5 s × 3 runs）：linear6/cap64
  **+5.0%**、linear6/cap8 **+10.5%**、diamond2/cap64 **+8.4%**。
- 原来那条结论仍然有效的部分：实现不依赖 aligned new 这类运行时/编译器特性，因此
  2026-12-04 的 A/B 数据与「E 优于 B2」的判断都还成立；本次是换实现路径，不是推翻它。
  `Message` 仍是 56 B、`alignof` 8。
- 代价：`SpscQueue<Message>(N)` 从 72N 变为 80N；`int` 从 24N 降到 20N，32 B 载荷
  仍是 48N。多了一次分配和一次手工对齐。

# 0010. 边队列的槽位按 cache line 拆成 payload 环 + 元数据数组

- 状态：已接受
- 日期：2026-12-18
- 基线：`6d41aea`（分支 `chore/tooling-and-tests`）

## 背景

每条边是一个 `SpscQueue<Message>`。原来的 `Slot` 是 interleaved 的：

```cpp
struct Slot {
    aligned_storage<sizeof(T), alignof(T)>::type storage;  // Message: 56 B
    std::atomic<std::uint64_t> seq;                        // 8 B
    std::atomic<std::uint8_t> claim;                       // 1 B
};
```

`sizeof(Slot)` 在 MSVC 上是 72 B，而 `new Slot[]` 只保证 `max_align_t`（16 B）对齐。结果是第 2 个槽起
payload 落在 cache line 内偏移 8 的位置，一个 64 B 的 `Message` 每次入队/出队都要跨两条 cache line。
一条 6 模块线性链上，一条消息要过 5 条边，也就是 5 次跨核交接、每次都多碰一行。

测量条件：i7-14700KF（28 逻辑核），Windows 11 / MSVC 19.4x Release，`pipeline_benchmark`
`--topology linear --modules 6 --capacity 64 --cpus 8 --duration 5 --repeat 3`，交替多轮，同配置波动 5–16%。

## 决定

payload 与环形元数据分开存（SoA）：payload 单独成环、基址手工按 64 B 对齐（C++14 没有 aligned new，
按 `count * stride + 63` 超额分配后对指针取整，释放的永远是原始块）；`seq`/`claim` 挪进 16 B 的
`SlotMeta[]`，只有 overwrite-oldest 模式才触碰。`sizeof(T) > 32` 时 stride 取 64 的倍数，≤ 32 B 的载荷
保持 `sizeof(T)` 步长——一行 64 B 能放下两个以上紧凑元素时，跨行本来就不是问题，而一律补齐会把它们放大
最多 16 倍。

## 后果

买到的（两台机器各 5 轮交替，每轮 `--duration 5 --repeat 3` 取中位；口径与明细见
`benchmarks/README.md` §2.4，基线 `6d41aea`）：

| 配置 | 台式机（Windows 11 / MSVC 19.4x） | 测试机（Ubuntu 22.04 / g++ 11.3） |
| --- | --- | --- |
| linear 6 / cap 8 | +8.8%（CPU/msg −8.3%） | +9.7%（CPU/msg −9.1%） |
| linear 6 / cap 64 | +7.2%（CPU/msg −6.5%） | +4.1%（CPU/msg −3.9%） |
| diamond 2 / cap 64 | +5.9%（CPU/msg −5.3%） | +5.7%（CPU/msg −5.5%） |
| linear 6 / cap 64 / pool 4 | +3.6% | 未测 |

（更早的单机 5 轮样本给出过 +5.8% / +8.4% / +4.3%，已被上述两台机器交替测量取代，不再单独引用。）

付出的：

- `Message` 档每槽 72 → 80 B（+11%）；`int` 档因为元数据不再同行，24 → 20 B。
- 构造期多做一次分配（payload 块 + `SlotMeta[]`），且对齐是对指针手工取整，析构只能释放原始块。
- 布局正确性不再能靠类型系统保证：`ElementAt()` 的地址算法、`~SpscQueue()`/`clear()`/`restart()` 的
  `[head, tail)` 遍历必须始终一致。

留下的风险：`sizeof(T) > 32` 这个阈值是实测取舍，不是定律；`alignof(T) > 64` 的 over-aligned 载荷走
`alignment = alignof(T)` 分支，目前没有单测覆盖。

## 备选

- **`alignas(64)` 直接标注 `Slot`**：C++14 没有 aligned new，`new Slot[]` 仍只给 16 B 对齐，等于没做。
- **payload stride 128 B**：多碰一行，实测 −2.5%。
- **pop 时预取下一槽**：实测 −1.5%，且把注意力从真正的跨行问题引开。
- **保持 interleaved，只把 `seq`/`claim` 挪走**：stride 仍是 56 B，`Message` 照样跨行，不解决问题。

## 什么时候该重看

- 仓库升到 C++17 及以上：可以换回 `alignas` + aligned new，那时手工对齐这套代码应当删掉。
- 新增 `sizeof(T)` 落在 33–64 B 的 payload 类型：阈值与 stride 需要重新量。
- 出现超过 64 B 的 payload（例如直接入队大结构）：一条消息占多行，这套按行对齐的收益需要重估。

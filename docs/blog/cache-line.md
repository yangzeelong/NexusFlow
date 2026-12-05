# 读懂 Cache Line：为什么结构体布局本身就是性能

> 你写的代码，CPU 不是按字节执行的，而是按 64 字节一块一块搬的。理解这一点，很多「莫名其妙」的性能差异就解释得通了。
>
> 本文讲通用原理；NexusFlow 里一次真实的落地案例见 [六个微优化，空链吞吐 +32.6%](nexusflow-perf-six-optimizations.md)。

---

## 1. cache line 是什么

现代 x86-64 的 CPU 不按字节和内存打交道，而是按 **cache line（缓存行）** 搬运，一行固定 **64 字节**。

- 你读一个 `int`（4 字节），CPU 会把包含它的整行 64 字节都拉进 L1。
- L1/L2/L3 都是按行组织的，行是缓存一致性的最小单位。
- 所以「一个对象占几个 cache line」直接决定它被访问时搬多少数据。

```
内存:  ...0        ...64       ...128
      ┌──────────┬──────────┬──────────┐
      │  line 0  │  line 1  │  line 2  │
      └──────────┴──────────┴──────────┘
```

## 2. 缓存层级与延迟

| 层级 | 典型延迟 | 说明 |
| --- | --- | --- |
| L1 | ~4–5 周期 | 每核私有，最快 |
| L2 | ~12–14 周期 | 每核私有 |
| L3 | ~40–50 周期 | 多核共享（Raptor Lake 是 mesh） |
| DRAM | ~200–300 周期 | 内存 |

**跨核交接一行数据**，通常走 L3，延迟约 **40–60 周期**，比 L1 命中贵一个数量级。这就是为什么「少搬一行」能带来可观的收益。

## 3. 缓存一致性：一行数据在核之间怎么走

每个核心对每一行维护一个状态（MESI 协议）：

| 状态 | 含义 |
| --- | --- |
| **M** Modified | 被本核改过，脏，只有本核有 |
| **E** Exclusive | 干净，只有本核有 |
| **S** Shared | 干净，多个核可能都有 |
| **I** Invalid | 本核这份已失效 |

关键规则：

- **一个核要写一行，必须先拿到独占权**。如果别的核有这行（S 或 M），本核会发一个 RFO（Read For Ownership），让其他核把这份置为 **I**；如果对方是 M，还要把数据写回/转发过来。
- **一个核要读一行、而数据在别的核手里**，这行会从对方缓存**转移**过来（对方变 S，本核拿到 S）。

也就是说：**同一行数据被两个核先后访问，这行就要在两个核之间搬一次。**

## 4. 一次跨核访问发生了什么

假设线程 A 在核 0 写了一个变量，线程 B 在核 1 读它：

```
核 0: 写 x  → 拿到独占权（RFO），x 所在行变 M
核 1: 读 x  → 行从核 0 转移到核 1（核 0 变 S，核 1 拿到 S）
核 0: 再写 x → 行从核 1 抢回（核 1 变 I）
...
```

每来回一次，就是一次 L3 往返。如果两个线程频繁交替访问同一行，这行就会「乒乓」，性能急剧下降。

## 5. 真共享 vs 伪共享

这是两个必须分清的概念：

| | 真共享（true sharing） | 伪共享（false sharing） |
| --- | --- | --- |
| 场景 | 两个核**确实**访问同一份数据 | 两个核访问**不同变量**，但恰好在同一行 |
| 例子 | 生产者写、消费者读同一个消息 | 两个线程各更新一个计数器，计数器相邻 |
| 是否可避免 | 数据必须共享，搬不可避免 | 可以避免，把变量拆到不同行 |
| 解决方向 | **减少必须搬的行数**（变小） | **拆开**（padding / alignas） |

**伪共享的经典例子**：

```cpp
// 坏：两个计数器在同一行，两个线程各改一个 → 行来回搬
struct Counters {
    uint64_t a;
    uint64_t b;
};
Counters c;   // 16 B，同一行

// 好：各自 pad 到独立行
struct alignas(64) PaddedCounter {
    uint64_t value;
};
PaddedCounter counters[2];   // 每个占一整行
```

## 6. 怎么算「字段在第几行」

假设结构体基址 **64 字节对齐**：

- **字段所在行** = `offset / 64`
- **字段是否跨行** = `(offset % 64) + sizeof(字段) > 64`

如果基址不是 64 对齐，先加上基址偏移：`(base % 64 + offset) / 64`。

### 例子 1：64 字节、64 对齐 → 全部在第 0 行

```cpp
struct alignas(64) A {
    uint64_t a;   // offset 0,  bytes 0-7    → line 0
    uint64_t b;   // offset 8,  bytes 8-15   → line 0
    uint64_t c;   // offset 16, bytes 16-23  → line 0
    uint64_t d;   // offset 24, bytes 24-31  → line 0
    uint64_t e;   // offset 32, bytes 32-39  → line 0
    uint64_t f;   // offset 40, bytes 40-47  → line 0
    uint64_t g;   // offset 48, bytes 48-55  → line 0
    uint64_t h;   // offset 56, bytes 56-63  → line 0
};  // sizeof = 64
```

### 例子 2：80 字节 → 前 6 个字段在第 0 行，后 2 个在第 1 行

```cpp
struct B {
    uint64_t id;        // offset 0,  bytes 0-7    → line 0
    uint64_t ts;        // offset 8,  bytes 8-15   → line 0
    char     name[32];  // offset 16, bytes 16-47  → line 0
    uint64_t x;         // offset 48, bytes 48-55  → line 0
    uint64_t y;         // offset 56, bytes 56-63  → line 0
    uint64_t z;         // offset 64, bytes 64-71  → line 1
    uint64_t w;         // offset 72, bytes 72-79  → line 1
};  // sizeof = 80
```

```
line 0: [0, 64)   → id, ts, name, x, y
line 1: [64, 128) → z, w
```

### 例子 3：同一个结构体，地址不同，行数不同

一个 64 字节的结构体：

```
基址 0x1000（64 对齐）:  [0x1000, 0x1040)  → 1 行
基址 0x1020（32 偏移）:  [0x1020, 0x1060)  → 跨 0x1040 → 2 行
```

所以「64 字节」不等于「一定 1 行」——**必须 64 字节对齐**才保证。

### 例子 4：一个字段自己跨行（最坏情况）

```cpp
struct D {
    char     pad[60];   // offset 0,  bytes 0-59   → line 0
    uint64_t value;     // offset 60, bytes 60-67  → 跨 line 0/1
};  // sizeof = 72
```

`value` 的 8 字节里，前 4 字节在 line 0，后 4 字节在 line 1。**读一个字段要拉两行**，这是最糟的布局。

### 例子 5：重排字段，把热字段挪到第 0 行

```cpp
// 坏：hot 在第二行
struct E_bad {
    char     cold[64];  // offset 0,  bytes 0-63   → line 0
    uint64_t hot;       // offset 64, bytes 64-71  → line 1
};

// 好：hot 提到第一行
struct E_good {
    uint64_t hot;       // offset 0,  bytes 0-7    → line 0
    char     cold[64];  // offset 8,  bytes 8-71   → 跨 line 0/1
};
```

### 例子 6：用 `offsetof` 验证布局

```cpp
#include <cstddef>

static_assert(offsetof(Message, m_metaData) == 16);
static_assert(offsetof(MessageMeta, sourceName) == 16);
static_assert(sizeof(Message) == 64);
```

`offsetof` 是编译期常量，可以直接 `static_assert`，布局一变就编译失败——很适合当「布局契约」写进代码。

## 7. 内联字节 vs 堆数据：到底算哪个

这是最容易混的一点。**cache line 只看对象内联的字节（`sizeof`），指针本身算，指针指向的堆数据不算。**

```
Message 对象（内联 64 B，占 1 个 cache line）
├── shared_ptr 指针        16 B   ← 算（指针本身就在 Message 里）
├── messageId               8 B   ← 算
├── timestamp               8 B   ← 算
├── SourceName 指针        16 B   ← 算（指针本身）
└── moduleTimingMs 指针    16 B   ← 算

堆上（各自独立的 cache line，不算进 Message）
├── Model<Payload> 载荷           ← 不算（被 shared_ptr 指向）
├── shared_ptr 控制块             ← 不算
└── sourceName 字符串数据         ← 不算（被 SourceName 指向）
```

为什么这样分？因为**跨核搬对象时，只搬内联字节**：

```cpp
Message b = std::move(a);   // 只复制 64 字节内联数据
                            // 堆上的 payload 不复制，只复制指向它的指针值
```

`shared_ptr` 的 move 就是搬两个指针（对象指针 + 控制块指针），不会去碰堆上的 `Model`。所以每跳的 cache-line 成本，由**内联大小**决定，跟堆上载荷多大无关。

**注意**：堆上的 payload 也会被消费者访问（比如 sink 读 `payload.creationTime`），那时它自己的 cache line 也会转移。但那是**另一次独立的访问**，不属于「对象交接」的成本，而且它的大小和对象大小无关。

## 8. 实战技巧

### 技巧 1：冷的大字段 → 挪到堆上（指针代替）

```cpp
// 坏：32 字节的字符串把结构体顶到 2 行，但热路径几乎不读它
struct MessageMeta {
    uint64_t messageId;
    uint64_t timestamp;
    std::string sourceName;        // 32 B，冷
    std::shared_ptr<Map> timings;  // 16 B
};  // 64 B → Message 80 B，跨 2 行

// 好：冷字段用指针代替，空值不分配
struct MessageMeta {
    uint64_t messageId;
    uint64_t timestamp;
    SourceName sourceName;         // 16 B，内部 shared_ptr，空则 null
    std::shared_ptr<Map> timings;  // 16 B
};  // 48 B → Message 64 B，1 行
```

**判断依据**：字段冷（几乎不读）+ 占地方大（32 B）。两个条件都满足才挪。

### 技巧 2：热的大字段 → 共享，不内联

如果字段是热的（每跳都读），挪到堆上会多一次指针解引用 + cache miss，更慢。正确做法是**共享**，只搬指针。

```cpp
// 坏：每跳搬 4KB 像素
struct Frame {
    uint8_t pixels[4096];
};

// 好：像素共享，消息只搬一个指针
struct Frame {
    std::shared_ptr<const std::vector<uint8_t>> pixels;  // 16 B
};
```

### 技巧 3：数组元素 → `alignas(64)` 防伪共享

```cpp
struct alignas(64) PaddedCounter {
    uint64_t value;
};
PaddedCounter counters[2];   // 每个占一整行
```

### 技巧 4：热冷分离

```cpp
// 坏：热字段和冷字段在同一行，碰热字段会拉整行（含冷字段）
struct Request {
    uint64_t id;           // 热
    uint64_t timestamp;    // 热
    char debugTag[48];     // 冷，但和热字段同一行
};

// 好：热字段放前面（一行），冷字段放后面（另一行）
struct Request {
    uint64_t id;
    uint64_t timestamp;
    // ... 其他热字段，凑满 64 B
    char debugTag[48];     // 冷字段单独一行
};
```

### 技巧 5：结构体本身很小 → 不用管

```cpp
struct Point { int x; int y; };   // 8 B，1 行，没问题
```

## 9. 怎么判断要不要优化

### 三个问题

1. **它在热路径上吗？** 每消息/每帧/每请求都走 → 值得优化；只在初始化/配置/日志里用 → 不用管。
2. **热操作是整体 move/copy，还是只读一个字段？** 整体搬 → 大小决定行数；只读一个字段 → 只碰那一行。
3. **超 64 字节的字段是热的还是冷的？** 冷字段 → 可以挪到堆上；热字段 → 挪了反而更慢。

### 怎么验证

- **A/B 基准**：改前改后各跑一遍，看吞吐/延迟。这是最可靠的。
- **`perf stat -e cache-misses`**（如果环境支持）：看 cache miss 有没有下降。
- **没有 profiler 时**：靠「行数 × 跳数」估算，再用 A/B 确认。

## 10. 什么时候「不该」优化

| 情况 | 原因 |
| --- | --- |
| 冷路径（初始化、配置、日志） | 不在热路径上，优化没收益 |
| 字段是热的 | 挪到堆上多一次间接 + cache miss，更慢 |
| 结构体已经 ≤64 字节且对齐 | 已经 1 行，再压没意义 |
| 优化带来大量复杂度 | 收益 < 维护成本 |

## 11. 结语

> 跨核交接的成本，一半在「同步」（内存序、原子操作），一半在「搬运」（cache line 传输）。
>
> - **伪共享**靠「拆开」解决（padding / alignas）；
> - **真共享**靠「变小」解决（把冷的大字段挪到堆上、热的大字段改成共享）。
>
> 结构体布局本身就是性能。

---

NexusFlow 里把这条原理落地的一次真实优化（`Message` 80 → 64 字节，2.0.0 删除 timestamp 后最终 56 字节；80→64 阶段空链吞吐 +12%），见 [六个微优化，空链吞吐 +32.6%](nexusflow-perf-six-optimizations.md)。

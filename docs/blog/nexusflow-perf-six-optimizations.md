# NexusFlow 性能优化实录：六个微优化，空链吞吐 +32.6%

> 没有改算法、没有加线程、没有换锁。六个提交，全部围绕「每条消息少搬一点、少算一点、少等一点」，把 6 模块空链从 3.10M 拉到 4.11M msg/s。这篇文章把每个案例的「问题 → 根因 → 改法 → 原理 → 实测」讲清楚。
>
> cache line 的通用原理（MESI、真/伪共享、字段行号计算、对齐、实战技巧）见 [读懂 Cache Line](cache-line.md)。

仓库：[yangzeelong/Nexusflow](https://github.com/yangzeelong/Nexusflow)

---

## 提交清单

| # | 提交 | 说明 |
| --- | --- | --- |
| 1 | [`122c609`](https://github.com/yangzeelong/Nexusflow/commit/122c60917af6001e43228467f4d251bca0427a56) | perf(core): cut per-message bookkeeping in Module::ProcessTimed |
| 2 | [`6a68201`](https://github.com/yangzeelong/Nexusflow/commit/6a682010daa85154d7b05cf3e864a029d7f04fc7) | perf(core): cache the SPSC ring indices on each side |
| 3 | [`bede635`](https://github.com/yangzeelong/Nexusflow/commit/bede63545227d94405577b08b75f29a8638c9869) | perf(core): cache the millisecond message timestamp per thread |
| 4 | [`b43c3b6`](https://github.com/yangzeelong/Nexusflow/commit/b43c3b655070b55fd18ce157ab40f9f59571fbc8) | perf(queue): adapt the spin budget to whether the peer is active |
| 5 | [`78c1f81`](https://github.com/yangzeelong/Nexusflow/commit/78c1f814ea426aa7118cbfd52ed9d3443059bc7f) | perf(message): shrink Message to one cache line (80 -> 64 bytes) |
| 6 | [`a38ccba`](https://github.com/yangzeelong/Nexusflow/commit/a38ccba4c74f03766b88e361e84ddc4bfc54d86f) | perf(worker): drop per-message scratch construction and pending-output temporary |

---

## 0. 背景：测的是什么

NexusFlow 是一个 C++14 的数据流/DAG 流水线框架：

- 每个模块一个工作线程；
- 每条边是一个 SPSC（单生产者单消费者）环形队列；
- 队列里存的是 `nexusflow::Message`（`shared_ptr` 载荷 Holder + 元数据，复制只共享 Holder）。

基准是一条 6 模块线性链：`source → 4 个 stage → sink`，一条消息要经过 5 条边，也就是同一个 `Message` 被移动 5 次，每次都在两个不同核心之间交接。

测量协议：

| 项 | 值 |
| --- | --- |
| 机器 | i7-14700KF，28 逻辑核 |
| 绑核 | `--cpus 8`（前 8 个逻辑核） |
| 窗口 | 10s / 30s，预热 1s |
| 重复 | 3 次取中位 |
| 队列容量 | `--capacity 64` |
| 工具链 | WSL2，g++-11 `-O3 -DNDEBUG` |

---

## 案例一：把 `Message` 压进一个 cache line（80 → 64 字节）

> 提交：[`78c1f81`](https://github.com/yangzeelong/Nexusflow/commit/78c1f814ea426aa7118cbfd52ed9d3443059bc7f)
>
> 注：2.0.0 后续删除了 `MessageMeta::timestamp`，`Message` 最终为 56 字节。本案例的
> 80→64 与 +12% 是 `78c1f81` 当时的 A/B；56 字节没有单独重测。

### 问题

`sizeof(Message) = 80`，而 x86 的 cache line 是 64 字节。80 字节的 `Message` 必然横跨 **2 个 cache line**，每跳跨核交接就要传 2 行而不是 1 行。

### 根因

拆开看布局：

```
Message (80 B)
├── std::shared_ptr<Concept> m_content   16 B   // 载荷 Holder（复制共享）
└── MessageMeta m_metaData               64 B
    ├── uint64_t messageId                 8 B
    ├── uint64_t timestamp                 8 B
    ├── std::string sourceName            32 B   // ← 元凶
    └── shared_ptr<map> moduleTimingMs    16 B
```

`sourceName` 是个 32 字节的 `std::string`，但框架**从来不写它**——构造函数默认空串，dispatcher 也不碰。为了一个几乎永远为空的字段，每条消息多背了 32 字节。

### 改法

把 `std::string sourceName` 换成 16 字节的 `SourceName` 封装，内部是 `std::shared_ptr<const std::string>`：

```cpp
class SourceName {
public:
    SourceName() = default;
    SourceName(const std::string& value) { Assign(value); }
    SourceName(const char* value) { Assign(value); }

    SourceName& operator=(const std::string& value) { Assign(value); return *this; }
    SourceName& operator=(std::string&& value) {
        if (value.empty()) {
            m_value.reset();
        } else {
            m_value = std::make_shared<const std::string>(std::move(value));
        }
        return *this;
    }
    SourceName& operator=(const char* value) { Assign(value); return *this; }

    const std::string& str() const {
        static const std::string kEmpty;
        return m_value ? *m_value : kEmpty;
    }
    const char* c_str() const { return str().c_str(); }
    bool empty() const { return !m_value || m_value->empty(); }
    std::size_t size() const { return str().size(); }

    friend bool operator==(const SourceName& lhs, const char* rhs) { return lhs.str() == rhs; }
    friend std::ostream& operator<<(std::ostream& os, const SourceName& name) { return os << name.str(); }
    // ... 其余重载略

private:
    void Assign(const std::string& value) {
        if (value.empty()) {
            m_value.reset();                       // 空名：不分配
        } else {
            m_value = std::make_shared<const std::string>(value);
        }
    }
    std::shared_ptr<const std::string> m_value;    // 16 B
};
```

改完：

```
MessageMeta: 64 → 48 B
Message:     80 → 64 B   ← 正好一个 cache line
```

### 为什么 `SourceName` 是 16 字节

`SourceName` 只有一个成员 `std::shared_ptr<const std::string>`，没有虚函数（没有 vtable 指针），所以：

```
sizeof(SourceName) = sizeof(shared_ptr) = 16
```

`shared_ptr` 为什么是 16？因为它内部是**两个指针**：

```
shared_ptr (16 B)
├── T* ptr              8 B   // 指向对象本身
└── control_block* ctrl 8 B   // 指向控制块（引用计数、deleter、allocator）
```

对比 `std::string` 的 32 字节（含 SSO 缓冲）：

```
std::string (32 B)
├── char* 数据指针        8 B
├── size_t 长度           8 B
└── union { SSO 缓冲 16 B / capacity 8 B }  16 B
```

| 字段 | 旧（`std::string`） | 新（`SourceName`） |
| --- | --- | --- |
| 内联大小 | 32 B | 16 B |
| 短字符串数据 | 在 SSO 缓冲里（内联） | 在堆上（非空才分配） |
| 空字符串 | 仍占 32 B | 只占 16 B（指针为 null） |

### 注意：`sizeof` 算的是「内联足迹」，不是「栈字节」

`sizeof(Message)` 量的是**对象自身占多少字节**，跟它放在哪无关：

- 局部变量 → 在栈上；
- 队列槽位 `aligned_storage<64,8>` → 在堆（队列数组是 `new` 出来的）；
- `std::vector<Message>` → 在 vector 的堆缓冲里。

三种情况 `sizeof` 都是 64。准确说法是：**这 64 字节是「跟着对象一起被搬走的内联字节」**。

```
内联（sizeof 计入）              堆上（sizeof 不计入）
─────────────────              ─────────────────
Message 本体 64 B               Model<Payload> 载荷
  ├ shared_ptr 指针 16 B          shared_ptr 控制块
  ├ messageId 8 B                 sourceName 字符串数据（非空时）
  ├ timestamp 8 B
  ├ SourceName 指针 16 B
  └ moduleTimingMs 指针 16 B
```

**每跳搬的是左边这 64 字节；右边堆上的东西不搬，只搬指向它们的指针。** 这正是优化能生效的前提——把「32 字节的字符串本体」从内联挪到堆上，内联只剩一个 16 字节的指针。

#### 补充一：访问任意字节，都会拉整行

不是「访问某个属性才算」，而是：**你碰了对象里的任意一个字节，包含这个字节的整条 cache line 都会被拉过来。**

所以关键不是「访问哪个属性」，而是「你碰的字节落在几条 cache line 上」：

- 对象 64 字节、正好 1 行 → 碰任意字段，都只拉 1 行；
- 对象 80 字节、跨 2 行 → 碰第一行的字段拉第 1 行，碰第二行的字段拉第 2 行，**两行都碰就拉 2 行**。

对 `Message` 的交接来说，是**整体 move**：

```cpp
new (slot) Message(std::move(item));   // 写整个对象 → 碰所有字节
itemRef = std::move(*slot);            // 读整个对象 → 碰所有字节
```

move 会碰对象的全部字节，所以**整个对象占几行，就传几行**。这就是为什么「总大小」直接决定交接成本。

反例：如果只读 `messageId`（在第一行），那就只传第一行，第二行不动。但 move/copy 不是这种局部访问。

#### 补充二：对齐——64 字节不等于一定 1 行

64 字节的结构体，只有**地址 64 字节对齐**时才保证 1 行。否则会跨 2 行：

```
基址 0x1000（64 对齐）:  [0x1000, 0x1040)  → 1 行
基址 0x1020（32 偏移）:  [0x1020, 0x1060)  → 跨 0x1040 → 2 行
```

`Message` 的 `alignof` 是 8（`shared_ptr` 的对齐），队列槽位是 `aligned_storage<64, 8>`，所以槽位地址不一定 64 字节对齐，部分槽位仍会跨 2 行。但实测 +12% 是真实的，因为：

1. 80 字节**永远**跨 2 行，64 字节**大部分**只占 1 行，期望值明显下降；
2. 除了行数，`Message` 的 move 本身也变便宜了——旧版 `MessageMeta` 里有个 32 字节的 `std::string`，move 它要处理 SSO/堆指针；新版换成 16 字节的 `shared_ptr`，move 就是搬一个指针。

热结构体如果对行数敏感，建议加 `alignas(64)`，并用 `offsetof` + `static_assert` 把布局当契约固定下来：

```cpp
#include <cstddef>
static_assert(sizeof(Message) == 64);
static_assert(offsetof(Message, m_metaData) == 16);
```

> 关于 cache line 的完整原理（MESI、真/伪共享、字段行号计算、对齐、实战技巧），见 [读懂 Cache Line](cache-line.md)。

### 原理：cache line 与跨核交接

**cache line 是什么**：x86-64 的 CPU 不按字节和内存打交道，而是按 **cache line** 搬运，一行固定 **64 字节**。你读一个 `int`，CPU 会把包含它的整行都拉进 L1。行是缓存一致性的最小单位。

**缓存一致性（MESI）**：每个核心对每一行维护一个状态：

| 状态 | 含义 |
| --- | --- |
| **M** Modified | 被本核改过，脏，只有本核有 |
| **E** Exclusive | 干净，只有本核有 |
| **S** Shared | 干净，多个核可能都有 |
| **I** Invalid | 本核这份已失效 |

- 一个核要写一行，必须先拿到独占权（RFO），让其他核把这份置为 I；
- 一个核要读一行、而数据在别的核手里，这行会从对方缓存**转移**过来。

也就是说：**同一行数据被两个核先后访问，这行就要在两个核之间搬一次。** 这个搬运走 L3（Raptor Lake 是共享 mesh），延迟约 **40–60 个周期**，比 L1 命中（~4 周期）贵一个数量级。

**SPSC 队列里一次交接碰了哪几行**：

```
生产者线程                                 消费者线程
──────────                                 ──────────
1. 写 slot：new(slot) T(move(item))   ──►   2. 读 slot：itemRef = move(*slot)
3. 写 tail（发布"有新消息"）          ──►   4. 读 tail（acquire，看到新消息）
5. 读 head（看有没有空位）            ◄──   6. 写 head（发布"我取走了"）
```

- **slot 行**：生产者写 → 消费者读（1 次转移）；
- **tail 行**：生产者写 → 消费者读（1 次转移）；
- **head 行**：消费者写 → 生产者读（1 次转移）。

队列已经把 `head` / `tail` 各自 pad 到独立的 128 字节行（避免 false sharing），所以它们是各自独立的行。

**每跳的行传输次数 = slot 行数 + tail 行 + head 行：**

- `Message` 80 字节 → slot 占 **2 行** → 每跳 **4 行**；
- `Message` 64 字节 → slot 占 **1 行** → 每跳 **3 行**。

5 跳下来：**20 行 → 15 行，行传输减少 25%**。这就是 +12% 吞吐的来源（部分传输和计算重叠，所以不是线性的 25%）。

**为什么 80 字节「必然」是 2 行**：

```
地址:   ...0        ...64       ...128
       ┌──────────┬──────────┬──────────┐
80B:   │ 前 64 字节│ 后 16 字节│          │   ← 横跨 2 行
       └──────────┴──────────┴──────────┘
64B:   │ 整 64 字节│          │          │   ← 正好 1 行（对齐时）
       └──────────┴──────────┴──────────┘
```

**为什么 64 是甜点，不是 48**：我还试过压到 48 字节（直接删掉 `sourceName`），吞吐和 64 字节基本一样（4.03–4.16 M）。因为 cache line 就是 64 字节，48 和 64 都只占 1 行，再小也不会更快。

**和 false sharing 的区别**：

- **false sharing（伪共享）**：两个核访问**不同变量**，但恰好在同一行，导致这行无谓地来回搬。队列把 `head`/`tail` pad 到独立行，就是在消除 false sharing。
- **这次是 true sharing（真共享）**：生产者和消费者**确实**要访问同一个 `Message`，这行必须搬。我们能做的是**减少必须搬的行数**——把 2 行压成 1 行。

false sharing 靠「拆开」解决，true sharing 靠「变小」解决。

**内存序那一环**：生产者写完 slot 后，用 `m_tail.store(seq_cst)` 发布；消费者用 `m_tail.load(acquire)` 看到 tail 后，才能安全读 slot。**内存序保证「看得见」，cache line 决定「搬多少」**——两件事。

### 实测

| 场景 | 80 B | 64 B | 变化 |
| --- | --- | --- | --- |
| 空链（iters=0） | 3.59 M msg/s | **4.03 M msg/s** | **+12%** |
| 计算型（iters=500） | 0.33 M | 0.33 M | 不变（噪声内） |

计算型不变是合理的：那条路径的瓶颈是 sin/cos 计算，不是消息搬运。

---

## 案例二：SPSC 队列缓存对端索引

> 提交：[`6a68201`](https://github.com/yangzeelong/Nexusflow/commit/6a682010daa85154d7b05cf3e864a029d7f04fc7)

### 问题

环形队列判断「满/空」需要读对端的索引：

- 生产者每次 push 都要读消费者的 `head`，才知道有没有空位；
- 消费者每次 pop 都要读生产者的 `tail`，才知道有没有数据。

这两个索引分别在两个核的缓存里，**每条消息就是一次跨核 cache line 传输**。

### 根因

索引只会单调前进（`head` 只增、`tail` 只增），所以对端索引的旧值是一个**下界**：只要用旧值判断「还有空位/还有数据」，结论一定安全。

### 改法

每侧缓存对端索引，只在「看起来满/空」时才真正去读：

```cpp
bool PutIfSpace(T& item) {
    const std::size_t tail = m_tail.load(relaxed);
    // 只有看起来满了，才去读真实的 head
    if (tail - m_cachedHead >= m_slotCount) {
        m_cachedHead = m_head.load(acquire);
        if (tail - m_cachedHead >= m_slotCount) {
            return false;
        }
    }
    // ... 写入 slot、发布 tail
}
```

消费者侧对称：只有 `head == m_cachedTail`（看起来空）时才去读真实的 `tail`。

### 原理

`m_cachedHead` 是真实 `head` 的下界。用下界判断「满」是保守的——如果下界都显示满了，真实值只会更满；如果下界显示没满，那一定没满。所以缓存值不会导致错误，只会让「看起来满」的判断偶尔多读一次真实值。

### 实测

空链 +3.2%。

---

## 案例三：自适应 spin 预算

> 提交：[`b43c3b6`](https://github.com/yangzeelong/Nexusflow/commit/b43c3b655070b55fd18ce157ab40f9f59571fbc8)

### 问题

队列的阻塞路径在 park（挂起线程）之前会先 spin 一小段。固定预算两头不讨好：

- 固定 20µs：饱和时太短，频繁 park/wake，每次交接都付一次调度器往返；
- 固定 100µs：空闲时太长，60fps 的流水线会白烧一个核。

### 根因

park 的成本是**调度器往返**（微秒级），spin 的成本是**CPU**。饱和流水线想 spin，空闲流水线想 park。一个固定值无法同时满足。

### 改法

每侧维护自己的预算，从自己的历史里学习：

- spin **成功** → 说明对端在跟进 → 下次用 200µs（busy）；
- spin **超时** → 说明这条边真的空闲 → 下次用 20µs（idle）。

```cpp
int SpinAttempt(Attempt attempt, Progress progress, int& budgetMicros) {
    const auto budget = std::chrono::microseconds(budgetMicros);
    // ...
    for (;;) {
        if (attempt()) {
            budgetMicros = kSpinBudgetBusyMicros;   // 成功 → 下次更敢等
            return 1;
        }
        // ...
        if (now >= deadline) {
            budgetMicros = kSpinBudgetIdleMicros;   // 超时 → 下次早点睡
            return 0;
        }
    }
}
```

预算只由本线程读写（生产者管自己的、消费者管自己的），所以不需要同步。

### 原理

「上一次 spin 是否成功」是一个很好的信号：饱和时对端一直在动，spin 会成功；空闲时对端不动，spin 会超时。用这个信号自适应，就能同时拿到「饱和时少 park」和「空闲时少烧核」。

### 实测

| 指标 | 固定 20µs | 自适应 |
| --- | --- | --- |
| 空链吞吐 | 3.55 M | **3.85 M（+8.5%）** |
| 60fps 空闲 cores | 0.135 | **0.135（不变）** |

---

## 案例四：时间戳线程内缓存

> 提交：[`bede635`](https://github.com/yangzeelong/Nexusflow/commit/bede63545227d94405577b08b75f29a8638c9869)

### 问题

`Message` 构造时给每条消息打时间戳，`GetCurrentTimestamp()` 每条消息都调一次 `system_clock::now()`。时钟读在 Linux 上走 vDSO，约 20–25ns，每条消息一次。

### 根因

时间戳被截断到**毫秒**。在几百万 msg/s 下，64 条消息只跨几十微秒，绝大多数时候还在同一毫秒内。

### 改法

线程内缓存毫秒值，每 64 条刷新一次：

```cpp
static uint64_t GetCurrentTimestamp() {
    static constexpr unsigned kRefresh = 64;
    static thread_local uint64_t cached = 0;
    static thread_local unsigned tick = 0;
    if (cached == 0 || (tick++ & (kRefresh - 1)) == 0) {
        cached = /* system_clock::now() 的毫秒值 */;
    }
    return cached;
}
```

### 原理

毫秒精度下，64 条消息的误差远小于 1ms，可以忽略；而时钟读从「每条一次」降到「每 64 条一次」。

### 实测

空链 +4.5%。

---

## 案例五：Module 每消息记账瘦身

> 提交：[`122c609`](https://github.com/yangzeelong/Nexusflow/commit/122c60917af6001e43228467f4d251bca0427a56)

### 问题

`Module::ProcessTimed` 每条消息都要清空「本次调用的唯一输出槽」。原实现是构造一个临时 `PendingOutput`（里面有一个 `std::string` + 一个 `Message`）再赋值；`Broadcast` 也构造临时 `PendingOutput{false, std::string(), ...}`。

### 根因

为了「重置」而构造一个完整对象，等于每条消息多构造/析构一个字符串和一个 `Message`。

### 改法

- 原地重置：`named=false; outputName.clear(); message=Message();`
- 新增 `StageUnnamedOutput` 重载，`Broadcast` 不再造临时对象；
- `DispatchOutput` 用 `std::move` 而不是拷贝。

### 实测

空链 +5~7%，平均延迟 −20%。

---

## 案例六：worker 循环去掉临时对象

> 提交：[`a38ccba`](https://github.com/yangzeelong/Nexusflow/commit/a38ccba4c74f03766b88e361e84ddc4bfc54d86f)

### 问题

worker 循环每轮构造一个默认 `Message`，但 `PullMessage` 会覆盖它（source 分支则完全忽略它）；`ProcessTimed` 还用临时 `PendingOutput` 重置输出槽。

### 改法

- 两个 scratch `Message` 提到循环外；
- 输出槽原地重置。

### 实测

小（~1–2%），但每条消息确实少干活。

---

## 汇总

30s 窗口，3 次中位，同一台机器。

### 空链（iters=0）

| 版本 | 空链吞吐 | 相对原始版 |
| --- | --- | --- |
| NexusFlow 原始版 | 3.10 M msg/s | — |
| 前 4 个优化（记账/索引/时间戳/自适应 spin） | 3.48 M msg/s | +12.2% |
| 加上 64 字节 Message + 微优化 | **4.11 M msg/s** | **+32.6%** |
| Taskflow（4 线程，协议口径） | 4.62 M msg/s | — |

### 计算型（iters=500）

| 版本 | 计算型吞吐 | 相对原始版 |
| --- | --- | --- |
| NexusFlow 原始版 | 0.354 M msg/s | — |
| 前 4 个优化 | 0.373 M msg/s | +5.4%（噪声内） |
| 加上 64 字节 Message + 微优化 | **0.352 M msg/s** | **−0.6%（基本不变）** |
| Taskflow（4 线程，协议口径） | 0.312 M msg/s | — |

计算型基本不变，符合预期：每消息每 stage 要做 500 次 sin/cos，瓶颈是计算本身，框架开销占比很小。六个优化针对的是「消息搬运/记账」，对计算型没有明显收益。而计算型 NexusFlow 本来就比 Taskflow 快约 12.8%。

补充：各案例的百分比是在不同时间、不同基线上测的，不能简单相加；上表是整条优化线的端到端结果。

---

## 方法论：怎么找到这些点的

1. **先量，不猜**：`sizeof(Message)` 确认 80 字节；用基准的 `--baseline raw / raw-alloc / raw-message` 做分解，确认「Message 层」比裸结构体贵约 10%。
2. **做最小 A/B**：临时把 `sourceName` 换成 16 字节占位，`sizeof` 变 64，A/B 一跑就是 +10~12%，确认收益后才正式写封装。
3. **区分瓶颈类型**：用模块数扫描（2/3/4/6/8）判断是「源太慢」还是「每跳太贵」；用 `--observe none` 判断是不是测量本身的开销。
4. **验证不破坏语义**：每个改动都跑全量 232 个测试 + 示例编译，确认接口兼容。

---

> 跨核交接的成本，一半在「同步」（内存序、原子操作），一半在「搬运」（cache line 传输）。这六个优化没有动算法，只是让每条消息少搬一点、少算一点、少等一点，空链吞吐就涨了 32.6%——**结构体布局和热路径细节本身就是性能**。

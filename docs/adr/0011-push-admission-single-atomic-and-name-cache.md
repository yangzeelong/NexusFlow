# 0011. Push 准入用单原子字，名字解析用 Start() 建好的单槽缓存

- 状态：已接受
- 日期：2026-12-18
- 基线：`6d41aea`（分支 `chore/tooling-and-tests`）

## 背景

`Pipeline::Push()` / `TryPush()` 是外部喂帧的入口（解码器、网络收包、相机回调）。它每条消息要做三件事：

1. 准入：`pushMutex` 加锁 → `++pushesInProgress`；离开时 `PushGuard` 再加锁 → `--pushesInProgress` →
   可能 `notify_all`。两次互斥量进出只为让 `Stop()` 能等到在飞 Push 结束。
2. 解析：`actorModuleMap.find(sourceName)`，字符串哈希 + 桶查找。
3. 取输出边列表（`6d41aea` 已改成 const 引用，此前是每条消息新建一个 `std::vector`）。

测量条件：i7-14700KF（28 逻辑核），Windows 11 / MSVC 19.4x Release，`pipeline_benchmark`
`--topology inject --modules 6 --capacity 64 --cpus 8 --duration 5 --repeat 3`，交替多轮。

## 决定

- **准入**换成单个 `std::atomic<std::size_t>`：bit0 = 闸门关闭，其余位 = 在飞调用数（每次进入 +2）。
  进入用 `fetch_add(2, acq_rel)`，若读到的值 bit0 已置位则 `fetch_sub(2)` 撤销并按 `running` 返回
  `kClosed`/`kNotRunning`；离开统一走 `ReleasePushSlot()`（`fetch_sub(2, acq_rel)`），**只有减之前的
  值带 bit0（即已关闸）且计数归零时**才锁一下 `pushMutex` 并 `notify_all()`。关闭/开启只用
  `fetch_or(1)` / `fetch_and(~1)`，永不做 `store`（`store` 会吞掉并发离开者的一次 `fetch_sub`）。
- **解析**在 `Pipeline::Start()` 里为每个 passive source 建一条不可变记录（名字副本 + actor 指针），
  热路径 `acquire` 读一个 `atomic<const InjectTarget*>` 并做一次字符串比较；未命中才走原来的完整查找
  （保留 `kUnknownModule` / `kNotSource` / `kNotPassiveSource` 三个错误码与判定顺序），成功后
  `release` 发布。

## 后果

两台机器各 5 轮、基线与改后交替（每轮 5 s × 3 取中位，再对 5 轮取均值）：

| 配置 | 台式机（Windows/MSVC） | 测试机（Ubuntu/g++ 11.3，8 核） |
| --- | --- | --- |
| inject 6 / cap 64 / `block` | **+19.1%**（CPU/msg −15.7%） | **+12.0%**（CPU/msg −10.4%） |
| inject 6 / cap 64 / `try` | **+18.4%**（CPU/msg −15.4%） | **+14.1%**（CPU/msg −12.0%） |

分解（同一批实验，单开一项时）：只换闸门 `try` +7.2%；只加名字缓存 `try` +6.3%；两者叠加 +8.1%。

> 口径提醒：这一节曾记录过 +15.9%/+13.0%，那是只跑 2 轮的样本，落在噪声里；5 轮交替后回到
> +19%/+18%。同一批还发现过一次「二进制比源码旧」的事故，所以现在测量前先确认构建真的重编了。
另外两项收益来自实现细节的返工，见下。

付出的 / 风险：

- **语义变化**：`IsPassiveSource()` 从「每次 Push 求值」变成「`Start()` 求值一次并冻结」。`Start()` 在
  全部 `Module::Init()` 之后运行，所以依赖 `Init()` 里写入状态的重写仍然正确；但运行期再翻转该判定
  （例如按配置热切换）不再生效。这是本轮唯一的公开语义变化。
- **并发正确性完全依赖一个原子字的编码**：bit0 与计数的所有交错、撤销路径与正常路径共用同一个
  减计数函数、notify 只在关闸且归零时发出——任何一条改错都会变成「Stop 挂死」而不是「性能下降」。
- 缓存单槽只记最后一次解析结果；多 source、交替喂帧时会退化成每次都走慢路径（只丢收益，不影响正确性）。

## 备选

- **保留互斥量，只做名字缓存**：`try` 只到 +6.3%，且锁的收益被完全让掉。
- **每 source 一个「生产者已进入」标志 + Dekker 握手**：实测天花板更高（整段准入删掉是 +15.1%），但它
  需要「每个 passive source 只有一个 Push 线程」这一新约定；当前 API 没有这条约束，不采用。
- **缓存全部 source（多槽 map 缓存）**：收益与单槽相同，却要引入并发容器或分片锁，超出收益。

## 什么时候该重看

- 需要支持多个线程同时 `Push` 同一个 source：准入模型要重新设计（现在的 SPSC 边约定不允许）。
- 出现「运行期改变 `IsPassiveSource()`」的真实用法：缓存必须退回每次求值，或多加一层版本号。
- 若未来允许 `Push` 与 `Init`/`DeInit` 并发：缓存的生命期论证要重做（现在的前提是闸门关闭期重建）。

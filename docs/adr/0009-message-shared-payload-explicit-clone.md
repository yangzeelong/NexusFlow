# 0009. Message 共享 Payload Holder，独立副本只走显式 Clone()

- 状态：已接受
- 日期：2026-12-18
- 目标版本：2.0.0
- 实现状态：已实现（`include/nexusflow/Message.hpp`：`CloneAble<T>` / `IsCloneAble<T>` /
  `Message::Clone()` / `IsCloneable()`；可变访问是 `Mut()` / `MutPtr()`，`Borrow()` /
  `BorrowPtr()` 只给只读视图）。

## 背景

1.x 的 `Message` 承担 Copy-on-Write：复制之后第一次可变访问才真正克隆 payload。这条语义
把读路径和写路径绑在一起，付出三笔代价：

1. 每次可变访问都要判断"holder 是否唯一"，热路径上多一次分支；
2. 要求 payload 类型可拷贝——持有 GPU 缓冲、文件句柄这类资源的 payload 反而不好表达；
3. 扇出（`Broadcast` 到 N 条边、Join 聚合、外部 `Push`）虽然只复制 holder，但代码里仍
   留着"这里可能触发克隆"的注释与分支，读者无法从签名判断写入会不会外溢。

`MessageMeta` 的逐跳计时表当时也跟着 Message 一起被复制，广播一次就复制整张 map。

## 决定

```text
复制 Message      = 复制 shared_ptr holder（O(1)，无 CoW）
可写访问          = Mut() / MutPtr() 直接写共享 payload
独立副本          = Message::Clone()，经 CloneAble<T>
不可克隆 payload  = IsCloneable() == false；Clone() 抛 std::logic_error
```

1. 复制 `Message` 只复制共享的 Payload Holder 与 `MessageMeta`；不产生新 payload，也不做任何类型判断。
2. 可变访问没有"分离"步骤：同源副本看到同一份 payload，写入对它们全部可见。
3. `Clone()` 是取得独立 payload 的唯一入口。默认 `CloneAble<T>` 对可拷贝构造的 payload
   返回一份拷贝构造结果；move-only 或持有外部资源的 payload 可通过特化
   `CloneAble<T>::Clone(const T&)` 自定义克隆方式。
4. 不可克隆的 payload 在运行期表现为 `IsCloneable() == false`，`Clone()` 抛
   `std::logic_error`；框架不做隐式退回拷贝。
5. `MessageMeta` 的计时表同样改为共享持有，广播不再复制整张表。

## 后果

- 买到：复制 Message 永远 O(1)；热路径没有引用计数判断；payload 可以是 move-only 或
  持有设备资源；广播/Join 的复制成本与 payload 大小无关。
- 付出：payload 的写入不再被框架隔离。共享同一 holder 的副本会互相看到修改，正确性依赖
  "谁在什么时候改"的模块约定，而不是类型系统。
- 付出：需要独立副本时忘掉 `Clone()`，得到的是跨模块别名；这类错误不会编译报错，只会在
  数据上体现。
- 边界：`Clone()` 只保证 payload 对象独立，**不保证深拷贝**——克隆后的内部资源是否共享，
  由 payload 自己的 `CloneAble<T>` 决定。

## 备选

- **保留 Copy-on-Write**：否决。写路径要判断 holder 唯一性、要求 payload 可拷贝，且
  `ADR 0008` 已经否掉了跨线程 control block 池化，CoW 还要再叠一层池。
- **复制即深拷贝**：否决。每跳都复制 payload，吞吐直接不可接受，且与"Message 复制只是
  引用计数"的定位冲突。
- **只读 holder + 显式可写转换（`shared_ptr<const T>` + `Mut()` 返回新对象）**：未采纳为
  首版。它能把"写入不会外溢"变成类型保证，但会让 `Borrow`/`Mut` 分裂成两套持有方式，
  且所有模块与示例都要迁移；当前的约定 + `Clone()` 以更小的改动覆盖了实际需求。

## 什么时候该重看

- 出现真实的共享 payload 误改事故，且无法靠"模块不写共享 payload"的约定约束住；
- `Clone()` 的调用频率或 payload 体积变成瓶颈，需要池化或惰性克隆；
- 需要"只读共享"在接口层面被强制表达（例如跨线程分发同一份大帧），此时再评估
  `shared_ptr<const T>` 方案。

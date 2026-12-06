# 02. Buffer 抽象与所有权契约

> 状态：Proposed — 尚未最终确认。示例名称和伪代码不是已批准的公开 API。

## 1. 目标

为 Core 提供一个可跨 CPU / Device 场景传递的 Buffer 所有权句柄。Core 表达资源描述和共享所有权；Backend 负责真实 allocation、数据访问和传输。

## 2. 建议职责分层

### BufferDesc（Core）

描述静态属性，不持有资源：
- byte size；
- memory kind（Host / Device 等候选）；
- device identity（表达方式待确认）；
- 可选布局、对齐、元素类型元数据（是否进入第一版待确认）。

不得暴露 CUDA 类型或要求 CUDA Runtime 初始化。

### BufferStorage（Core 抽象）

表示一次底层 allocation 的生命周期，由实现管理真实资源。

建议语义：
- 生命周期由共享所有权句柄管理；
- 析构可在任意线程发生；
- 不提供通用 CPU 可解引用接口；
- 静态描述信息创建后保持稳定；
- 析构不依赖已经销毁的 Worker / Pipeline。

Storage 是否公开继承、是否需要 BackendState 基类，以及如何隐藏实现细节，需要结合 ABI / API 约束继续讨论。

### BufferHandle（Core 值语义句柄）

表示对 Storage 的共享引用。

建议语义：
- 默认构造产生无效句柄；
- 复制只增加引用，不复制数据；
- 移动转移引用；
- 最后一个引用释放时销毁 Storage；
- 句柄复制不承诺设备操作完成；
- 不提供隐式可变裸指针。

### CUDA Backend

负责 CUDA allocation / deallocation、H2D / D2H / D2D、Kernel / Stream / Event 和设备操作错误处理。CUDA 资源应封装在扩展内部。

## 3. 所有权语义基线

| 操作 | 预期语义 |
|---|---|
| 复制 BufferHandle | 共享同一个 Storage，不复制数据 |
| 移动 BufferHandle | 转移引用 |
| 复制包含 BufferHandle 的 Message | 共享 Buffer 所有权，不触发 D2D |
| Dispatcher fan-out | 多订阅者引用同一 allocation |
| 队列丢弃 Message | 释放对应引用；资源在安全时回收 |
| 最后一个引用释放 | Storage 最终析构一次，可发生在任意线程 |
| 显式 CloneData / CopyTo | Backend 执行真实数据复制，成本明确 |
| CPU 访问 Device Buffer | 不允许直接解引用 |

## 4. 访问与可变性

建议 MVP 采用“只读共享 + 显式创建输出 Buffer”：
- Handle 复制默认只共享所有权。
- Device Buffer 默认按只读共享看待。
- 修改内容通过 Backend 明确写入操作。
- 若需原地写入，必须明确独占和设备访问完成条件。
- Message::Mut<BufferHandle>() 不表达数据写入，也不触发显存复制。

写入方案备选：
1. 唯一所有权后原地写：低开销，但引用计数不代表设备访问完成。
2. 始终分配新 Buffer：语义清晰，但分配成本较高。
3. 显式 Read / Write lease：表达力强，但复杂度高。

推荐先只读共享和显式输出分配；待确认。

## 5. Device identity（Open）

候选：
1. Core 用不透明字符串 / 整数标识 Backend 与 Device。
2. Core 用结构化 DeviceId（Backend 名称 + ordinal / UUID）。
3. identity 完全留在 Storage / Backend，Core Desc 只标记 Device memory。

评价维度：跨后端比较、物理设备稳定性、多 GPU、多进程、序列化和 ABI。建议第一版只保证同进程内资源归属，不承诺跨进程稳定身份。

## 6. Host allocation（Open）

需讨论普通 Host Buffer 由 Core 还是 CPU Backend 提供；Pinned Host 是否属于单独 MemoryKind；CUDA 扩展是否提供 pinned allocator。不能因为 H2D 需要 pinned memory，就让 Core 默认依赖 CUDA。

## 7. 错误与无效状态（Open）

需明确空句柄 Desc 行为、0 byte allocation、分配失败表达方式、析构失败策略和外部内存导入范围。建议 MVP 暂不支持外部导入内存。析构函数不得抛异常。

## 8. API 草图（仅供讨论）

```cpp
enum class MemoryKind {
    kHost,
    kDevice
};

struct BufferDesc {
    std::size_t sizeBytes = 0;
    MemoryKind memoryKind = MemoryKind::kHost;
    // Device identity representation: TBD.
};

class BufferStorage {
public:
    virtual ~BufferStorage() {}
    virtual const BufferDesc& Desc() const noexcept = 0;
};

class BufferHandle {
public:
    BufferHandle();
    explicit BufferHandle(std::shared_ptr<BufferStorage> storage);
    bool Valid() const noexcept;
    const BufferDesc& Desc() const;
private:
    std::shared_ptr<BufferStorage> m_storage;
};
```

需核对公开 API 是否允许暴露 shared_ptr、C++14 ABI、空句柄行为、Storage 可扩展性，以及 CUDA Context 在析构时如何保持有效。

## 9. 第一版明确不做

- Core 暴露 cudaStream_t / cudaEvent_t / cudaError_t 或 CUDA 头文件。
- Core 暴露可 CPU 解引用的 Device pointer。
- Message COW 隐式深拷贝 Device memory。
- 自动 Host ↔ Device 数据迁移。
- 外部显存导入、跨进程共享、IPC handle。
- 未经确认的通用异步 Buffer lease / Fence / Future API。

## 10. P0 必须回答

- [ ] BufferDesc 是否属于公开 Core API？
- [ ] Device identity 最小表达方式？
- [ ] BufferStorage 是公开继承接口还是 PIMPL / opaque handle？
- [ ] BufferHandle 是否允许直接使用 shared_ptr？
- [ ] 普通 Host Buffer 由 Core 还是 CPU Backend 提供？
- [ ] Device / Pinned Host 是否区分 MemoryKind？
- [ ] 空句柄、零字节和分配失败语义？
- [ ] 外部导入内存是否明确排除？
- [ ] 写入采用只读共享 + 新建输出 Buffer，还是其他机制？

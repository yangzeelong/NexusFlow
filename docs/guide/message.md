# Core Component: The `nexusflow::Message`

> Part of the [NexusFlow README](../../README.md).


The `nexusflow::Message` is the universal data wrapper that flows through the pipeline. It is designed to be both highly performant and explicit about when data is copied.

### Design Philosophy

1.  **Type-Erasure**: A `Message` can hold an object of **any data type**, allowing different modules to communicate seamlessly.
2.  **Cheap copies, shared payload**: Copying a `Message` copies a payload holder, not the payload. Broadcasting to several downstream modules stays a fast pointer operation, and every copy of that message sees the same payload object.
3.  **No hidden copies on mutation**: `Mut<T>()` / `MutPtr<T>()` write the payload the message currently holds. They do not detach, clone or otherwise protect other messages that share it. A separate payload object is produced only by an explicit `Clone()`.
4.  **Explicit cloning via an extension point**: `CloneAble<T>` decides how a payload type is cloned. Copy-constructible payloads are cloneable by default; payloads with special resource semantics (device buffers, external views) specialise it. `Message` does not guess whether internal resources should be copied.
5.  **Expressive accessors**: Instead of traditional getters, `Message` uses a `Borrow`/`Mut` naming convention inspired by Rust to make the developer's intent crystal clear.

### Concurrency

`Message` is safe to copy and to read from several threads, because the shared payload is kept alive by reference counting. It provides **no lock** and makes **no promise** about writing to one payload concurrently: reference counting being thread-safe does not make the payload itself thread-safe. Serialise writes to shared payloads yourself, or work on independent `Clone()`s.

### How to Use `Message`

#### Creating a Message
The recommended way is to use the `nexusflow::MakeMessage` factory function.
```cpp
#include "nexusflow/Message.hpp"

// Create a message containing a string
auto msg1 = nexusflow::MakeMessage(std::string("Hello, Pipeline!"));

// Create a message containing a vector, specifying its source
auto msg2 = nexusflow::MakeMessage(std::vector<int>{1, 2, 3}, "SensorModule");
```

#### Immutable Access (Borrowing)
Use "borrowing" for **read-only** access. This operation is always fast and **never** copies the payload.

*   **`Borrow<T>()`**: Returns a `const` reference. Throws `std::logic_error` on type mismatch.
*   **`BorrowPtr<T>()`**: Returns a `const` pointer. Returns `nullptr` on type mismatch (no-throw).

```cpp
// Safely check for type with BorrowPtr
if (const auto* content_ptr = msg1.BorrowPtr<std::string>()) {
    std::cout << "Content: " << *content_ptr << std::endl;
} else {
    std::cout << "Message does not contain a string." << std::endl;
}
```

#### Mutable Access (Mutating)
Use "mutating" for **read-write** access. This writes the payload held by the message; it does **not** copy it.

*   **`Mut<T>()`**: Returns a non-`const` reference. Throws `std::logic_error` on type mismatch.
*   **`MutPtr<T>()`**: Returns a non-`const` pointer. Returns `nullptr` on type mismatch (no-throw).

```cpp
// Safely get a mutable pointer
if (auto* vec_ptr = msg2.MutPtr<std::vector<int>>()) {
    vec_ptr->push_back(4); // Writes the payload this message holds
}
```

#### Explicit Clone
Call `Clone()` when you need a message with its own payload object. It produces a new payload through `CloneAble<T>`, copies `MessageMeta`, and leaves the original untouched.

```cpp
auto original = nexusflow::MakeMessage(std::vector<int>{10, 20, 30});
auto independent = original.Clone();       // New payload holder

independent.Mut<std::vector<int>>()[1] = 99;

std::cout << original.Borrow<std::vector<int>>()[1];    // -> 20
std::cout << independent.Borrow<std::vector<int>>()[1]; // -> 99
```

`IsCloneable()` reports whether the payload supports this; an empty message is never cloneable. Cloning a payload type that has no `CloneAble<T>` support throws `std::logic_error`.

### Sharing and Explicit Cloning in Action

```cpp
// 1. Create an original message (SharedCount: 1)
auto original_msg = nexusflow::MakeMessage(std::vector<int>{10, 20, 30});

// 2. Copy it: the payload holder is shared, not the payload (SharedCount becomes 2)
auto shared_copy = original_msg;

// 3. Mutating through either alias writes the same payload.
shared_copy.Mut<std::vector<int>>()[1] = 99;

std::cout << original_msg.Borrow<std::vector<int>>()[1]; // -> 99
std::cout << shared_copy.Borrow<std::vector<int>>()[1];  // -> 99

// 4. Clone first if the copies must diverge.
auto independent = original_msg.Clone();
independent.Mut<std::vector<int>>()[1] = 42;

std::cout << original_msg.Borrow<std::vector<int>>()[1]; // -> 99
std::cout << independent.Borrow<std::vector<int>>()[1];  // -> 42
```

### Extending `CloneAble<T>`

`CloneAble<T>` defaults to copy construction for copy-constructible payloads and to "not cloneable" otherwise. A payload with its own resource semantics specialises it explicitly, before the type is first used through `Message`:

```cpp
#include "nexusflow/Message.hpp"

struct DeviceBuffer { /* ... */ };

namespace nexusflow {
template <>
struct CloneAble<DeviceBuffer> {
    static DeviceBuffer Clone(const DeviceBuffer& src) { return src.CloneStorage(); }
};
} // namespace nexusflow
```

The accepted shape is exactly `static T Clone(const T&)`, returning `T` by value. A payload's own member `Clone()` is not treated as this protocol; use `IsCloneAble<T>` to check a specialisation at compile time. A payload that is not copy-constructible can still be held, copied and accessed through `Message` -- without a `CloneAble<T>` specialisation, only `Clone()` is unavailable, and it throws `std::logic_error`.

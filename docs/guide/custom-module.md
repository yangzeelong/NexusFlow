# How to Write a Custom Module

> Part of the [NexusFlow README](../../README.md).


Creating a new module is a simple two-step process:

#### 1. Inherit from `nexusflow::Module` and implement `Process`

```cpp
// modules/MultiplierModule.hpp
#include "nexusflow/Module.hpp"
#include "nexusflow/Message.hpp"

class MultiplierModule : public nexusflow::Module {
public:
    // Every module must have a constructor that accepts a name.
    explicit MultiplierModule(std::string name) : nexusflow::Module(std::move(name)) {}

    // Implement the core processing logic.
    void Process(nexusflow::Message& msg) override {
        // Use MutPtr for safe, mutable access.
        if (auto* data = msg.MutPtr<int>()) {
            // Multiply the received number by 2.
            *data *= 2;
            
            // Broadcast the modified message downstream.
            // The message is implicitly shared, no extra copy needed.
            Broadcast(msg);
        }
    }
};
```

#### 2. Register it in the module header

```cpp
// modules/MultiplierModule.hpp
#include "nexusflow/Module.hpp"
#include "nexusflow/ModuleFactory.hpp"

class MultiplierModule : public nexusflow::Module {
    // ...
};

// Runs when the header is included: registers "MultiplierModule" with the factory.
NEXUSFLOW_REGISTER_MODULE(MultiplierModule);
```
That's it! Any application that includes the header can now use `class: "MultiplierModule"` in its `graph.yaml` file.

#### 3. Sending rules: single output per `Process()` and `SendTo()`

Each `Process()` invocation may emit **zero or one** logical output via `Broadcast()` or
`SendTo()` (see [ADR-0004](../adr/0004-single-output-per-process.md)). Calling
`Broadcast()` or `SendTo()` more than once in the same invocation throws a contract error
and discards the staged output.

Use `SendTo(outputName, msg)` when routing to a single downstream port:

```cpp
const auto result = SendTo("alerts", msg);
if (result == nexusflow::SendResult::kUnknownPort) {
    // Typo or topology mismatch: checked synchronously even inside Process().
}
```

Inside `Process()`, actual queue delivery is staged until `Process()` returns, so
`SendTo()` returns `kUnknownPort` immediately for invalid port names, while queue
refusals (`kQueueFull`) or shutdown (`kClosed`) happen on commit and are reported through
`OnDropped()` and edge counters (see
[ADR-0014](../adr/0014-sendto-sync-port-check-deferred-queue-result.md)).

#### 4. Lifecycle hooks: `OnError` and `OnDropped`

Modules can observe processing failures and dropped outputs without polling:

- `OnError(const nexusflow::ModuleError& error)` — called on the same worker thread
  immediately after `Process()` throws. Calling `Broadcast()` / `SendTo()` from inside
  `OnError()` is a contract violation.
- `OnDropped(const nexusflow::DropInfo& info)` — **opt-in** (default off so the hot drop
  path pays no virtual call). Override `HasDropEvents() const override { return true; }`
  to receive batched drop notifications (`DropReason::kQueueFull`, `kQueueClosed`,
  `kJoinTimeout`, `kEvicted`). Calling `Broadcast()` / `SendTo()` from inside
  `OnDropped()` is also a contract violation.

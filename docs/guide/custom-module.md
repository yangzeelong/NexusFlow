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

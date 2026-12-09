#include <benchmark/benchmark.h>
#include <memory>
#include <vector>

// --- Assume these headers are available ---
#include <nexusflow/Message.hpp> // Our final, optimized Message

// --- Scenario 1: Inheritance-based approach ---
namespace inheritance {
struct MessageBase {
    virtual ~MessageBase() = default;
};
struct IntMessage : MessageBase {
    explicit IntMessage(int v) : value(v) {}
    int value;
};
struct DoubleMessage : MessageBase {
    explicit DoubleMessage(double v) : value(v) {}
    double value;
};
} // namespace inheritance

// --- Scenario 2: Type-erasure approach ---
namespace type_erasure {
using Message = nexusflow::Message;
} // namespace type_erasure

// ========================================================================
// Benchmark 1: Message Creation
// ========================================================================

static void BM_Inheritance_Create(benchmark::State& state) {
    for (auto _ : state) {
        // Repeatedly create a message on the heap.
        auto msg = std::make_shared<inheritance::IntMessage>(42);
        benchmark::DoNotOptimize(msg);
    }
}
BENCHMARK(BM_Inheritance_Create);

static void BM_TypeErasure_Create(benchmark::State& state) {
    for (auto _ : state) {
        // Create a message holding an int. Internally, this also heap-allocates.
        auto msg = type_erasure::Message(42);
        benchmark::DoNotOptimize(msg);
    }
}
BENCHMARK(BM_TypeErasure_Create);

// ========================================================================
// Benchmark 2: Message Broadcasting (Copying)
// ========================================================================

const int NUM_SUBSCRIBERS = 10;

static void BM_Inheritance_Broadcast(benchmark::State& state) {
    auto original_msg = std::make_shared<inheritance::IntMessage>(42);
    std::vector<std::shared_ptr<inheritance::MessageBase>> subscribers(NUM_SUBSCRIBERS);

    for (auto _ : state) {
        for (int i = 0; i < NUM_SUBSCRIBERS; ++i) {
            subscribers[i] = original_msg; // Copy shared_ptr
            benchmark::DoNotOptimize(subscribers[i]);
        }
        benchmark::ClobberMemory(); // Prevent compiler from optimizing away the loop
    }
}
BENCHMARK(BM_Inheritance_Broadcast);

static void BM_TypeErasure_Broadcast(benchmark::State& state) {
    auto original_msg = type_erasure::Message(42);
    std::vector<type_erasure::Message> subscribers(NUM_SUBSCRIBERS);

    for (auto _ : state) {
        for (int i = 0; i < NUM_SUBSCRIBERS; ++i) {
            subscribers[i] = original_msg; // Copy Message (which copies its internal shared_ptr)
            benchmark::DoNotOptimize(subscribers[i]);
        }
        benchmark::ClobberMemory();
    }
}
BENCHMARK(BM_TypeErasure_Broadcast);

// ========================================================================
// Benchmark 3: Message Processing (Data Access) - THE KEY DIFFERENCE
// ========================================================================

static void BM_Inheritance_Process(benchmark::State& state) {
    // Create a vector of different message types
    std::vector<std::shared_ptr<inheritance::MessageBase>> messages;
    messages.push_back(std::make_shared<inheritance::IntMessage>(1));
    messages.push_back(std::make_shared<inheritance::DoubleMessage>(2.0));

    long processed_sum = 0;
    for (auto _ : state) {
        for (const auto& msg_base : messages) {
            // The costly dynamic_cast chain
            if (auto int_msg = std::dynamic_pointer_cast<inheritance::IntMessage>(msg_base)) {
                processed_sum += int_msg->value;
            } else if (auto dbl_msg = std::dynamic_pointer_cast<inheritance::DoubleMessage>(msg_base)) {
                processed_sum += static_cast<long>(dbl_msg->value);
            }
        }
    }
    benchmark::DoNotOptimize(processed_sum);
}
BENCHMARK(BM_Inheritance_Process);

static void BM_TypeErasure_Process(benchmark::State& state) {
    // Create a vector of different message types
    std::vector<type_erasure::Message> messages;
    messages.emplace_back(1);
    messages.emplace_back(2.0);

    long processed_sum = 0;
    for (auto _ : state) {
        for (const auto& msg : messages) {
            // The fast, type-safe GetData<T>()
            if (auto* val = msg.BorrowPtr<int>()) {
                processed_sum += *val;
            } else if (auto* val = msg.BorrowPtr<double>()) {
                processed_sum += static_cast<long>(*val);
            }
        }
    }
    benchmark::DoNotOptimize(processed_sum);
}
BENCHMARK(BM_TypeErasure_Process);

// ========================================================================
// Benchmark 4: Copy / Borrow / Mut / Clone across payload sizes
//
// Pins the v2.0 Message contract: a plain copy and a mutable access share the
// payload holder, so neither touches the payload; only Clone() produces a new
// payload, and only Clone() cost should grow with payload size in both cases.
// The byte counters below catch a regression that silently copies on copy or
// mut, which timing alone could hide.
// ========================================================================

namespace {

// Payload with a byte-sized body, plus a copy counter so the benchmark can prove
// that copy / mut do not copy it.
struct SizedPayload {
    std::vector<unsigned char> bytes;
    long copies = 0;

    explicit SizedPayload(std::size_t size) : bytes(size, 0x5A) {}

    SizedPayload(const SizedPayload& other) : bytes(other.bytes), copies(other.copies + 1) {}
    // Declared so building a Message from a temporary moves instead of copying;
    // otherwise the holder would have to copy the payload and count a copy.
    SizedPayload(SizedPayload&& other) noexcept : bytes(std::move(other.bytes)), copies(other.copies) {}
    SizedPayload& operator=(const SizedPayload& other) {
        bytes = other.bytes;
        copies = other.copies + 1;
        return *this;
    }
};

} // namespace

static void BM_MessageCopy(benchmark::State& state) {
    const std::size_t payloadSize = static_cast<std::size_t>(state.range(0));
    const type_erasure::Message original = nexusflow::MakeMessage(SizedPayload(payloadSize));
    type_erasure::Message copy;

    for (auto _ : state) {
        copy = original;
        benchmark::DoNotOptimize(copy);
    }

    const auto* payload = original.BorrowPtr<SizedPayload>();
    if (payload == nullptr || payload->copies != 0) {
        state.SkipWithError("Message copy must not copy the payload");
    }
    state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_MessageCopy)->Arg(64)->Arg(1024)->Arg(1024 * 1024);

static void BM_MessageBorrow(benchmark::State& state) {
    const std::size_t payloadSize = static_cast<std::size_t>(state.range(0));
    const type_erasure::Message msg = nexusflow::MakeMessage(SizedPayload(payloadSize));

    for (auto _ : state) {
        const auto* payload = msg.BorrowPtr<SizedPayload>();
        benchmark::DoNotOptimize(payload);
    }
}
BENCHMARK(BM_MessageBorrow)->Arg(64)->Arg(1024)->Arg(1024 * 1024);

static void BM_MessageMut(benchmark::State& state) {
    const std::size_t payloadSize = static_cast<std::size_t>(state.range(0));
    type_erasure::Message msg = nexusflow::MakeMessage(SizedPayload(payloadSize));
    // A second alias makes the holder shared: the old COW implementation would
    // clone the payload here on every Mut, this one must not.
    const type_erasure::Message alias = msg;

    for (auto _ : state) {
        auto* payload = msg.MutPtr<SizedPayload>();
        benchmark::DoNotOptimize(payload);
    }

    // Inspect the payload msg actually holds *after* the loop. Under the old COW,
    // MutPtr replaced msg's holder with a fresh clone, so this object is the one
    // whose counter proves a copy happened; checking the alias instead would still
    // read the untouched original and the assertion would never fire.
    const auto* payload = msg.BorrowPtr<SizedPayload>();
    if (payload == nullptr || payload->copies != 0) {
        state.SkipWithError("Mut must not copy a shared payload");
    }
}
BENCHMARK(BM_MessageMut)->Arg(64)->Arg(1024)->Arg(1024 * 1024);

static void BM_MessageClone(benchmark::State& state) {
    const std::size_t payloadSize = static_cast<std::size_t>(state.range(0));
    const type_erasure::Message original = nexusflow::MakeMessage(SizedPayload(payloadSize));

    for (auto _ : state) {
        const type_erasure::Message clone = original.Clone();
        benchmark::DoNotOptimize(clone);
    }
    state.SetBytesProcessed(static_cast<long>(state.iterations() * state.range(0)));
}
BENCHMARK(BM_MessageClone)->Arg(64)->Arg(1024)->Arg(1024 * 1024);

// Clone through a CloneAble<T> specialisation, to compare the custom route with
// the default copy-construction route above.
namespace {

struct CustomClonedPayload {
    std::vector<unsigned char> bytes;

    explicit CustomClonedPayload(std::size_t size) : bytes(size, 0x5A) {}
};

} // namespace

namespace nexusflow {
template <>
struct CloneAble<CustomClonedPayload> {
    static CustomClonedPayload Clone(const CustomClonedPayload& src) {
        CustomClonedPayload out(0);
        out.bytes.assign(src.bytes.begin(), src.bytes.end());
        return out;
    }
};
} // namespace nexusflow

static void BM_MessageCloneCustom(benchmark::State& state) {
    const std::size_t payloadSize = static_cast<std::size_t>(state.range(0));
    const type_erasure::Message original = nexusflow::MakeMessage(CustomClonedPayload(payloadSize));

    for (auto _ : state) {
        const type_erasure::Message clone = original.Clone();
        benchmark::DoNotOptimize(clone);
    }
    state.SetBytesProcessed(static_cast<long>(state.iterations() * state.range(0)));
}
BENCHMARK(BM_MessageCloneCustom)->Arg(64)->Arg(1024)->Arg(1024 * 1024);

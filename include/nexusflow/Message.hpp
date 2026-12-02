#ifndef NEXUSFLOW_MESSAGE_HPP
#define NEXUSFLOW_MESSAGE_HPP

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <map>
#include <mutex>
#include <ostream>
#include <sstream>
#include <stdexcept> // for std::runtime_error
#include <string>
#include <type_traits>
#include <typeindex>
#include <typeinfo>
#include <vector>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#elif defined(__linux__)
#include <time.h>
#endif

namespace nexusflow {

/**
 * @brief The source name a message carries.
 *
 * Stored out of line (an immutable string behind a shared_ptr) so MessageMeta
 * stays 48 bytes and a Message fits in one 64-byte cache line. Every edge moves
 * a Message per hop, and a second cache line per message was measured at ~10% of
 * the empty-chain throughput. An empty name -- the common case, since the
 * framework never stamps one -- allocates nothing.
 *
 * The interface mirrors the std::string operations a source name needs (assign,
 * compare, stream, empty/size/c_str), so existing call sites keep working.
 */
class SourceName {
public:
    SourceName() = default;
    SourceName(const std::string& value) { Assign(value); }
    SourceName(const char* value) { Assign(value); }

    SourceName& operator=(const std::string& value) {
        Assign(value);
        return *this;
    }
    SourceName& operator=(std::string&& value) {
        if (value.empty()) {
            m_value.reset();
        } else {
            m_value = std::make_shared<const std::string>(std::move(value));
        }
        return *this;
    }
    SourceName& operator=(const char* value) {
        Assign(value);
        return *this;
    }

    const std::string& str() const {
        static const std::string kEmpty;
        return m_value ? *m_value : kEmpty;
    }
    const char* c_str() const { return str().c_str(); }
    bool empty() const { return !m_value || m_value->empty(); }
    std::size_t size() const { return str().size(); }

    /// Convenience for callers that want a std::string copy.
    operator std::string() const { return str(); }

    friend bool operator==(const SourceName& lhs, const SourceName& rhs) { return lhs.str() == rhs.str(); }
    friend bool operator!=(const SourceName& lhs, const SourceName& rhs) { return lhs.str() != rhs.str(); }
    friend bool operator==(const SourceName& lhs, const char* rhs) { return lhs.str() == rhs; }
    friend bool operator==(const char* lhs, const SourceName& rhs) { return lhs == rhs.str(); }
    friend bool operator!=(const SourceName& lhs, const char* rhs) { return lhs.str() != rhs; }
    friend bool operator!=(const char* lhs, const SourceName& rhs) { return lhs != rhs.str(); }
    friend bool operator==(const SourceName& lhs, const std::string& rhs) { return lhs.str() == rhs; }
    friend bool operator==(const std::string& lhs, const SourceName& rhs) { return lhs == rhs.str(); }

    friend std::ostream& operator<<(std::ostream& os, const SourceName& name) { return os << name.str(); }

private:
    void Assign(const std::string& value) {
        if (value.empty()) {
            m_value.reset();
        } else {
            m_value = std::make_shared<const std::string>(value);
        }
    }

    std::shared_ptr<const std::string> m_value;
};

struct MessageMeta {
    // Globally unique correlation id. It is allocated in per-thread blocks and
    // says nothing about creation order: do not use it to compare ages, and do
    // not infer a sequence from it. Ordering/replay would need a separate id.
    uint64_t messageId = 0;
    uint64_t timestamp = 0; // Wall-clock creation time, milliseconds since epoch
    SourceName sourceName;  // The name of the source of the message

    // Per-stage elapsed time, keyed by module name. The map is shared between
    // copies of one message and only deep-copied when a stage adds its own entry,
    // so broadcasting a message no longer clones the whole timing map.
    std::shared_ptr<std::map<std::string, double>> moduleTimingMs;

    // Read-only view of the accumulated per-stage timings (never null).
    const std::map<std::string, double>& GetModuleTimings() const {
        return moduleTimingMs ? *moduleTimingMs : EmptyModuleTimings();
    }

    // Mutable view: copies on write when other messages still share the map.
    std::map<std::string, double>& MutableModuleTimings() {
        if (!moduleTimingMs) {
            moduleTimingMs = std::make_shared<std::map<std::string, double>>();
        } else if (moduleTimingMs.use_count() > 1) {
            moduleTimingMs = std::make_shared<std::map<std::string, double>>(*moduleTimingMs);
        }
        return *moduleTimingMs;
    }

    void SetModuleTimingMs(const std::string& moduleName, double elapsedMs) {
        MutableModuleTimings()[moduleName] = elapsedMs;
    }

private:
    static const std::map<std::string, double>& EmptyModuleTimings() {
        static const std::map<std::string, double> empty;
        return empty;
    }
};

/**
 * @class Message
 * @brief A type-erased, shared message container with Copy-On-Write (COW) semantics.
 *
 * This class holds an object of any type. Copying a Message is a cheap operation,
 * as it only duplicates a shared_ptr. The underlying data is shared among all copies.
 *
 * When a mutable reference to the data is requested via `Mut<T>()`, the container
 * checks if the data is shared. If it is, a deep copy of the data is created
 * transparently, ensuring that modifications do not affect other Message instances
 * sharing the original data. This "Copy-On-Write" behavior makes it cheap to
 * broadcast into multi-threaded pipelines while keeping the copies independent.
 *
 * Thread-safety: once copied, distinct Message objects are independent, and the
 * shared_ptr control block keeps the payload alive across threads. The Message
 * wrapper itself is not synchronized: calling Mut<T>() or copying the same
 * Message object concurrently from several threads requires external locking,
 * because detach_if_shared() performs a non-atomic use_count() check.
 */
class Message {
public:
    Message() noexcept = default;

    /**
     * @brief Constructs a Message with the given data.
     * @tparam T The type of the data. Must be copyable or movable, and not a reference or pointer.
     * @param data The data to store in the Message, moved or copied.
     * @param sourceName The name of the source of the message.
     */
    template <typename T, typename DT = typename std::decay<T>::type,
              typename = std::enable_if_t<!std::is_same<DT, Message>::value &&
                                          (std::is_copy_constructible<DT>::value || std::is_move_constructible<DT>::value) &&
                                          (!std::is_reference<DT>::value && !std::is_pointer<DT>::value)>>
    explicit Message(T&& data, std::string sourceName = "") {
        static_assert(std::is_copy_constructible<DT>::value, "Type must be copy-constructible for COW semantics.");
        static_assert(!std::is_reference<DT>::value && !std::is_pointer<DT>::value, "Type must not be a reference or pointer");

        // Create a shared_ptr to a Model<DT> containing the data
        m_content = std::make_shared<Model<DT>>(std::forward<T>(data));

        m_metaData.messageId = GenerateMessageId();
        m_metaData.timestamp = GetCurrentTimestamp();
        m_metaData.sourceName = std::move(sourceName);
    }

    // --- Copy, Move, and Default Operations ---
    // Default operations are perfect for COW: copying is a cheap shared_ptr copy.
    Message(const Message& other) = default;
    Message& operator=(const Message& other) = default;
    Message(Message&& other) noexcept = default;
    Message& operator=(Message&& other) noexcept = default;
    ~Message() = default;

    /**
     * @brief Creates an explicit deep copy of the message.
     * @return A new Message instance with its own unique copy of the data and metadata.
     */
    Message Clone() const {
        if (!HasData()) return {};

        Message clone;
        // Perform a deep copy of the content
        clone.m_content = m_content->Clone();
        // Copy metadata
        clone.m_metaData = m_metaData;
        return clone;
    }

    // --- Accessors ---
    inline bool HasData() const { return m_content != nullptr; }

    template <typename T>
    inline bool HasType() const {
        return HasData() && std::type_index(typeid(T)) == m_content->getTypeIndex();
    }

    inline const MessageMeta& GetMetaData() const { return m_metaData; }

    inline MessageMeta& MetaData() { return m_metaData; }

    // --- Rust-style COW Accessors: Reference and Pointer Based ---

    // --- Reference-based (throwing) accessors ---

    template <typename T>
    const T& Borrow() const {
        if (!HasType<T>()) {
            throw std::runtime_error("Message type mismatch or empty. Requested: " + std::string(typeid(T).name()) +
                                     ", Actual: " + (m_content ? m_content->getTypeIndex().name() : "[null]"));
        }
        return static_cast<const Model<T>*>(m_content.get())->m_data;
    }

    template <typename T>
    T& Mut() {
        if (!HasType<T>()) {
            throw std::runtime_error("Message type mismatch or empty. Requested: " + std::string(typeid(T).name()) +
                                     ", Actual: " + (m_content ? m_content->getTypeIndex().name() : "[null]"));
        }
        detach_if_shared();
        return static_cast<Model<T>*>(m_content.get())->m_data;
    }

    // --- Pointer-based (non-throwing) accessors ---

    /**
     * @brief Borrows an immutable pointer to the contained data.
     * This is a read-only operation and will NOT trigger a copy.
     * @tparam T The expected type of the data.
     * @return A const pointer to the data, or `nullptr` if the message is empty or the type does not match.
     */
    template <typename T>
    const T* BorrowPtr() const {
        if (!HasType<T>()) {
            return nullptr;
        }
        return &static_cast<const Model<T>*>(m_content.get())->m_data;
    }

    /**
     * @brief Gets a mutable pointer to the contained data.
     * This is a write operation. If the data is shared, it will trigger a deep copy (COW).
     * @tparam T The expected type of the data.
     * @return A mutable pointer to the data, or `nullptr` if the message is empty or the type does not match.
     */
    template <typename T>
    T* MutPtr() {
        if (!HasType<T>()) {
            return nullptr;
        }
        // The core COW logic: detach (clone) the data if it's shared.
        detach_if_shared();
        return &static_cast<Model<T>*>(m_content.get())->m_data;
    }

    // ToString for debugging/logging
    std::string ToString() const {
        std::ostringstream oss;
        oss << "Message ID: " << m_metaData.messageId << ", Timestamp: " << m_metaData.timestamp
            << ", Source: " << m_metaData.sourceName;
        if (m_content) {
            oss << ", Type: " << m_content->getTypeIndex().name() << ", SharedCount: " << m_content.use_count();
        } else {
            oss << ", Type: [null]";
        }
        return oss.str();
    }

private:
    // --- Internal Type-Erasure Implementation ---
    struct Concept {
        virtual ~Concept() = default;
        virtual std::type_index getTypeIndex() const noexcept = 0;
        virtual std::shared_ptr<Concept> Clone() const = 0; // For deep copying
    };

    template <typename T>
    struct Model final : Concept {
        // T must be copy-constructible to support the Clone operation for COW.
        static_assert(std::is_copy_constructible<T>::value, "Type T must be copy-constructible for Message's COW feature.");

        explicit Model(T data) : m_data(std::move(data)) {}

        std::type_index getTypeIndex() const noexcept override { return std::type_index(typeid(T)); }

        // Clone creates a new shared_ptr holding a new Model with a copy of m_data.
        std::shared_ptr<Concept> Clone() const override {
            return std::make_shared<Model<T>>(m_data); // Deep copy of m_data
        }

        T m_data; // The actual data is stored here.
    };

    // --- COW Helper ---
    /**
     * @brief If the content is shared (use_count > 1), replaces it with a deep copy.
     * This is the "Copy-On-Write" part of the implementation.
     */
    void detach_if_shared() {
        if (m_content && m_content.use_count() > 1) {
            m_content = m_content->Clone();
        }
    }

    // --- Static Helpers ---
    static uint64_t GenerateMessageId() {
        // Hand out ids in blocks of 64 per thread: one relaxed fetch_add per
        // block instead of one per message. Ids stay unique; cross-thread
        // ordering was never guaranteed (the counter is relaxed).
        // Cost: ids are no longer monotonic across threads (still increasing
        // within one thread). Today a messageId is only the join grouping key
        // (Worker's messageCache[messageId][inputEdge]) and uniqueness is all
        // that is required; revisit if it is ever treated as "newer is larger".
        static constexpr uint64_t kIdBlock = 64;
        static std::atomic<uint64_t> counter{0};
        static thread_local uint64_t next = 0;
        static thread_local uint64_t end = 0;
        if (next == end) {
            next = counter.fetch_add(kIdBlock, std::memory_order_relaxed);
            end = next + kIdBlock;
        }
        return next++;
    }

    static uint64_t GetCurrentTimestamp() {
        // Read the clock per message. A previous per-thread cache refreshed every
        // 64 messages, which let a message created after an idle period (or at a
        // low frame rate) carry a stale creation time -- at 60 FPS the cache
        // spanned about one second. The coarse clocks below are cheap enough for
        // the hot path and still reflect wall time; their granularity is a few
        // milliseconds (Windows: the system time tick, about 15.6 ms).
#if defined(_WIN32)
        FILETIME fileTime;
        GetSystemTimeAsFileTime(&fileTime);
        ULARGE_INTEGER ticks;
        ticks.LowPart = fileTime.dwLowDateTime;
        ticks.HighPart = fileTime.dwHighDateTime;
        // 100 ns units since 1601-01-01; drop the 1970 epoch offset, then to ms.
        return static_cast<uint64_t>((ticks.QuadPart - 116444736000000000ULL) / 10000ULL);
#elif defined(__linux__)
        timespec now;
        clock_gettime(CLOCK_REALTIME_COARSE, &now);
        return static_cast<uint64_t>(now.tv_sec) * 1000ULL +
               static_cast<uint64_t>(now.tv_nsec) / 1000000ULL;
#else
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                         std::chrono::system_clock::now().time_since_epoch())
                                         .count());
#endif
    }

private:
    // The single shared_ptr that manages the lifetime and sharing of the internal Model object.
    std::shared_ptr<Concept> m_content;
    MessageMeta m_metaData;
};

// Factory function for convenient construction
template <typename T>
static Message MakeMessage(T&& value, std::string source = "") {
    return Message(std::forward<T>(value), std::move(source));
}

} // namespace nexusflow

#endif // NEXUSFLOW_MESSAGE_HPP

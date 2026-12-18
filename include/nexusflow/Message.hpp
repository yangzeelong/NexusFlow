#ifndef NEXUSFLOW_MESSAGE_HPP
#define NEXUSFLOW_MESSAGE_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <map>
#include <mutex>
#include <ostream>
#include <sstream>
#include <stdexcept> // for std::logic_error
#include <string>
#include <type_traits>
#include <typeindex>
#include <typeinfo>
#include <utility>
#include <vector>

namespace nexusflow {

/**
 * @brief The source name a message carries.
 *
 * Stored out of line (an immutable string behind a shared_ptr) so MessageMeta
 * stays 40 bytes and a Message fits in one 64-byte cache line. Every edge moves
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
    friend bool operator!=(const SourceName& lhs, const std::string& rhs) { return lhs.str() != rhs; }
    friend bool operator!=(const std::string& lhs, const SourceName& rhs) { return lhs != rhs.str(); }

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
    std::uint64_t messageId = 0;
    SourceName sourceName;  // The name of the source of the message

    // Per-stage elapsed time, keyed by module name. The map is shared between
    // copies of one message and only deep-copied when a stage adds its own entry,
    // so broadcasting a message no longer clones the whole timing map.
    std::shared_ptr<std::map<std::string, double>> messageTimingMs;

    // Read-only view of the accumulated per-stage timings (never null).
    const std::map<std::string, double>& GetMessageTimings() const {
        return messageTimingMs ? *messageTimingMs : EmptyMessageTimings();
    }

    // Mutable view: copies on write when other messages still share the map.
    std::map<std::string, double>& MutableMessageTimings() {
        if (!messageTimingMs) {
            messageTimingMs = std::make_shared<std::map<std::string, double>>();
        } else if (messageTimingMs.use_count() > 1) {
            messageTimingMs = std::make_shared<std::map<std::string, double>>(*messageTimingMs);
        }
        return *messageTimingMs;
    }

    void SetMessageTimingMs(const std::string& moduleName, double elapsedMs) {
        MutableMessageTimings()[moduleName] = elapsedMs;
    }

private:
    static const std::map<std::string, double>& EmptyMessageTimings() {
        static const std::map<std::string, double> empty;
        return empty;
    }
};

namespace detail {
// C++14 stand-in for std::void_t (C++17), used by the CloneAble detector below.
template <typename...>
struct MakeVoid {
    using type = void;
};

template <typename... Ts>
using VoidT = typename MakeVoid<Ts...>::type;
} // namespace detail

/**
 * @brief Extension point that decides how a payload type is explicitly cloned.
 *
 * `Message` never copies a payload on its own; a new payload object is only
 * produced when the caller asks for it with `Message::Clone()`. How that copy is
 * made belongs to the payload, and this is where a payload says so.
 *
 * Default policy, no declaration needed by the user:
 *  - copy-constructible payloads are cloneable, and Clone() is a copy construction;
 *  - payloads that are not copy-constructible are not cloneable.
 *
 * A payload with special resource semantics specialises the template explicitly:
 *
 * @code
 * template <>
 * struct CloneAble<GpuBuffer> {
 *     static GpuBuffer Clone(const GpuBuffer& src) { return src.CloneStorage(); }
 * };
 * @endcode
 *
 * The only accepted shape is `static T Clone(const T&)`, returning `T` by value;
 * see `IsCloneAble<T>`. A payload that happens to have its own `Clone()` member
 * is not treated as cloneable because of that. The specialisation must be visible
 * before the payload is first used through `Message`.
 */
template <typename T, typename Enable = void>
struct CloneAble {};

// Copy-constructible payloads are cloneable by default. Clone returns the source
// as an lvalue, so the return object is copy-initialised by the copy constructor:
// a payload whose move constructor is deleted therefore stays cloneable, and a
// copy-only payload can be cloned without ever being moved.
template <typename T>
struct CloneAble<T, typename std::enable_if<std::is_copy_constructible<T>::value>::type> {
    static T Clone(const T& src) { return src; }
};

/**
 * @brief Compile-time check that `CloneAble<T>` honours the clone protocol.
 *
 * True only when `CloneAble<T>::Clone` can be taken as exactly `T (*)(const T&)`:
 * a static function, taking `const T&`, returning `T` by value. A wrong return
 * type (`bool`, `T&`), a different parameter type, a non-static member, or only
 * overloads that do not match are all rejected. If several overloads exist, the
 * matching one is enough.
 *
 * This validates the interface shape only, never what a specialisation actually
 * copies.
 *
 * The check is a cast of the overload set to that exact function pointer type, so
 * when several overloads exist, the cast picks the one matching it; if none does,
 * substitution fails and the payload counts as not cloneable.
 */
template <typename T, typename = void>
struct IsCloneAble : std::false_type {};

template <typename T>
struct IsCloneAble<T, detail::VoidT<decltype(static_cast<T (*)(const T&)>(CloneAble<T>::Clone))>>
    : std::true_type {};

/**
 * @class Message
 * @brief A type-erased container for a payload, plus per-message metadata.
 *
 * The payload lives in a `std::shared_ptr`-held holder. Copying a Message copies
 * that pointer only: the payload is shared, never duplicated. `Borrow<T>()` /
 * `BorrowPtr<T>()` read it, `Mut<T>()` / `MutPtr<T>()` write it, and mutating
 * through one Message is visible through every Message that shares the holder.
 * That is a deliberate consequence of sharing, not a hidden copy.
 *
 * A separate payload object is produced only by `Message::Clone()`, which goes
 * through `CloneAble<T>`; payloads that are not cloneable throw
 * `std::logic_error`. Whether the clone copies internal resources is the
 * payload's business, so Clone is not an unconditional deep copy.
 *
 * Thread-safety: the shared_ptr control block keeps the payload alive across
 * threads, and distinct Message objects may be read concurrently. Message adds no
 * lock and makes no promise about concurrent access to one Message object or
 * about concurrent writes to a shared payload; that needs external
 * synchronisation. Reference counting being thread-safe does not make the
 * payload thread-safe.
 */
class Message {
public:
    Message() noexcept = default;

    /**
     * @brief Constructs a Message with the given data.
     * @tparam T The type of the data. Must be movable or copyable, and not a reference or pointer.
     * @param data The data to store in the Message, moved or copied.
     * @param sourceName The name of the source of the message.
     */
    template <typename T, typename DT = typename std::decay<T>::type,
              typename = std::enable_if_t<!std::is_same<DT, Message>::value &&
                                          (std::is_copy_constructible<DT>::value || std::is_move_constructible<DT>::value) &&
                                          (!std::is_reference<DT>::value && !std::is_pointer<DT>::value)>>
    explicit Message(T&& data, std::string sourceName = "") {
        static_assert(!std::is_reference<DT>::value && !std::is_pointer<DT>::value, "Type must not be a reference or pointer");

        // Create a shared_ptr to a Model<DT> containing the data
        m_content = std::make_shared<Model<DT>>(std::forward<T>(data));

        m_metaData.messageId = GenerateMessageId();
        m_metaData.sourceName = std::move(sourceName);
    }

    // --- Copy, Move, and Default Operations ---
    // Copying only copies the holder pointer: the payload stays shared.
    Message(const Message& other) = default;
    Message& operator=(const Message& other) = default;
    Message(Message&& other) noexcept = default;
    Message& operator=(Message&& other) noexcept = default;
    ~Message() = default;

    /**
     * @brief Reports whether the payload can be cloned by Clone().
     *
     * False for an empty Message and for a payload whose type is not cloneable
     * (see CloneAble<T>).
     */
    bool IsCloneable() const { return HasData() && m_content->IsCloneable(); }

    /**
     * @brief Clones the message into a new holder, using CloneAble<T> for the payload.
     * @return A new Message owning a separately obtained payload, with the metadata
     *         copied as usual. An empty Message yields an empty Message.
     * @throws std::logic_error if the payload type is not cloneable.
     *
     * The payload is produced by CloneAble<T>::Clone; whether internal resources
     * are copied or shared is decided there, so this is not an unconditional deep
     * copy.
     */
    Message Clone() const {
        if (!HasData()) return {};

        Message clone;
        clone.m_content = m_content->Clone();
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

    // --- Accessors: reference and pointer based ---

    // --- Reference-based (throwing) accessors ---

    /**
     * @brief Reads the payload as T.
     *
     * Contract: the caller must know the payload type -- asking the wrong type,
     * or reading an empty Message, is a programmer error rather than a runtime
     * condition, so it throws std::logic_error like every other contract
     * violation in the framework (Message::Clone() on a non-cloneable payload,
     * Module's one-output-per-Process() rule).
     * @throws std::logic_error if the Message is empty or holds another type.
     */
    template <typename T>
    const T& Borrow() const {
        if (!HasType<T>()) {
            throw std::logic_error("Message type mismatch or empty. Requested: " + std::string(typeid(T).name()) +
                                   ", Actual: " + (m_content ? m_content->getTypeIndex().name() : "[null]"));
        }
        return static_cast<const Model<T>*>(m_content.get())->m_data;
    }

    /**
     * @brief Gets a mutable reference to the payload.
     *
     * Writes the payload held by this Message. No detach happens: if other
     * Messages share the holder, they see this change too.
     *
     * Contract: same as Borrow() -- the payload type is the caller's
     * responsibility, so a mismatch is a std::logic_error and not a runtime
     * error.
     * @throws std::logic_error if the Message is empty or holds another type.
     */
    template <typename T>
    T& Mut() {
        if (!HasType<T>()) {
            throw std::logic_error("Message type mismatch or empty. Requested: " + std::string(typeid(T).name()) +
                                   ", Actual: " + (m_content ? m_content->getTypeIndex().name() : "[null]"));
        }
        return static_cast<Model<T>*>(m_content.get())->m_data;
    }

    // --- Pointer-based (non-throwing) accessors ---

    /**
     * @brief Borrows an immutable pointer to the contained data.
     * This is a read-only operation and never produces a copy.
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
     *
     * Writes the shared payload; no detach or copy happens. Use Message::Clone()
     * first if an independent payload is wanted.
     * @tparam T The expected type of the data.
     * @return A mutable pointer to the data, or `nullptr` if the message is empty or the type does not match.
     */
    template <typename T>
    T* MutPtr() {
        if (!HasType<T>()) {
            return nullptr;
        }
        return &static_cast<Model<T>*>(m_content.get())->m_data;
    }

    // ToString for debugging/logging
    std::string ToString() const {
        std::ostringstream oss;
        oss << "Message ID: " << m_metaData.messageId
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
        virtual bool IsCloneable() const noexcept = 0;
        virtual std::shared_ptr<Concept> Clone() const = 0;
    };

    template <typename T>
    struct Model final : Concept {
        // A payload only has to arrive somehow: copy-only types (move ctor
        // explicitly deleted) can be held, copied and accessed just like move-only
        // ones. The two constructors below are selected per availability rather
        // than taking T by value, which would force a move for every payload.
        static_assert(std::is_copy_constructible<T>::value || std::is_move_constructible<T>::value,
                      "Type T must be copy- or move-constructible to be held by a Message.");

        explicit Model(const T& data) : m_data(data) {}

        template <typename U = T, typename = std::enable_if_t<std::is_move_constructible<U>::value>>
        explicit Model(T&& data) : m_data(std::move(data)) {}

        std::type_index getTypeIndex() const noexcept override { return std::type_index(typeid(T)); }

        bool IsCloneable() const noexcept override { return IsCloneAble<T>::value; }

        // Dispatch on IsCloneAble<T> so that a payload which cannot be cloned never
        // requires CloneAble<T>::Clone to exist: holding, copying and accessing such
        // a payload must not fail to compile. Only CloneImpl(true_type) names it.
        std::shared_ptr<Concept> Clone() const override {
            return CloneImpl(std::integral_constant<bool, IsCloneAble<T>::value>());
        }

        T m_data; // The actual data is stored here.

    private:
        std::shared_ptr<Concept> CloneImpl(std::true_type) const {
            return std::make_shared<Model<T>>(CloneAble<T>::Clone(m_data));
        }

        std::shared_ptr<Concept> CloneImpl(std::false_type) const {
            throw std::logic_error("Message::Clone(): payload type is not cloneable (no CloneAble<T> "
                                   "specialisation with 'static T Clone(const T&)'): " +
                                   std::string(typeid(T).name()));
        }
    };

    // --- Static Helpers ---
    static std::uint64_t GenerateMessageId() {
        // Hand out ids in blocks of 64 per thread: one relaxed fetch_add per
        // block instead of one per message. Ids stay unique; cross-thread
        // ordering was never guaranteed (the counter is relaxed).
        // Cost: ids are no longer monotonic across threads (still increasing
        // within one thread). Today a messageId is only the join grouping key
        // (ModuleExecutor::RunJoin()'s groups[messageId][inputEdge]) and uniqueness is all
        // that is required; revisit if it is ever treated as "newer is larger".
        static constexpr std::uint64_t kIdBlock = 64;
        static std::atomic<std::uint64_t> counter{0};
        static thread_local std::uint64_t next = 0;
        static thread_local std::uint64_t end = 0;
        if (next == end) {
            next = counter.fetch_add(kIdBlock, std::memory_order_relaxed);
            end = next + kIdBlock;
        }
        return next++;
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

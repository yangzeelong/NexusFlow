// Compile-time contract of the CloneAble<T> / IsCloneAble<T> extension point.
//
// The negative cases must be detectable at compile time without breaking this
// translation unit's build: each one is checked with a type-level assertion on
// IsCloneAble<T>, not by an intentional compile error. That keeps the normal
// test target buildable while still failing if the detector ever loosens.
#include <nexusflow/Message.hpp>

#include <gtest/gtest.h>

#include <string>
#include <type_traits>

using namespace nexusflow;

namespace {

// --- Payload types exercising the accepted and rejected specialisation shapes ---

struct PlainValue {
    int value = 0;
};

// The accepted shape, declared explicitly.
struct CustomClonePayload {
    int value = 0;
};
} // namespace

namespace nexusflow {
template <>
struct CloneAble<CustomClonePayload> {
    static CustomClonePayload Clone(const CustomClonePayload& src) {
        CustomClonePayload out;
        out.value = src.value + 1; // distinguishable from the default copy
        return out;
    }
};
} // namespace nexusflow

namespace {

struct BoolReturnPayload {
    int value = 0;
};
struct RefReturnPayload {
    int value = 0;
};
struct WrongParamPayload {
    int value = 0;
};
struct NonStaticClonePayload {
    int value = 0;
};
struct OverloadedWithMatchPayload {
    int value = 0;
};
struct OverloadedWithoutMatchPayload {
    int value = 0;
};
struct MemberCloneOnlyPayload {
    int value = 0;

    // A payload's own member Clone() is NOT the NexusFlow clone protocol.
    MemberCloneOnlyPayload Clone() const { return *this; }
};
struct MoveOnlyNoClonePayload {
    MoveOnlyNoClonePayload() = default;
    MoveOnlyNoClonePayload(const MoveOnlyNoClonePayload&) = delete;
    MoveOnlyNoClonePayload& operator=(const MoveOnlyNoClonePayload&) = delete;
    MoveOnlyNoClonePayload(MoveOnlyNoClonePayload&&) noexcept = default;
    MoveOnlyNoClonePayload& operator=(MoveOnlyNoClonePayload&&) noexcept = default;
};

// Copy-only: the move constructor is explicitly deleted. The public Message
// constructor accepts it (copy-constructible), and holding / copying / accessing
// it must work. It is cloneable too: the default policy copy-initialises the
// returned object from an lvalue, so no move constructor is needed.
struct CopyOnlyPayload {
    int value = 0;

    CopyOnlyPayload() = default;
    explicit CopyOnlyPayload(int v) : value(v) {}
    CopyOnlyPayload(const CopyOnlyPayload& other) : value(other.value) {}
    CopyOnlyPayload& operator=(const CopyOnlyPayload& other) {
        value = other.value;
        return *this;
    }
    CopyOnlyPayload(CopyOnlyPayload&&) = delete;
    CopyOnlyPayload& operator=(CopyOnlyPayload&&) = delete;
};

} // namespace

// --- Rejected shapes ---

namespace nexusflow {
template <>
struct CloneAble<BoolReturnPayload> {
    static bool Clone(const BoolReturnPayload&) { return true; }
};

template <>
struct CloneAble<RefReturnPayload> {
    static RefReturnPayload& Clone(RefReturnPayload& src) { return src; }
};

template <>
struct CloneAble<WrongParamPayload> {
    static WrongParamPayload Clone(WrongParamPayload src) { return src; }
};

template <>
struct CloneAble<NonStaticClonePayload> {
    NonStaticClonePayload Clone(const NonStaticClonePayload& src) const { return src; }
};

// --- Overloads: only a matching overload makes the type cloneable ---

template <>
struct CloneAble<OverloadedWithMatchPayload> {
    static OverloadedWithMatchPayload Clone(const OverloadedWithMatchPayload& src) {
        OverloadedWithMatchPayload out;
        out.value = src.value;
        return out;
    }
    static OverloadedWithMatchPayload Clone(int) { return OverloadedWithMatchPayload(); }
};

template <>
struct CloneAble<OverloadedWithoutMatchPayload> {
    static OverloadedWithoutMatchPayload Clone(OverloadedWithoutMatchPayload& src) { return src; }
    static OverloadedWithoutMatchPayload Clone(int) { return OverloadedWithoutMatchPayload(); }
};
} // namespace nexusflow

// ============================================================================
// §7.3 Positive and negative compile-time cases
// ============================================================================

TEST(MessageCloneableTest, DefaultPolicyFollowsCopyConstructibility) {
    // Copy-constructible without any declaration: cloneable via copy construction.
    EXPECT_TRUE(IsCloneAble<PlainValue>::value);
    EXPECT_TRUE(IsCloneAble<int>::value);
    EXPECT_TRUE(IsCloneAble<std::string>::value);

    // Not copy-constructible and no specialisation: not cloneable.
    EXPECT_FALSE(IsCloneAble<MoveOnlyNoClonePayload>::value);

    // Copy-only (move constructor deleted) still counts as copy-constructible:
    // the default policy copies from an lvalue and never needs a move.
    EXPECT_TRUE(IsCloneAble<CopyOnlyPayload>::value);
}

TEST(MessageCloneableTest, ExactSignatureIsAccepted) {
    EXPECT_TRUE(IsCloneAble<CustomClonePayload>::value);

    // The detector agrees with the declared signature, independent of any Message.
    using ExpectedFn = CustomClonePayload (*)(const CustomClonePayload&);
    ExpectedFn fn = static_cast<ExpectedFn>(&CloneAble<CustomClonePayload>::Clone);
    CustomClonePayload src;
    src.value = 4;
    EXPECT_EQ(fn(src).value, 5);
}

TEST(MessageCloneableTest, WrongReturnTypeIsRejected) {
    EXPECT_FALSE(IsCloneAble<BoolReturnPayload>::value);
}

TEST(MessageCloneableTest, ReferenceReturnIsRejected) {
    EXPECT_FALSE(IsCloneAble<RefReturnPayload>::value);
}

TEST(MessageCloneableTest, WrongParameterTypeIsRejected) {
    EXPECT_FALSE(IsCloneAble<WrongParamPayload>::value);
}

TEST(MessageCloneableTest, NonStaticMemberIsRejected) {
    EXPECT_FALSE(IsCloneAble<NonStaticClonePayload>::value);
}

TEST(MessageCloneableTest, OverloadsAreAcceptedOnlyWhenOneMatches) {
    EXPECT_TRUE(IsCloneAble<OverloadedWithMatchPayload>::value);
    EXPECT_FALSE(IsCloneAble<OverloadedWithoutMatchPayload>::value);
}

TEST(MessageCloneableTest, PayloadMemberCloneDoesNotMakeItCloneable) {
    // MemberCloneOnlyPayload has its own Clone() member and no specialisation.
    // It is copy-constructible, so the default copy policy applies and it is
    // cloneable *by default policy*; what matters is that the member Clone() is
    // never consulted. A move-only payload with a member Clone() must stay
    // non-cloneable.
    struct MoveOnlyWithMemberClone {
        MoveOnlyWithMemberClone() = default;
        MoveOnlyWithMemberClone(const MoveOnlyWithMemberClone&) = delete;
        MoveOnlyWithMemberClone& operator=(const MoveOnlyWithMemberClone&) = delete;
        MoveOnlyWithMemberClone(MoveOnlyWithMemberClone&&) noexcept = default;
        MoveOnlyWithMemberClone& operator=(MoveOnlyWithMemberClone&&) noexcept = default;
        MoveOnlyWithMemberClone Clone() const { return MoveOnlyWithMemberClone(); }
    };

    EXPECT_FALSE(IsCloneAble<MoveOnlyWithMemberClone>::value)
        << "a payload's own Clone() member must not be taken as the clone protocol";

    // The copy-constructible case is cloneable for the ordinary reason, and its
    // member Clone() still is not what CloneAble dispatches to.
    EXPECT_TRUE(IsCloneAble<MemberCloneOnlyPayload>::value);
}

// ============================================================================
// §7.4 move-only payloads: holding and copying must not instantiate a clone
// ============================================================================

TEST(MessageCloneableTest, MoveOnlyPayloadCanBeHeldAndCopiedWithoutCloning) {
    Message msg = MakeMessage(MoveOnlyNoClonePayload());
    ASSERT_TRUE(msg.HasData());

    Message copy = msg; // Requires no payload copy and no CloneAble instantiation.
    EXPECT_TRUE(copy.HasData());
    EXPECT_EQ(copy.BorrowPtr<MoveOnlyNoClonePayload>(), msg.BorrowPtr<MoveOnlyNoClonePayload>());
    EXPECT_FALSE(msg.IsCloneable());
}

// ============================================================================
// Copy-only payloads: accepted by the public constructor and cloneable by default
// ============================================================================

TEST(MessageCloneableTest, CopyOnlyPayloadCanBeHeldCopiedAndAccessed) {
    // The move constructor is deleted, so taking the payload by value would not
    // compile and moving into the holder must be avoided.
    Message msg = MakeMessage(CopyOnlyPayload(7));
    ASSERT_TRUE(msg.HasData());
    EXPECT_EQ(msg.Borrow<CopyOnlyPayload>().value, 7);

    Message copy = msg; // Shares the holder; needs no payload construction at all.
    EXPECT_EQ(copy.BorrowPtr<CopyOnlyPayload>(), msg.BorrowPtr<CopyOnlyPayload>());

    copy.Mut<CopyOnlyPayload>().value = 9;
    EXPECT_EQ(msg.Borrow<CopyOnlyPayload>().value, 9);
}

TEST(MessageCloneableTest, CopyOnlyPayloadIsCloneableByDefault) {
    // The default policy returns the source as an lvalue, so the return object is
    // copy-initialised and no move constructor is needed. A copy-only payload is
    // therefore cloneable, matching the ADR: copy-constructible types clone by
    // copy construction.
    EXPECT_TRUE(IsCloneAble<CopyOnlyPayload>::value);

    Message original = MakeMessage(CopyOnlyPayload(3));
    ASSERT_TRUE(original.IsCloneable());

    Message clone = original.Clone();
    ASSERT_TRUE(clone.HasData());
    EXPECT_NE(clone.BorrowPtr<CopyOnlyPayload>(), original.BorrowPtr<CopyOnlyPayload>());
    EXPECT_EQ(clone.Borrow<CopyOnlyPayload>().value, 3);

    // The clone owns its own payload, the original is untouched.
    clone.Mut<CopyOnlyPayload>().value = 5;
    EXPECT_EQ(original.Borrow<CopyOnlyPayload>().value, 3);
    EXPECT_EQ(clone.Borrow<CopyOnlyPayload>().value, 5);
}


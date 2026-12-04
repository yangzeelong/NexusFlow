#include <nexusflow/common/SpscQueue.hpp>

#include <gtest/gtest.h>

#include <cstdint>

namespace nexusflow {

/// Test-only window into the queue's private hot fields and cache-line size.
struct SpscQueueLayoutProbe
{
    template <typename Q>
    static const void* Tail(const Q& queue) { return &queue.m_tail; }
    template <typename Q>
    static const void* Head(const Q& queue) { return &queue.m_head; }
    template <typename Q>
    static const void* CachedTail(const Q& queue) { return &queue.m_cachedTail; }
    template <typename Q>
    static std::size_t CacheLineSize() { return Q::kCacheLineSize; }
};

}    // namespace nexusflow

namespace {

using namespace nexusflow;

TEST(SpscQueueLayoutTest, ProducerAndConsumerHotFieldsUseDifferentCacheLines) {
    SpscQueue<int> queue(4);
    const std::size_t cacheLine = SpscQueueLayoutProbe::CacheLineSize<SpscQueue<int>>();
    const auto lineOf = [cacheLine](const void* address) {
        return reinterpret_cast<std::uintptr_t>(address) / cacheLine;
    };

    // The producer's tail and the consumer's cachedTail must not share a line;
    // the same holds for the consumer's head and the producer's tail. Adjacent
    // fields within one side are not asserted to share a line because the queue
    // object itself is not required to be cache-line aligned.
    EXPECT_NE(lineOf(SpscQueueLayoutProbe::Tail(queue)),
              lineOf(SpscQueueLayoutProbe::CachedTail(queue)));
    EXPECT_NE(lineOf(SpscQueueLayoutProbe::Head(queue)),
              lineOf(SpscQueueLayoutProbe::Tail(queue)));
}

}    // namespace

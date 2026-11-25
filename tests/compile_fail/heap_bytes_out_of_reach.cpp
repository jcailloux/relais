// Under a standard library other than libstdc++, a block whose address relais
// does not see weighs the most room its class may take: a block that may
// outgrow the classes relais reads, or be taken by the aligned operator new,
// must not compile; nor a deque, whose map keeps the size it grew to. The
// definition picks the container.
#include "../fixtures/OtherStandardLibrary.h"

#include <jcailloux/relais/HeapBytes.h>

#if defined(BIT_WORDS)
using Held = std::vector<bool>;                     // words of any count
#elif defined(LARGE_NODES)
using Held = std::map<int, std::array<char, 20'000>>;
#elif defined(ALIGNED_NODES)
struct alignas(32) Wide {
    char bytes[32];
    bool operator<(const Wide&) const { return false; }
};
using Held = std::set<Wide>;
#elif defined(ALIGNED_LIST_NODES)
struct alignas(32) Wide {
    char bytes[32];
};
using Held = std::list<Wide>;
#elif defined(DEQUE_BLOCKS)
using Held = std::deque<int>;
#endif

size_t count(const Held& held) {
    return jcailloux::relais::detail::heapBytes(held);
}

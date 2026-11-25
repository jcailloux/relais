// A container whose allocator is not std::allocator must not compile:
// heapBytes reads each block's room from malloc, and such an allocator may hand
// out blocks malloc never made (here, slices of a std::pmr memory resource).
// Each family of containers has its own rule: the definition picks one.
#include <deque>
#include <list>
#include <memory_resource>
#include <set>
#include <string>
#include <unordered_set>
#include <vector>

#include <jcailloux/relais/HeapBytes.h>

#if defined(PMR_STRING)
using Held = std::pmr::string;
#elif defined(PMR_VECTOR)
using Held = std::pmr::vector<int>;
#elif defined(PMR_TREE)
using Held = std::pmr::set<int>;
#elif defined(PMR_HASH)
using Held = std::pmr::unordered_set<int>;
#elif defined(PMR_LIST)
using Held = std::pmr::list<int>;
#elif defined(PMR_DEQUE)
using Held = std::pmr::deque<int>;
#endif

size_t count(const Held& held) {
    return jcailloux::relais::detail::heapBytes(held);
}

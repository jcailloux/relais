// A hash container whose bucket array heapBytes cannot find must not compile:
// weighing the array without reading its block could miss room the allocator
// gave it. A hasher that holds state comes before the array in libstdc++'s
// table.
#include <cstdint>
#include <functional>
#include <unordered_map>

#include <jcailloux/relais/HeapBytes.h>

struct SeededHash {
    uint64_t seed = 0;
    size_t operator()(int64_t k) const { return std::hash<int64_t>{}(k) ^ seed; }
};

struct Holder {
    std::unordered_map<int64_t, int64_t, SeededHash> values;
};

size_t count(const Holder& h) {
    return jcailloux::relais::detail::heapBytes(h);
}

// Under libstdc++'s debug mode, a container whose blocks it hides must not
// compile: its iterators wrap the ones that hold a node's or a word's address,
// and its hash table's own bookkeeping comes before the bucket array's
// address. The definition picks the container.
#define _GLIBCXX_DEBUG 1

#include <map>
#include <unordered_map>
#include <vector>

#include <jcailloux/relais/HeapBytes.h>

#if defined(TREE_NODES)
using Held = std::map<int, int>;
#elif defined(HASH_NODES)
using Held = std::unordered_map<int, int>;
#elif defined(BIT_WORDS)
using Held = std::vector<bool>;
#endif

size_t count(const Held& held) {
    return jcailloux::relais::detail::heapBytes(held);
}

// Under libstdc++'s debug mode, a container whose blocks it hides must not
// compile: its iterators wrap the ones that hold a node's, a word's or a
// buffer's address, and its hash table's and deque's own bookkeeping comes
// before the bucket array's and the map's addresses. The definition picks the
// container; READABLE, the containers whose blocks it leaves in reach, and
// RULE, a HeapBytes specialization for one it hides, which must compile.
#define _GLIBCXX_DEBUG 1

#include <deque>
#include <list>
#include <map>
#include <string>
#include <unordered_map>
#include <vector>

#include <jcailloux/relais/HeapBytes.h>

#if defined(TREE_NODES)
using Held = std::map<int, int>;
#elif defined(HASH_NODES)
using Held = std::unordered_map<int, int>;
#elif defined(BIT_WORDS)
using Held = std::vector<bool>;
#elif defined(LIST_NODES)
using Held = std::list<int>;
#elif defined(DEQUE_BLOCKS)
using Held = std::deque<int>;
#elif defined(READABLE)
using Held = std::pair<std::string, std::vector<std::string>>;
#elif defined(RULE)
using Held = std::map<int, int>;

template<>
struct jcailloux::relais::HeapBytes<Held> {
    size_t operator()(const Held& m, BlockWeigher& w) const { return m.size() * w.unread<48>(); }
};
#endif

size_t count(const Held& held) {
    return jcailloux::relais::detail::heapBytes(held);
}

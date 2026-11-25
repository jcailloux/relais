// A HeapBytes specialization relais cannot call as it calls one (const, with
// the value and a BlockWeigher) must not compile, rather than be passed over
// for glaze's reflection of the struct.
#include <cstddef>
#include <string>

#include <jcailloux/relais/HeapBytes.h>

struct Tagged {
    std::string tag;
};

template<>
struct jcailloux::relais::HeapBytes<Tagged> {
    size_t operator()(const Tagged& t, BlockWeigher& w) { return w(t.tag); }  // not const
};

size_t count(const Tagged& tagged) {
    return jcailloux::relais::detail::heapBytes(tagged);
}

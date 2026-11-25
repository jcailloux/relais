// Under libstdc++'s old ABI, a std::string must not compile: its characters,
// shared and copied on write, lie past a header inside their block, or in a
// static empty string, while relais reads a block's room at its start. RULE:
// a HeapBytes specialization for it, which must compile.
#define _GLIBCXX_USE_CXX11_ABI 0

#include <cstddef>
#include <string>

#include <jcailloux/relais/HeapBytes.h>

#if defined(RULE)
template<>
struct jcailloux::relais::HeapBytes<std::string> {
    size_t operator()(const std::string& s, BlockWeigher&) const { return s.capacity(); }
};
#endif

size_t count(const std::string& held) {
    return jcailloux::relais::detail::heapBytes(held);
}

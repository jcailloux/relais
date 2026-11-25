// A HeapBytes specialization for a type relais weighs itself must not
// compile: two rules for one type could disagree. Each family has its own
// case: the definition picks one.
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include <jcailloux/relais/HeapBytes.h>

#if defined(STRING)
using Held = std::string;
#elif defined(WRAPPER)
using Held = std::optional<std::string>;
#elif defined(FREES_NOTHING)
struct Held {
    int64_t id = 0;
    double score = 0;
};
#endif

template<>
struct jcailloux::relais::HeapBytes<Held> {
    size_t operator()(const Held&, BlockWeigher&) const { return 0; }
};

size_t count(const Held& held) {
    return jcailloux::relais::detail::heapBytes(held);
}

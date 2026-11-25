// A block out of reach over 16 KiB must not compile: relais bounds the room a
// block may take only within the classes it reads, up to 16 KiB.
#include <cstddef>

#include <jcailloux/relais/HeapBytes.h>

/// Another library's type, whose block of 16 KiB and one byte is out of reach.
class Opaque {
public:
    ~Opaque() {}
};

template<>
struct jcailloux::relais::HeapBytes<Opaque> {
    size_t operator()(const Opaque&, BlockWeigher& w) const {
        return w.unread<16 * 1024 + 1>();
    }
};

size_t count(const Opaque& opaque) {
    return jcailloux::relais::detail::heapBytes(opaque);
}

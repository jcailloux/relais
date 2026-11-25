// A member whose type no heapBytes rule covers must not compile: counting it
// as 0 would let the entry pass for lighter than it is.
#include <cstddef>

#include <jcailloux/relais/HeapBytes.h>

/// A container of another library: relais does not know which blocks it holds.
class RingBuffer {
public:
    RingBuffer() : slots_(new int[16]) {}
    ~RingBuffer() { delete[] slots_; }
    RingBuffer(const RingBuffer&) = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;

private:
    int* slots_;
};

struct Holder {
    RingBuffer values;
};

size_t count(const Holder& h) {
    return jcailloux::relais::detail::heapBytes(h);
}

#ifndef JCX_RELAIS_CACHE_TAGGED_ENTRY_H
#define JCX_RELAIS_CACHE_TAGGED_ENTRY_H

#include <atomic>
#include <cstdint>
#include <type_traits>

namespace jcailloux::relais::cache::detail {

// =============================================================================
// GhostBlock — what a ghost keeps of a key the L1 holds no entry for
// =============================================================================
//
// A ghost counts the reads of a key the L1 does not hold, for its admission:
// a value read again is admitted with the count of its ghost, and a ghost
// decays as an entry does, until it reaches 0 and goes. The count changes in
// the block, never in the table: a miss raises it with one fetch_add, a sweep
// decays it in place, while readers of the bucket's other keys read on.
//
// 8 bytes asked: an allocator's smallest class whatever less it would hold
// (8 bytes under jemalloc and mimalloc, 32 with its header under glibc).
struct GhostBlock {
    /// The ghost's count, at the scale of an entry's (GDSFScoreData).
    std::atomic<uint32_t> count;
    /// What the key's entry would cost the cache, scored as it was last
    /// read: its entry and its slot.
    std::atomic<uint32_t> bytes;

    GhostBlock(uint32_t c, uint32_t b) : count(c), bytes(b) {}
};

// =============================================================================
// TaggedEntry — the 8 bytes a key holds in parlay's table
// =============================================================================
//
// A pointer, tagged by its bit 0:
//   - 0: a real entry (the entry's header, see EntryLayout);
//   - 1: a ghost (its GhostBlock).
// Blocks of an epoch pool are aligned to at least 8 bytes, so bit 0 of their
// address is always 0. What either points to is retired by the thread that
// takes it out of the table, and stays readable under a guard taken before
// it was read.
//
// trivially_copyable — stored by value in ParlayHash bucket buffers.
// =============================================================================

struct TaggedEntry {
    uintptr_t bits{0};

    static constexpr uintptr_t kGhostBit = 1ULL;

    TaggedEntry() = default;
    explicit TaggedEntry(uintptr_t b) : bits(b) {}

    // --- Factories ---

    template<typename T>
    static TaggedEntry fromReal(T* ptr) {
        return TaggedEntry{reinterpret_cast<uintptr_t>(ptr)};
    }

    static TaggedEntry fromGhost(GhostBlock* ghost) {
        return TaggedEntry{reinterpret_cast<uintptr_t>(ghost) | kGhostBit};
    }

    // --- Predicates ---

    bool isGhost() const { return (bits & kGhostBit) != 0; }
    bool isReal()  const { return bits != 0 && !isGhost(); }
    bool empty()   const { return bits == 0; }

    explicit operator bool() const { return bits != 0; }

    // --- Access, under a guard taken before the entry was read ---

    template<typename T>
    T* asReal() const {
        if (!isReal()) return nullptr;
        return reinterpret_cast<T*>(bits);
    }

    GhostBlock* asGhost() const {
        if (!isGhost()) return nullptr;
        return reinterpret_cast<GhostBlock*>(bits & ~kGhostBit);
    }

    uint32_t ghostCount() const { return asGhost()->count.load(std::memory_order_relaxed); }
    uint32_t ghostBytes() const { return asGhost()->bytes.load(std::memory_order_relaxed); }
};

static_assert(sizeof(TaggedEntry) == 8, "TaggedEntry must be 8 bytes");
static_assert(std::is_trivially_copyable_v<TaggedEntry>, "TaggedEntry must be trivially copyable");
static_assert(sizeof(GhostBlock) == 8, "a ghost's block holds its count and its bytes");

}  // namespace jcailloux::relais::cache::detail

#endif  // JCX_RELAIS_CACHE_TAGGED_ENTRY_H

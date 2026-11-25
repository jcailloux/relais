#ifndef JCX_RELAIS_BLOCK_BYTES_H
#define JCX_RELAIS_BLOCK_BYTES_H

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string_view>

#if defined(__APPLE__)
#include <malloc/malloc.h>
#elif defined(__FreeBSD__)
#include <malloc_np.h>
#elif defined(__linux__) || defined(_WIN32)
#include <malloc.h>
#endif

#include "jcailloux/relais/Log.h"

namespace jcailloux::relais::detail {

// =============================================================================
// blockBytes — the room a block takes at the allocator
// =============================================================================
//
// An allocator serves a request from a size class at least as large, and some
// allocators keep a header in front of each block. That room is what a block
// keeps from the rest of the process, so it is what the L1 weighs. It is read
// from the allocator in use, never assumed, so it holds for any allocator,
// version or tuning:
//   - a block whose pointer relais holds (a string's characters, a vector's
//     array, a container node or bucket array, an entry's pool block) is read
//     on itself: its usable size, as the allocator reports it. An allocator
//     may hand out more than the class of the request: glibc gives a free
//     block 16 bytes larger whole when the rest would be too small to split,
//     which depends on the allocator's history;
//   - a block without its pointer at hand (an entry's pool block weighed
//     before the entry exists, a key's node weighed from the key) weighs the
//     class of its request. The classes up to kTableLimit are read once, on
//     first use, into a table; beyond, such a block weighs its request;
//   - a block counted without its pointer (a tree or list node, where the
//     standard library is not libstdc++) weighs the most room it may take:
//     its class, and what the allocator may hand out beyond it (mostBytes).
//     Only blocks up to kTableLimit have a class to bound;
//   - the header in front of a block, which no allocator reports, and what an
//     allocator may hand out beyond a class are the written rules (headerOf,
//     mostBytes).
// A block keeps its size for its whole life, and the table is frozen once
// read: a block weighs the same from its allocation to its release.
//
// Assumes relais's blocks come from malloc, as the default operator new does.
// Where the platform cannot report a block's usable size, or the allocator
// reports the bytes each block requests instead of its class (musl's malloc,
// mimalloc built in secure or debug mode, a sanitizer's), every block weighs
// its request: below the room it takes. A memory budget then warns of it
// (undercountWarning).

/// How relais reads an allocator: allocate, resize and release a block, and
/// report a block's usable size (nullptr where the platform cannot).
struct AllocatorProbe {
    void* (*allocate)(size_t);
    void* (*resize)(void*, size_t);
    void (*release)(void*);
    size_t (*usable)(const void*);
};

/// The process's malloc.
inline constexpr AllocatorProbe kMallocProbe{
    [](size_t n) { return std::malloc(n); },
    [](void* p, size_t n) { return std::realloc(p, n); },
    [](void* p) { std::free(p); },
#if defined(__APPLE__)
    [](const void* p) -> size_t { return malloc_size(p); },
#elif defined(_WIN32)
    [](const void* p) -> size_t { return _msize(const_cast<void*>(p)); },
#elif defined(__linux__) || defined(__FreeBSD__)
    [](const void* p) -> size_t { return malloc_usable_size(const_cast<void*>(p)); },
#else
    nullptr,
#endif
};

class BlockSizes {
public:
    /// The largest request whose class the table holds.
    static constexpr size_t kTableLimit = 16 * 1024;

    /// The process's malloc, read on first use, then frozen.
    static const BlockSizes& process() {
#ifdef RELAIS_BUILDING_TESTS
        if (const BlockSizes* sizes = testSizes()) return *sizes;
#endif
        static const BlockSizes sizes{kMallocProbe};
        return sizes;
    }

    /// The block shrunk to each request: four times the largest request the
    /// table holds, so that mimalloc and tcmalloc, which keep a block shrunk
    /// to half its size or more, move it; under glibc's lowest mmap threshold
    /// (128 KiB), so taken from the heap.
    static constexpr size_t kShrunkFrom = 64 * 1024;

    /// What the allocator reports of a block, as the table reads it.
    enum class Reports : uint8_t {
        Classes,   // its class: the room the block takes, less its header
        Requests,  // the bytes the block requests, below the room it takes
        Nothing,   // nothing: the platform cannot report it
    };

    /// Reads the classes of `a` up to kTableLimit: about 20,000 blocks, none
    /// over glibc's default mmap threshold, each released at once.
    explicit BlockSizes(const AllocatorProbe& a) : usable_(a.usable) {
        if (usable_ == nullptr) {
            // Nothing to read: each request is its own weight.
            reports_ = Reports::Nothing;
            shift_ = 0;
            for (size_t n = 1; n <= kTableLimit; ++n) table_[n - 1] = static_cast<uint32_t>(n);
            return;
        }

        // The class of a request: the least usable size among a few blocks of
        // it allocated together and a large block shrunk to it. A free block
        // larger than the class may serve each of the first: glibc serves a
        // request from a free block of a larger class, whole, when none of
        // its class is free and the rest would be too small to split. The
        // shrunk block is cut to the class whatever the free blocks: glibc
        // splits the rest off, jemalloc, mimalloc and tcmalloc move it to a
        // block of its class. No block of a request is ever smaller than its
        // class.
        auto classOf = [&](size_t n) -> size_t {
            std::array<void*, 4> blocks{};
            size_t least = SIZE_MAX;
            for (void*& p : blocks) {
                p = a.allocate(n);
                if (p != nullptr) least = std::min(least, usable_(p));
            }
            for (void* p : blocks) {
                if (p != nullptr) a.release(p);
            }
            if (void* large = a.allocate(kShrunkFrom)) {
                void* shrunk = a.resize(large, n);
                if (shrunk != nullptr) least = std::min(least, usable_(shrunk));
                a.release(shrunk != nullptr ? shrunk : large);
            }
            return least == SIZE_MAX ? n : least;
        };

        // Size classes fall on multiples of 8 and never shrink as the request
        // grows: equal classes at both ends of an 8-byte slice of requests mean
        // one class for the whole slice. An allocator whose ends differ (one
        // that reports the requested size, as a sanitizer does) is read byte by
        // byte.
        shift_ = 3;
        for (size_t i = 0; i < (kTableLimit >> shift_); ++i) {
            size_t first = classOf((i << shift_) + 1);
            size_t last = classOf((i + 1) << shift_);
            if (first != last) {
                shift_ = 0;
                break;
            }
            table_[i] = static_cast<uint32_t>(last);
        }
        if (shift_ == 0) {
            for (size_t n = 1; n <= kTableLimit; ++n) table_[n - 1] = static_cast<uint32_t>(classOf(n));
            // Every request read at its own size: no allocator's blocks span
            // so (each spans a multiple of 8 bytes at least), so the allocator
            // reports the requests.
            bool requests = true;
            for (size_t n = 1; n <= kTableLimit; ++n) requests = requests && table_[n - 1] == n;
            if (requests) reports_ = Reports::Requests;
        }

        // A size word in front of each block shows in every class (headerOf);
        // one class without it rules the word out.
        size_t entries = kTableLimit >> shift_;
        size_word_ = true;
        for (size_t i = 0; i < entries; ++i) size_word_ = size_word_ && table_[i] % 16 == kWord;
        for (size_t i = 0; i < entries; ++i) table_[i] += static_cast<uint32_t>(headerOf(table_[i]));

#if !defined(__GLIBCXX__)
        // Only libstdc++'s iterators show where a tree or list node is.
        if (size_word_) {
            RELAIS_LOG_DEBUG << "relais: this standard library does not show where the node of a "
                                "std::map, std::set or std::list is; the L1 weighs each node at "
                                "the most room its block may take: its class, plus "
                             << kMostOverClass << " bytes under this allocator";
        } else {
            RELAIS_LOG_DEBUG << "relais: this standard library does not show where the node of a "
                                "std::map, std::set or std::list is; the L1 weighs each node at "
                                "the most room its block may take: its class under this allocator";
        }
#endif
    }

    /// The room a block of n requested bytes takes when the block is not at
    /// hand: its class and header, or n beyond the table. 0 for no block.
    [[nodiscard]] size_t bytes(size_t n) const noexcept {
        if (n == 0) return 0;
        if (n <= kTableLimit) return table_[(n - 1) >> shift_];
        return n;
    }

    /// The room `block`, of n requested bytes, takes: read on the block.
    [[nodiscard]] size_t bytes(size_t n, const void* block) const noexcept {
        if (n == 0) return 0;
        if (usable_ == nullptr || block == nullptr) return bytes(n);
        size_t u = usable_(block);
        return u + headerOf(u);
    }

    /// The most room a block of n requested bytes, n up to kTableLimit, may
    /// take when the block is not at hand: its class and header, and what the
    /// allocator may hand out beyond the class. 0 for no block.
    ///
    /// An allocator that keeps a size word in front of each block (glibc)
    /// serves a request from a free block of a larger class, whole, when the
    /// rest would be smaller than its least block: its blocks span multiples
    /// of 16 bytes, the least 32, so the rest is then 16 (kMostOverClass). An
    /// allocator that keeps its metadata out of the block (jemalloc, mimalloc,
    /// tcmalloc) takes each block from its class: no more.
    [[nodiscard]] size_t mostBytes(size_t n) const noexcept {
        if (n == 0) return 0;
        return bytes(n) + (size_word_ ? kMostOverClass : 0);
    }

    /// The most bytes an allocator that keeps a size word hands out beyond a
    /// request's class (mostBytes).
    static constexpr size_t kMostOverClass = 16;

    /// The header in front of a block whose usable size is `usable`.
    ///
    /// An allocator that keeps a size word in front of each block (glibc)
    /// shows it in its classes: its blocks start on 16-byte boundaries, so each
    /// spans a multiple of 16 bytes, yet every small class is 8 modulo 16. The
    /// other 8 bytes are the size word. A block it maps on its own (glibc,
    /// beyond its mmap threshold) carries two words in front, and a usable size
    /// of 0 modulo 16. An allocator that keeps its metadata out of the block
    /// (jemalloc, mimalloc, tcmalloc) has small classes of 0 modulo 16 too: no
    /// header.
    [[nodiscard]] size_t headerOf(size_t usable) const noexcept {
        if (!size_word_) return 0;
        return usable % 16 == kWord ? kWord : 2 * kWord;
    }

    /// 8 when one class covers each 8-byte slice of requests, 1 when the table
    /// is read byte by byte.
    [[nodiscard]] size_t granularity() const noexcept { return size_t{1} << shift_; }

    /// Whether the allocator keeps a size word in front of each block.
    [[nodiscard]] bool hasSizeWord() const noexcept { return size_word_; }

    /// What the allocator reports of a block. Only its classes weigh each
    /// block at the room it takes; else each weighs its request.
    [[nodiscard]] Reports reports() const noexcept { return reports_; }

#ifdef RELAIS_BUILDING_TESTS
    /// Tests only: the calling thread weighs its blocks with `sizes` instead
    /// of the process's (nullptr: the process's again).
    static void setTestSizes(const BlockSizes* sizes) noexcept { testSizes() = sizes; }
#endif

private:
    static constexpr size_t kWord = sizeof(size_t);

#ifdef RELAIS_BUILDING_TESTS
    static const BlockSizes*& testSizes() noexcept {
        static thread_local const BlockSizes* sizes = nullptr;
        return sizes;
    }
#endif

    size_t (*usable_)(const void*);
    Reports reports_ = Reports::Classes;
    bool size_word_ = false;
    unsigned shift_ = 3;
    // One entry per slice of requests: 2,048 used of 16,384 when slices hold.
    // Left uninitialized: the constructor writes every entry it reads, and the
    // process's table, a static, touches only those pages.
    std::array<uint32_t, kTableLimit> table_;
};

/// The room a block of n requested bytes takes when the block is not at hand:
/// the class of n and its header (0: no block).
[[nodiscard]] inline size_t blockBytes(size_t n) noexcept {
    return BlockSizes::process().bytes(n);
}

/// The room `block`, of n requested bytes, takes: read on the block.
[[nodiscard]] inline size_t blockBytes(size_t n, const void* block) noexcept {
    return BlockSizes::process().bytes(n, block);
}

/// The most room a block of N requested bytes may take when the block is
/// counted without being at hand (BlockSizes::mostBytes).
template<size_t N>
[[nodiscard]] inline size_t mostBlockBytes() noexcept {
    static_assert(N <= BlockSizes::kTableLimit,
                  "mostBlockBytes: a block beyond the table has no class to bound");
    return BlockSizes::process().mostBytes(N);
}

#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__) || defined(__SANITIZE_HWADDRESS__)
#define JCX_RELAIS_DETAIL_SANITIZER_MALLOC 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer) \
    || __has_feature(memory_sanitizer) || __has_feature(hwaddress_sanitizer)
#define JCX_RELAIS_DETAIL_SANITIZER_MALLOC 1
#endif
#endif

/// Whether a sanitizer's malloc serves the process (AddressSanitizer,
/// ThreadSanitizer, MemorySanitizer, HWAddressSanitizer): it reports the bytes
/// each block requests.
#if defined(JCX_RELAIS_DETAIL_SANITIZER_MALLOC)
inline constexpr bool kSanitizerMalloc = true;
#undef JCX_RELAIS_DETAIL_SANITIZER_MALLOC
#else
inline constexpr bool kSanitizerMalloc = false;
#endif

/// What a memory budget must be warned of under `sizes`: the L1 weighs each
/// block at its request, below the room it takes, and may hold more than its
/// budget. Empty when each block weighs its room, and under a sanitizer's
/// malloc: a build for tests, which weigh at the requests knowingly.
[[nodiscard]] inline std::string_view undercountWarning(const BlockSizes& sizes) noexcept {
    switch (sizes.reports()) {
        case BlockSizes::Reports::Classes:
            return {};
        case BlockSizes::Reports::Requests:
            if constexpr (kSanitizerMalloc) return {};
            return "relais: this allocator reports the bytes each block requests, not the room the "
                   "block takes (musl's malloc, mimalloc built in secure or debug mode); the L1 "
                   "weighs its blocks below their room, and may hold more than its memory budget. "
                   "Use glibc's malloc, jemalloc, tcmalloc or mimalloc in its default build, or "
                   "leave memory to spare beyond the budget";
        case BlockSizes::Reports::Nothing:
            return "relais: this platform does not report the room a block takes; the L1 weighs "
                   "each block at the bytes it requests, below its room, and may hold more than "
                   "its memory budget. Leave memory to spare beyond the budget";
    }
    return {};
}

}  // namespace jcailloux::relais::detail

#endif  // JCX_RELAIS_BLOCK_BYTES_H

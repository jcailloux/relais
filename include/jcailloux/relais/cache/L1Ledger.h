#ifndef JCX_RELAIS_CACHE_L1_LEDGER_H
#define JCX_RELAIS_CACHE_L1_LEDGER_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#include <utils/epoch.h>
#include <utils/threads/thread_specific.h>

#include "jcailloux/relais/BlockBytes.h"
#include "jcailloux/relais/HeapBytes.h"

namespace jcailloux::relais::cache::detail {

// =============================================================================
// L1Ledger — the bytes the L1 holds
// =============================================================================
//
// Every block the L1 holds is counted, at the room it takes at the allocator
// (BlockBytes.h), from its allocation to its release, where it happens:
//   - an entry, by the entry pool: from its construction to its destruction,
//     at its own count (its pool block and what its value owns);
//   - a key parlay keeps behind a pointer, by parlay's node pool: the node's
//     block and what the key owns;
//   - each overflow link of the table, by parlay's link pool;
//   - each version of the table, by itself: its buckets, its block statuses
//     and the version object. parlay keeps every version until the map is
//     cleared, which a ChunkMap never is;
//   - the retire lists of those pools, by their pool: arrays that keep their
//     capacity;
//   - what the L1 keeps beside its entries, which no entry owns: the values a
//     tier served without storing them (its transient pool), the fetches in
//     flight, the lists of ghosts a sweep inserts once its chunk is done, and
//     what invalidates the copies an uncertain write may have changed (the
//     list tracker's lanes, the entity tier's row notes and the key sets
//     they share). Their containers count their own blocks (LedgerAllocator);
//     what an element owns besides is counted as it comes and goes. Evicting
//     an entry frees none of it: no score weighs it.
// A retired block not yet freed (an epoch still open) stays counted: it still
// holds its memory. Only tiers that count bytes (GDSF) report to it.
//
// Part of it is in transit: held, not cached. The values a tier served
// without storing them (their pool and its retire lists, while they live),
// and what a sweep gives up (its evictions, the buckets its ghost pass
// rewrites), from its retire to its release (see ChunkMap::RetiresInTransit),
// are counted a second time, apart: the bytes the L1 caches are what it holds
// less what is in transit. A block retired by a write stays counted as cached
// until it is freed: it errs toward more, and a write pays nothing for it.
//
// Not counted: what is set up once and lives as long as the process (the
// registry of repositories, the histogram, the column facts, each thread's
// buffers and counters), and what a request holds while it runs (coroutine
// frames, a database result, an exception in flight).
//
// Beside the bytes, the ticks: each store the L1 counts toward its
// maintenance (GDSFPolicy::tickInsertion), in every build that sweeps, GDSF
// or not. The maintenance thread reads them in the same walk.
//
// Three counters per thread, the bytes held, the bytes in transit and the
// ticks, on the thread's own cache line, written only by that thread: an
// update is a relaxed load and store, never a read-modify-write, so it costs
// about a nanosecond and moves no line between cores. A block freed on another
// thread than the one that allocated it makes counters negative: only the sums
// mean something. A thread that ends hands its counters to the next thread
// that takes its id, so nothing is lost: the sum of the ticks never goes back.
// A reading walks one line per thread, off the request path.
class L1Ledger {
public:
    /// Adds `bytes` (negative on a release) to the bytes the calling thread
    /// counts as held.
    static void add(int64_t bytes) noexcept { bump(counters().get().held, bytes); }

    /// Adds `bytes` (negative on a release) to the bytes the calling thread
    /// counts in transit: held, and counted as held besides.
    static void addTransit(int64_t bytes) noexcept { bump(counters().get().transit, bytes); }

    /// add() and addTransit() at once: a block held in transit from its
    /// allocation to its release.
    static void addHeldInTransit(int64_t bytes) noexcept {
        Counters& c = counters().get();
        bump(c.held, bytes);
        bump(c.transit, bytes);
    }

    /// Counts `n` ticks on the calling thread's line.
    static void tick(uint64_t n = 1) noexcept {
        std::atomic_ref<uint64_t> c{counters().get().ticks};
        c.store(c.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
    }

    /// The sums, read in one walk.
    struct Reading {
        int64_t held = 0;     // the bytes the L1 holds
        int64_t transit = 0;  // the part of them it does not cache
        uint64_t ticks = 0;   // the ticks counted since the process started
        /// The bytes the L1 caches.
        [[nodiscard]] int64_t cached() const noexcept { return held - transit; }
    };

    /// The sums of every thread's counters. Exact once the threads that
    /// allocate or free have stopped; moving values otherwise, each read on
    /// its own: a block that enters or leaves transit meanwhile can be read in
    /// one sum and not yet in the other.
    [[nodiscard]] static Reading read() noexcept {
        // The reading thread takes a parlay thread id, as an adding one does:
        // its id holds parlay's pool of ids until the thread ends. A thread
        // that still reads while static destructors run (RuntimeThread) would
        // otherwise read the pool after it is freed.
        (void)parlay::my_thread_id();
        Reading r;
        counters().for_each([&r](Counters& c) {
            r.held += std::atomic_ref<int64_t>{c.held}.load(std::memory_order_relaxed);
            r.transit += std::atomic_ref<int64_t>{c.transit}.load(std::memory_order_relaxed);
            r.ticks += std::atomic_ref<uint64_t>{c.ticks}.load(std::memory_order_relaxed);
        });
        return r;
    }

    /// The bytes the L1 holds (see read).
    [[nodiscard]] static int64_t sum() noexcept { return read().held; }

    /// The ticks counted since the process started (see read). Each counter
    /// only grows: a walk that comes after another reads no less.
    [[nodiscard]] static uint64_t ticks() noexcept { return read().ticks; }

    /// The room a block of n requested bytes takes, read on it.
    static size_t room(size_t n, const void* block) noexcept {
        return relais::detail::blockBytes(n, block);
    }

private:
    struct Counters {
        int64_t held = 0;
        int64_t transit = 0;
        uint64_t ticks = 0;
    };

    static void bump(int64_t& counter, int64_t bytes) noexcept {
        std::atomic_ref<int64_t> c{counter};
        c.store(c.load(std::memory_order_relaxed) + bytes, std::memory_order_relaxed);
    }

    // Never freed: a block released during static destruction still reports.
    static parlay::ThreadSpecific<Counters>& counters() {
        static auto* c = new parlay::ThreadSpecific<Counters>();
        return *c;
    }
};

/// The L1 ledger, as parlay's pools and table report to it.
inline constexpr epoch::memory_ledger kL1Ledger{&L1Ledger::add, &L1Ledger::room};

/// The bytes in transit, as a pool reports what a sweep retires (see
/// epoch::pool_accounting).
inline constexpr epoch::memory_ledger kL1Transit{&L1Ledger::addTransit, &L1Ledger::room};

/// A pool whose every block is in transit while it lives: the values a tier
/// serves without storing them.
inline constexpr epoch::memory_ledger kL1HeldInTransit{&L1Ledger::addHeldInTransit, &L1Ledger::room};

// =============================================================================
// LedgerAllocator — a container's blocks, counted as it allocates them
// =============================================================================
//
// For the containers the L1 keeps beside its entries: each block they
// allocate (a vector's array, a node, a bucket array, a shared object with
// its counts) is counted at the room it takes, read on it, from its
// allocation to its release. What an element owns besides (a string's
// characters, an entity copy) is the container owner's to count.

template<typename T>
struct LedgerAllocator {
    using value_type = T;
    /// heapBytes refuses a container that counts its own blocks: they would be
    /// counted twice.
    static constexpr bool kCountsItsBlocks = true;

    LedgerAllocator() noexcept = default;
    template<typename U>
    LedgerAllocator(const LedgerAllocator<U>&) noexcept {}

    [[nodiscard]] T* allocate(size_t n) {
        T* p = std::allocator<T>{}.allocate(n);
        L1Ledger::add(static_cast<int64_t>(L1Ledger::room(n * sizeof(T), p)));
        return p;
    }

    void deallocate(T* p, size_t n) noexcept {
        L1Ledger::add(-static_cast<int64_t>(L1Ledger::room(n * sizeof(T), p)));
        std::allocator<T>{}.deallocate(p, n);
    }

    template<typename U>
    friend bool operator==(const LedgerAllocator&, const LedgerAllocator<U>&) noexcept { return true; }
};

/// LedgerAllocator for a structure that counts bytes, std::allocator otherwise.
template<bool CountsBytes, typename T>
using LedgerAllocatorIf = std::conditional_t<CountsBytes, LedgerAllocator<T>, std::allocator<T>>;

/// What a key owns, as a signed count for the ledger.
template<typename Key>
[[nodiscard]] int64_t keyHeap(const Key& key) {
    return static_cast<int64_t>(relais::detail::heapBytes(key));
}

// =============================================================================
// LedgerSet — a set of keys, counted as it changes
// =============================================================================
//
// Its nodes and its bucket array count themselves (LedgerAllocator); what a
// key owns is counted when the key comes in and when it goes. A set that
// does not count bytes is a plain std::unordered_set.

template<typename Key, typename Hash, bool CountsBytes>
class LedgerSet {
    using Set = std::unordered_set<Key, Hash, std::equal_to<Key>, LedgerAllocatorIf<CountsBytes, Key>>;
    static constexpr bool kCountsKeys =
        CountsBytes && !relais::detail::heap_bytes::owns_nothing<Key>;

    Set set_;

    void releaseKeys() noexcept {
        if constexpr (kCountsKeys) {
            for (const auto& key : set_) L1Ledger::add(-keyHeap(key));
        }
    }

public:
    LedgerSet() = default;

    template<typename It>
    LedgerSet(It first, It last) : set_(first, last) {
        if constexpr (kCountsKeys) {
            for (const auto& key : set_) L1Ledger::add(keyHeap(key));
        }
    }

    ~LedgerSet() { releaseKeys(); }

    // Moved by swapping with an empty set: the keys and their count go along.
    LedgerSet(LedgerSet&& other) noexcept { set_.swap(other.set_); }
    LedgerSet& operator=(LedgerSet&& other) noexcept {
        if (this != &other) {
            clear();
            set_.swap(other.set_);
        }
        return *this;
    }
    LedgerSet(const LedgerSet&) = delete;
    LedgerSet& operator=(const LedgerSet&) = delete;

    /// True if `key` was not in the set.
    bool insert(const Key& key) {
        auto [it, inserted] = set_.insert(key);
        if constexpr (kCountsKeys) {
            if (inserted) L1Ledger::add(keyHeap(*it));
        }
        return inserted;
    }

    void clear() noexcept {
        releaseKeys();
        set_.clear();
    }

    [[nodiscard]] bool contains(const Key& key) const { return set_.contains(key); }
    [[nodiscard]] size_t size() const noexcept { return set_.size(); }
};

// =============================================================================
// LedgerList — items collected for later, counted as the list grows
// =============================================================================
//
// Its array counts its own block (LedgerAllocator); what an item owns
// (heapBytes) is counted when the item comes in and when the list goes. Its
// items do not change. A list that does not count bytes is a plain
// std::vector.

template<typename T, bool CountsBytes>
class LedgerList {
    static constexpr bool kCountsItems =
        CountsBytes && !relais::detail::heap_bytes::owns_nothing<T>;

    std::vector<T, LedgerAllocatorIf<CountsBytes, T>> items_;

public:
    LedgerList() = default;
    ~LedgerList() {
        if constexpr (kCountsItems) {
            for (const auto& item : items_)
                L1Ledger::add(-static_cast<int64_t>(relais::detail::heapBytes(item)));
        }
    }
    LedgerList(const LedgerList&) = delete;
    LedgerList& operator=(const LedgerList&) = delete;

    void push_back(T item) {
        items_.push_back(std::move(item));
        if constexpr (kCountsItems)
            L1Ledger::add(static_cast<int64_t>(relais::detail::heapBytes(items_.back())));
    }

    [[nodiscard]] auto begin() const noexcept { return items_.begin(); }
    [[nodiscard]] auto end() const noexcept { return items_.end(); }
    [[nodiscard]] size_t size() const noexcept { return items_.size(); }
    [[nodiscard]] bool empty() const noexcept { return items_.empty(); }
};

}  // namespace jcailloux::relais::cache::detail

namespace jcailloux::relais {

/// A set that counts bytes: its blocks and its keys count themselves, as they
/// come and go, so a holder weighed by heapBytes adds nothing for them. A set
/// that does not count has no weight to give.
template<typename Key, typename Hash>
struct HeapBytes<cache::detail::LedgerSet<Key, Hash, true>> {
    size_t operator()(const cache::detail::LedgerSet<Key, Hash, true>&, BlockWeigher&) const {
        return 0;
    }
};

}  // namespace jcailloux::relais

#endif  // JCX_RELAIS_CACHE_L1_LEDGER_H

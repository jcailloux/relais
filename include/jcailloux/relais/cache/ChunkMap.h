#ifndef JCX_RELAIS_CACHE_CHUNK_MAP_H
#define JCX_RELAIS_CACHE_CHUNK_MAP_H

#include <algorithm>
#include <atomic>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <tuple>
#include <type_traits>
#include <variant>
#include <vector>

#include <parlay_hash/unordered_map.h>
#include <utils/epoch.h>

#include "jcailloux/relais/cache/EntryLayout.h"
#include "jcailloux/relais/cache/GDSFPolicy.h"
#include "jcailloux/relais/cache/L1Ledger.h"
#include "jcailloux/relais/cache/TaggedEntry.h"

#ifdef RELAIS_BUILDING_TESTS
#include <functional>
namespace relais_test { struct TestInternals; }
#endif

namespace jcailloux::relais::cache::detail {

// =============================================================================
// Mergeable concepts — metadata that takes over the access history of what an
// upsert replaces: the key's previous entry, or its ghost
// =============================================================================

template<typename T>
concept Mergeable = requires(T& a, const T& b) { a.mergeFrom(b); };

template<typename T>
concept GhostMergeable = requires(T& a, uint32_t count) { a.mergeFromGhost(count); };

// =============================================================================
// Fast hashing — splitmix64 for integers, wyhash for strings/bytes
// =============================================================================

// Splitmix64 finalizer — proven avalanche properties, ~3 cycles.
inline size_t mix(size_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return x;
}

// wyhash core primitives (public domain, Wang Yi)
inline uint64_t wy_read64(const uint8_t* p) { uint64_t v; std::memcpy(&v, p, 8); return v; }
inline uint64_t wy_read32(const uint8_t* p) { uint32_t v; std::memcpy(&v, p, 4); return v; }

inline uint64_t wy_mum(uint64_t a, uint64_t b) {
    __uint128_t r = static_cast<__uint128_t>(a) * b;
    return static_cast<uint64_t>(r) ^ static_cast<uint64_t>(r >> 64);
}

inline uint64_t wyhash(const void* data, size_t len, uint64_t seed = 0) {
    static constexpr uint64_t s0 = 0xa0761d6478bd642fULL;
    static constexpr uint64_t s1 = 0xe7037ed1a0b428dbULL;
    static constexpr uint64_t s2 = 0x8ebc6af09c88c6e3ULL;
    static constexpr uint64_t s3 = 0x589965cc75374cc3ULL;
    const auto* p = static_cast<const uint8_t*>(data);
    seed ^= s0;
    uint64_t a, b;
    if (len <= 16) {
        if (len >= 4) {
            a = (wy_read32(p) << 32) | wy_read32(p + ((len >> 3) << 2));
            b = (wy_read32(p + len - 4) << 32) | wy_read32(p + len - 4 - ((len >> 3) << 2));
        } else if (len > 0) {
            a = (static_cast<uint64_t>(p[0]) << 16) | (static_cast<uint64_t>(p[len >> 1]) << 8) | p[len - 1];
            b = 0;
        } else { a = b = 0; }
    } else {
        size_t i = len;
        if (i > 48) {
            uint64_t s1_ = seed, s2_ = seed;
            do {
                seed = wy_mum(wy_read64(p) ^ s1, wy_read64(p + 8) ^ seed);
                s1_ = wy_mum(wy_read64(p + 16) ^ s2, wy_read64(p + 24) ^ s1_);
                s2_ = wy_mum(wy_read64(p + 32) ^ s3, wy_read64(p + 40) ^ s2_);
                p += 48; i -= 48;
            } while (i > 48);
            seed ^= s1_ ^ s2_;
        }
        while (i > 16) { seed = wy_mum(wy_read64(p) ^ s1, wy_read64(p + 8) ^ seed); p += 16; i -= 16; }
        a = wy_read64(p + i - 16);
        b = wy_read64(p + i - 8);
    }
    return wy_mum(s1 ^ len, wy_mum(a ^ s1, b ^ seed));
}

// AutoHash: fast hash dispatch per type
template<typename T>
struct AutoHash : std::hash<T> {};

// Integers — ParlayHash's own rehash with is_avalanching (applied once, not twice)
template<std::integral T>
struct AutoHash<T> {
    using is_avalanching = void;
    size_t operator()(T x) const {
        size_t h = static_cast<size_t>(x) * UINT64_C(0xbf58476d1ce4e5b9);
        return h ^ (h >> 31);
    }
};

// std::string — wyhash on raw bytes, skip ParlayHash rehash
template<>
struct AutoHash<std::string> {
    using is_avalanching = void;
    size_t operator()(const std::string& s) const {
        return wyhash(s.data(), s.size());
    }
};

// std::tuple — splitmix64 per element, skip ParlayHash rehash
template<typename... Ts>
struct AutoHash<std::tuple<Ts...>> {
    using is_avalanching = void;
    size_t operator()(const std::tuple<Ts...>& t) const {
        size_t seed = 0;
        std::apply([&](const auto&... args) {
            ((seed = seed ^ mix(std::hash<std::decay_t<decltype(args)>>{}(args) + seed)), ...);
        }, t);
        return seed;
    }
};


// =============================================================================
// ChunkMap<K, V, Metadata, HasGhost, CountsBytes> — lock-free hash map with epoch-based reclamation
//
// Wraps ParlayHash (lock-free concurrent hash map) with:
// - epoch::memory_pool<CacheEntry> for safe deferred destruction
// - epoch::EpochGuard (ticket-based) for thread-agnostic read protection
// - Chunk-based partial cleanup for incremental eviction
// - Optional ghosts (HasGhost = true): a key's read count kept without its
//   entry, in a block of its own (GhostBlock)
// - With CountsBytes, the L1 ledger's accounting of every block it holds
// - In a tier that sweeps, its table's growth made by the maintenance thread
//   (growOnMaintenanceThread)
//
// ParlayHash stores pair<K, TaggedEntry> directly in bucket buffers when K is
// trivially copyable, and in a node behind a pointer otherwise (EntryLayout).
// TaggedEntry is 8 bytes: a pointer to a CacheEntry, or to a ghost's block
// (bit 0 set).
//
// When HasGhost = false (default), all ghost code is eliminated at compile time.
//
// Thread-safe: all public methods are safe to call concurrently.
// =============================================================================

template<typename K, typename V, typename Metadata = std::monostate,
         bool HasGhost = false,
         bool CountsBytes = false,
         typename Hash = AutoHash<K>>
class ChunkMap {
    using Layout = EntryLayout<K, V, Metadata, CountsBytes, Hash>;

public:
    /// Whether entries are counted in bytes, and the L1 ledger told of every
    /// block the map holds: set by a GDSF tier (see EntryLayout).
    static constexpr bool kCountsBytes = Layout::kCountsBytes;
    static constexpr bool kStoresBytes = Layout::kStoresBytes;

    using EntryHeader = typename Layout::EntryHeader;
    using CacheEntry = typename Layout::CacheEntry;

    /// Bytes the pool asks for one entry beyond its value (see EntryLayout).
    static constexpr size_t kEntryOverhead = Layout::kEntryOverhead;

    /// Whether parlay keeps each key behind a pointer (see EntryLayout).
    static constexpr bool kIndirectKeys = Layout::kIndirectKeys;

    /// The bytes an entry holding `v` would take, before it exists (see
    /// EntryLayout). The entry's own count is CacheEntry::bytes().
    [[nodiscard]] static size_t entryBytes(const V& v) { return Layout::entryBytes(v); }

    /// The bytes `key` costs the table beside its entry (see EntryLayout).
    [[nodiscard]] static size_t slotBytes(const K& key) { return Layout::slotBytes(key); }

    /// The bytes a ghost takes beside its key's slot (see EntryLayout).
    [[nodiscard]] static size_t ghostBlockBytes() { return Layout::ghostBlockBytes(); }

    struct FindResult {
        TaggedEntry tagged{};
        epoch::EpochGuard guard;
        bool was_insert = false;
        // upsert_admitted: the entry did not go in; a ghost took its place.
        bool was_refused = false;

        explicit operator bool() const { return !tagged.empty(); }

        bool isGhost() const { return tagged.isGhost(); }

        CacheEntry* asReal() const {
            auto* h = tagged.asReal<EntryHeader>();
            if (!h) return nullptr;
            return static_cast<CacheEntry*>(h);
        }

        EntryHeader* entry() const {
            return tagged.asReal<EntryHeader>();
        }

        GhostBlock* ghost() const { return tagged.asGhost(); }
        uint32_t ghostCount() const { return tagged.ghostCount(); }
        uint32_t ghostBytes() const { return tagged.ghostBytes(); }
    };

    using MapType = typename Layout::MapType;
    using hashed_key = typename MapType::hashed_key;

    static hashed_key make_key(const K& key) { return MapType::make_key(key); }
    static size_t get_hash(const hashed_key& k) { return MapType::get_hash(k); }

    explicit ChunkMap(long initial_size = 128)
        : map_(makeMap(initial_size)) {}

    // ChunkMap instances are static singletons (LocalRepo::cache(),
    // ListCache::cache_). Their destruction happens during static cleanup
    // when parlay's pool of thread ids may already be destroyed.
    // Both the ParlayHash map and the memory_pool are heap-allocated and
    // intentionally never freed — the OS reclaims all process memory at exit.
    // ParlayHash's internal pools count the workers on destruction, which
    // would crash once that pool is destroyed.
    ~ChunkMap() = default;

    ChunkMap(const ChunkMap&) = delete;
    ChunkMap& operator=(const ChunkMap&) = delete;

    // =========================================================================
    // Lookup
    // =========================================================================

    /// Find entry by key. Returns epoch-guarded result.
    /// The returned TaggedEntry is valid as long as FindResult lives.
    /// Use asReal()/isGhost() to discriminate.
    FindResult find(const K& key) {
        auto hk = make_key(key);
        map_.prefetch_for(hk);
        auto guard = epoch::EpochGuard::acquire();
        auto opt = map_.Find_in_epoch(hk);
        if (!opt) return {};
        return {*opt, std::move(guard)};
    }

    /// Find entry by pre-computed hashed key (avoids re-hashing).
    FindResult find(const hashed_key& hk) {
        map_.prefetch_for(hk);
        auto guard = epoch::EpochGuard::acquire();
        auto opt = map_.Find_in_epoch(hk);
        if (!opt) return {};
        return {*opt, std::move(guard)};
    }

    // =========================================================================
    // Mutations
    // =========================================================================

    /// Insert or replace entry. Returns epoch-guarded result pointing to the
    /// NEW entry. EpochGuard is acquired BEFORE the Upsert to protect the new
    /// entry from concurrent Upsert + Retire by another thread.
    /// What it replaces is retired: an entry, or a ghost's block.
    /// The new entry's metadata takes over the history of what it replaces,
    /// as the Upsert reads it (see mergeHistory).
    FindResult upsert(const K& key, V value, Metadata meta = {}) {
        auto hk = make_key(key);
        map_.prefetch_for(hk);
        auto guard = epoch::EpochGuard::acquire();
        auto* new_entry = pool_.New(std::move(value), std::move(meta));
        auto new_te = TaggedEntry::fromReal(static_cast<EntryHeader*>(new_entry));
        auto old = map_.Upsert_in_epoch(hk,
            [&](std::optional<TaggedEntry> opt) -> TaggedEntry {
                if (opt) mergeHistory(new_entry->metadata, *opt);
                return new_te;
            });
        bool inserted = !old.has_value();
        if constexpr (HasGhost) {
            // new entry is always real: +1 unless it replaces a real one (a
            // ghost counts as absent)
            if (inserted || !old->isReal())
                live_count_.fetch_add(1, std::memory_order_relaxed);
            if (!inserted && old->isGhost()) ghostPool().Retire(old->asGhost());
        }
        if (!inserted && old->isReal()) {
            pool_.Retire(static_cast<CacheEntry*>(old->template asReal<EntryHeader>()));
        }
        return {new_te, std::move(guard), inserted};
    }

    /// Insert or replace entry using a pre-computed hashed key (avoids re-hashing).
    FindResult upsert(const hashed_key& hk, V value, Metadata meta = {}) {
        map_.prefetch_for(hk);
        auto guard = epoch::EpochGuard::acquire();
        auto* new_entry = pool_.New(std::move(value), std::move(meta));
        auto new_te = TaggedEntry::fromReal(static_cast<EntryHeader*>(new_entry));
        auto old = map_.Upsert_in_epoch(hk,
            [&](std::optional<TaggedEntry> opt) -> TaggedEntry {
                if (opt) mergeHistory(new_entry->metadata, *opt);
                return new_te;
            });
        bool inserted = !old.has_value();
        if constexpr (HasGhost) {
            if (inserted || !old->isReal())
                live_count_.fetch_add(1, std::memory_order_relaxed);
            if (!inserted && old->isGhost()) ghostPool().Retire(old->asGhost());
        }
        if (!inserted && old->isReal()) {
            pool_.Retire(static_cast<CacheEntry*>(old->template asReal<EntryHeader>()));
        }
        return {new_te, std::move(guard), inserted};
    }

    /// upsert(), where `admit` decides, on what the Upsert replaces, whether
    /// the new entry goes in. admit.room(fresh) is asked once, before the
    /// Upsert; admit.keeps(merged, fresh), on the new entry's metadata once
    /// it took over the history of what it replaces, as often as the Upsert
    /// reads the bucket again (no side effect). Refused (was_refused): a key
    /// the map holds something of gets a ghost instead, with the count the
    /// entry would have started from and admit.ghostBytes(fresh), and what it
    /// replaces (a real entry, a ghost's block) leaves the cache as a sweep's
    /// eviction does, in transit until freed (see RetiresInTransit); a key it
    /// holds nothing of gets nothing (a ghost counts reads, and a write is
    /// none: refused writes of new keys would grow the table for nothing).
    /// The new entry, never published, is retired in transit when `viewed`
    /// (the result points at it, readable under its guard), or freed at once
    /// (an empty result): no reader ever saw it. Stored, what it replaces is
    /// retired as upsert() retires it. A refusal is looked for before the
    /// Upsert (admit.scores(): it may refuse on the score), without a write
    /// to the table: a key absent then gets nothing, and a key's ghost stays,
    /// its count dropped in its block to the count the entry would have
    /// started from (see refusesOverGhost).
    template<typename Admit>
    FindResult upsert_admitted(const K& key, const hashed_key& hk, V value, Metadata meta,
                               Admit& admit, bool viewed)
        requires (HasGhost)
    {
        map_.prefetch_for(hk);
        auto guard = epoch::EpochGuard::acquire();
        auto* new_entry = pool_.New(std::move(value), std::move(meta));
        auto new_te = TaggedEntry::fromReal(static_cast<EntryHeader*>(new_entry));
        const bool room = admit.room(std::as_const(*new_entry));
        if (!room || admit.scores()) {
            const auto found = map_.Find_in_epoch(hk);
            const bool refused = !found
                ? !room || !admit.keeps(std::as_const(new_entry->metadata), std::as_const(*new_entry))
                : found->isGhost() && refusesOverGhost(*found->asGhost(), *new_entry, room, admit);
            if (refused) return refusedNew(new_entry, new_te, std::move(guard), viewed, nullptr, nullptr, false);
        }
        bool refused = false;
        // The ghost of a refusal, built on the first and published only if
        // the Upsert commits one.
        GhostBlock* ghost = nullptr;
        auto old = map_.Upsert_in_epoch(hk,
            [&](std::optional<TaggedEntry> opt) -> TaggedEntry {
                if (opt) mergeHistory(new_entry->metadata, *opt);
                refused = !room
                       || !admit.keeps(std::as_const(new_entry->metadata), std::as_const(*new_entry));
                if (!refused) return new_te;
                const uint32_t count = new_entry->metadata.gdsfData().rawCount();
                if (ghost) ghost->count.store(count, std::memory_order_relaxed);
                else ghost = ghostPool().New(count, admit.ghostBytes(std::as_const(*new_entry)));
                return TaggedEntry::fromGhost(ghost);
            });
        const bool inserted = !old.has_value();
        auto* replaced = old.has_value() && old->isReal()
            ? static_cast<CacheEntry*>(old->template asReal<EntryHeader>()) : nullptr;
        GhostBlock* replaced_ghost = old.has_value() ? old->asGhost() : nullptr;
        if (!refused) {
            if (ghost) ghostPool().Delete(ghost);
            if (!replaced) live_count_.fetch_add(1, std::memory_order_relaxed);
            if (replaced) pool_.Retire(replaced);
            if (replaced_ghost) ghostPool().Retire(replaced_ghost);
            return {new_te, std::move(guard), inserted};
        }
        if (inserted) {
            // Gone since the look: nothing is kept of it, its ghost neither
            // (unless written over or removed meanwhile, by a thread that
            // retires it).
            const TaggedEntry published = TaggedEntry::fromGhost(ghost);
            if (map_.Remove_if(key,
                    [published](const auto& kv) { return kv.second.bits == published.bits; },
                    [](const auto&) { return true; })) {
                replaced_ghost = ghost;
            }
        }
        if (replaced) live_count_.fetch_sub(1, std::memory_order_relaxed);
        return refusedNew(new_entry, new_te, std::move(guard), viewed, replaced, replaced_ghost,
                          inserted);
    }

    /// Whether a write is refused over the key's ghost `ghost`, on the count
    /// its entry would start from (mergeFromGhost). Refused, the ghost takes
    /// that count, in its block: the ghost a refused write leaves, without a
    /// write to the table nor a block of its own. A miss or a sweep that
    /// changes the count meanwhile has the decision taken again on what it
    /// left. Read under the caller's guard.
    template<typename Admit>
    static bool refusesOverGhost(GhostBlock& ghost, CacheEntry& fresh, bool room, Admit& admit)
        requires (HasGhost && GhostMergeable<Metadata>)
    {
        uint32_t seen = ghost.count.load(std::memory_order_relaxed);
        for (;;) {
            fresh.metadata.mergeFromGhost(seen);
            if (room && admit.keeps(std::as_const(fresh.metadata), std::as_const(fresh))) return false;
            if (ghost.count.compare_exchange_weak(seen, fresh.metadata.gdsfData().rawCount(),
                                                  std::memory_order_relaxed)) {
                return true;
            }
        }
    }

    /// The end of a refused upsert_admitted: what left the table (the real
    /// entry or the ghost's block it replaced, or its own ghost removed
    /// again), and the new entry if viewed, retired in transit; the new entry
    /// freed otherwise.
    FindResult refusedNew(CacheEntry* new_entry, TaggedEntry new_te, epoch::EpochGuard guard,
                          bool viewed, CacheEntry* replaced, GhostBlock* gone_ghost,
                          bool inserted) {
        {
            auto in_transit = retiresInTransit();
            if (replaced) pool_.Retire(replaced);
            if constexpr (HasGhost) {
                if (gone_ghost) ghostPool().Retire(gone_ghost);
            }
            if (viewed) pool_.Retire(new_entry);
        }
        if (viewed) return {new_te, std::move(guard), inserted, true};
        pool_.Delete(new_entry);
        return {TaggedEntry{}, std::move(guard), inserted, true};
    }

    /// Insert a ghost of `count` and `bytes` (see GhostBlock), only if the
    /// key holds nothing (never replaces a real entry). Returns true if
    /// inserted; false if the key held something already, and the ghost's
    /// block, never published, freed at once. Once in, the ghost changes in
    /// its block only (FindResult::ghost()): its count, raised by a miss or
    /// decayed by a sweep, under a guard taken before it was read.
    bool insert_ghost(const K& key, uint32_t count, uint32_t bytes) requires (HasGhost) {
        auto* ghost = ghostPool().New(count, bytes);
        auto existing = map_.Insert(key, TaggedEntry::fromGhost(ghost));
        if (existing.has_value()) {
            ghostPool().Delete(ghost);
            return false;
        }
        return true;
    }

    /// Insert entry only if key doesn't exist.
    /// Returns true if inserted, false if key already existed.
    /// On failure, the new entry is destroyed immediately (never visible).
    bool insert(const K& key, V value, Metadata meta = {}) {
        auto* new_entry = pool_.New(std::move(value), std::move(meta));
        auto te = TaggedEntry::fromReal(static_cast<EntryHeader*>(new_entry));
        auto existing = map_.Insert(key, te);
        if (existing.has_value()) {
            pool_.Delete(new_entry);
            return false;
        }
        if constexpr (HasGhost) live_count_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    /// Remove entry by key. Retires what the key held: its entry, or its
    /// ghost's block. Returns true if removed.
    bool remove(const K& key) {
        auto old = map_.Remove(key);
        if (!old.has_value()) return false;
        auto te = *old;
        if constexpr (HasGhost) {
            if (te.isReal())
                live_count_.fetch_sub(1, std::memory_order_relaxed);
            if (te.isGhost()) ghostPool().Retire(te.asGhost());
        }
        if (te.isReal()) {
            pool_.Retire(static_cast<CacheEntry*>(te.template asReal<EntryHeader>()));
        }
        return true;
    }

    /// Conditional remove: removes only if pred(entry) returns true.
    /// Used for eviction: prevents removing an entry that was concurrently
    /// replaced by Upsert between a Find and this Remove.
    ///
    /// Atomic: pred is evaluated on the bucket state the removal commits
    /// against, so the key never leaves the map when pred fails (a remove then
    /// re-insert would hide it from a concurrent evict, and re-insert a value
    /// that evict meant to drop). Predicate receives EntryHeader* (only called
    /// for real entries; ghosts are never removed here).
    template<typename Pred>
    bool remove_if(const K& key, Pred&& pred) {
        auto old = map_.Remove_if(key,
            [&](const auto& kv) {
                const TaggedEntry& te = kv.second;
                return te.isReal() && pred(te.template asReal<EntryHeader>());
            },
            [](const auto& kv) { return kv.second; });
        if (!old.has_value()) return false;
        if constexpr (HasGhost) {
            live_count_.fetch_sub(1, std::memory_order_relaxed);
        }
        pool_.Retire(static_cast<CacheEntry*>(old->template asReal<EntryHeader>()));
        return true;
    }

    /// Convenience alias for remove().
    void invalidate(const K& key) { remove(key); }

    // =========================================================================
    // Size
    // =========================================================================

    /// Number of live (non-ghost) entries. When HasGhost = false, equivalent
    /// to totalEntries(). Uses relaxed atomics (same approximation as totalMemory).
    long size() {
        if constexpr (HasGhost) return live_count_.load(std::memory_order_relaxed);
        else return map_.size();
    }

    /// Total entries in the map (live + ghost). For diagnostics/tests.
    long totalEntries() { return map_.size(); }

    long num_buckets() { return map_.num_buckets(); }

    // =========================================================================
    // Growth
    // =========================================================================

    /// Hands the table's growth to the maintenance thread (see
    /// GDSFPolicy::growLocked): from then on, an insertion that finds its
    /// bucket overfull asks for the larger version and goes on, its key in
    /// the bucket's overflow list; the maintenance thread makes the version,
    /// links it, and copies the blocks no write copies first. Called once, as
    /// the tier enrolls, before the map is shared. The map is set to grow so
    /// before the maintenance thread is given it: it steps the tables it has
    /// at each of its turns, this one from its enrollment on.
    /// Without it, the insertion makes the version itself.
    void growOnMaintenanceThread() {
        map_.defer_growth(&GDSFPolicy::askForGrowth);
        GDSFPolicy::instance().enrollTable({
            .table = &map_,
            .bytes = +[](void* t) { return static_cast<MapType*>(t)->current_table_bytes(); },
            .wanted = +[](void* t) { return static_cast<MapType*>(t)->wanted_growth_bytes(); },
            .grow = +[](void* t, bool may_create, std::chrono::steady_clock::time_point until) {
                return static_cast<MapType*>(t)->grow_step(may_create, until);
            },
        });
    }

    /// Compute which chunk a key would fall into (uses ParlayHash's bucket mapping).
    /// Best-effort: may be briefly inconsistent during ParlayHash resize.
    long chunk_for_key(const K& key, long n_chunks) {
        long nb = map_.num_buckets();
        long chunk_size = (nb + n_chunks - 1) / n_chunks;
        long bucket = map_.bucket_for_key(key);
        return bucket / chunk_size;
    }

    /// Compute which chunk a pre-computed hash falls into (avoids re-hashing).
    /// Uses ParlayHash's high-bit bucket mapping: (hash >> (48 - log2(size))) & (size - 1).
    /// Use with get_hash(make_key(key)) for single-hash lookup + chunk computation.
    long chunk_for_hash(size_t hash, long n_chunks) {
        long nb = map_.num_buckets();
        long chunk_size = (nb + n_chunks - 1) / n_chunks;
        int num_bits = std::countr_zero(static_cast<unsigned long>(nb));
        long bucket = static_cast<long>(
            (hash >> (48 - num_bits)) & static_cast<size_t>(nb - 1));
        return bucket / chunk_size;
    }

    // =========================================================================
    // Chunk-based cleanup
    // =========================================================================

    // A scan reads one table version, loaded once under its guard: the range
    // it computes on that version names the same keys until it ends, since a
    // bucket copied meanwhile to a larger version is followed into the buckets
    // it was split into (see MapType::current_version). A chunk is a prefix
    // of the key's hash as long as the version has n_chunks buckets or more.
    //
    // A cleanup reads its buckets in morsels, each under a guard of its own:
    // one guard through a whole chunk (hundreds of milliseconds on a large
    // cache) would hold back the epoch, and the release of everything every
    // thread retires, for as long. Between two morsels, and every so many
    // removals, the maintenance thread frees a slice of what it retired and
    // reads the cached bytes again (GDSFPolicy::betweenMorsels). What the
    // predicate keeps of an entry outlives the morsel: the keys to remove are
    // copied out of the table.

    /// The buckets a cleanup reads under one guard: about a millisecond.
    static constexpr long kMorselBuckets = 4096;
    /// The removals a cleanup makes between two calls of
    /// GDSFPolicy::betweenMorsels, each under its own guard.
    static constexpr size_t kMorselRemovals = 4096;

    /// Cleanup a specific chunk of buckets. Pred: bool(const K&, TaggedEntry).
    /// Returns number of entries removed.
    template<typename Pred>
    size_t cleanup_chunk(long chunk, long n_chunks, Pred&& pred) {
        // The keys to remove, copied out of the table: counted while held.
        LedgerList<K, kCountsBytes> to_remove;
        {
            auto guard = epoch::EpochGuard::acquire();
            auto* tv = map_.current_version();
            const long nb = MapType::num_buckets(tv);
            const long chunk_size = (nb + n_chunks - 1) / n_chunks;
            const long start = chunk * chunk_size;
            const long end = std::min(start + chunk_size, nb);
            scanStarts(chunk);
            scanMorsels(guard, tv, start, end, [&](const K& key, TaggedEntry te) {
                if (pred(key, te)) to_remove.push_back(key);
            });
        }

        return removeAll(to_remove);
    }

    /// Advance the round-robin cursor and return the chunk index.
    /// Use with cleanup_chunk() when work must be inserted between
    /// cursor advance and cleanup (e.g., flushing thread-local counters).
    long advance_cleanup_cursor(long n_chunks) {
        return cleanup_cursor_.fetch_add(1, std::memory_order_relaxed) % n_chunks;
    }

    /// Cleanup the next chunk (round-robin cursor). Returns entries removed.
    template<typename Pred>
    size_t cleanup_next_chunk(long n_chunks, Pred&& pred) {
        long chunk = advance_cleanup_cursor(n_chunks);
        return cleanup_chunk(chunk, n_chunks, std::forward<Pred>(pred));
    }

    /// Cleanup all buckets. Returns total entries removed.
    template<typename Pred>
    size_t full_cleanup(Pred&& pred) {
        LedgerList<K, kCountsBytes> to_remove;
        {
            auto guard = epoch::EpochGuard::acquire();
            auto* tv = map_.current_version();
            const long nb = MapType::num_buckets(tv);
            scanStarts(-1);
            scanMorsels(guard, tv, 0, nb, [&](const K& key, TaggedEntry te) {
                if (pred(key, te)) to_remove.push_back(key);
            });
        }
        return removeAll(to_remove);
    }

    /// Visit every entry, read-only, in morsels as a cleanup reads them: an
    /// entry is valid for the call that visits it. Fn: void(const K&,
    /// TaggedEntry). Linear in the table.
    template<typename Fn>
    void for_each(Fn&& fn) {
        auto guard = epoch::EpochGuard::acquire();
        auto* tv = map_.current_version();
        const long nb = MapType::num_buckets(tv);
        scanStarts(-1);
        scanMorsels(guard, tv, 0, nb, fn);
    }

    /// While it lives, what the calling thread retires from this map's pools
    /// (its entries, its ghosts' blocks, parlay's links and nodes) is no
    /// longer cached, but held until the epoch frees it, which a reader that
    /// holds a guard can delay past the next sweeps: counted in transit until
    /// then (see L1Ledger). For what a sweep gives up: its evictions, the
    /// ghosts it drops, and the buckets its insertions of ghosts rewrite.
    /// Each block retired meanwhile is read once more; no retire outside its
    /// scope pays for it.
    class RetiresInTransit {
    public:
        explicit RetiresInTransit(ChunkMap& map) : map_(map) {
            if constexpr (kCountsBytes) {
                entries_ = map_.pool_.weigh_retires(true);
                links_ = map_.map_.m.link_pool->weigh_retires(true);
                if constexpr (kIndirectKeys) nodes_ = map_.map_.entries_.data_pool->weigh_retires(true);
                if constexpr (HasGhost) ghosts_ = ghostPool().weigh_retires(true);
            }
        }
        ~RetiresInTransit() {
            if constexpr (kCountsBytes) {
                map_.pool_.weigh_retires(entries_);
                map_.map_.m.link_pool->weigh_retires(links_);
                if constexpr (kIndirectKeys) map_.map_.entries_.data_pool->weigh_retires(nodes_);
                if constexpr (HasGhost) ghostPool().weigh_retires(ghosts_);
            }
        }
        RetiresInTransit(const RetiresInTransit&) = delete;
        RetiresInTransit& operator=(const RetiresInTransit&) = delete;

    private:
        ChunkMap& map_;
        // The settings it found, restored as it ends: scopes nest.
        bool entries_ = false, links_ = false, nodes_ = false, ghosts_ = false;
    };

    [[nodiscard]] RetiresInTransit retiresInTransit() { return RetiresInTransit{*this}; }

    /// Frees up to `n` blocks from each of the map's pools (its entries, its
    /// ghosts' blocks, parlay's links and, for keys kept behind a pointer, its
    /// nodes) of what
    /// the calling thread retired there and no reader can still see, as its
    /// next retires into each would. For the maintenance thread, which frees
    /// what its sweeps retired a slice at a time, not at its next sweep.
    /// Returns what its lists there still hold. Pools shared by the maps of
    /// one key type are freed by any of them.
    epoch::retired_left releaseRetired(size_t n) {
        epoch::retired_left left = pool_.release_retired(n);
        auto add = [&left](epoch::retired_left more) {
            left.ready = left.ready || more.ready;
            left.waiting = left.waiting || more.waiting;
        };
        add(map_.m.link_pool->release_retired(n));
        if constexpr (kIndirectKeys) add(map_.entries_.data_pool->release_retired(n));
        if constexpr (HasGhost) add(ghostPool().release_retired(n));
        return left;
    }

    /// Force a GC cycle on the epoch pool.
    void collect() {
        pool_.collect();
    }

    /// Immediately reclaim all retired entries safe to free.
    void reclaim() {
        pool_.reclaim();
    }

    /// Find which chunk a key belongs to (test-only, O(num_buckets)).
    /// Returns -1 if key is not found.
    long key_chunk(const K& key, long n_chunks) {
        auto guard = epoch::EpochGuard::acquire();
        auto* tv = map_.current_version();
        const long nb = MapType::num_buckets(tv);
        const long chunk_size = (nb + n_chunks - 1) / n_chunks;
        for (long i = 0; i < nb; ++i) {
            bool found = false;
            MapType::for_each_bucket(tv, i, [&](const K& k, TaggedEntry) {
                if (k == key) found = true;
            });
            if (found) return i / chunk_size;
        }
        return -1;
    }

private:
    /// The new entry's metadata takes over the access history of the key's
    /// previous entry, or of its ghost, where the metadata keeps one.
    static void mergeHistory(Metadata& fresh, const TaggedEntry& previous) {
        if constexpr (Mergeable<Metadata>) {
            if (previous.isReal()) fresh.mergeFrom(previous.template asReal<EntryHeader>()->metadata);
        }
        if constexpr (HasGhost && GhostMergeable<Metadata>) {
            if (previous.isGhost()) fresh.mergeFromGhost(previous.ghostCount());
        }
    }

    // What the map's pools report to the L1 ledger: each entry at its own
    // count, each node of a key kept behind a pointer, each overflow link;
    // and what a sweep gives up, in transit until freed (see
    // RetiresInTransit).
    static constexpr epoch::pool_accounting<CacheEntry> kEntryAccounting{
        &kL1Ledger, &Layout::weighEntry, &kL1Transit};
    static constexpr epoch::pool_accounting<typename Layout::Node> kNodeAccounting{
        &kL1Ledger, &Layout::weighNode, &kL1Transit};
    static constexpr epoch::pool_accounting<typename Layout::Link> kLinkAccounting{
        &kL1Ledger, &Layout::weighLink, &kL1Transit};
    static constexpr epoch::pool_accounting<GhostBlock> kGhostAccounting{
        &kL1Ledger, &Layout::weighGhost, &kL1Transit};

    /// Removes the keys a cleanup selected; returns how many it removed. What
    /// it retires is in transit until freed (see RetiresInTransit): the bytes
    /// the L1 caches drop as the keys go.
    size_t removeAll(const LedgerList<K, kCountsBytes>& keys) {
        auto in_transit = retiresInTransit();
        size_t removed = 0, done = 0;
        for (const auto& key : keys) {
            if (remove(key)) ++removed;
            if (++done % kMorselRemovals == 0) GDSFPolicy::betweenMorsels();
        }
        return removed;
    }

    /// Reads buckets [start, end) of version `tv` into f(key, te), a morsel of
    /// kMorselBuckets under each guard: `guard`, held as it starts, is
    /// released and taken again between two, where the maintenance thread
    /// looks at the epoch. `tv` stays allocated meanwhile (see
    /// MapType::current_version).
    template<typename F>
    static void scanMorsels(epoch::EpochGuard& guard, typename MapType::table_version* tv,
                            long start, long end, F&& f) {
        for (long from = start; from < end; from += kMorselBuckets) {
            if (from != start) {
                guard = epoch::EpochGuard{};
                GDSFPolicy::betweenMorsels();
                guard = epoch::EpochGuard::acquire();
            }
            const long to = std::min(from + kMorselBuckets, end);
            for (long i = from; i < to; ++i) {
                MapType::prefetch_bucket(tv, i + 1);
                MapType::for_each_bucket(tv, i, f);
            }
        }
    }

    // The table, which reports its versions to the L1 ledger when entries are
    // counted. Every map of one key type shares parlay's link and node pools;
    // in a build with GDSF every tier counts, so the first map of a key type
    // gives them their accounting before any map of that type allocates from
    // them (a later map sets the same again). Allocated on the heap and never
    // freed, like the entry pool (see ~ChunkMap).
    static MapType& makeMap(long initial_size) {
        if constexpr (kCountsBytes) {
            auto& map = *new MapType(initial_size, false, &kL1Ledger);
            map.m.link_pool->set_accounting(&kLinkAccounting);
            if constexpr (kIndirectKeys) map.entries_.data_pool->set_accounting(&kNodeAccounting);
            return map;
        } else {
            return *new MapType(initial_size, false, nullptr);
        }
    }

    // memory_pool allocated on the heap and intentionally never freed.
    // ChunkMap instances are static singletons; during static destruction
    // parlay's pool of thread ids may already be destroyed, and ~memory_pool
    // counts the workers, which would crash. With CountsBytes, it
    // reports each entry to the L1 ledger from its construction to its
    // destruction, retired or not.
    static epoch::memory_pool<CacheEntry>& shared_pool() {
        static auto* p = [] {
            auto* pool = new epoch::memory_pool<CacheEntry>();
            if constexpr (kCountsBytes) pool->set_accounting(&kEntryAccounting);
            return pool;
        }();
        return *p;
    }

    // The ghosts' blocks, in a pool of their own, allocated on the heap and
    // never freed, as the entry pool. With CountsBytes, it reports each block
    // to the L1 ledger from its construction to its destruction.
    static epoch::memory_pool<GhostBlock>& ghostPool() requires (HasGhost) {
        static auto* p = [] {
            auto* pool = new epoch::memory_pool<GhostBlock>();
            if constexpr (kCountsBytes) pool->set_accounting(&kGhostAccounting);
            return pool;
        }();
        return *p;
    }

    // Test builds: runs once a scan holds its version and its range, before
    // it reads a bucket; `chunk` is the chunk scanned, -1 for the whole table.
    void scanStarts([[maybe_unused]] long chunk) {
#ifdef RELAIS_BUILDING_TESTS
        if (const auto* hook = scan_hook_.load(std::memory_order_acquire))
            (*hook)(this, chunk);
#endif
    }

    MapType& map_;
    epoch::memory_pool<CacheEntry>& pool_ = shared_pool();
    std::atomic<long> cleanup_cursor_{0};
    // Approximate diagnostic counter (relaxed atomics, no cross-thread sync guarantee)
    std::atomic<long> live_count_{0};

#ifdef RELAIS_BUILDING_TESTS
    // One hook for every map of this type, given the map scanned: outside
    // the object, so that a test build lays the map out as a release build.
    using ScanHook = std::function<void(const ChunkMap*, long)>;
    static inline std::atomic<const ScanHook*> scan_hook_{nullptr};
    friend struct ::relais_test::TestInternals;
#endif
};

}  // namespace jcailloux::relais::cache::detail

#endif  // JCX_RELAIS_CACHE_CHUNK_MAP_H

#ifndef JCX_RELAIS_CACHE_CACHETIER_H
#define JCX_RELAIS_CACHE_CACHETIER_H

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "jcailloux/relais/cache/ChunkMap.h"
#include "jcailloux/relais/cache/CacheMetadata.h"
#include "jcailloux/relais/cache/EpochAdvancer.h"
#include "jcailloux/relais/cache/GDSFPolicy.h"
#include "jcailloux/relais/cache/ShapeCosts.h"
#include "jcailloux/relais/cache/TaggedEntry.h"
#include "jcailloux/relais/runtime/CachedClock.h"
#include "jcailloux/relais/runtime/RuntimeThread.h"
#include "jcailloux/relais/io/Task.h"

#include <utils/epoch.h>

#ifdef RELAIS_BUILDING_TESTS
namespace relais_test { struct TestInternals; }
#endif

namespace jcailloux::relais::cache::detail {

// =============================================================================
// Feature detection concepts
// =============================================================================

/// Metadata that supports GDSF scoring (has access_count via gdsfData()).
template<typename M>
concept GDSFAware = requires(M& m) {
    { m.gdsfData() } -> std::same_as<GDSFScoreData&>;
};

/// Metadata that supports TTL expiration.
template<typename M>
concept Expirable = requires(const M& m, uint32_t now_sec) {
    { m.isExpired(now_sec) } -> std::same_as<bool>;
};

/// Metadata that names the statement shape its entry was read by (a list
/// page): the entry is weighed at that shape's cost (see ShapeCosts). An
/// entry whose metadata names none is weighed at shape 0's, the read by key.
template<typename M>
concept Shaped = requires(const M& m) {
    { m.shape } -> std::convertible_to<uint32_t>;
};

// =============================================================================
// CacheTier<Key, Value, Metadata> — unified L1 cache with GDSF + ghosts
// =============================================================================
//
// Encapsulates the full L1 cache mechanics: ChunkMap storage, GDSF scoring,
// ghost admission control, TTL expiration, inflight dedup, and cleanup.
//
// LocalRepo and ListCache become thin domain wrappers around this.
//
// Template parameters:
//   Key      — lookup key (int64_t, tuple, std::string, ...)
//   Value    — stored value (Entity, ListWrapper, ...)
//   Metadata — per-entry metadata (CacheMetadata variants, ListCacheMetadataImpl)
//
// Feature detection:
//   - GDSFAware<Metadata>      → ghost entries, admission control, GDSF scoring
//   - Expirable<Metadata>      → TTL expiration checks
//
// With GDSF, an entry is counted in bytes (see EntryLayout), and every block
// the L1 holds reported to the L1 ledger (see L1Ledger): the entries and the
// table, and what the tier keeps beside them, which no score weighs: the
// values it served without storing them (transientPool), the fetches in
// flight (one shared state per key and its waiters), the ghosts a sweep
// collects in its chunk, and the statement shapes its entries are read by.
//
// With GDSF, an entry's score is its count × its cost / its bytes. Its cost
// is the time PostgreSQL takes to execute the statement shape it is read by
// (see ShapeCosts): the read by key for an entity, its page's statement for a
// list page, read off some executions of each shape by the server itself.
// What a miss waits for besides (network, queueing, the batch) is not a cost
// of the entry: under load it would measure when misses happen.
//

template<typename Key, typename Value, typename Metadata>
class CacheTier {
public:
    static constexpr bool kHasGDSF = GDSFAware<Metadata> && GDSFPolicy::enabled;
    static constexpr bool kHasGhosts = kHasGDSF;
    static constexpr bool kHasTTL = Expirable<Metadata>;
    static constexpr bool kHasCleanup = kHasGDSF || kHasTTL;

    using Map = ChunkMap<Key, Value, Metadata, kHasGhosts, /*CountsBytes=*/kHasGDSF>;

    /// The statement shapes the entries are read by, with their costs (with
    /// GDSF).
    struct NoCosts {};
    using Costs = std::conditional_t<kHasGDSF, ShapeCosts<true>, NoCosts>;

    /// The shape an entry is weighed at (see Shaped).
    static uint32_t shapeOf([[maybe_unused]] const Metadata& m) noexcept {
        if constexpr (Shaped<Metadata>) return m.shape;
        else return 0;
    }

    /// The bytes an entry costs the cache, the denominator of its score: the
    /// entry, and what its key costs the table (Map::slotBytes). A value is
    /// weighed the same when it is admitted, when it is swept, and when it
    /// waits as a ghost (GhostBlock::bytes).
    [[nodiscard]] static size_t scoredBytes(const Key& key, size_t entry_bytes) {
        return entry_bytes + Map::slotBytes(key);
    }

    // =========================================================================
    // Hit — result of a cache lookup
    // =========================================================================

    struct Hit {
        Value* value = nullptr;
        Metadata* meta = nullptr;
        epoch::EpochGuard guard;
        size_t key_hash = 0;  // hash of the key, for caller chunk_id computation

        explicit operator bool() const noexcept { return value != nullptr; }
    };

    // =========================================================================
    // Construction
    // =========================================================================

    CacheTier() {
        runtime::detail::RuntimeThread::ensureStarted();
        // relais-clock advances the epoch for every thread from now on.
        detail::EpochAdvancer::ensureStarted();
        // The first L1 built tells whether the build and the budget go
        // together: GDSF holds the L1 at the budget.
        GDSFPolicy::instance().warnOfUnpairedBudget();
        // The allocator's size classes are read before the first entry is
        // weighed: no request pays for the read.
        if constexpr (kHasGDSF) (void)relais::detail::BlockSizes::process();
    }

    ~CacheTier() = default;

    CacheTier(const CacheTier&) = delete;
    CacheTier& operator=(const CacheTier&) = delete;
    CacheTier(CacheTier&&) = delete;
    CacheTier& operator=(CacheTier&&) = delete;

    // =========================================================================
    // Hot path — synchronous, zero alloc
    // =========================================================================

    /// Find by key. Ghost → miss, TTL expired → evict, GDSF access_count++.
    /// Hit carries key_hash for caller-side chunk_id computation (single-hash).
    Hit find(const Key& key) {
        auto hk = Map::make_key(key);
        auto result = map_.find(hk);
        if (!result) return {};

        // Ghost: treated as miss (slow path handles admission)
        if constexpr (kHasGhosts) {
            if (result.isGhost()) return {};
        }

        auto* ce = result.asReal();

        // TTL check
        if constexpr (kHasTTL) {
            if (ce->metadata.isExpired(runtime::detail::CachedClock::now())) {
                map_.remove_if(key, [ce](auto* e) { return e == ce; });
                return {};
            }
        }

        // GDSF access count bump
        // Relaxed OK: best-effort counter, cleanup is single-threaded per chunk
        if constexpr (kHasGDSF) {
            ce->metadata.gdsfData().access_count.fetch_add(
                GDSFScoreData::kCountScale, std::memory_order_relaxed);
        }

        return Hit{&ce->value, &ce->metadata, std::move(result.guard),
                    Map::get_hash(hk)};
    }

    // =========================================================================
    // Store / evict
    // =========================================================================

    /// Upsert value + metadata: the store of a write. Returns Hit pointing to
    /// the stored entry. With GDSF, the copy takes over the count of the
    /// key's previous copy, or of its ghost, less a write's penalty (see
    /// GDSFScoreData::inheritedCount); a key the L1 has no trace of starts
    /// from `m`'s. It goes in while the budget lets it (see WriteAdmission):
    /// refused, a key the L1 held a copy or a ghost of keeps a ghost with
    /// that count instead, its copy evicted, a key it held nothing of gets
    /// nothing, and the Hit points at the value uncached (no metadata),
    /// readable under its guard. Ticks the sweep counter, as a fill does: a
    /// load that only writes is swept all the same, back under the budget
    /// and rid of its expired entries. A value read from the database goes
    /// through admitFill instead.
    Hit store(const Key& key, Value&& v, Metadata m) {
        auto hk = Map::make_key(key);
        auto r = storeEntry(hk, key, std::move(v), std::move(m), /*viewed=*/true);
        auto* ce = r.asReal();
        return Hit{&ce->value, r.was_refused ? nullptr : &ce->metadata, std::move(r.guard),
                   Map::get_hash(hk)};
    }

    /// store(), for a write whose caller does not read the row back (an
    /// update): the same Hit when the copy goes in; refused, an empty Hit,
    /// and the copy, which no reader ever saw, freed at once. A reader that
    /// holds the epoch for long holds back none of what such writes refuse.
    Hit storeUnviewed(const Key& key, Value&& v, Metadata m) {
        auto hk = Map::make_key(key);
        auto r = storeEntry(hk, key, std::move(v), std::move(m), /*viewed=*/false);
        auto* ce = r.asReal();
        if (!ce) return {};
        return Hit{&ce->value, &ce->metadata, std::move(r.guard), Map::get_hash(hk)};
    }

    /// The store of store() and storeUnviewed(): with GDSF, the copy passes
    /// the write's admission (see ChunkMap::upsert_admitted), and the room
    /// it took goes back to its thread's share if its score turns it away.
    typename Map::FindResult storeEntry(const typename Map::hashed_key& hk, const Key& key,
                                        Value&& v, Metadata m, bool viewed) {
        if constexpr (kHasGDSF) {
            WriteAdmission admit{key, GDSFPolicy::instance(), costs_};
            auto r = map_.upsert_admitted(key, hk, std::move(v), std::move(m), admit, viewed);
            if (r.was_refused && admit.took_room) admit.policy.giveBackRoom(admit.room_bytes);
            // After the store: the sweep this tick may ask for sees the entry.
            tickSweep();
            return r;
        } else {
            auto r = map_.upsert(hk, std::move(v), std::move(m));
            tickSweep();
            return r;
        }
    }

    /// What a write's copy passes to go in (with GDSF): room under the cap,
    /// taken from the calling thread's share at the entry's bytes and its
    /// key's (GDSFPolicy::takeRoom); and, while the L1 caches more than the
    /// sweeps' target, the score it would start from, its count after a
    /// period of decay, against the eviction threshold, as a fill's. Under
    /// the target, a write keeps its copy whatever its score. The state is
    /// read once, as the write starts. Without a budget, nothing to pass:
    /// the entry's bytes, which it may weigh again on its blocks, are not
    /// read.
    struct WriteAdmission {
        const Key& key;
        GDSFPolicy& policy;
        const Costs& costs;
        bool by_score = policy.isAboveTarget();
        float threshold = by_score ? policy.threshold() : 0.0f;
        uint64_t room_bytes = 0;  // read by room(), with a budget
        bool took_room = false;

        bool scores() const { return by_score; }
        bool room(const typename Map::CacheEntry& fresh) {
            if (policy.maxMemory() == 0) return true;
            room_bytes = scoredBytes(key, fresh.bytes());
            took_room = policy.takeRoom(room_bytes);
            return took_room;
        }
        // Above the target only, a budget set: room() read the bytes.
        bool keeps(const Metadata& merged, const typename Map::CacheEntry&) const {
            if (!by_score) return true;
            const float score = static_cast<float>(merged.gdsfData().rawCount())
                              * policy.decayRate() * costs.micros(shapeOf(merged))
                              / static_cast<float>(std::max<uint64_t>(room_bytes, 1));
            return score >= threshold;
        }
        // Refused only with a budget: room() read the bytes.
        uint32_t ghostBytes(const typename Map::CacheEntry&) const {
            return saturate32(room_bytes);
        }
    };

    /// Count one addition of memory toward the maintenance sweep, which the
    /// maintenance thread runs on one chunk every few hundred ticks: a store
    /// read from the database or written, or a list modification tracked. A
    /// tier with nothing to sweep pays nothing.
    static void tickSweep() {
        if constexpr (kHasCleanup) GDSFPolicy::instance().tickInsertion();
    }

    /// Remove real entry + ghost for the given key.
    void evict(const Key& key) {
        if constexpr (kHasGhosts) {
            // Remove ghost if present, then invalidate real
            auto r = map_.find(key);
            if (r && r.isGhost()) {
                map_.remove(key);
            }
        }
        map_.invalidate(key);
    }

    /// Conditional eviction: remove entry only if the value pointer matches,
    /// atomically (a newer entry stored meanwhile stays).
    void evictIfSame(const Key& key, const Value* expected) {
        map_.remove_if(key, [expected](auto* header) {
            auto* ce = static_cast<typename Map::CacheEntry*>(header);
            return &ce->value == expected;
        });
    }

    /// The recheck a value read from the database passes, in two checks
    /// around its store (see admitFill). admits(), before the store: false
    /// sends the value to the caller uncached (a write landed during the
    /// fetch). keeps(value, metadata), once it is stored and behind a seq_cst
    /// fence: false evicts the entry again (a write landed between the first
    /// check and the store). AlwaysAdmit, the default, has nothing to recheck:
    /// no fence, no second check.
    struct AlwaysAdmit {
        static constexpr bool admits() noexcept { return true; }
        static constexpr bool keeps(const Value&, const Metadata&) noexcept { return true; }
    };

    /// The admission of a value read from the database, one decision for
    /// every fill (find, findMany, a list page):
    ///   1. the gate's first check (see AlwaysAdmit);
    ///   2. with GDSF: the count the entry would start from (its ghost's,
    ///      raised by this access); the score it would have after a period
    ///      of decay, against the eviction threshold (it would survive the
    ///      next sweep); and room under the cap, from the calling thread's
    ///      share (GDSFPolicy::takeRoom). A value that fails either is not
    ///      stored: a newcomer leaves a ghost, which counts its next
    ///      accesses;
    ///   3. a tick of the maintenance sweep, when the value is stored, when a
    ///      newcomer is ghosted, or when a ghost qualifies but finds no room
    ///      (demand for room); a ghost read again without qualifying ticks
    ///      nothing;
    ///   4. the store, which takes the ghost's count, then the gate's second
    ///      check.
    ///
    /// Returns the stored entry, `v` moved from; or an empty Hit, `v` left
    /// intact, which the caller serves uncached its own way (transientHit, or
    /// a view that owns it). `shape` is the statement shape the value was read
    /// by (see ShapeCosts), whose cost its score takes: 0, the read by key,
    /// for an entity; the shape the metadata names for a list page.
    /// `make_meta()` builds the entry's metadata, only once the value is to be
    /// stored.
    template<typename MakeMeta, typename Gate = AlwaysAdmit>
    Hit admitFill(const Key& key, Value& v, [[maybe_unused]] uint32_t shape,
                  MakeMeta&& make_meta, const Gate& gate = {}) {
        if (!gate.admits()) return {};

        [[maybe_unused]] uint32_t count = 0;
        [[maybe_unused]] bool has_ghost = false;
        if constexpr (kHasGDSF) {
            auto& policy = GDSFPolicy::instance();

            // What the entry would cost (independent of the ghost lookup).
            const uint32_t est_bytes = saturate32(scoredBytes(key, Map::entryBytes(v)));

            // Scoped: the guard the lookup holds keeps what a concurrent sweep
            // retires allocated, and counted by the L1 ledger, until released.
            // A ghost counts this access in its block, which the guard keeps
            // readable though the ghost leaves the table meanwhile: the table
            // is not written.
            {
                auto found = map_.find(key);
                count = GDSFScoreData::kCountScale;
                if (GhostBlock* ghost = found.ghost()) {
                    has_ghost = true;
                    count += ghost->count.fetch_add(GDSFScoreData::kCountScale,
                                                    std::memory_order_relaxed);
                    ghost->bytes.store(est_bytes, std::memory_order_relaxed);
                }
            }

            const float score = static_cast<float>(count) * policy.decayRate()
                              * costs_.micros(shape)
                              / static_cast<float>(std::max(est_bytes, uint32_t{1}));
            const bool qualifies = score >= policy.threshold();
            if (!qualifies || !policy.takeRoom(est_bytes)) {
                if (!has_ghost) {
                    map_.insert_ghost(key, count, est_bytes);
                    tickSweep();
                } else if (qualifies) {
                    tickSweep();
                }
                return {};
            }
            tickSweep();
        } else {
            tickSweep();
        }

        auto meta = make_meta();  // before the store moves `v` away
        auto hk = Map::make_key(key);
        auto r = map_.upsert(hk, std::move(v), std::move(meta));
        if constexpr (kHasGDSF) {
            // The store took the ghost's count as a write does; a fill counts
            // this access on top of it, the count it was scored with.
            if (has_ghost) {
                r.entry()->metadata.gdsfData().access_count.store(
                    count, std::memory_order_relaxed);
            }
        }
        auto* ce = r.asReal();

        // The first check is a check-then-act: a write on another thread can
        // land and evict between it and the store, and the store then outlives
        // the evict. The second check, after the store, closes the gap: either
        // it sees the write and removes this entry (only this one: a newer
        // store is kept), or the write comes after the store and its eviction,
        // sequenced after it, finds the entry. The fence orders the store
        // before the gate's reload; the write carries the matching fence after
        // it is published. The returned Hit's guard keeps the value readable.
        if constexpr (!std::is_same_v<Gate, AlwaysAdmit>) {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (!gate.keeps(std::as_const(ce->value), std::as_const(ce->metadata)))
                evictIfSame(key, &ce->value);
        }
        return Hit{&ce->value, &ce->metadata, std::move(r.guard), Map::get_hash(hk)};
    }

    /// Return a value to the caller WITHOUT caching it — kept alive by the
    /// returned EpochGuard in the transient pool. Used when a fill is not
    /// stored (see admitFill) or a store-through is refused.
    Hit transientHit(Value&& v) {
        auto guard = epoch::EpochGuard::acquire();
        auto* ptr = transientPool().New(std::move(v));
        transientPool().Retire(ptr);
        return Hit{ptr, nullptr, std::move(guard)};
    }

    // =========================================================================
    // Cold path — async, deduped, GDSF admission
    // =========================================================================

    /// Find in cache or fetch asynchronously. Coalescences concurrent misses.
    ///
    /// Fetcher: () -> Task<optional<Value>>
    /// MetaBuilder: (const Value&) -> Metadata
    /// AdmitGate: the recheck of the fill (see AlwaysAdmit), always-admit by
    ///   default.
    ///
    /// Returns Hit pointing to the cached entry, or empty if not found. A
    /// value the admission does not store (see admitFill) is returned through
    /// the transient pool.
    template<typename Fetcher, typename MetaBuilder, typename AdmitGate = AlwaysAdmit>
    io::Task<Hit> findOrFetch(const Key& key, Fetcher&& f, MetaBuilder&& mb,
                              AdmitGate gate = {}) {
        auto [entry, is_leader] = inflightMap().acquire(key);

        if (is_leader) {
            Hit result;
            try {
                result = co_await fetchAndAdmit(
                    key, std::forward<Fetcher>(f), std::forward<MetaBuilder>(mb),
                    gate);
                {
                    std::lock_guard lk(entry->mu);
                    entry->outcome = result
                        ? InflightEntry::Outcome::found
                        : InflightEntry::Outcome::not_found;
                    // Release: publishes outcome to follower coroutines
                    entry->done.store(true, std::memory_order_release);
                }
            } catch (...) {
                {
                    std::lock_guard lk(entry->mu);
                    entry->outcome = InflightEntry::Outcome::error;
                    entry->error = std::current_exception();
                    // Release: publishes outcome to follower coroutines
                    entry->done.store(true, std::memory_order_release);
                }
                for (auto h : entry->waiters) h.resume();
                inflightMap().erase(key);
                throw;
            }

            typename InflightEntry::Waiters to_resume;
            {
                std::lock_guard lk(entry->mu);
                to_resume = std::move(entry->waiters);
            }
            for (auto h : to_resume) h.resume();
            inflightMap().erase(key);
            co_return result;
        }

        // Follower: wait for leader
        co_await DedupAwaiter{entry};

        switch (entry->outcome) {
        case InflightEntry::Outcome::found: {
            auto hit = find(key);
            if (hit) co_return hit;
            // Evicted between leader store and follower read — fallback
            co_return co_await fetchAndAdmit(
                key, std::forward<Fetcher>(f), std::forward<MetaBuilder>(mb),
                gate);
        }
        case InflightEntry::Outcome::not_found:
            co_return Hit{};
        case InflightEntry::Outcome::error:
            std::rethrow_exception(entry->error);
        default:
            co_return Hit{};
        }
    }

    // =========================================================================
    // Cleanup
    // =========================================================================

    /// Context passed to cleanup predicates. The ghosts to insert once the
    /// chunk is done, each with a copy of its key, are counted while held
    /// (see LedgerList).
    struct CleanupContext {
        uint32_t now_sec;
        float threshold;
        struct GhostCandidate { Key key; uint32_t count; uint32_t bytes; };
        using GhostCandidates = LedgerList<GhostCandidate, kHasGDSF>;
        GhostCandidates* ghost_candidates = nullptr;
        // The periods of activity since the chunk's last sweep (see ChunkAging).
        Decay decay{};
        // The cost of the read by key, read as the sweep starts: the cost of
        // every entry whose metadata names no shape.
        float key_read_cost = 0.0f;
        // What evicting the entry the predicate weighed last frees, and what
        // the scan selected for eviction frees (GDSFPolicy::recordEvicted),
        // at each one's own count, as the histogram records it.
        size_t entry_bytes = 0;
        uint64_t evicted = 0;
    };

    struct SweepResult {
        size_t removed = 0;  // entries removed from the map
        long chunk_id = -1;  // -1: nothing to sweep on this tier
    };

    /// Sweep one chunk. chunk_id is determined by GDSFPolicy (global cursor).
    /// ExtraPred(key, meta, value, chunk_id) → bool adds domain-specific eviction.
    /// Returns the entries removed, and chunk_id for post-sweep operations
    /// (e.g., drainChunk).
    template<typename ExtraPred>
    SweepResult sweepChunk(long chunk_id, ExtraPred&& extra) {
        return sweepChunk(chunk_id, GDSFPolicy::instance().chunkCount(),
                          std::forward<ExtraPred>(extra));
    }

    /// Sweep chunk `chunk_id` of the buckets split in `n_chunks`, for a caller
    /// that counts its own chunks (a list cache and its tracker).
    template<typename ExtraPred>
    SweepResult sweepChunk(long chunk_id, long n_chunks, ExtraPred&& extra) {
        if constexpr (!kHasCleanup) {
            return {};
        } else {
            assert(map_.num_buckets() >= n_chunks);
            auto& policy = GDSFPolicy::instance();
            CleanupContext ctx{runtime::detail::CachedClock::now(),
                               kHasGDSF ? policy.threshold() : 0.0f};

            typename CleanupContext::GhostCandidates candidates;
            if constexpr (kHasGDSF) {
                ctx.ghost_candidates = &candidates;
                assert(n_chunks <= static_cast<long>(ChunkAging::kChunks));
                ctx.decay = aging_.sweep(chunk_id);
                ctx.key_read_cost = costs_.micros(0);
            }

            size_t removed = 0;

            if constexpr (kHasGDSF) {
                removed = map_.cleanup_chunk(chunk_id, n_chunks,
                    [this, &ctx, &extra, chunk_id](const Key& key, auto te) {
                        if (te.isGhost())
                            return ghostCleanupPred(key, te, ctx);
                        auto* ce = static_cast<typename Map::CacheEntry*>(
                            te.template asReal<typename Map::EntryHeader>());
                        const bool out = realCleanupPred(key, *ce, ctx)
                            || extra(key, ce->metadata, ce->value, chunk_id);
                        if (out) ctx.evicted += ctx.entry_bytes;
                        return out;
                    });
                policy.recordEvicted(ctx.evicted);
            } else {
                removed = map_.cleanup_chunk(chunk_id, n_chunks,
                    [this, &ctx, &extra, chunk_id](const Key& key, auto te) {
                        auto* ce = static_cast<typename Map::CacheEntry*>(
                            te.template asReal<typename Map::EntryHeader>());
                        return realCleanupPred(key, *ce, ctx)
                            || extra(key, ce->metadata, ce->value, chunk_id);
                    });
            }

            // Post-sweep: the ghosts of the entries evicted by score. The
            // buckets their insertions rewrite are retired in transit, as the
            // evictions are. What the sweep retires is freed by the
            // maintenance thread, a slice at a time (see
            // GDSFPolicy::releaseOwnRetiredLocked).
            if constexpr (kHasGDSF) {
                auto in_transit = map_.retiresInTransit();
                size_t done = 0;
                for (auto& gc : candidates) {
                    map_.insert_ghost(gc.key, gc.count, gc.bytes);
                    if (++done % Map::kMorselRemovals == 0) GDSFPolicy::betweenMorsels();
                }
            }

            return SweepResult{removed, chunk_id};
        }
    }

    /// Evict the entries of one chunk that pred(key, value) selects; ghosts
    /// stay. Chunks split the buckets as sweepChunk does, in `n_chunks`.
    template<typename Pred>
    size_t evictInChunk(long chunk_id, long n_chunks, Pred&& pred) {
        assert(map_.num_buckets() >= n_chunks);
        size_t removed = map_.cleanup_chunk(chunk_id, n_chunks,
            [&pred](const Key& key, auto te) {
                if constexpr (kHasGhosts) {
                    if (te.isGhost()) return false;
                }
                auto* ce = static_cast<typename Map::CacheEntry*>(
                    te.template asReal<typename Map::EntryHeader>());
                return pred(key, std::as_const(ce->value));
            });
        // Freed by this thread's next retires, once the epoch has moved twice.
        return removed;
    }

    /// Visit the metadata and value of every entry (ghosts skipped),
    /// read-only. Linear in the table: never on a request's path.
    template<typename Fn>
    void forEachEntry(Fn&& fn) {
        map_.for_each([&fn](const Key&, auto te) {
            if constexpr (kHasGhosts) {
                if (te.isGhost()) return;
            }
            auto* ce = static_cast<typename Map::CacheEntry*>(
                te.template asReal<typename Map::EntryHeader>());
            fn(std::as_const(ce->metadata), std::as_const(ce->value));
        });
    }

    // =========================================================================
    // Ghosts
    // =========================================================================

    /// Remove ghost entry only.
    void removeGhost(const Key& key) {
        if constexpr (kHasGDSF) {
            auto r = map_.find(key);
            if (r && r.isGhost()) {
                map_.remove(key);
            }
        }
    }

    // =========================================================================
    // Lifecycle
    // =========================================================================

    /// Hand the table's growth to the maintenance thread (see
    /// ChunkMap::growOnMaintenanceThread), then register with GDSFPolicy for
    /// global sweep coordination, last: the maintenance thread may call the
    /// entry's callbacks, the caller's, on the cache the entry names (see
    /// RepoRegistryEntry), as soon as it is registered.
    void enroll(RepoRegistryEntry desc) {
        if constexpr (kHasGDSF) {
            long nc = GDSFPolicy::instance().chunkCount();
            chunk_bits_ = static_cast<uint8_t>(
                std::countr_zero(static_cast<unsigned long>(nc)));
            chunk_mask_ = static_cast<size_t>(nc - 1);
        }
        if constexpr (kHasCleanup) {
            map_.growOnMaintenanceThread();
            GDSFPolicy::instance().enroll(std::move(desc));
        }
    }

    [[nodiscard]] size_t size() {
        return static_cast<size_t>(map_.size());
    }

    /// The statement shapes the tier's entries are read by, and their costs
    /// (with GDSF).
    [[nodiscard]] auto& costs() requires kHasGDSF { return costs_; }

    /// The cost of shape 0, the read by key, in µs: the time PostgreSQL takes
    /// to read a row by key (0 until a time is read; always 0 without GDSF).
    [[nodiscard]] float keyReadMicros() const {
        if constexpr (kHasGDSF) return costs_.micros(0);
        else return 0.0f;
    }

    /// Transient pool for values returned without caching (ghost REJECT path).
    /// With GDSF, each value is counted from its construction to its release,
    /// once no reader holds it: its pool block, read on it, and what it owns.
    /// The L1 holds it and does not cache it: counted in transit besides, and
    /// served (see L1Ledger), as are the pool's retire lists: outside what
    /// the budget's cap bounds.
    epoch::memory_pool<Value>& transientPool() {
        static auto* p = [] {
            auto* pool = new epoch::memory_pool<Value>();
            if constexpr (kHasGDSF) {
                static constexpr epoch::pool_accounting<Value> kAccounting{&kL1Served, &weighTransient};
                pool->set_accounting(&kAccounting);
            }
            return pool;
        }();
        return *p;
    }

    /// Direct access to the underlying ChunkMap (for tests and advanced use).
    Map& map() { return map_; }
    const Map& map() const { return map_; }

#ifdef RELAIS_BUILDING_TESTS
    friend struct ::relais_test::TestInternals;
#endif

private:
    /// A value of the transient pool: its block, read on it, and what it owns.
    static size_t weighTransient(const Value& v, const void* block, size_t block_size) {
        return relais::detail::blockBytes(block_size, block) + relais::detail::heapBytes(v);
    }

    /// The activity (GDSFPolicy::ticks) up to which the counts of each chunk
    /// are aged, in whole periods (GDSFPolicy::kAgingTicks). A sweep ages its
    /// chunk for the periods since, rounded to the nearest, and carries the
    /// rest to the chunk's next sweep: the periods follow the activity,
    /// however the sweeps split it. Rounded, the sweeps of a steady cadence,
    /// a period apart, age a period each, though each comes early or late.
    /// The first sweep of a chunk ages it for the periods since the tier was
    /// built, and starts its periods there: at a sweep of the cadence, not
    /// half a period off it, where early and late sweeps would age none and
    /// two in turn. Written by the sweeps, which run one at a time.
    struct ChunkAging {
        static constexpr size_t kChunks = 64;  // the most chunks a tier is swept in
        static constexpr uint64_t kNever = UINT64_MAX;

        const uint64_t built_at = GDSFPolicy::instance().ticks();
        std::array<std::atomic<uint64_t>, kChunks> aged_to;

        ChunkAging() {
            for (auto& a : aged_to) a.store(kNever, std::memory_order_relaxed);
        }

        /// The decay the sweep of `chunk_id` applies, as it starts.
        Decay sweep(long chunk_id) {
            constexpr uint64_t kPeriod = GDSFPolicy::kAgingTicks;
            auto& policy = GDSFPolicy::instance();
            const uint64_t now = policy.ticks();
            auto& slot = aged_to[static_cast<size_t>(chunk_id) % kChunks];
            const uint64_t from = slot.load(std::memory_order_relaxed);
            uint64_t periods;
            if (from == kNever) {
                periods = (now - built_at + kPeriod / 2) / kPeriod;
                slot.store(now, std::memory_order_relaxed);
            } else {
                // Rounded, `from` is less than half a period ahead of `now`.
                const int64_t half_on = static_cast<int64_t>(now - from)
                                      + static_cast<int64_t>(kPeriod / 2);
                periods = half_on > 0 ? static_cast<uint64_t>(half_on) / kPeriod : 0;
                slot.store(from + periods * kPeriod, std::memory_order_relaxed);
            }
            return policy.decayOver(periods);
        }
    };
    struct NoAging {};

    Map map_;
    [[no_unique_address]] std::conditional_t<kHasGDSF, ChunkAging, NoAging> aging_;
    [[no_unique_address]] Costs costs_;
    uint8_t chunk_bits_{0};
    size_t chunk_mask_{0};

    // =========================================================================
    // Inflight dedup
    // =========================================================================

    // With GDSF, a fetch in flight counts what it holds while it lasts: its
    // map node, the shared state (allocate_shared: one block with its counts),
    // the waiters' array, and what the key owns.
    template<typename T>
    using InflightAllocator = LedgerAllocatorIf<kHasGDSF, T>;
    static constexpr bool kCountsInflightKeys =
        kHasGDSF && !relais::detail::heap_bytes::owns_nothing<Key>;

    struct InflightEntry {
        using Waiters = std::vector<std::coroutine_handle<>, InflightAllocator<std::coroutine_handle<>>>;

        std::mutex mu;
        std::atomic<bool> done{false};
        Waiters waiters;

        enum class Outcome : uint8_t { pending, found, not_found, error };
        Outcome outcome = Outcome::pending;
        std::exception_ptr error;
    };

    struct ShardedInflightMap {
        static constexpr int kShards = 16;
        using Slot = std::pair<const Key, std::shared_ptr<InflightEntry>>;
        struct Shard {
            std::mutex mu;
            std::unordered_map<Key, std::shared_ptr<InflightEntry>, AutoHash<Key>,
                               std::equal_to<Key>, InflightAllocator<Slot>> map;
        };
        std::array<Shard, kShards> shards;

        Shard& shard_for(const Key& k) {
            return shards[AutoHash<Key>{}(k)
                          & static_cast<size_t>(kShards - 1)];
        }

        struct AcquireResult {
            std::shared_ptr<InflightEntry> entry;
            bool is_leader;
        };

        AcquireResult acquire(const Key& k) {
            auto& s = shard_for(k);
            std::lock_guard lk(s.mu);
            auto [it, inserted] = s.map.try_emplace(k);
            if constexpr (kCountsInflightKeys) {
                if (inserted) L1Ledger::add(keyHeap(it->first));
            }
            auto& slot = it->second;
            if (!slot) {
                slot = std::allocate_shared<InflightEntry>(InflightAllocator<InflightEntry>{});
                return {slot, true};
            }
            return {slot, false};
        }

        void erase(const Key& k) {
            auto& s = shard_for(k);
            std::lock_guard lk(s.mu);
            auto it = s.map.find(k);
            if (it == s.map.end()) return;
            if constexpr (kCountsInflightKeys) L1Ledger::add(-keyHeap(it->first));
            s.map.erase(it);
        }
    };

    struct DedupAwaiter {
        std::shared_ptr<InflightEntry> entry;

        bool await_ready() const noexcept {
            // Acquire: pairs with leader's release on done
            return entry->done.load(std::memory_order_acquire);
        }

        bool await_suspend(std::coroutine_handle<> h) {
            std::lock_guard lk(entry->mu);
            if (entry->done.load(std::memory_order_relaxed)) {
                return false;
            }
            entry->waiters.push_back(h);
            return true;
        }

        void await_resume() noexcept {}
    };

    static ShardedInflightMap& inflightMap() {
        static ShardedInflightMap map;
        return map;
    }

    // =========================================================================
    // Fetch + admission
    // =========================================================================

    /// The miss path of findOrFetch: the fetch, then the admission every fill
    /// passes (admitFill), at the cost of the read by key.
    template<typename Fetcher, typename MetaBuilder, typename AdmitGate>
    io::Task<Hit> fetchAndAdmit(const Key& key, Fetcher&& f, MetaBuilder&& mb,
                                AdmitGate gate) {
        auto opt = co_await f();
        if (!opt) co_return Hit{};

        auto hit = admitFill(key, *opt, 0,
                             [&] { return mb(std::as_const(*opt)); }, gate);
        if (hit) co_return hit;
        co_return transientHit(std::move(*opt));
    }

    /// A byte count as a uint32_t, saturated.
    static uint32_t saturate32(size_t n) {
        return static_cast<uint32_t>(std::min<size_t>(n, UINT32_MAX));
    }

    // =========================================================================
    // Cleanup predicates
    // =========================================================================

    /// Real entry cleanup: decay + score + histogram + TTL.
    bool realCleanupPred(const Key& key, const typename Map::CacheEntry& entry,
                          CleanupContext& ctx) {
        const Metadata& meta = entry.metadata;
        if constexpr (kHasGDSF) {
            auto& gdsf = const_cast<Metadata&>(meta).gdsfData();

            // Inline decay, for the periods of activity since the chunk's
            // last sweep. None: the count is left to the hits that bump it.
            const uint32_t old_count = gdsf.rawCount();
            if (ctx.decay.periods > 0) {
                gdsf.access_count.store(ctx.decay.apply(old_count),
                                        std::memory_order_relaxed);
            }

            // Score, at the current cost of the entry's shape.
            size_t entry_bytes = entry.bytes();
            size_t scored = scoredBytes(key, entry_bytes);
            const float cost = Shaped<Metadata> ? costs_.micros(shapeOf(meta)) : ctx.key_read_cost;
            float score = gdsf.computeScore(cost, scored);

            // Histogram: what evicting the entry by its score frees, the
            // entry less the block of the ghost it leaves. Its key stays in
            // the table, as that ghost. Evicted otherwise (expired, or by the
            // caller's predicate), it leaves no ghost and frees the entry.
            const size_t freed = entry_bytes - std::min(entry_bytes, Map::ghostBlockBytes());
            GDSFPolicy::instance().recordEntry(score, freed);
            ctx.entry_bytes = entry_bytes;

            // TTL
            if constexpr (kHasTTL) {
                if (meta.isExpired(ctx.now_sec)) return true;
            }

            // Score threshold — evicted entries become ghost candidates
            if (score < ctx.threshold) {
                if (ctx.ghost_candidates) {
                    ctx.ghost_candidates->push_back({key, old_count, saturate32(scored)});
                }
                ctx.entry_bytes = freed;
                return true;
            }

            return false;
        } else if constexpr (kHasTTL) {
            return meta.isExpired(ctx.now_sec);
        } else {
            return false;
        }
    }

    /// Ghost cleanup: its count decays in its block, as an entry's in its
    /// own, under the scan's guard; a ghost decayed to 0 is removed, which
    /// frees its key's slot and its block. A miss that raises the count
    /// between the read and the store is lost to the decay, as a hit may be
    /// to an entry's.
    bool ghostCleanupPred(const Key& key, TaggedEntry te,
                           CleanupContext& ctx) {
        GhostBlock* ghost = te.asGhost();
        const uint32_t count = ghost->count.load(std::memory_order_relaxed);
        const uint32_t decayed = ctx.decay.apply(count);
        if (decayed == 0) {
            const size_t bytes = Map::slotBytes(key) + Map::ghostBlockBytes();
            GDSFPolicy::instance().recordEntry(0.0f, bytes);
            ctx.evicted += bytes;
            return true;
        }
        if (decayed != count) ghost->count.store(decayed, std::memory_order_relaxed);
        return false;
    }
};

}  // namespace jcailloux::relais::cache::detail

#endif  // JCX_RELAIS_CACHE_CACHETIER_H

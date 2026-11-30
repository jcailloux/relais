/**
 * test_chunk_map.cpp
 * Pure unit tests for ChunkMap mutations, and the epoch reclamation under it —
 * no DB, no event loop.
 *
 * The contract under test:
 *   - remove_if tests and removes in one step: a failing predicate leaves the
 *     entry in place (same entry, still counted), a ghost is never removed;
 *   - a ghost lives in a block of its own: its count changes there, the table
 *     untouched; the block stays readable under a guard taken before the
 *     ghost left the table;
 *   - with GDSF metadata, an upsert takes over the count of the key's previous
 *     entry, or of its ghost, less a write's penalty, down to 0; a key with
 *     neither keeps the count it is given;
 *   - size() counts the real entries only, whatever sequence of ghost and real
 *     states a key goes through, including under concurrency, where a scan
 *     sees nothing but entries and ghosts;
 *   - a scan visits the keys of the range it computed, each once, though the
 *     table grows between that computation and its reads: a chunk scan its
 *     chunk's keys (a prefix of their hash) and no other, a whole-table scan
 *     every key;
 *   - a key rewritten in place while the table grows keeps the other keys of
 *     its bucket, through that growth and the next;
 *   - removals raced against inserts that grow the table keep the live count
 *     exact (run under the sanitizers of the build); a table whose growth is
 *     not deferred grows on the insertions;
 *   - a table whose growth is deferred: an insertion that finds its bucket
 *     overfull makes no version, the first one per version asks for it, once,
 *     and the keys go on in the overflow lists, all found; a step that may
 *     not make the version leaves the table, one that may makes it, links it
 *     and copies every block no write copied; past its deadline, a step goes
 *     one block further; under writers, readers and scans, each key ends with
 *     its last write and a scan sees only entries and ghosts (run under the
 *     sanitizers of the build);
 *   - after full epoch updates, however many, a thread that retires frees
 *     again within a scan of the announcements and a step;
 *   - a step that a worker of the first group holds back issues no other
 *     membarrier as it tries again;
 *   - the epoch's tables of one slot per worker come in chunks, each built
 *     once, when a worker's id first reaches it, also by workers that reach
 *     it at once; a slot keeps its address as chunks are added, and a scan
 *     reads the slots of the chunks built, below its bound;
 *   - with more workers alive at once than the first chunk has slots, each
 *     writes and retires on slots of its own: the one past them holds back a
 *     full update and the steps while it reads, its retires count, it frees
 *     what it retired, and the pool's end frees what it left;
 *   - a free ticket is lent to one guard at a time: a pop held while the top
 *     it read is taken, then given back with another ticket under it, takes
 *     what is on top then, not the ticket it read under it;
 *   - a thread's end gives back the ticket it kept for its next guard,
 *     wherever that ticket was taken, and a guard that ends after it, in a
 *     thread_local's destructor, gives its own back: after threads that come
 *     and go, more than the first chunk has tickets, every ticket is free
 *     again;
 *   - guards hold more tickets at once than the first chunk has: each its own
 *     ticket, which keeps its address and its epoch as chunks are added; a
 *     chunk is added only when no ticket is free, also when threads take
 *     tickets at once; a scan reads the tickets of every chunk, up to the
 *     last one taken;
 *   - the top of the free tickets has its cache line to itself: guards that
 *     take from the stack would otherwise slow those that read the epoch;
 *   - a thread ID given back at a thread's end goes to the next thread that
 *     asks for one, with the link to the next free ID its giver wrote, though
 *     nothing else orders the two threads (checked under TSan).
 *
 * Maps are function-local statics: ChunkMap never frees its table (it is meant
 * to be a static singleton), so a static keeps it reachable for leak checkers.
 */

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <thread>
#include <variant>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "jcailloux/relais/cache/CacheMetadata.h"
#include "jcailloux/relais/cache/ChunkMap.h"
#include "fixtures/RelaisTestAccessors.h"

// parlayhash's big_atomic copies a bucket state under a sequence lock and
// retries when the copy raced a writer; TSan cannot see the retry and flags the
// copy. The suppressions match parlayhash frames only: a race in relais code
// carries relais frames and is still reported.
#if defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define RELAIS_TSAN_BUILD 1
#  endif
#endif
#if defined(__SANITIZE_THREAD__)
#  define RELAIS_TSAN_BUILD 1
#endif

#ifdef RELAIS_TSAN_BUILD
extern "C" const char* __tsan_default_suppressions() {
    return
        "race:parlay::parlay_hash\n"
        "race:parlay::DirectEntries\n";
}
#endif

using jcailloux::relais::cache::detail::ChunkMap;
using jcailloux::relais::cache::detail::TaggedEntry;

namespace {

/// Values are the id of the thread (or test step) that stored them.
using Map = ChunkMap<int64_t, int, std::monostate, /*HasGhost=*/true>;

int valueOf(const Map::EntryHeader* h) {
    return static_cast<const Map::CacheEntry*>(h)->value;
}

auto ownedBy(int owner) {
    return [owner](const Map::EntryHeader* h) { return valueOf(h) == owner; };
}

/// What a miss does to a key's ghost: one more access, counted in its block,
/// if the key holds a ghost.
template<typename M>
void raiseGhost(M& map, int64_t k) {
    auto r = map.find(k);
    if (auto* ghost = r.ghost()) ghost->count.fetch_add(1, std::memory_order_relaxed);
}

}  // namespace

TEST_CASE("ChunkMap - remove_if removes only when the predicate holds", "[chunkmap]") {
    static Map map;
    map.upsert(1, 10);
    auto* stored = map.find(1).asReal();
    REQUIRE(stored);

    CHECK_FALSE(map.remove_if(1, ownedBy(11)));
    auto kept = map.find(1);
    CHECK(kept.asReal() == stored);   // the entry stays
    CHECK(map.size() == 1);

    CHECK(map.remove_if(1, ownedBy(10)));
    CHECK_FALSE(map.find(1));
    CHECK(map.size() == 0);

    CHECK_FALSE(map.remove_if(1, ownedBy(10)));   // absent
}

TEST_CASE("ChunkMap - remove_if never removes a ghost", "[chunkmap]") {
    static Map map;
    REQUIRE(map.insert_ghost(1, 1, 64));
    bool called = false;
    CHECK_FALSE(map.remove_if(1, [&](const Map::EntryHeader*) { return called = true; }));
    CHECK_FALSE(called);
    CHECK(map.find(1).isGhost());
    CHECK(map.size() == 0);
}

TEST_CASE("ChunkMap - a ghost changes in its block, which outlives it under a guard",
          "[chunkmap]") {
    static Map map;
    REQUIRE(map.insert_ghost(1, 3, 64));
    CHECK_FALSE(map.insert_ghost(1, 9, 99));   // the key holds a ghost: kept as it is
    auto held = map.find(1);
    REQUIRE(held.isGhost());
    CHECK(held.ghostCount() == 3);
    CHECK(held.ghostBytes() == 64);

    // A miss counts in the block: the table holds the same pointer.
    raiseGhost(map, 1);
    CHECK(map.find(1).tagged.bits == held.tagged.bits);
    CHECK(held.ghostCount() == 4);

    // Gone from the table, its block stays readable under the guard taken
    // before (ASan builds catch a read of a freed block); freed once the
    // guard is released and the epoch moves on (test_ledger counts it).
    REQUIRE(map.remove(1));
    CHECK_FALSE(map.find(1));
    CHECK(held.ghost()->count.load() == 4);
    held = {};
    relais_test::TestInternals::reclaimRetired(map);

    // A key that holds an entry gets no ghost.
    map.upsert(2, 20);
    CHECK_FALSE(map.insert_ghost(2, 1, 64));
    CHECK(map.find(2).asReal());
}

TEST_CASE("ChunkMap - an upsert takes over the count of what it replaces, less a write's penalty",
          "[chunkmap]") {
    using Score = jcailloux::relais::cache::detail::GDSFScoreData;
    using Meta = jcailloux::relais::cache::detail::CacheMetadata<true, false>;
    using GMap = ChunkMap<int64_t, int, Meta, /*HasGhost=*/true>;
    static GMap map;
    constexpr uint32_t kAccess = Score::kCountScale;
    STATIC_REQUIRE(Score::kWritePenalty == 1);
    auto count = [](int64_t key) -> uint32_t {
        auto r = map.find(key);
        REQUIRE(r.asReal());
        return r.asReal()->metadata.rawCount();
    };

    map.upsert(1, 10, Meta(5 * kAccess));   // nothing before: the count given
    CHECK(count(1) == 5 * kAccess);
    map.upsert(1, 11, Meta(kAccess));       // over an entry: its count, less one unit
    CHECK(count(1) == 5 * kAccess - 1);
    map.upsert(1, 12, Meta(kAccess));
    CHECK(count(1) == 5 * kAccess - 2);

    REQUIRE(map.insert_ghost(2, 3 * kAccess, 64));
    map.upsert(2, 20, Meta(kAccess));       // over a ghost: its count, less one unit
    CHECK(count(2) == 3 * kAccess - 1);

    map.upsert(3, 30, Meta(0));             // down to 0, not below
    map.upsert(3, 31, Meta(kAccess));
    CHECK(count(3) == 0);
    REQUIRE(map.insert_ghost(4, 0, 64));
    map.upsert(4, 40, Meta(kAccess));
    CHECK(count(4) == 0);
}

TEST_CASE("ChunkMap - size counts real entries across ghost transitions", "[chunkmap]") {
    static Map map;
    REQUIRE(map.insert_ghost(1, 1, 64));
    CHECK(map.size() == 0);
    map.upsert(1, 1);              // ghost → real
    CHECK(map.size() == 1);
    map.upsert(1, 2);              // real → real
    CHECK(map.size() == 1);
    CHECK(map.remove(1));
    CHECK(map.size() == 0);
}

// Threads race every mutation on a few keys, while a scan reads them over and
// over. Once they are joined, the live count must match the real entries
// present; meanwhile, the scan must see nothing but entries and ghosts. A
// removal that is not atomic, or a write of an empty slot, breaks one of the
// two.
TEST_CASE("ChunkMap - concurrent mutations keep the live count exact", "[chunkmap][concurrency]") {
    static Map map;
    constexpr int kThreads = 4;
    constexpr int kKeys = 16;
    constexpr int kOps = 20'000;

    std::atomic<bool> done{false};
    long empty_seen = 0;
    std::thread scan([&] {
        while (!done.load(std::memory_order_relaxed)) {
            map.for_each([&](const int64_t&, TaggedEntry te) {
                if (te.empty()) ++empty_seen;
            });
        }
    });
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([t] {
            std::mt19937 rng(static_cast<unsigned>(t) * 7919u + 1u);
            std::uniform_int_distribution<int> key(0, kKeys - 1);
            std::uniform_int_distribution<int> op(0, 4);
            for (int i = 0; i < kOps; ++i) {
                const int64_t k = key(rng);
                switch (op(rng)) {
                    case 0: map.upsert(k, t); break;
                    case 1: map.remove_if(k, ownedBy(t)); break;
                    case 2: map.remove(k); break;
                    case 3: raiseGhost(map, k); break;
                    case 4: map.insert_ghost(k, 1, 64); break;
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    done = true;
    scan.join();
    CHECK(empty_seen == 0);

    long real = 0, present = 0;
    for (int64_t k = 0; k < kKeys; ++k) {
        auto r = map.find(k);
        if (r) ++present;
        if (r.asReal()) ++real;
    }
    CHECK(map.size() == real);
    CHECK(map.totalEntries() == present);
}

// =============================================================================
// Scans across a growth of the table
//
// A growth splits each bucket of a version into several buckets of the next:
// bucket i of the larger version holds other keys than bucket i of the
// smaller. The hook grows the table once the scan has computed its range and
// before it reads a bucket. Keys 0..kKeys-1 are stored; the growth's fillers
// are negative keys, removed before the scan reads.
// =============================================================================

namespace {

using TI = relais_test::TestInternals;

constexpr long kChunks = 8;
constexpr int kChunkBits = 3;
constexpr int64_t kKeys = 2000;

/// A key's chunk: the prefix of its hash, as the list cache and the row notes
/// compute it.
long chunkOf(int64_t k) {
    return static_cast<long>((Map::get_hash(Map::make_key(k)) >> (48 - kChunkBits)) & (kChunks - 1));
}

int64_t filler(long i) { return -1 - i; }

void fill(Map& map) {
    for (int64_t k = 0; k < kKeys; ++k) map.upsert(k, 0);
}

/// Grows the table at the first scan of `chunk` (-1: a whole-table scan);
/// `buckets` receives the count after it.
void growAtScanOf(Map& map, long chunk, bool& grown, long& buckets) {
    TI::onScanStart(map, [&map, chunk, &grown, &buckets](long scanned) {
        if (grown || scanned != chunk) return;
        grown = true;
        buckets = TI::growTable(map, filler, 0);
    });
}

struct Visits {
    long missed = 0;   // keys of the range not visited
    long foreign = 0;  // keys visited outside it (or fillers)
    long twice = 0;    // keys visited more than once
};

template<typename InRange>
Visits visits(const std::map<int64_t, int>& seen, InRange&& in_range) {
    Visits v;
    for (int64_t k = 0; k < kKeys; ++k)
        if (in_range(k) && !seen.contains(k)) ++v.missed;
    for (const auto& [k, n] : seen) {
        if (k < 0 || !in_range(k)) ++v.foreign;
        if (n > 1) ++v.twice;
    }
    return v;
}

}  // namespace

TEST_CASE("ChunkMap - a chunk scan visits its chunk's keys though the table grows meanwhile",
          "[chunkmap][growth]") {
    static Map map;
    fill(map);
    // Grown under chunk 0, the larger version's first buckets would hold a
    // quarter of its keys; under chunk 5, keys of another chunk.
    for (long chunk : {0L, 5L}) {
        const long before = map.num_buckets();
        REQUIRE(before >= kChunks);
        bool grown = false;
        long after = 0;
        growAtScanOf(map, chunk, grown, after);
        std::map<int64_t, int> seen;
        map.cleanup_chunk(chunk, kChunks, [&](const int64_t& k, TaggedEntry) {
            ++seen[k];
            return false;
        });
        TI::onScanStart(map, {});
        REQUIRE(grown);
        REQUIRE(after > before);

        auto v = visits(seen, [chunk](int64_t k) { return chunkOf(k) == chunk; });
        INFO("chunk " << chunk << ", " << before << " -> " << after << " buckets");
        CHECK(seen.size() > 0);
        CHECK(v.missed == 0);
        CHECK(v.foreign == 0);
        CHECK(v.twice == 0);
    }
}

TEST_CASE("ChunkMap - a whole-table scan visits every key though the table grows meanwhile",
          "[chunkmap][growth]") {
    static Map map;
    fill(map);
    const long before = map.num_buckets();
    bool grown = false;
    long after = 0;
    growAtScanOf(map, -1, grown, after);
    std::map<int64_t, int> seen;
    auto all = [](int64_t) { return true; };

    SECTION("for_each") {
        map.for_each([&](const int64_t& k, TaggedEntry) { ++seen[k]; });
        TI::onScanStart(map, {});
        REQUIRE(grown);
        REQUIRE(after > before);
        auto v = visits(seen, all);
        CHECK(v.missed == 0);
        CHECK(v.foreign == 0);
        CHECK(v.twice == 0);
    }

    SECTION("full_cleanup removes every key its predicate selects") {
        map.full_cleanup([&](const int64_t& k, TaggedEntry) {
            ++seen[k];
            return k % 2 == 0;
        });
        TI::onScanStart(map, {});
        REQUIRE(grown);
        REQUIRE(after > before);
        auto v = visits(seen, all);
        CHECK(v.missed == 0);
        CHECK(v.foreign == 0);
        CHECK(v.twice == 0);
        long even_left = 0, odd_gone = 0;
        for (int64_t k = 0; k < kKeys; ++k) {
            const bool present = static_cast<bool>(map.find(k));
            if (k % 2 == 0 && present) ++even_left;
            if (k % 2 != 0 && !present) ++odd_gone;
        }
        CHECK(even_left == 0);
        CHECK(odd_gone == 0);
    }
}

// A write that rewrites a key in place reads the key's bucket in the version
// it starts from. Once that bucket is copied to the larger version, the write
// follows it there and rewrites the copy, which other keys share. Every key is
// rewritten while the table grows, each write copying a block of buckets on
// its way: some find their bucket copied already. The next growth copies every
// bucket again.
TEST_CASE("ChunkMap - keys rewritten in place while the table grows are all kept",
          "[chunkmap][growth]") {
    // Inserts fillers until the table grows: the larger version exists, and
    // buckets are still to be copied to it.
    auto startGrowth = [](Map& map) {
        for (long i = 0; !TI::growing(map) && i < 10'000'000; ++i) map.insert(filler(i), 0);
        REQUIRE(TI::growing(map));
    };
    auto rewriteWhileGrowing = [&](Map& map, auto&& rewrite, auto&& holds) {
        startGrowth(map);
        const long before = map.num_buckets();
        for (int64_t k = 0; k < kKeys; ++k) rewrite(k);
        REQUIRE_FALSE(TI::growing(map));   // the rewrites copied every block
        REQUIRE(map.num_buckets() > before);

        auto lost = [&] {
            long n = 0;
            for (int64_t k = 0; k < kKeys; ++k)
                if (!holds(k)) ++n;
            return n;
        };
        REQUIRE(lost() == 0);
        REQUIRE(TI::growTable(map, filler, 0) > 0);
        CHECK(lost() == 0);
    };

    SECTION("upsert over a real entry") {
        static Map map;
        fill(map);
        rewriteWhileGrowing(
            map, [](int64_t k) { map.upsert(k, 1); },
            [](int64_t k) {
                auto r = map.find(k);
                return r.asReal() && valueOf(r.asReal()) == 1;
            });
    }

    SECTION("upsert over a ghost") {
        static Map map;
        for (int64_t k = 0; k < kKeys; ++k) REQUIRE(map.insert_ghost(k, 1, 64));
        rewriteWhileGrowing(
            map, [](int64_t k) { map.upsert(k, 1); },
            [](int64_t k) {
                auto r = map.find(k);
                return r.asReal() && valueOf(r.asReal()) == 1;
            });
    }
}

// Removals raced against inserts that keep growing the table, from a table of
// a few buckets. A removal joins the copy of the bucket it targets, walking
// the overflow links of the buckets it copies while writers rewrite them and
// retire their links: the walk must run within an epoch, or the links it
// reads may be freed under it. That window is too narrow to hit on demand;
// the case runs the path under the sanitizers of the build, and checks that
// once joined, the live count matches the entries present.
TEST_CASE("ChunkMap - removals raced against growth read no freed block",
          "[chunkmap][concurrency][growth]") {
    static Map map(1);
    constexpr int kWriters = 2;
    constexpr int kRemovers = 2;
    constexpr int64_t kPerWriter = 100'000;
    std::atomic<int> writing{kWriters};

    std::vector<std::thread> threads;
    for (int t = 0; t < kWriters; ++t) {
        threads.emplace_back([t, &writing] {
            const int64_t base = t * kPerWriter;
            for (int64_t i = 0; i < kPerWriter; ++i) {
                map.upsert(base + i, t);
                if (i % 4 == 3) map.remove(base + i / 2);
            }
            writing.fetch_sub(1, std::memory_order_release);
        });
    }
    for (int r = 0; r < kRemovers; ++r) {
        threads.emplace_back([r, &writing] {
            std::mt19937_64 rng(static_cast<uint64_t>(r) * 104729u + 7u);
            std::uniform_int_distribution<int64_t> key(0, kWriters * kPerWriter - 1);
            while (writing.load(std::memory_order_acquire) > 0) map.remove(key(rng));
        });
    }
    for (auto& th : threads) th.join();

    long present = 0;
    for (int64_t k = 0; k < kWriters * kPerWriter; ++k)
        if (map.find(k)) ++present;
    CHECK(map.size() == present);
    CHECK(map.num_buckets() > 4);
}

// =============================================================================
// A table whose growth is deferred, as a tier hands it to the maintenance
// thread: an insertion that finds its bucket overfull asks for the larger
// version and goes on; another thread makes it, links it, and copies the blocks
// no write copies first. Here the test takes the steps.
// =============================================================================

namespace {

std::atomic<int> g_growth_asked{0};
void askForGrowth() { g_growth_asked.fetch_add(1, std::memory_order_relaxed); }

constexpr auto kNoDeadline = std::chrono::steady_clock::time_point::max();

/// Upserts keys from `next` on until the table wants its larger version;
/// returns the first key not upserted.
int64_t upsertUntilWanted(Map& map, int64_t next) {
    for (; TI::wantedGrowthBytes(map) == 0 && next < 10'000'000; ++next) map.upsert(next, 0);
    REQUIRE(TI::wantedGrowthBytes(map) > 0);
    return next;
}

/// Keys of [0, end) the map does not find.
long missingBelow(Map& map, int64_t end) {
    long n = 0;
    for (int64_t k = 0; k < end; ++k)
        if (!map.find(k)) ++n;
    return n;
}

}  // namespace

TEST_CASE("ChunkMap - a deferred growth: the insertion asks once, a step makes the version",
          "[chunkmap][growth][deferred]") {
    static Map map;
    TI::deferGrowth(map, &askForGrowth);
    const int asked = g_growth_asked.load();
    const long before = map.num_buckets();

    int64_t end = upsertUntilWanted(map, 0);
    CHECK(g_growth_asked.load() == asked + 1);
    CHECK(map.num_buckets() == before);  // the insertion made no version
    CHECK_FALSE(TI::growing(map));
    CHECK(TI::wantedGrowthBytes(map) == TI::tableArrayBytes<Map>(4 * static_cast<size_t>(before)));

    // More keys into overfull buckets: they go on in the overflow lists, and
    // none asks again.
    for (const int64_t last = end + 20'000; end < last; ++end) map.upsert(end, 0);
    CHECK(g_growth_asked.load() == asked + 1);
    CHECK(map.num_buckets() == before);
    CHECK(missingBelow(map, end) == 0);

    // A step that may not make the version leaves the table as it is.
    CHECK_FALSE(TI::growStep(map, false, kNoDeadline));
    CHECK(map.num_buckets() == before);
    CHECK(TI::wantedGrowthBytes(map) > 0);

    // One that may makes it, links it, and copies every block, no write
    // copying any.
    CHECK_FALSE(TI::growStep(map, true, kNoDeadline));
    CHECK(map.num_buckets() == 4 * before);
    CHECK_FALSE(TI::growing(map));
    CHECK(TI::wantedGrowthBytes(map) == 0);
    CHECK(missingBelow(map, end) == 0);
    CHECK(map.size() == end);

    // The larger version asks for its own, once.
    end = upsertUntilWanted(map, end);
    CHECK(g_growth_asked.load() == asked + 2);
}

TEST_CASE("ChunkMap - a deferred growth past its deadline copies a block per step, beside the writes",
          "[chunkmap][growth][deferred]") {
    static Map map;
    TI::deferGrowth(map, &askForGrowth);
    const int64_t end = upsertUntilWanted(map, 0);
    const long before = map.num_buckets();
    const long blocks = before / TI::blockSize(map);
    REQUIRE(blocks > 2);

    // A deadline already passed: each step goes one block further.
    const auto passed = std::chrono::steady_clock::now();
    REQUIRE(TI::growStep(map, true, passed));  // made, linked, its first block copied
    REQUIRE(TI::growing(map));
    // Three writes meanwhile copy the blocks they touch, which the steps skip.
    const std::array<int64_t, 3> written{0, end / 3, 2 * end / 3};
    for (int64_t k : written) map.upsert(k, 1);
    long steps = 1;
    while (TI::growStep(map, true, passed) && steps < 10 * blocks) ++steps;
    ++steps;
    // One step per block, but for the last blocks the writes copied: the
    // growth ends with the last block no write copied.
    CHECK(steps <= blocks);
    CHECK(steps >= blocks - static_cast<long>(written.size()));
    CHECK_FALSE(TI::growing(map));
    CHECK(map.num_buckets() == 4 * before);
    long wrong = 0;
    for (int64_t k = 0; k < end; ++k) {
        auto r = map.find(k);
        const bool rewritten = std::find(written.begin(), written.end(), k) != written.end();
        if (!r.asReal() || valueOf(r.asReal()) != (rewritten ? 1 : 0)) ++wrong;
    }
    CHECK(wrong == 0);
}

// Writers insert, rewrite and remove keys while a thread steps the deferred
// growth as the maintenance thread does, a reader looks up keys that stay, and
// a scanner reads the whole table: each key ends with its last write, through
// several growths, and the scanner sees nothing but entries and ghosts. Run
// under the sanitizers of the build.
TEST_CASE("ChunkMap - a deferred growth under writers, readers and scans keeps every key",
          "[chunkmap][concurrency][growth][deferred]") {
    static Map map(1);
    TI::deferGrowth(map, &askForGrowth);
    constexpr int kWriters = 3;
    constexpr int64_t kPerWriter = 60'000;
    constexpr int64_t kResidents = 1000;
    for (int64_t r = 1; r <= kResidents; ++r) map.upsert(-r, 7);
    const long buckets_before = map.num_buckets();

    std::atomic<int> writing{kWriters};
    std::atomic<long> residents_lost{0}, empty_seen{0}, steps{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kWriters; ++t) {
        threads.emplace_back([t, &writing] {
            const int64_t base = t * kPerWriter;
            for (int64_t i = 0; i < kPerWriter; ++i) {
                map.upsert(base + i, t);
                if (i % 3 == 2) map.upsert(base + i - 1, t + 10);
                if (i % 5 == 4) map.remove(base + i - 2);
            }
            writing.fetch_sub(1, std::memory_order_release);
        });
    }
    threads.emplace_back([&writing, &steps] {
        while (writing.load(std::memory_order_acquire) > 0) {
            const auto until = std::chrono::steady_clock::now() + std::chrono::microseconds{200};
            if (TI::growStep(map, true, until)) steps.fetch_add(1, std::memory_order_relaxed);
            else std::this_thread::yield();
        }
    });
    threads.emplace_back([&writing, &residents_lost] {
        while (writing.load(std::memory_order_acquire) > 0)
            for (int64_t r = 1; r <= kResidents; ++r)
                if (!map.find(-r)) residents_lost.fetch_add(1, std::memory_order_relaxed);
    });
    threads.emplace_back([&writing, &empty_seen] {
        while (writing.load(std::memory_order_acquire) > 0)
            map.for_each([&](const int64_t&, TaggedEntry te) {
                if (te.empty()) empty_seen.fetch_add(1, std::memory_order_relaxed);
            });
    });
    for (auto& th : threads) th.join();
    while (TI::growStep(map, true, kNoDeadline)) {}

    CHECK(residents_lost.load() == 0);
    CHECK(empty_seen.load() == 0);
    CHECK(steps.load() > 0);
    CHECK(map.num_buckets() >= 256 * buckets_before);

    // Key base + m: written at step m, rewritten at step m + 1 if
    // (m + 1) % 3 == 2, removed at step m + 2 if (m + 2) % 5 == 4.
    long wrong = 0, present = kResidents;
    for (int t = 0; t < kWriters; ++t) {
        for (int64_t m = 0; m < kPerWriter; ++m) {
            const bool removed = m + 2 < kPerWriter && (m + 2) % 5 == 4;
            const int value = (m + 1 < kPerWriter && (m + 1) % 3 == 2) ? t + 10 : t;
            auto r = map.find(t * kPerWriter + m);
            if (removed) {
                if (r) ++wrong;
            } else {
                ++present;
                if (!r.asReal() || valueOf(r.asReal()) != value) ++wrong;
            }
        }
    }
    CHECK(wrong == 0);
    CHECK(map.size() == present);
}

namespace {

/// Counts its destructions: the pool destroys a block as it frees it.
struct Freed {
    static inline long count = 0;
    ~Freed() { ++count; }
};

}  // namespace

// A thread frees what it retired once the epoch has moved twice past it: its
// lists are then ready, and its retires free them a block or two each. With
// no advancer (no repository runs a maintenance thread here), Retire advances
// the epoch in steps: one every 10 retires, each checking the announcements
// of 8 workers, and the step after the last one advances it. A full update
// (reclaim, collect, an advancer's) advances it at once; the steps go on from
// the epoch it reached. One thread retires alone here: what it frees depends
// on its own retires only.
TEST_CASE("epoch - after full epoch updates, a thread's steps move the epoch again within a scan and a step",
          "[chunkmap][epoch]") {
    epoch::memory_pool<Freed> pool;
    auto& ep = epoch::internal::get_epoch();
    REQUIRE_FALSE(ep.has_advancer());
    constexpr long kStep = 10;
    auto retire = [&] { pool.Retire(pool.New()); };
    auto retiresUntilMove = [&] {
        const long from = ep.get_current();
        long n = 0;
        while (ep.get_current() == from && n < 1'000'000) {
            retire();
            ++n;
        }
        return n;
    };

    // The lists turn over; the next count starts right after a move. The
    // thread has its worker id from its first retire on.
    for (long i = 0; i < 100'000; ++i) retire();
    const long scan = kStep * ((epoch::internal::num_workers() + 7) / 8 + 1);
    REQUIRE(retiresUntilMove() <= scan);

    for (int updates : {0, 1, 2, 20, 200}) {
        INFO(updates << " full updates, a scan of " << scan << " retires");
        const long epoch_before = ep.get_current();
        const long freed_before = Freed::count;
        for (int u = 0; u < updates; ++u) ep.update_epoch();
        REQUIRE(ep.get_current() == epoch_before + updates);  // no reader held it
        // The steps go on from the epoch the updates reached: the next move
        // comes within a scan, and a step that catches up.
        const long n = retiresUntilMove();
        if (updates == 0) CHECK(n <= scan);
        else CHECK(n <= scan + kStep);
        // What was retired before the updates was ready, and freed meanwhile.
        if (updates > 0) CHECK(Freed::count > freed_before);
    }
}

// What the epoch moved past twice is ready: each retire frees one block of
// it, two while more are ready than retired since, never a whole list at
// once. The retire's work stays constant, and the allocator gets a block back
// for each it hands out.
TEST_CASE("epoch - a retire frees a block or two of what is ready, not a whole list",
          "[chunkmap][epoch]") {
    epoch::memory_pool<Freed> pool;
    auto& ep = epoch::internal::get_epoch();
    REQUIRE_FALSE(ep.has_advancer());
    // This thread is the advancer: a retire takes no step, the epoch moves by
    // the updates here only.
    ep.attach_advancer();
    struct Detach {
        ~Detach() { epoch::internal::get_epoch().detach_advancer(); }
    } detach;
    auto retire = [&] { pool.Retire(pool.New()); };

    // A thousand blocks and one in the lists, none ready.
    retire();
    const long freed_at_start = Freed::count;
    constexpr long kBlocks = 1000;
    for (long i = 0; i < kBlocks; ++i) retire();
    REQUIRE(Freed::count == freed_at_start);

    // Two moves past them: the next retire readies them all, and frees two.
    for (int u = 0; u < 2; ++u) REQUIRE(ep.update_epoch());
    retire();
    CHECK(Freed::count - freed_at_start == 2);

    // Then one or two per retire: all of them within as many retires, and no
    // more (the epoch did not move again).
    for (long i = 0; i < kBlocks; ++i) retire();
    CHECK(Freed::count - freed_at_start == kBlocks + 1);
}

TEST_CASE("epoch - between advances milliseconds apart, a thread that retires thousands of blocks takes no step",
          "[chunkmap][epoch]") {
    epoch::memory_pool<Freed> pool;
    auto& ep = epoch::internal::get_epoch();
    REQUIRE_FALSE(ep.has_advancer());
    // This thread is the advancer: the epoch moves by the updates here only,
    // and only a retire's step changes the state of the steps.
    ep.attach_advancer();
    struct Detach {
        ~Detach() { epoch::internal::get_epoch().detach_advancer(); }
    } detach;

    // 8192 retires between two advances: a block every 120 ns between
    // advances a millisecond apart, or 8 ms of a thread that retires a
    // million blocks a second while the advancer runs that late.
    constexpr long kBetween = 8192;
    constexpr int kAdvances = 4;
    const auto state = ep.epoch_state.load();
    const long before = ep.get_current();
    for (int a = 0; a < kAdvances; ++a) {
        for (long i = 0; i < kBetween; ++i) pool.Retire(pool.New());
        REQUIRE(ep.update_epoch());
    }
    CHECK(ep.epoch_state.load() == state);
    CHECK(ep.get_current() == before + kAdvances);
}

// A scan of the announcements issues its membarrier once per epoch: a step
// that a worker of the first group (ids 0 to 7, the slots each step starts
// with) holds back reads them again at each of the next steps, every 10
// retires, with no other barrier, however long the worker stays.
TEST_CASE("epoch - a step that a worker of the first group holds back issues no other membarrier",
          "[chunkmap][epoch]") {
    epoch::memory_pool<Freed> pool;
    auto& ep = epoch::internal::get_epoch();
    REQUIRE_FALSE(ep.has_advancer());
    auto retire = [&] { pool.Retire(pool.New()); };

    // A worker of the first group reads, and stays.
    std::atomic<int> reader_id{-1};
    std::atomic<bool> leave{false};
    std::thread reader([&] {
        epoch::with_epoch([&] {
            reader_id.store(epoch::internal::worker_id());
            while (!leave.load()) std::this_thread::sleep_for(std::chrono::milliseconds{1});
        });
    });
    struct Leave {
        std::atomic<bool>& leave;
        std::thread& reader;
        ~Leave() { leave.store(true); if (reader.joinable()) reader.join(); }
    } leave_at_end{leave, reader};
    while (reader_id.load() < 0) std::this_thread::yield();
    REQUIRE(reader_id.load() < 8);

    // The epoch moves once past it; the steps from there stop at the first
    // group.
    REQUIRE(ep.update_epoch());
    const long held_at = ep.get_current();
    const unsigned long barriers = ep.barriers.load();
    for (int i = 0; i < 10'000; ++i) retire();
    CHECK(ep.get_current() == held_at);
    CHECK(ep.barriers.load() - barriers <= 1);

    // Once it leaves, the steps go on: the epoch moves again.
    leave.store(true);
    reader.join();
    long n = 0;
    while (ep.get_current() == held_at && n < 1'000'000) {
        retire();
        ++n;
    }
    CHECK(ep.get_current() == held_at + 1);
}

// The epoch's tables of one slot per worker, the announcements and each
// pool's retire lists, come in chunks: f slots, then f, 2f, 4f... A chunk is
// built when a worker's id first reaches it, and a slot never moves after.
TEST_CASE("epoch - worker slots come in chunks, built as ids reach them, each slot at a fixed address",
          "[chunkmap][epoch]") {
    struct Slot {
        long value = 0;
    };
    using Slots = epoch::internal::worker_slots<Slot>;
    constexpr size_t f = Slots::first_slots;
    static_assert(Slots::chunk_of(f - 1) == 0 && Slots::chunk_of(f) == 1);
    static_assert(Slots::chunk_of(2 * f - 1) == 1 && Slots::chunk_of(2 * f) == 2);
    static_assert(Slots::chunk_base(3) == 4 * f && Slots::chunk_size(3) == 4 * f);
    static_assert(Slots::chunk_of(~0u) == Slots::max_chunks - 1);  // every worker id

    SECTION("one worker after another") {
        Slots slots;
        // The first chunk exists from the start; the others hold no slot yet.
        CHECK(slots.find(f - 1) != nullptr);
        CHECK(slots.find(f) == nullptr);
        CHECK(slots.find(4 * f) == nullptr);

        // Slot 3f + 5 builds chunk 2, slots 2f to 4f - 1, and no other.
        Slot& slot = slots[3 * f + 5];
        slot.value = 7;
        CHECK(slots.find(2 * f) != nullptr);
        CHECK(slots.find(f) == nullptr);
        CHECK(slots.find(4 * f) == nullptr);

        // Chunks built later leave it where it was.
        slots[f + 1].value = 3;
        slots[4 * f].value = 11;
        CHECK(&slots[3 * f + 5] == &slot);
        CHECK(slots.find(3 * f + 5) == &slot);
        CHECK(slot.value == 7);

        // A scan reads the slots of the chunks built, below its bound, in order.
        std::vector<long> read;
        slots.for_each(8 * f, [&](Slot& s) { if (s.value != 0) read.push_back(s.value); });
        CHECK(read == std::vector<long>{3, 7, 11});
        read.clear();
        slots.for_each(3 * f + 5, [&](Slot& s) { if (s.value != 0) read.push_back(s.value); });
        CHECK(read == std::vector<long>{3});
        CHECK(slots.any(8 * f, [](Slot& s) { return s.value == 7; }));
        CHECK_FALSE(slots.any(3 * f + 5, [](Slot& s) { return s.value == 7; }));
    }

    SECTION("workers that reach a new chunk at once") {
        // Each takes its slot in chunk 1 as the others do: one chunk is built,
        // which holds all their slots.
        Slots slots;
        constexpr int kWorkers = 8;
        std::vector<Slot*> taken(kWorkers);
        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        std::vector<std::thread> workers;
        for (int i = 0; i < kWorkers; ++i)
            workers.emplace_back([&, i] {
                ready.fetch_add(1);
                while (!go.load()) std::this_thread::yield();
                taken[i] = &slots[f + static_cast<size_t>(i)];
                taken[i]->value = i + 1;
            });
        while (ready.load() < kWorkers) std::this_thread::yield();
        go.store(true);
        for (auto& w : workers) w.join();
        bool same_chunk = true;
        for (int i = 0; i < kWorkers; ++i)
            same_chunk = same_chunk && slots.find(f + static_cast<size_t>(i)) == taken[i]
                         && taken[i]->value == i + 1;
        CHECK(same_chunk);
    }
}

namespace {

/// Counts its destructions, on any thread.
struct FreedAnywhere {
    static inline std::atomic<long> count{0};
    ~FreedAnywhere() { count.fetch_add(1, std::memory_order_relaxed); }
};

/// Waits until `flag` reaches `value`, 30 s at most.
bool reaches(const std::atomic<int>& flag, int value) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{30};
    while (flag.load() < value)
        if (std::chrono::steady_clock::now() > deadline) return false;
        else std::this_thread::yield();
    return true;
}

}  // namespace

// Worker ids are dense among the threads alive: with more threads alive at
// once than the first chunk has slots, the highest id falls past it. Each of
// these threads writes a key twice (the second write retires the first
// copy); the one with the highest id then retires into a pool, reads, and
// frees what it retired. Its slots must be its own, read by every scan:
// while it reads, it holds back a full update and the steps; its retires
// count; the pool's end frees what it left.
TEST_CASE("epoch - more workers alive at once than the first chunk has slots each have their own",
          "[chunkmap][epoch]") {
    using Slots = epoch::internal::worker_slots<epoch::internal::epoch_s::announce_slot>;
    auto& ep = epoch::internal::get_epoch();
    REQUIRE_FALSE(ep.has_advancer());
    static Map map;
    auto pool = std::make_unique<epoch::memory_pool<FreedAnywhere>>();
    const long freed_at_start = FreedAnywhere::count.load();

    constexpr int kThreads = static_cast<int>(Slots::first_slots) + 76;
    std::barrier written(kThreads + 1);
    std::atomic<unsigned> highest{0};
    std::atomic<int> step{0};  // main -> the highest worker
    std::atomic<int> at{0};    // the highest worker -> main
    static constexpr int kEnd = 5;
    epoch::retired_left left_after_free{true, true};
    long freed_by_worker = -1;
    auto retire = [&] { pool->Retire(pool->New()); };

    // Each thread ends when its flag is set. They end highest id first: their
    // ids go back to the free ones in the reverse of the order they were
    // handed out, and the next threads take the lowest first, as in the other
    // tests (a reader of the first group of slots).
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    std::vector<unsigned> ids(kThreads);
    std::vector<std::atomic<bool>> may_end(kThreads);
    auto end = [&](int i) {
        may_end[i].store(true);
        may_end[i].notify_one();
        threads[i].join();
    };
    struct Release {
        std::atomic<int>& step;
        std::vector<std::thread>& threads;
        decltype(end)& end_thread;
        ~Release() {
            step.store(kEnd);
            for (size_t i = 0; i < threads.size(); ++i)
                if (threads[i].joinable()) end_thread(static_cast<int>(i));
        }
    } release{step, threads, end};
    for (int i = 0; i < kThreads; ++i)
        threads.emplace_back([&, i] {
            const unsigned id = parlay::my_thread_id();
            ids[i] = id;
            unsigned h = highest.load();
            while (id > h && !highest.compare_exchange_weak(h, id)) {}
            for (int w = 0; w < 2; ++w) map.upsert(i, i);
            written.arrive_and_wait();
            if (id == highest.load()) {
                static_cast<void>(reaches(step, 1));
                for (int r = 0; r < 3; ++r) retire();
                at.store(1);
                static_cast<void>(reaches(step, 2));
                epoch::with_epoch([&] {
                    at.store(2);
                    static_cast<void>(reaches(step, 3));
                });
                at.store(3);
                static_cast<void>(reaches(step, 4));
                const long before = FreedAnywhere::count.load();
                left_after_free = pool->release_retired(16);
                freed_by_worker = FreedAnywhere::count.load() - before;
                for (int r = 0; r < 2; ++r) retire();
                at.store(4);
            }
            may_end[i].wait(false);
        });
    written.arrive_and_wait();
    REQUIRE(highest.load() >= Slots::first_slots);
    CHECK(map.size() == static_cast<size_t>(kThreads));

    // Its retires count.
    const unsigned long retires_before = ep.retires();
    step.store(1);
    REQUIRE(reaches(at, 1));
    CHECK(ep.retires() - retires_before == 3u);

    // While it reads, the epoch moves once past what it announced, no more:
    // by a full update, and by the steps.
    step.store(2);
    REQUIRE(reaches(at, 2));
    REQUIRE(ep.update_epoch());
    const long held_at = ep.get_current();
    CHECK_FALSE(ep.update_epoch());
    auto state = ep.epoch_state.load();
    for (int s = 0; s < 10'000; ++s) state = ep.update_epoch_steps(state, 8);
    CHECK(ep.get_current() == held_at);

    // Once it left, both move it again.
    step.store(3);
    REQUIRE(reaches(at, 3));
    CHECK(ep.update_epoch());
    const long moved_at = ep.get_current();
    state = ep.epoch_state.load();
    for (int s = 0; s < 10'000 && ep.get_current() == moved_at; ++s)
        state = ep.update_epoch_steps(state, 8);
    CHECK(ep.get_current() == moved_at + 1);

    // The epoch moved past its retires more than twice: it frees them all.
    step.store(4);
    REQUIRE(reaches(at, 4));
    CHECK(freed_by_worker == 3);
    CHECK_FALSE(left_after_free.ready);
    CHECK_FALSE(left_after_free.waiting);
    CHECK(ep.retires() - retires_before == 5u);

    // The pool's end frees what it retired after.
    std::vector<int> by_id(kThreads);
    std::iota(by_id.begin(), by_id.end(), 0);
    std::sort(by_id.begin(), by_id.end(), [&](int a, int b) { return ids[a] > ids[b]; });
    for (const int i : by_id) end(i);
    pool.reset();
    CHECK(FreedAnywhere::count.load() - freed_at_start == 5);
}

namespace {

// Holds the first pop of the thread that sets it, between its read of the top
// of the free tickets and its CAS, until released.
thread_local bool hold_pop_here = false;
std::atomic<bool> pop_held{false};
std::atomic<bool> pop_released{false};

void holdPop() {
    if (!hold_pop_here) return;
    hold_pop_here = false;
    pop_held.store(true);
    while (!pop_released.load()) std::this_thread::yield();
}

}  // namespace

// The free tickets are a stack: a pop reads the ticket on top and the one under
// it, then puts that one on top. A pop held there while the top is taken, the
// one under it taken (and kept), and the top given back, must take the ticket
// on top then, and leave on the stack the free tickets only.
TEST_CASE("epoch - a pop held while its top is taken and given back lends no ticket twice",
          "[chunkmap][epoch]") {
    using Epoch = epoch::internal::epoch_s;
    // A private epoch, whose tickets no other thread takes. Each step runs on a
    // new thread, whose pocket (the ticket a thread keeps for its next guard)
    // starts empty: a take pops the stack, a give back fills the pocket first.
    // The thread that fills its pocket stays until the stack is read: its end
    // gives the ticket in its pocket back onto the stack.
    auto ep = std::make_unique<Epoch>();
    auto onNewThread = [](auto step) { std::thread(step).join(); };

    pop_held.store(false);
    pop_released.store(false);
    Epoch::ticket_pop_pause.store(&holdPop);
    struct Unhook {
        ~Unhook() { Epoch::ticket_pop_pause.store(nullptr); }
    } unhook;

    // A reads ticket 0 on top, 1 under it, and is held.
    int held_pop_took = -1;
    std::thread held([&] {
        hold_pop_here = true;
        held_pop_took = ep->acquire_ticket()->index;
    });
    // Lets a thread go on, and joins it.
    struct Join {
        std::thread& t;
        std::atomic<bool>& go;
        ~Join() { go.store(true); if (t.joinable()) t.join(); }
    } join_held{held, pop_released};
    while (!pop_held.load()) std::this_thread::yield();

    // Meanwhile 0 is taken, 1 taken and kept, 2 taken then given back into the
    // pocket, and 0 given back onto the stack, with 3 under it.
    Epoch::epoch_ticket* first = nullptr;
    Epoch::epoch_ticket* kept = nullptr;
    Epoch::epoch_ticket* pocketed = nullptr;
    std::atomic<bool> pocket_filled{false};
    std::atomic<bool> may_end{false};
    std::thread pocketing([&] {
        first = ep->acquire_ticket();
        kept = ep->acquire_ticket();
        pocketed = ep->acquire_ticket();
        ep->release_ticket(pocketed);
        ep->release_ticket(first);
        pocket_filled.store(true);
        while (!may_end.load()) std::this_thread::yield();
    });
    Join join_pocketing{pocketing, may_end};
    while (!pocket_filled.load()) std::this_thread::yield();
    REQUIRE(first->index == 0);
    REQUIRE(kept->index == 1);
    REQUIRE(pocketed->index == 2);

    pop_released.store(true);
    held.join();
    CHECK(held_pop_took == 0);

    // What is left on the stack: 3 to the last ticket, each once; neither 1,
    // lent, nor 2, in a pocket.
    std::vector<int> left;
    onNewThread([&] {
        while (Epoch::free_head_ticket(ep->ticket_free_head.load()) >= 0)
            left.push_back(ep->acquire_ticket()->index);
    });
    std::vector<int> free_tickets(Epoch::first_tickets - 3);
    std::iota(free_tickets.begin(), free_tickets.end(), 3);
    CHECK(left == free_tickets);
}

namespace {

// Takes every ticket left on the stack of `ep`, on a thread of its own that
// keeps them, and returns them sorted.
std::vector<int> drainFreeTickets(epoch::internal::epoch_s& ep) {
    std::vector<int> left;
    std::thread([&] {
        while (epoch::internal::epoch_s::free_head_ticket(ep.ticket_free_head.load()) >= 0)
            left.push_back(ep.acquire_ticket()->index);
    }).join();
    std::sort(left.begin(), left.end());
    return left;
}

// A ticket kept until the thread's end, given back by a thread_local's
// destructor.
struct TicketKeptTillThreadEnd {
    epoch::internal::epoch_s* ep = nullptr;
    epoch::internal::epoch_s::epoch_ticket* ticket = nullptr;
    ~TicketKeptTillThreadEnd() { if (ep != nullptr) ep->release_ticket(ticket); }
};

}  // namespace

// A thread keeps the ticket its last guard gave back, for its next guard.
// Threads that come and go, one more than the first chunk has tickets, must
// leave every ticket free after them; kept, they would empty the stack, and
// each take from an empty stack would add tickets.
TEST_CASE("epoch - a thread's end gives back the ticket it kept for its next guard",
          "[chunkmap][epoch]") {
    using Epoch = epoch::internal::epoch_s;
    // A private epoch: the threads below take its tickets, and no other.
    auto ep = std::make_unique<Epoch>();
    auto stackEmpty = [&] { return Epoch::free_head_ticket(ep->ticket_free_head.load()) < 0; };
    int ended = 0;

    SECTION("threads that take a ticket and give it back") {
        // The loop stops on an empty stack, before a take would add tickets.
        while (ended <= Epoch::first_tickets && !stackEmpty()) {
            std::thread([&] { ep->release_ticket(ep->acquire_ticket()); }).join();
            ++ended;
        }
        CHECK(ended == Epoch::first_tickets + 1);
    }
    SECTION("threads that give back a ticket taken on another thread") {
        while (ended <= Epoch::first_tickets && !stackEmpty()) {
            // Taken here, on a thread that gives none of them back.
            Epoch::epoch_ticket* const t = ep->acquire_ticket();
            std::thread([&] { ep->release_ticket(t); }).join();
            ++ended;
        }
        CHECK(ended == Epoch::first_tickets + 1);
    }
    SECTION("a guard that ends in a thread_local's destructor, after the pocket went back") {
        std::thread([&] {
            // Built before the pocket's return is armed, so destroyed after it.
            thread_local TicketKeptTillThreadEnd kept;
            kept.ticket = ep->acquire_ticket();
            kept.ep = ep.get();
            ep->release_ticket(ep->acquire_ticket());  // fills the pocket
        }).join();
    }

    std::vector<int> all_tickets(Epoch::first_tickets);
    std::iota(all_tickets.begin(), all_tickets.end(), 0);
    CHECK(drainFreeTickets(*ep) == all_tickets);
}

// A coroutine holds its view across a round trip to the database: guards may
// hold more tickets at once than the first chunk has. A take from an empty
// stack adds a chunk, which the scans read, up to the last ticket taken.
TEST_CASE("epoch - guards hold more tickets at once than the first chunk has",
          "[chunkmap][epoch]") {
    using Epoch = epoch::internal::epoch_s;
    auto ep = std::make_unique<Epoch>();
    // Tickets go back on threads that end within the test: their pockets go
    // back to this epoch, not to the main thread's at the process's end.
    auto onNewThread = [](auto step) { std::thread(step).join(); };

    // Chunks of 4096, 4096, 8192 and 16384 tickets. The take that adds a chunk
    // keeps its first ticket: the first of chunk 3 is the highest one taken,
    // then the next one, taken from the free tickets.
    constexpr int f = Epoch::first_tickets;
    constexpr int n = 4 * f + 2;
    const long e = ep->get_current();
    std::vector<Epoch::epoch_ticket*> held;
    for (int i = 0; i < n - 1; ++i) held.push_back(ep->announce_ticket());
    CHECK(ep->ticket_high_water.load() == n - 1);
    held.push_back(ep->announce_ticket());
    CHECK(ep->ticket_high_water.load() == n);
    bool numbered = true;
    bool announced = true;
    for (int i = 0; i < n; ++i) {
        numbered = numbered && held[i]->index == i;
        announced = announced && held[i]->epoch.load() == e;
    }
    CHECK(numbered);   // each its own ticket, in order
    CHECK(announced);  // the first ones kept theirs as chunks were added

    // No ticket announces an epoch before e: the epoch moves to e + 1. The
    // tickets then hold the next move back, until the last of these is given
    // back: the first of chunk 1, one inside chunk 2, the first of chunk 3,
    // the last one taken.
    REQUIRE(ep->update_epoch());
    const std::vector<int> given_back_last{f, 3 * f - 5, 4 * f, n - 1};
    auto givenBackLast = [&](int i) {
        return std::find(given_back_last.begin(), given_back_last.end(), i)
            != given_back_last.end();
    };
    onNewThread([&] {
        for (int i = 0; i < n; ++i)
            if (!givenBackLast(i)) ep->release_ticket(held[i]);
    });
    for (const int i : given_back_last) {
        CHECK_FALSE(ep->update_epoch());
        onNewThread([&] { ep->release_ticket(held[i]); });
    }
    CHECK(ep->update_epoch());

    // Every ticket of the 4 chunks is free again, each once.
    std::vector<int> all_tickets(8 * f);
    std::iota(all_tickets.begin(), all_tickets.end(), 0);
    CHECK(drainFreeTickets(*ep) == all_tickets);
}

// Threads that take tickets at once, past the first chunk: each ticket goes
// to one of them, and a chunk is added only when no ticket is free, also to a
// thread that found none while another one added a chunk.
TEST_CASE("epoch - threads that take tickets at once each get their own and add no chunk more than needed",
          "[chunkmap][epoch]") {
    using Epoch = epoch::internal::epoch_s;
    auto ep = std::make_unique<Epoch>();
    // 8 threads take 4096 tickets each, and give none back: chunks 0 to 3,
    // full.
    constexpr int threads = 8;
    constexpr int per_thread = Epoch::first_tickets;
    std::vector<std::vector<int>> taken(threads);
    for (auto& t : taken) t.reserve(per_thread);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> takers;
    for (int i = 0; i < threads; ++i)
        takers.emplace_back([&, i] {
            ready.fetch_add(1);
            while (!go.load()) std::this_thread::yield();
            for (int j = 0; j < per_thread; ++j)
                taken[i].push_back(ep->acquire_ticket()->index);
        });
    while (ready.load() < threads) std::this_thread::yield();
    go.store(true);
    for (auto& t : takers) t.join();

    std::vector<int> all_taken;
    for (const auto& t : taken) all_taken.insert(all_taken.end(), t.begin(), t.end());
    std::sort(all_taken.begin(), all_taken.end());
    std::vector<int> all_tickets(threads * per_thread);
    std::iota(all_tickets.begin(), all_tickets.end(), 0);
    CHECK(all_taken == all_tickets);
    CHECK(ep->ticket_high_water.load() == threads * per_thread);
}

// A guard that takes from the stack, or gives back to it, writes its top;
// every guard reads the epoch. On one cache line, the first ones would make
// the others wait on it at each read.
TEST_CASE("epoch - the top of the free tickets has its cache line to itself",
          "[chunkmap][epoch]") {
    using Epoch = epoch::internal::epoch_s;
    auto ep = std::make_unique<Epoch>();
    const auto line = [](const void* p) { return reinterpret_cast<uintptr_t>(p) / 64; };
    const auto* last_byte_before = reinterpret_cast<const char*>(&ep->ticket_growth + 1) - 1;
    CHECK(line(&ep->ticket_free_head) != line(last_byte_before));
    CHECK(line(&ep->ticket_free_head) != line(&ep->ticket_high_water));
    CHECK(line(&ep->ticket_free_head) != line(&ep->current_epoch));
}

namespace {

std::atomic<bool> id_given_back{false};
std::atomic<bool> taker_held{false};
thread_local bool hold_acquire_here = false;

// Built before its thread asks for an ID, so destroyed after the thread gave
// it back: marks that end, relaxed, which orders nothing.
struct MarkIdGivenBack {
    ~MarkIdGivenBack() { id_given_back.store(true, std::memory_order_relaxed); }
};

// Holds the first ID request of the thread that sets it, before it reads the
// free IDs, until the giver's ID is back; relaxed, ordering nothing.
void holdAcquire() {
    if (!hold_acquire_here) return;
    hold_acquire_here = false;
    taker_held.store(true, std::memory_order_relaxed);
    while (!id_given_back.load(std::memory_order_relaxed)) std::this_thread::yield();
}

}  // namespace

// A thread's end gives its ID back to the free IDs (parlay's, which number
// the epoch's workers), writing the link to the next free one; the next
// thread that asks takes it, and reads that link. A thread holds a reference
// to the pool before it reads the free IDs, and the giver drops its own after
// it gave its ID back: a taker that took its reference first, then read the
// free IDs after the ID came back, learns of it by the free IDs alone. Their
// top must then be read with acquire, which orders the read of the link
// after its write. Read relaxed, TSan reports a race on the link at each run.
TEST_CASE("epoch - a thread ID given back goes with its link to the next thread that asks",
          "[chunkmap][epoch]") {
    using Pool = parlay::internal::ThreadIdPool;
    id_given_back.store(false);
    taker_held.store(false);
    Pool::acquire_pause.store(&holdAcquire);
    struct Unhook {
        ~Unhook() { Pool::acquire_pause.store(nullptr); }
    } unhook;

    unsigned given_back = ~0u;
    unsigned taken = ~0u;
    std::thread taker([&] {
        hold_acquire_here = true;
        taken = parlay::my_thread_id();
    });
    while (!taker_held.load(std::memory_order_relaxed)) std::this_thread::yield();
    std::thread giver([&] {
        thread_local MarkIdGivenBack mark;
        given_back = parlay::my_thread_id();
    });
    giver.join();
    taker.join();
    CHECK(taken == given_back);
}

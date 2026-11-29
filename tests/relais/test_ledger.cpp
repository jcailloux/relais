/**
 * test_ledger.cpp
 *
 * The L1 ledger counts every block the L1 holds, at the room it takes at the
 * allocator. Checked against the blocks themselves: the executable follows
 * each block its recording threads allocate, for the whole process, until any
 * thread frees it (ProcessBlocks.h, linked with --wrap=malloc,--wrap=calloc,
 * --wrap=free).
 * The tiers are driven directly, without a database, so that between two
 * readings the only blocks a recording thread allocates and keeps are the
 * L1's: the change of the ledger must equal the change of the room those
 * blocks take, exactly, at every phase. Every block of the L1 is recorded,
 * from the first tier built on, so that one freed during a phase is known
 * however old it is. Any block the ledger misses, or counts at the wrong time
 * (at retirement rather than at its release), shows up as a difference.
 *
 * Every block is weighed by the test from its usable size and the header it
 * knows for the allocator in use (TestAllocator.h). The values hold no
 * bucket array: the L1 weighs one at the class of its request, the one block
 * it cannot read (test_gdsf covers that rule).
 *
 * What the L1 keeps beside its entries is checked the same way: a list
 * tracker, the row notes, the key sets their predicates share, the values a
 * tier serves without storing them, the fetches in flight (coroutines held
 * at a gate, the test's own frames out of the record) and what a sweep
 * collects in its chunk, read while it sweeps.
 *
 * The part of it in transit, held and not cached, is counted apart: the
 * values a tier serves without storing them, and what a cleanup removes until
 * the epoch frees it.
 */

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <latch>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <variant>
#include <vector>

#include <jcailloux/relais/cache/CacheMetadata.h>
#include <jcailloux/relais/cache/CacheTier.h>
#include <jcailloux/relais/cache/EntryLayout.h>
#include <jcailloux/relais/cache/L1Ledger.h>
#include <jcailloux/relais/list/ListCache.h>
#include <jcailloux/relais/list/ListWrapper.h>
#include <jcailloux/relais/repository/RowMatch.h>
#include <jcailloux/relais/repository/RowNotes.h>
#include <jcailloux/relais/WeighedFunction.h>

#include "fixtures/ProcessBlocks.h"
#include "fixtures/RelaisTestAccessors.h"
#include "fixtures/TestAllocator.h"
#include "fixtures/generated/TestItemEntity.h"
#include "fixtures/generated/TestOrderEntity.h"

namespace {

using jcailloux::relais::cache::detail::CacheMetadata;
using jcailloux::relais::cache::detail::CacheTier;
using jcailloux::relais::cache::detail::EntryLayout;
using jcailloux::relais::cache::detail::L1Ledger;
using jcailloux::relais::cache::detail::PoolBlock;
using jcailloux::relais::cache::detail::TaggedEntry;
using jcailloux::relais::detail::blockBytes;
using jcailloux::relais::detail::heapBytes;
using relais_test::NotRecording;
using relais_test::ProcessBlocks;
using relais_test::Recording;
using relais_test::TestInternals;
using TestItemEntity = ::entity::generated::TestItemEntity;
using TestOrderEntity = ::entity::generated::TestOrderEntity;

// =============================================================================
// Values and tiers
// =============================================================================

/// A value under the rules of heapBytes the entities leave out.
struct Assorted {
    std::map<std::string, int64_t> by_name;
    std::set<int32_t> ids;
    std::unordered_map<std::string, int64_t> by_tag;
    std::vector<bool> flags;
    std::array<std::string, 2> names;
    std::variant<int64_t, std::string> either;
    std::optional<std::vector<int64_t>> maybe;
};

/// A list page's filters: what its query copies into the page's metadata.
struct PageFilters {
    std::optional<int64_t> owner;
    std::optional<std::string> category;
    std::optional<std::vector<int64_t>> ids;
};

using PageQuery = jcailloux::relais::list::detail::ListQuery<PageFilters, size_t>;
using PageMetadata = jcailloux::relais::list::detail::ListCacheMetadataImpl<PageFilters, size_t>;
using Page = jcailloux::relais::list::ListWrapper<TestItemEntity>;
using PairKey = std::tuple<int64_t, int64_t>;

// One tier per kind of key and entry: the count stored or recomputed, keys in
// the bucket or behind a pointer, entities, list pages and their metadata.
using ItemTier = CacheTier<int64_t, TestItemEntity, CacheMetadata<true, false>>;
using OrderTier = CacheTier<int64_t, TestOrderEntity, CacheMetadata<true, true>>;
using PairTier = CacheTier<PairKey, TestItemEntity, CacheMetadata<true, true>>;
using PageTier = CacheTier<std::string, Page, PageMetadata>;
using AssortedTier = CacheTier<std::string, Assorted, CacheMetadata<true, false>>;

template<typename Tier>
Tier& tier() {
    static Tier* t = new Tier();
    return *t;
}

/// A string of n characters, distinct per seed.
std::string text(size_t n, int64_t seed) {
    std::string s = std::to_string(seed);
    s.resize(std::max(n, s.size()), static_cast<char>('a' + seed % 26));
    return s;
}

TestItemEntity makeItem(int64_t i) {
    TestItemEntity e;
    e.id = i;
    e.name = text(static_cast<size_t>(i % 40), i);       // in the object, or on the heap
    e.value = static_cast<int32_t>(i);
    e.description = text(static_cast<size_t>(i % 90), i + 1);
    e.created_at = "2026-11-20T10:00:00Z";
    return e;
}

TestOrderEntity makeOrder(int64_t i) {
    TestOrderEntity o;
    o.id = i;
    o.user_id = i % 7;
    o.amount = static_cast<int32_t>(i);
    if (i % 2) o.discount = 5;
    o.label = text(static_cast<size_t>(i % 30), i);
    o.metadata.str = R"({"k":")" + text(static_cast<size_t>(i % 50), i) + R"("})";
    o.address.street = text(24, i);
    o.address.city = text(static_cast<size_t>(i % 20), i);
    o.address.geo.metadata.source = text(18, i);
    o.history.resize(static_cast<size_t>(i % 3));
    for (auto& a : o.history) a.zip_code = text(17, i);
    o.quantities.reserve(static_cast<size_t>(i % 9));     // capacity beyond the size
    o.quantities.push_back(1);
    o.tags = {text(5, i), text(33, i)};
    return o;
}

Page makePage(int64_t i) {
    Page page;
    page.items.reserve(static_cast<size_t>(i % 6) + 1);
    for (int64_t k = 0; k < i % 6; ++k) page.items.push_back(makeItem(i * 10 + k));
    if (i % 3) page.next_cursor = text(static_cast<size_t>(10 + i % 40), i);
    return page;
}

PageMetadata makePageMetadata(const std::string& key, int64_t i) {
    PageQuery query;
    query.filters.owner = i;
    if (i % 2) query.filters.category = text(static_cast<size_t>(i % 35), i);
    if (i % 5 == 0) query.filters.ids = std::vector<int64_t>{1, 2, 3};
    query.limit = 20;
    if (i % 3) query.cursor.data.resize(static_cast<size_t>(8 + i % 20));
    query.cache_key = key;
    return PageMetadata(std::move(query), 1, 0, {}, 0);
}

Assorted makeAssorted(int64_t i) {
    Assorted a;
    for (int64_t k = 0; k < i % 4; ++k) a.by_name.emplace(text(static_cast<size_t>(k * 12), i + k), k);
    for (int32_t k = 0; k < static_cast<int32_t>(i % 5); ++k) a.ids.insert(k);
    for (int64_t k = 0; k < i % 3; ++k) a.by_tag.emplace(text(static_cast<size_t>(k * 20), i), k);
    a.flags.assign(static_cast<size_t>(i % 200), true);
    a.names = {text(3, i), text(static_cast<size_t>(i % 60), i)};
    if (i % 2) a.either = text(static_cast<size_t>(i % 45), i);
    else a.either = i;
    if (i % 3 == 0) a.maybe = std::vector<int64_t>(static_cast<size_t>(i % 11), i);
    return a;
}

// =============================================================================
// Keys, built before any reading: a key the test holds is not the L1's
// =============================================================================

struct Keys {
    std::vector<int64_t> items, orders;
    std::vector<PairKey> pairs;
    std::vector<std::string> pages, assorted;
};

Keys makeKeys(int64_t first, size_t items, size_t orders, size_t pairs, size_t pages,
              size_t assorted) {
    Keys k;
    for (size_t i = 0; i < items; ++i) k.items.push_back(first + static_cast<int64_t>(i));
    for (size_t i = 0; i < orders; ++i) k.orders.push_back(first + static_cast<int64_t>(i));
    for (size_t i = 0; i < pairs; ++i) {
        k.pairs.emplace_back(first + static_cast<int64_t>(i), static_cast<int64_t>(i % 3));
    }
    for (size_t i = 0; i < pages; ++i) {
        // A list key: a binary-like buffer, in the object or on the heap.
        k.pages.push_back("page:" + text(static_cast<size_t>(i % 70), first + static_cast<int64_t>(i)));
    }
    for (size_t i = 0; i < assorted; ++i) {
        k.assorted.push_back(text(16 + i % 50, first + static_cast<int64_t>(i)));
    }
    return k;
}

int64_t seedOf(int64_t key) { return key; }
int64_t seedOf(const PairKey& key) { return std::get<0>(key) * 3 + std::get<1>(key); }
int64_t seedOf(const std::string& key) { return static_cast<int64_t>(key.size()) * 131 + key[key.size() / 2]; }

// =============================================================================
// Operations on every tier
// =============================================================================

void storeAll(const Keys& k, int64_t variant) {
    for (int64_t key : k.items) (void)tier<ItemTier>().store(key, makeItem(key + variant), {});
    for (int64_t key : k.orders) (void)tier<OrderTier>().store(key, makeOrder(key + variant), {});
    for (const auto& key : k.pairs) {
        (void)tier<PairTier>().store(key, makeItem(seedOf(key) + variant), {});
    }
    for (const auto& key : k.pages) {
        int64_t i = seedOf(key) + variant;
        (void)tier<PageTier>().store(key, makePage(i), makePageMetadata(key, i));
    }
    for (const auto& key : k.assorted) {
        (void)tier<AssortedTier>().store(key, makeAssorted(seedOf(key) + variant), {});
    }
}

/// Ghosts for keys that hold no entry, each with its block: a key kept
/// behind a pointer takes a node, a ghost included.
void insertGhosts(const Keys& k) {
    for (int64_t key : k.items) (void)tier<ItemTier>().map().insert_ghost(key, 3, 200);
    for (int64_t key : k.orders) (void)tier<OrderTier>().map().insert_ghost(key, 3, 200);
    for (const auto& key : k.pairs) (void)tier<PairTier>().map().insert_ghost(key, 3, 200);
    for (const auto& key : k.pages) (void)tier<PageTier>().map().insert_ghost(key, 3, 200);
    for (const auto& key : k.assorted) (void)tier<AssortedTier>().map().insert_ghost(key, 3, 200);
}

/// An insert of a key already there: the new entry is built, then destroyed
/// at once, never retired.
void insertExisting(const Keys& k) {
    for (int64_t key : k.items) (void)tier<ItemTier>().map().insert(key, makeItem(key), {});
    for (const auto& key : k.pages) {
        int64_t i = seedOf(key);
        (void)tier<PageTier>().map().insert(key, makePage(i), makePageMetadata(key, i));
    }
}

/// Evicts every other key, one way or another; ghosts and entries alike.
void evictSome(const Keys& k) {
    for (size_t i = 0; i < k.items.size(); i += 2) tier<ItemTier>().evict(k.items[i]);
    for (size_t i = 0; i < k.orders.size(); i += 2) tier<OrderTier>().evict(k.orders[i]);
    for (size_t i = 0; i < k.pairs.size(); i += 2) tier<PairTier>().evict(k.pairs[i]);
    for (size_t i = 0; i < k.pages.size(); i += 2) tier<PageTier>().removeGhost(k.pages[i]);
    for (size_t i = 1; i < k.pages.size(); i += 4) tier<PageTier>().evict(k.pages[i]);
    for (size_t i = 0; i < k.assorted.size(); i += 2) {
        auto hit = tier<AssortedTier>().find(k.assorted[i]);
        const Assorted* value = hit.value;
        hit = {};
        if (value != nullptr) tier<AssortedTier>().evictIfSame(k.assorted[i], value);
    }
}

/// Sweeps every chunk of a tier: entries evicted by score become ghosts,
/// ghosts decay once a period of activity has passed (see agePeriod).
template<typename Tier>
void sweepTier(int64_t round) {
    constexpr long kChunks = 4;
    for (long c = 0; c < kChunks; ++c) {
        (void)tier<Tier>().sweepChunk(c, kChunks, [round](const auto& key, auto&, auto&, long) {
            return (seedOf(key) + round) % 3 == 0;
        });
    }
}

/// A period of activity for every chunk of every tier: their next sweeps
/// decay each ghost once (see GDSFPolicy::kAgingTicks), in its block.
void agePeriod() {
    TestInternals::startTierAgingNow(tier<ItemTier>());
    TestInternals::startTierAgingNow(tier<OrderTier>());
    TestInternals::startTierAgingNow(tier<PairTier>());
    TestInternals::startTierAgingNow(tier<PageTier>());
    TestInternals::startTierAgingNow(tier<AssortedTier>());
    TestInternals::advanceActivity(1);
}

/// A period of activity, then a sweep of every chunk of every tier: entries
/// evicted by score become ghosts, ghosts decay, a few are dropped.
void sweepAll(int64_t round) {
    agePeriod();
    sweepTier<ItemTier>(round);
    sweepTier<OrderTier>(round);
    sweepTier<PairTier>(round);
    sweepTier<PageTier>(round);
    sweepTier<AssortedTier>(round);
}

/// Frees the retired entries the calling thread can: those no epoch still
/// protects, from its own retire lists.
void reclaimAll() {
    tier<ItemTier>().map().reclaim();
    tier<OrderTier>().map().reclaim();
    tier<PairTier>().map().reclaim();
    tier<PageTier>().map().reclaim();
    tier<AssortedTier>().map().reclaim();
}

/// Removes every key, entry or ghost, then frees every retired block.
void emptyAll() {
    auto all = [](const auto&, auto) { return true; };
    (void)tier<ItemTier>().map().full_cleanup(all);
    (void)tier<OrderTier>().map().full_cleanup(all);
    (void)tier<PairTier>().map().full_cleanup(all);
    (void)tier<PageTier>().map().full_cleanup(all);
    (void)tier<AssortedTier>().map().full_cleanup(all);
    TestInternals::freeRetired(tier<ItemTier>().map());
    TestInternals::freeRetired(tier<OrderTier>().map());
    TestInternals::freeRetired(tier<PairTier>().map());
    TestInternals::freeRetired(tier<PageTier>().map());
    TestInternals::freeRetired(tier<AssortedTier>().map());
}

/// Every path once, before the first reading: what the process sets up once
/// (the allocator's classes, parlay's lock table, each thread's ids and
/// counters) is not the L1's to count, and stays alive. Recorded all the same:
/// a block of the L1 allocated here (a link, a retire list's array) may be
/// freed later, which the ledger counts, and so must the record.
void warmUp() {
    static bool done = false;
    if (done) return;
    done = true;
    Keys k = makeKeys(1'000'000, 1500, 300, 600, 300, 300);
    Recording recording;
    storeAll(k, 0);
    storeAll(k, 1);
    insertExisting(k);
    sweepAll(0);
    evictSome(k);
    insertGhosts(makeKeys(2'000'000, 50, 50, 50, 50, 50));
    reclaimAll();
    emptyAll();
    // The transient pools, set up on their first value.
    {
        auto item = tier<ItemTier>().transientHit(makeItem(1));
        auto page = tier<PageTier>().transientHit(makePage(1));
    }
    tier<ItemTier>().transientPool().clear();
    tier<PageTier>().transientPool().clear();
    (void)L1Ledger::sum();
}

// =============================================================================
// Readings
// =============================================================================

/// The ledger and the room of the recorded blocks, read together.
struct Reading {
    int64_t ledger = 0;
    int64_t held = 0;
};

/// The blocks freed out of the wrappers' sight already reported, or made on
/// purpose.
size_t g_unseen_reported = 0;

Reading readNow() {
    NotRecording quiet;
    // A block freed out of the wrappers' sight would leave the room wrong:
    // reported once each time more are found, so that a reading taken for
    // each entry a sweep visits adds no assertion.
    if (size_t unseen = ProcessBlocks::instance().unseenFrees(); unseen > g_unseen_reported) {
        FAIL_CHECK("blocks freed out of the wrappers' sight: " << unseen);
        g_unseen_reported = unseen;
    }
    return {L1Ledger::sum(), ProcessBlocks::instance().room()};
}

/// What changed since `base`: the ledger, and the room of the blocks.
struct Change {
    int64_t ledger = 0;
    int64_t held = 0;
};

Change changeSince(const Reading& base) {
    Reading now = readNow();
    return {now.ledger - base.ledger, now.held - base.held};
}

}  // namespace

// =============================================================================
// The layout the score reads
// =============================================================================

TEST_CASE("Ledger - a key's slot, as the score weighs it", "[ledger][slot]")
{
    using Items = EntryLayout<int64_t, TestItemEntity, CacheMetadata<true, false>, true,
                              jcailloux::relais::cache::detail::AutoHash<int64_t>>;
    using Pages = EntryLayout<std::string, Page, PageMetadata, true,
                              jcailloux::relais::cache::detail::AutoHash<std::string>>;
    using Pairs = EntryLayout<PairKey, TestItemEntity, CacheMetadata<true, true>, true,
                              jcailloux::relais::cache::detail::AutoHash<PairKey>>;

    SECTION("[slot] parlay keeps a key in the bucket only when it is trivially copyable") {
        STATIC_REQUIRE_FALSE(Items::kIndirectKeys);
        STATIC_REQUIRE(Pages::kIndirectKeys);
        STATIC_REQUIRE(Pairs::kIndirectKeys);  // std::tuple is not trivially copyable
    }

    SECTION("[slot] a key's share of the bucket array, at parlay's expected load") {
        // A bucket is one 64-byte line: a version word, the list head, and
        // 48 bytes of slots. An int64_t key and its tagged pointer take 16
        // bytes: 3 inline, an expected 4 keys per bucket. A pointer to a node
        // takes 8: 6 inline, an expected 8 per bucket.
        STATIC_REQUIRE(sizeof(Items::Table::bucket) == 64);
        STATIC_REQUIRE(sizeof(Pages::Table::bucket) == 64);
        STATIC_REQUIRE(Items::Table::buffer_size == 3);
        STATIC_REQUIRE(Items::Table::log_bucket_size == 2);
        STATIC_REQUIRE(Pages::Table::buffer_size == 6);
        STATIC_REQUIRE(Pages::Table::log_bucket_size == 3);
        STATIC_REQUIRE(Items::kTableShare == 64 / 4);
        STATIC_REQUIRE(Pages::kTableShare == 64 / 8);
        STATIC_REQUIRE(Pairs::kTableShare == 64 / 8);
        CHECK(Items::slotBytes(42) == 16);
    }

    SECTION("[slot] a key behind a pointer adds its node and what it owns") {
        // The node: the key and the tagged pointer, in a block of parlay's
        // node pool, with its guard words when parlay checks its pools.
        STATIC_REQUIRE(sizeof(Pages::Node) == sizeof(std::string) + sizeof(TaggedEntry));
        STATIC_REQUIRE(sizeof(Pairs::Node) == 2 * sizeof(int64_t) + sizeof(TaggedEntry));
#ifdef EpochMemCheck
        STATIC_REQUIRE(sizeof(PoolBlock<Pages::Node>) == sizeof(Pages::Node) + 3 * sizeof(long));
#else
        STATIC_REQUIRE(sizeof(PoolBlock<Pages::Node>) == sizeof(Pages::Node));
#endif
        std::string short_key = "page:1";
        std::string long_key(60, 'k');
        CHECK(Pages::slotBytes(short_key) == 8 + blockBytes(sizeof(PoolBlock<Pages::Node>)));
        CHECK(Pages::slotBytes(long_key)
              == 8 + blockBytes(sizeof(PoolBlock<Pages::Node>)) + blockBytes(61, long_key.data()));
        CHECK(Pairs::slotBytes({1, 2}) == 8 + blockBytes(sizeof(PoolBlock<Pairs::Node>)));
    }

    SECTION("[slot] a page's entry counts what its metadata owns") {
        warmUp();
        // Every block of the L1 is recorded, from the first tier built on: a
        // retire list's array this section grows is freed in a later reading.
        std::string key = "page:" + std::string(50, 'q');
        {
            Recording recording;
            (void)tier<PageTier>().store(key, makePage(7), makePageMetadata(key, 7));
        }
        auto found = tier<PageTier>().map().find(key);
        auto* entry = found.asReal();
        REQUIRE(entry != nullptr);
        size_t query_heap = heapBytes(entry->metadata.query);
        CHECK(query_heap >= heapBytes(entry->metadata.query.cache_key));
        CHECK(heapBytes(entry->metadata.query.cache_key) > 0);  // a copy of the key, on the heap
        CHECK(entry->bytes() == blockBytes(PageTier::Map::kEntryOverhead + sizeof(Page), entry->block())
                                    + heapBytes(entry->value) + query_heap);
        found = {};
        Recording recording;
        emptyAll();
    }
}

// =============================================================================
// The record the balance is read against
// =============================================================================

TEST_CASE("Ledger - the record follows every block a recording thread allocates", "[ledger][record]")
{
    using relais_test::blockRoom;
    auto& record = ProcessBlocks::instance();
    const size_t unseen = record.unseenFrees();

    SECTION("[record] through realloc: the block it gives back, at its new room") {
        void* p = nullptr;
        {
            Recording recording;
            p = std::malloc(100);
        }
        REQUIRE(p != nullptr);
        CHECK(record.roomOf(p) == blockRoom(p));

        void* old = p;
        {
            Recording recording;
            p = std::realloc(p, 100'000);  // moved, or grown where it is
        }
        REQUIRE(p != nullptr);
        CHECK(record.roomOf(p) == blockRoom(p));
        if (p != old) CHECK(record.roomOf(old) == 0);

        if (relais_test::testMalloc() != relais_test::TestMalloc::Sanitizer) {
            // A request no allocator serves (a sanitizer would abort): the
            // block stays as it is, on the record.
            volatile size_t too_large = PTRDIFF_MAX;
            CHECK(std::realloc(p, too_large) == nullptr);
            CHECK(record.roomOf(p) == blockRoom(p));
        }

        // Resized by a thread that does not record: off the record.
        old = p;
        p = std::realloc(p, 50);
        REQUIRE(p != nullptr);
        CHECK(record.roomOf(p) == 0);
        CHECK(record.roomOf(old) == 0);
        std::free(p);
        CHECK(record.unseenFrees() == unseen);
    }

    SECTION("[record] a block freed out of the wrappers' sight is counted") {
        void* p = nullptr;
        {
            Recording recording;
            p = std::malloc(64);
        }
        __real_free(p);
        void* q = nullptr;
        {
            Recording recording;
            q = std::malloc(64);
        }
        if (q != p) {
            (void)record.freed(p);  // the block freed on purpose, off the record
            std::free(q);
            SUCCEED("this allocator does not hand the address back at once");
            return;
        }
        CHECK(record.unseenFrees() == unseen + 1);
        CHECK(record.roomOf(q) == blockRoom(q));  // the new block's room
        g_unseen_reported = record.unseenFrees();  // made on purpose
        std::free(q);
        CHECK(record.roomOf(q) == 0);
    }
}

// =============================================================================
// The balance: the ledger against the blocks
// =============================================================================

TEST_CASE("Ledger - counts exactly the room of the blocks the L1 holds", "[ledger][balance]")
{
    warmUp();
    Keys k = makeKeys(10'000'000, 6000, 1500, 2500, 1200, 1200);
    Keys ghosts = makeKeys(20'000'000, 800, 300, 500, 400, 400);
    Reading base = readNow();

    auto check = [&](const char* phase) {
        Change c = changeSince(base);
        INFO(phase);
        INFO("recorded blocks alive: " << ProcessBlocks::instance().count());
        CHECK(c.ledger == c.held);
        return c;
    };

    {
        Recording recording;
        storeAll(k, 0);  // the tables grow past their warm-up size
    }
    Change filled = check("fill");
    CHECK(filled.held > 0);

    {
        Recording recording;
        insertGhosts(ghosts);
    }
    check("ghosts");

    {
        Recording recording;
        storeAll(k, 7);  // every entry replaced: the old ones retired, not freed
        insertExisting(k);
    }
    check("replace");

    {
        Recording recording;
        storeAll(ghosts, 0);  // every ghost replaced by an entry: its block retired, not freed
    }
    check("promote");

    {
        Recording recording;
        sweepAll(1);
        evictSome(k);
        sweepAll(2);
    }
    check("evict and sweep");

    {
        Recording recording;
        reclaimAll();
    }
    check("reclaim");

    {
        Recording recording;
        emptyAll();
    }
    check("empty");  // left: each version of each table, the retire lists' arrays
}

TEST_CASE("Ledger - threads that allocate and free each other's blocks", "[ledger][threads]")
{
    warmUp();
    constexpr int kThreads = 4;
    constexpr int64_t kPerThread = 3000;
    std::vector<Keys> keys;
    for (int t = 0; t < kThreads; ++t) {
        keys.push_back(makeKeys(30'000'000 + t * kPerThread, kPerThread, 0, 0, kPerThread / 4, 0));
    }
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    Reading base = readNow();

    {
        Recording recording;  // the threads' own state, allocated here, is freed by them
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&keys, t] {
                {
                    // What the process sets up once per thread: its ids, its counter.
                    (void)parlay::my_thread_id();
                    L1Ledger::add(0);
                }
                Recording thread_recording;
                const Keys& mine = keys[t];
                const Keys& theirs = keys[(t + 1) % kThreads];
                for (int round = 0; round < 3; ++round) {
                    storeAll(mine, round);
                    // Replace and evict the next thread's keys: its entries
                    // are retired and freed here.
                    for (size_t i = round; i < theirs.items.size(); i += 3) {
                        (void)tier<ItemTier>().store(theirs.items[i], makeItem(round), {});
                        tier<ItemTier>().evict(theirs.items[(i + 1) % theirs.items.size()]);
                    }
                    for (size_t i = round; i < theirs.pages.size(); i += 2) {
                        tier<PageTier>().evict(theirs.pages[i]);
                    }
                    reclaimAll();
                }
            });
        }
        for (auto& t : threads) t.join();
    }
    Change during = changeSince(base);
    CHECK(during.ledger == during.held);

    {
        Recording recording;
        emptyAll();
    }
    Change after = changeSince(base);
    CHECK(after.ledger == after.held);
}

// A thread that only sums the ledger, as RuntimeThread does, can still run
// while static destructors free parlay's pool of thread ids: only an id it
// holds keeps the pool alive until the thread ends. Seen from the ids: once
// every free id is taken, a thread that sums takes a new one.
TEST_CASE("Ledger - a thread that sums holds a parlay thread id", "[ledger][threads]")
{
    L1Ledger::add(0);  // the ledger exists: building it takes the builder an id
    // Threads that each take an id and hold it: every free id is taken.
    const auto ids = static_cast<std::ptrdiff_t>(parlay::num_thread_ids());
    std::latch taken{ids};
    std::latch release{1};
    std::vector<std::thread> holders;
    for (std::ptrdiff_t i = 0; i < ids; ++i) {
        holders.emplace_back([&] {
            (void)parlay::my_thread_id();
            taken.count_down();
            release.wait();
        });
    }
    taken.wait();
    const auto before = parlay::num_thread_ids();

    std::size_t during = 0;
    std::thread([&during] {
        (void)L1Ledger::sum();
        during = parlay::num_thread_ids();
    }).join();
    release.count_down();
    for (auto& h : holders) h.join();
    CHECK(during > before);
}

// =============================================================================
// What the L1 keeps beside its entries
// =============================================================================

namespace {

using jcailloux::relais::detail::KeyRows;
using jcailloux::relais::detail::KeySet;
using jcailloux::relais::detail::MayHold;
using jcailloux::relais::detail::RowMatch;
using jcailloux::relais::detail::RowPredicate;
using jcailloux::relais::detail::WeighedFunction;

/// The rows named `name`, as an uncertain write may leave them.
struct NamedRows {
    std::string name;
    RowMatch operator()(const TestItemEntity& e) const {
        return e.name == name ? RowMatch::Maybe : RowMatch::No;
    }
};

/// Rows located by what they hold: what a range of rows owns.
struct RowsHolding {
    std::optional<std::string> category;
    std::vector<int64_t> ids;
};

/// Rows that left their pages: a key, or the rows a predicate may hold for.
struct RowsLeft {
    int64_t key{};
    WeighedFunction<bool(const TestItemEntity&)> rows;
};

using Tracker = jcailloux::relais::list::detail::ModificationTracker<
    TestItemEntity, 8, RowsHolding, RowsLeft, /*CountsBytes=*/true>;
using Notes = jcailloux::relais::detail::RowNotes<TestItemEntity, std::string, 3, /*CountsBytes=*/true>;

/// Checks the balance since `base`, and returns the change.
Change balanced(const Reading& base, const char* phase) {
    Change c = changeSince(base);
    INFO(phase);
    INFO("recorded blocks alive: " << ProcessBlocks::instance().count());
    CHECK(c.ledger == c.held);
    return c;
}

std::vector<TestItemEntity> makeItems(int64_t first, size_t n) {
    std::vector<TestItemEntity> items;
    for (size_t i = 0; i < n; ++i) items.push_back(makeItem(first + static_cast<int64_t>(i)));
    return items;
}

}  // namespace

TEST_CASE("Ledger - a list tracker counts what its lanes hold", "[ledger][beside][tracker]")
{
    warmUp();
    const auto items = makeItems(0, 300);
    std::atomic<uint32_t> generation{0};
    std::optional<Tracker> tracker;  // its own storage is the test's
    Reading base = readNow();

    {
        Recording recording;
        tracker.emplace();  // reserves its modifications' array
    }
    CHECK(balanced(base, "constructed").held > 0);

    auto notify = [&](size_t first, size_t n) {
        for (size_t i = first; i < first + n; ++i) {
            const auto& item = items[i];
            (void)tracker->notifyCreated(item, generation);
            (void)tracker->notifyUpdated(item, items[(i + 1) % items.size()], generation);
            (void)tracker->notifyDeleted(item, generation);
            const auto seed = static_cast<int64_t>(i);
            RowsHolding range;
            if (i % 2) range.category = text(i % 40, seed);
            range.ids.assign(i % 7, seed);
            (void)tracker->notifyRangeDeleted(std::move(range), generation);
            (void)tracker->notifyRowLeft(RowsLeft{.key = seed}, generation);
            (void)tracker->notifyRowLeft(
                RowsLeft{.rows = MayHold<TestItemEntity>{NamedRows{text(i % 60, seed)}}}, generation);
        }
    };
    auto drainAll = [&](uint32_t cutoff) {
        for (uint8_t chunk = 0; chunk < 8; ++chunk) tracker->drainChunk(cutoff, chunk);
    };

    uint32_t first_cutoff = 0;
    {
        Recording recording;
        notify(0, 150);
        first_cutoff = tracker->cutoff(generation);
        notify(150, 150);
    }
    balanced(base, "notified");

    {
        Recording recording;
        for (uint8_t chunk = 0; chunk < 5; ++chunk) tracker->drainChunk(first_cutoff, chunk);
    }
    balanced(base, "partly drained: nothing seen by every chunk yet");

    {
        Recording recording;
        for (uint8_t chunk = 5; chunk < 8; ++chunk) tracker->drainChunk(first_cutoff, chunk);
    }
    balanced(base, "the first half drained");
    CHECK(tracker->size() == 3 * 150);

    {
        Recording recording;
        drainAll(tracker->cutoff(generation));
        notify(0, 40);
        drainAll(tracker->cutoff(generation));
    }
    balanced(base, "drained");  // left: the lanes' arrays, at their capacity
    CHECK(tracker->empty());

    {
        Recording recording;
        // The arrays of indices a drain collects count their own blocks.
        Tracker::ModificationLane::Indices indices;
        indices.reserve(500);
        Change c = changeSince(base);
        CHECK(c.ledger == c.held);
    }

    {
        Recording recording;
        notify(0, 30);
        tracker.reset();  // with what its lanes still hold
    }
    CHECK(balanced(base, "destroyed").held == 0);
}

TEST_CASE("Ledger - row notes count their predicates and the keys they exempt",
          "[ledger][beside][notes]")
{
    warmUp();
    const auto items = makeItems(100, 200);
    std::vector<std::string> keys;  // a key in the object, or on the heap
    for (size_t i = 0; i < items.size(); ++i) keys.push_back(text(i % 50, static_cast<int64_t>(i)));
    std::vector<int64_t> ids;
    for (int64_t i = 100; i < 160; ++i) ids.push_back(i);
    std::optional<Notes> notes;
    std::vector<uint64_t> pending;
    pending.reserve(64);
    const auto none = [] {};
    const auto fresh = [] { return true; };
    Reading base = readNow();

    {
        Recording recording;
        notes.emplace();
        for (int64_t i = 0; i < 20; ++i) {
            pending.push_back(notes->addPending(NamedRows{text(static_cast<size_t>(i * 3), i)}, none));
        }
        notes->addSettled(KeyRows<TestItemEntity, int64_t>(ids), none);
        notes->addSettled({}, none);  // every row
        notes->addSettled(NamedRows{items[3].name}, none);
    }
    balanced(base, "noted");

    {
        Recording recording;
        for (size_t i = 0; i < items.size(); ++i) notes->exemptStored(keys[i], items[i], fresh);
    }
    balanced(base, "copies exempted");

    {
        Recording recording;
        for (size_t i = 0; i < pending.size(); i += 2) notes->settle(pending[i], none);
        for (size_t i = 1; i < pending.size(); i += 2) notes->discard(pending[i]);
        for (size_t i = 0; i < items.size(); i += 3) notes->exemptStored(keys[i], items[i], fresh);
    }
    balanced(base, "settled, discarded, exempted again");

    {
        Recording recording;
        REQUIRE(notes->claimDrain());
        do {
            for (size_t chunk = 0; chunk < Notes::kChunks; ++chunk) {
                notes->drainChunk(notes->cutoff(), chunk);
            }
        } while (notes->continueDraining());
    }
    balanced(base, "drained");  // left: the lane's array, at its capacity
    CHECK(notes->size() == 0);

    {
        Recording recording;
        notes.reset();
    }
    CHECK(balanced(base, "destroyed").held == 0);
}

TEST_CASE("Ledger - a key set its predicates share is counted once, while it lives",
          "[ledger][beside][keys]")
{
    warmUp();
    std::vector<std::string> names;
    for (int64_t i = 0; i < 300; ++i) names.push_back(text(static_cast<size_t>(i % 60), i));
    std::vector<int64_t> ids(500);
    for (size_t i = 0; i < ids.size(); ++i) ids[i] = static_cast<int64_t>(i * 7);
    std::shared_ptr<const KeySet<std::string, true>> set, set_copy;
    RowPredicate<TestItemEntity> rows, rows_copy, rows_copy2;
    Reading base = readNow();

    // A predicate's own block is its holder's to count (a lane, a note): the
    // test's here, so it is left out of the ledger. The set is counted once,
    // by itself, however many share it.
    auto predicates = [&] {
        return static_cast<int64_t>(heapBytes(rows) + heapBytes(rows_copy) + heapBytes(rows_copy2));
    };
    auto check = [&](const char* phase) {
        Change c = changeSince(base);
        INFO(phase);
        CHECK(c.ledger == c.held - predicates());
        return c;
    };

    {
        Recording recording;
        set = KeySet<std::string, true>::share(names);
        set_copy = set;
    }
    CHECK(check("a set shared").held > 0);

    {
        Recording recording;
        rows = KeyRows<TestItemEntity, int64_t>(ids);
        rows_copy = rows;      // a callable of its own, the same set
        rows_copy2 = rows_copy;
    }
    CHECK(predicates() > 0);
    check("predicates on a set");

    {
        Recording recording;
        set.reset();
        rows = {};
        rows_copy = {};
    }
    check("released by some");

    {
        Recording recording;
        set_copy.reset();
        rows_copy2 = {};
    }
    CHECK(check("released by all").held == 0);
}

TEST_CASE("Ledger - a value served without being stored is counted until freed",
          "[ledger][beside][transient]")
{
    warmUp();
    std::array<ItemTier::Hit, 64> items;
    std::array<PageTier::Hit, 24> pages;
    Reading base = readNow();
    const L1Ledger::Reading before = L1Ledger::read();

    {
        Recording recording;
        for (size_t i = 0; i < items.size(); ++i) {
            items[i] = tier<ItemTier>().transientHit(makeItem(static_cast<int64_t>(i)));
        }
        for (size_t i = 0; i < pages.size(); ++i) {
            pages[i] = tier<PageTier>().transientHit(makePage(static_cast<int64_t>(i) + 1));
        }
    }
    CHECK(balanced(base, "served").held > 0);
    // Held, in transit: none of it is cached.
    const L1Ledger::Reading served = L1Ledger::read();
    CHECK(served.transit - before.transit == served.held - before.held);
    CHECK(served.cached() == before.cached());

    {
        Recording recording;
        for (auto& hit : items) hit = {};
        for (auto& hit : pages) hit = {};
        tier<ItemTier>().transientPool().clear();
        tier<PageTier>().transientPool().clear();
    }
    balanced(base, "freed");  // left: the retire lists' arrays, in transit as well
    const L1Ledger::Reading freed = L1Ledger::read();
    CHECK(freed.transit - before.transit == freed.held - before.held);
    CHECK(freed.cached() == before.cached());
}

TEST_CASE("Ledger - what a cleanup removes is in transit until the epoch frees it",
          "[ledger][transit]")
{
    warmUp();
    // Keys in the bucket and keys behind a pointer: an entry, and a node, per
    // key removed.
    Keys k = makeKeys(70'000'000, 3000, 0, 0, 800, 0);
    {
        Recording recording;
        storeAll(k, 0);
        // The retire lists hold nothing more: what the epoch frees next is
        // what the cleanup retires.
        TestInternals::freeRetired(tier<ItemTier>().map());
        TestInternals::freeRetired(tier<PageTier>().map());
    }
    auto removes = [](const auto& key) { return seedOf(key) % 3 == 0; };
    int64_t entry_bytes = 0;  // the entries it removes, at their own count
    for (int64_t key : k.items) {
        if (removes(key)) entry_bytes += static_cast<int64_t>(tier<ItemTier>().map().find(key).asReal()->bytes());
    }
    for (const auto& key : k.pages) {
        if (removes(key)) entry_bytes += static_cast<int64_t>(tier<PageTier>().map().find(key).asReal()->bytes());
    }
    REQUIRE(entry_bytes > 0);
    Reading base = readNow();
    const L1Ledger::Reading before = L1Ledger::read();

    // A reader holds the epoch: nothing the cleanup retires can be freed.
    std::optional<epoch::EpochGuard> reader{epoch::EpochGuard::acquire()};
    {
        Recording recording;
        constexpr long kChunks = 4;
        for (long c = 0; c < kChunks; ++c) {
            (void)tier<ItemTier>().evictInChunk(c, kChunks, [&](const int64_t& key, const auto&) {
                return removes(key);
            });
            (void)tier<PageTier>().evictInChunk(c, kChunks, [&](const std::string& key, const auto&) {
                return removes(key);
            });
        }
    }
    balanced(base, "removed");
    const L1Ledger::Reading removed = L1Ledger::read();
    const int64_t in_transit = removed.transit - before.transit;
    // Every entry removed is in transit, with the nodes and links retired
    // with it; still held, out of the cached bytes.
    CHECK(in_transit >= entry_bytes);
    CHECK(removed.held >= before.held);
    CHECK(removed.cached() <= before.cached() - entry_bytes);

    reader.reset();
    {
        Recording recording;
        TestInternals::reclaimRetired(tier<ItemTier>().map());
        TestInternals::reclaimRetired(tier<PageTier>().map());
    }
    balanced(base, "freed");
    const L1Ledger::Reading freed = L1Ledger::read();
    // What the epoch freed is what was in transit, and leaves it; the cached
    // bytes dropped once, as the keys went.
    CHECK(removed.held - freed.held == in_transit);
    CHECK(freed.transit == before.transit);
    CHECK(freed.cached() == removed.cached());
}

TEST_CASE("Ledger - a sweep decays ghosts in their blocks, and those it drops are in transit until freed",
          "[ledger][transit]")
{
    warmUp();
    // Keys behind a pointer: a ghost takes a node and its block.
    Keys k = makeKeys(80'000'000, 0, 0, 0, 600, 0);
    using Map = PageTier::Map;
    using PageLayout = EntryLayout<std::string, Page, PageMetadata, true,
                                   jcailloux::relais::cache::detail::AutoHash<std::string>>;
    auto& map = tier<PageTier>().map();
    {
        Recording recording;
        insertGhosts(k);
        TestInternals::freeRetired(map);
    }
    Reading base = readNow();
    const L1Ledger::Reading before = L1Ledger::read();
    const long entries = map.totalEntries();
    const auto ghosts = static_cast<int64_t>(k.pages.size());

    // A reader holds the epoch; the sweeps run under no pressure, and evict
    // nothing but the ghosts that decay to 0.
    std::optional<epoch::EpochGuard> reader{epoch::EpochGuard::acquire()};
    TestInternals::setThreshold(0.0f);
    auto sweepPages = [] {
        agePeriod();
        constexpr long kChunks = 4;
        for (long c = 0; c < kChunks; ++c) {
            (void)tier<PageTier>().sweepChunk(c, kChunks, [](const auto&, auto&, auto&, long) { return false; });
        }
    };

    // A period: each ghost decays once (3 to 2), in its block. Nothing is
    // allocated or retired, the table untouched.
    {
        Recording recording;
        sweepPages();
    }
    balanced(base, "decayed");
    REQUIRE(map.totalEntries() == entries);
    for (const auto& key : k.pages) REQUIRE(map.find(key).ghostCount() == 2);
    const L1Ledger::Reading decayed = L1Ledger::read();
    CHECK(decayed.held == before.held);
    CHECK(decayed.transit == before.transit);

    // Two more: they decay to 0 and go, each with its node and its block, in
    // transit while the reader holds the epoch.
    {
        Recording recording;
        sweepPages();
        sweepPages();
    }
    balanced(base, "dropped");
    for (const auto& key : k.pages) REQUIRE_FALSE(map.find(key));
    const L1Ledger::Reading dropped = L1Ledger::read();
    const int64_t in_transit = dropped.transit - before.transit;
    // Each node and block at least at its class (see EntryLayout); a node
    // holds a copy of its key, the size of its characters.
    int64_t dropped_bytes = ghosts * static_cast<int64_t>(Map::ghostBlockBytes());
    for (const auto& key : k.pages) {
        dropped_bytes += static_cast<int64_t>(Map::slotBytes(std::string(key)) - PageLayout::kTableShare);
    }
    CHECK(in_transit >= dropped_bytes);

    reader.reset();
    {
        Recording recording;
        TestInternals::reclaimRetired(map);
    }
    balanced(base, "freed");
    const L1Ledger::Reading freed = L1Ledger::read();
    CHECK(dropped.held - freed.held == in_transit);
    CHECK(freed.transit == before.transit);
    CHECK(freed.cached() == dropped.cached());
}

TEST_CASE("Ledger - a miss counts in its ghost's block, and writes nothing to the table",
          "[ledger][ghost]")
{
    warmUp();
    // Keys behind a pointer: a write to the table would take a new node, and
    // retire the old one.
    Keys k = makeKeys(81'000'000, 0, 0, 0, 300, 0);
    using Map = PageTier::Map;
    using jcailloux::relais::cache::detail::GhostBlock;
    using jcailloux::relais::cache::detail::GDSFScoreData;
    auto& map = tier<PageTier>().map();
    {
        Recording recording;
        insertGhosts(k);
        TestInternals::freeRetired(map);
    }
    // Each ghost's block takes the room of its class, which the score gives
    // it beside its slot, or more: the allocator may hand out a larger free
    // block, which the ledger reads on it.
    std::vector<uintptr_t> ghosts;
    std::vector<void*> blocks;
    for (const auto& key : k.pages) {
        auto r = map.find(key);
        REQUIRE(r.isGhost());
        ghosts.push_back(r.tagged.bits);
        blocks.push_back(reinterpret_cast<char*>(r.ghost()) - offsetof(PoolBlock<GhostBlock>, value));
        CHECK(relais_test::blockRoom(blocks.back()) >= Map::ghostBlockBytes());
    }
    std::vector<Page> pages;
    for (const auto& key : k.pages) pages.push_back(makePage(seedOf(key)));
    Reading base = readNow();
    const L1Ledger::Reading before = L1Ledger::read();

    // A ghost inserted over one changes nothing: its block is freed at once.
    {
        Recording recording;
        insertGhosts(k);
    }
    balanced(base, "inserted again");
    CHECK(L1Ledger::read().held == before.held);

    // Nothing qualifies: each value read is served uncached, its ghost counts
    // the access.
    TestInternals::setThreshold(1e30f);
    {
        Recording recording;
        for (size_t i = 0; i < k.pages.size(); ++i) {
            const std::string& key = k.pages[i];
            auto hit = tier<PageTier>().admitFill(key, pages[i], std::nullopt,
                [&key] { return makePageMetadata(key, 1); });
            REQUIRE_FALSE(hit);
        }
    }
    TestInternals::setThreshold(0.0f);
    balanced(base, "read");
    const L1Ledger::Reading read = L1Ledger::read();
    CHECK(read.held == before.held);
    CHECK(read.transit == before.transit);
    for (size_t i = 0; i < k.pages.size(); ++i) {
        auto r = map.find(k.pages[i]);
        REQUIRE(r.isGhost());
        CHECK(r.tagged.bits == ghosts[i]);  // the same ghost, in the same node
        CHECK(r.ghostCount() == 3 + GDSFScoreData::kCountScale);
    }

    // Replaced by an entry (a write's, or a fill's that qualifies), or
    // removed, a ghost's block is freed with what the epoch frees: none of
    // them is left alive. A reader holds the epoch meanwhile: nothing retired
    // is freed before the end, and no block of a ghost handed out again.
    {
        Recording recording;
        std::optional<epoch::EpochGuard> reader{epoch::EpochGuard::acquire()};
        for (size_t i = 0; i < k.pages.size(); ++i) {
            const std::string& key = k.pages[i];
            switch (i % 3) {
                case 0:
                    (void)tier<PageTier>().store(key, makePage(seedOf(key)), makePageMetadata(key, 1));
                    break;
                case 1: {
                    Page page = makePage(seedOf(key));  // its blocks in the record
                    REQUIRE(tier<PageTier>().admitFill(key, page, std::nullopt,
                        [&key] { return makePageMetadata(key, 1); }));
                    break;
                }
                default:
                    (void)map.remove(key);
            }
        }
        reader.reset();
        TestInternals::freeRetired(map);
    }
    balanced(base, "replaced or removed");
    for (void* block : blocks) CHECK(ProcessBlocks::instance().roomOf(block) == 0);

    {
        Recording recording;
        for (const auto& key : k.pages) (void)map.remove(key);
        TestInternals::freeRetired(map);
    }
    balanced(base, "removed");
}

namespace {

/// A coroutine that starts at once, its frame out of the record: the test's
/// own, not the L1's.
struct Driver {
    struct promise_type {
        static void* operator new(size_t n) { return __real_malloc(n); }
        static void operator delete(void* p) noexcept { __real_free(p); }
        Driver get_return_object() noexcept { return {}; }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };
};

/// Holds a fetch until released: the fetch stays in flight.
struct Gate {
    std::coroutine_handle<> waiting;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) noexcept { waiting = h; }
    void await_resume() const noexcept {}
    void release() { std::exchange(waiting, {}).resume(); }
};

jcailloux::relais::io::Task<std::optional<TestItemEntity>> fetchItem(Gate* gate, int64_t i) {
    co_await *gate;
    co_return makeItem(i);
}

jcailloux::relais::io::Task<std::optional<Page>> fetchPage(Gate* gate, int64_t i) {
    co_await *gate;
    co_return makePage(i);
}

Driver findItem(int64_t key, Gate* gate, ItemTier::Hit* out) {
    *out = co_await tier<ItemTier>().findOrFetch(
        key, [gate, key] { return fetchItem(gate, key); },
        [](const TestItemEntity&, float) { return CacheMetadata<true, false>{}; });
}

Driver findPage(const std::string* key, Gate* gate, PageTier::Hit* out) {
    *out = co_await tier<PageTier>().findOrFetch(
        *key, [gate, key] { return fetchPage(gate, seedOf(*key)); },
        [key](const Page&, float) { return makePageMetadata(*key, 1); });
}

}  // namespace

TEST_CASE("Ledger - a fetch in flight is counted while it lasts", "[ledger][beside][inflight]")
{
    warmUp();
    constexpr size_t kReaders = 4;  // one fetches, the others wait for it
    const std::string page_key = "page:" + std::string(60, 'f');
    std::array<ItemTier::Hit, kReaders> items;
    std::array<PageTier::Hit, kReaders> pages;
    Gate item_gate, page_gate;

    auto start = [&](int64_t item_key) {
        for (auto& hit : items) findItem(item_key, &item_gate, &hit);
        for (auto& hit : pages) findPage(&page_key, &page_gate, &hit);
    };
    auto finish = [&] {
        item_gate.release();
        page_gate.release();
    };
    auto release = [&] {
        for (auto& hit : items) hit = {};
        for (auto& hit : pages) hit = {};
        emptyAll();
    };

    // Once before the reading: the coroutine frames come from a per-thread
    // pool that keeps them for the next fetch.
    {
        Recording recording;
        start(50'000'000);
        finish();
        release();
    }
    Reading base = readNow();

    {
        Recording recording;
        start(50'000'001);
    }
    CHECK(balanced(base, "in flight").held > 0);

    {
        Recording recording;
        finish();
    }
    balanced(base, "done");
    for (const auto& hit : items) CHECK(hit);
    for (const auto& hit : pages) CHECK(hit);

    {
        Recording recording;
        release();
    }
    balanced(base, "released");
}

TEST_CASE("Ledger - what a sweep collects is counted while it sweeps", "[ledger][beside][sweep]")
{
    warmUp();
    Keys k = makeKeys(60'000'000, 2000, 0, 0, 600, 0);
    Keys ghosts = makeKeys(61'000'000, 300, 0, 0, 200, 0);
    Reading base = readNow();

    {
        Recording recording;
        storeAll(k, 0);
        insertGhosts(ghosts);
        // One key in two read: those score above the threshold and stay, the
        // others go, as ghosts to insert once their chunk is swept.
        for (size_t i = 0; i < k.items.size(); i += 2) {
            for (int n = 0; n < 3; ++n) (void)tier<ItemTier>().find(k.items[i]);
        }
        for (size_t i = 0; i < k.pages.size(); i += 2) {
            for (int n = 0; n < 3; ++n) (void)tier<PageTier>().find(k.pages[i]);
        }
    }
    balanced(base, "filled");

    tier<ItemTier>().recordCost(500.0f);
    tier<PageTier>().recordCost(500.0f);
    TestInternals::setThreshold(1e-6f);
    size_t readings = 0;
    size_t unbalanced = 0;
    auto reading = [&](const auto&, auto&, auto&, long) {
        Change c = changeSince(base);
        ++readings;
        if (c.ledger != c.held) ++unbalanced;
        return false;
    };
    auto ghostCount = [] {
        return tier<ItemTier>().map().totalEntries() - static_cast<long>(tier<ItemTier>().size());
    };
    const long ghosts_before = ghostCount();
    {
        Recording recording;
        for (long chunk = 0; chunk < 4; ++chunk) {
            (void)tier<ItemTier>().sweepChunk(chunk, 4, reading);
            (void)tier<PageTier>().sweepChunk(chunk, 4, reading);
        }
    }
    TestInternals::setThreshold(0.0f);
    CHECK(readings > 0);
    CHECK(unbalanced == 0);
    CHECK(ghostCount() > ghosts_before);  // the ghosts collected, inserted
    balanced(base, "swept");

    {
        Recording recording;
        emptyAll();
    }
    balanced(base, "empty");
}

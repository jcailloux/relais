/**
 * test_gdsf.cpp
 *
 * Tests for the GDSF (Greedy Dual-Size Frequency) cache eviction policy.
 * Compiled with RELAIS_GDSF_ENABLED=1. Memory budget (256 MB) set via configure().
 *
 * Covers:
 *   1. Access count tracking   — find() bumps access_count by kCountScale
 *   2. Aging with the activity — decay_rate per period of activity, however
 *                                 the sweeps split it; none without activity
 *   3. Eviction decisions      — histogram-based threshold eviction
 *   4. Avg construction time   — EMA convergence
 *   5. Optional TTL            — TTL-based vs score-only eviction
 *   9. Repo auto-registration  — enrollment via std::call_once
 *  10. ScoreHistogram          — record, thresholdForBytes, mergeEMA
 * 10b. Decay over periods      — periods at once leave what a sweep per period
 *                                 would
 *  12. A write's count          — the copy takes over the count of the key's
 *                                 previous copy or ghost, less a sixteenth of
 *                                 an access per write
 *  14. Ghost admission control — ghost/promotion/counter bumps
 * 14b. One admission for every fill — find(), findMany() and a list page
 *                                 take the same decision on the same state
 *  16. Ghost decay and suppression — decay with the activity, removal
 * 16b. size() live count excludes ghosts
 *  17. Eviction selectivity    — hot/cold, score formula
 *  19. Cross-repo sweep coordination
 * 19b. Budget                  — bounds the bytes the L1 caches, not the process;
 *                                 held under a load of writes alone too; what a
 *                                 sweep evicts leaves the count before it is freed
 * 19g. Tables' growth          — made by the maintenance thread, also within a
 *                                 sweep, and copied by it; the tables kept within
 *                                 their share of the budget
 * 19c. sweepAll() and purge()  — a forced pass, excluded from a concurrent sweep
 *  20. Entry bytes             — the room an entry takes, stored or recomputed;
 *                                 the room a block takes, read from the allocator
 */

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_approx.hpp>
#include <cstdint>
#include <vector>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <forward_list>
#include <latch>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <variant>

#include <dlfcn.h>
#include <malloc.h>
#include <unistd.h>

#include "fixtures/test_helper.h"
#include "fixtures/TestRepositories.h"
#include "fixtures/RelaisTestAccessors.h"
#include "fixtures/AllocationCounter.h"
#include "fixtures/TestAllocator.h"
#include "fixtures/GlibcFreeChunks.h"
#include "fixtures/generated/TestOrderEntity.h"
#include "fixtures/generated/TestSharedNoteEntity.h"
#include <jcailloux/relais/WeighedFunction.h>
#include <jcailloux/relais/cache/L1Ledger.h>

using namespace relais_test;
using GDSFPolicy = jcailloux::relais::cache::GDSFPolicy;
using GDSFScoreData = jcailloux::relais::cache::detail::GDSFScoreData;
using ScoreHistogram = jcailloux::relais::cache::detail::ScoreHistogram;

// Compile-time check: this TU must be compiled with GDSF enabled
static_assert(GDSFPolicy::enabled,
    "test_gdsf.cpp must be compiled with RELAIS_GDSF_ENABLED=1");

// Configure max_memory for tests (256 MB budget)
static constexpr size_t kTestMaxMemory = 268435456;
static const bool gdsf_configured = [] {
    GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory});
    return true;
}();

// =============================================================================
// Local repos for GDSF testing
// =============================================================================

namespace relais_test::gdsf_test {

using namespace jcailloux::relais::config;

// Manual cleanup only (predictable tests — sweep triggered externally)
inline constexpr auto ManualCleanup = Local;

// Short TTL for expiration tests (1 second — CachedClock uses uint32_t seconds)
inline constexpr auto ShortTTL = Local
    .with_l1_ttl(std::chrono::seconds{1});

// No TTL (GDSF score only, 0ns disables TTL)
inline constexpr auto NoTTL = Local
    .with_l1_ttl(std::chrono::nanoseconds{0});

} // namespace relais_test::gdsf_test

namespace relais_test {

namespace gt = gdsf_test;

// Score / decay / eviction test repos
using GDSFItemRepo     = Repo<TestItemEntity, "gdsf:item",       gt::ManualCleanup>;
using GDSFItemRepo2    = Repo<TestItemEntity, "gdsf:item2",      gt::ManualCleanup>;
using GDSFUserRepo     = Repo<TestUserEntity, "gdsf:user",       gt::ManualCleanup>;

// TTL test repos
using GDSFShortTTLRepo = Repo<TestItemEntity, "gdsf:ttl:short",  gt::ShortTTL>;
using GDSFNoTTLRepo    = Repo<TestItemEntity, "gdsf:ttl:none",   gt::NoTTL>;

// Registration-only repos (first access enrolls them)
using GDSFRegRepo1     = Repo<TestItemEntity, "gdsf:reg:1",      gt::ManualCleanup>;
using GDSFRegRepo2     = Repo<TestItemEntity, "gdsf:reg:2",      gt::ManualCleanup>;
using GDSFRegRepo3     = Repo<TestItemEntity, "gdsf:reg:3",      gt::ManualCleanup>;

// Eviction selectivity test repos
using GDSFPressureRepo  = Repo<TestItemEntity, "gdsf:pressure",   gt::ManualCleanup>;

// Aging test repo, first read by its test (its tier is built there)
using GDSFFreshRepo     = Repo<TestItemEntity, "gdsf:aging:fresh", gt::ManualCleanup>;

// Ghost admission control test repos
using GDSFGhostRepo   = Repo<TestItemEntity, "gdsf:ghost",   gt::ManualCleanup>;
using GDSFGhostRepo2  = Repo<TestItemEntity, "gdsf:ghost2",  gt::ManualCleanup>;

// Cross-repo coordination test repos
using GDSFCoordRepo1  = Repo<TestItemEntity, "gdsf:coord1",  gt::ManualCleanup>;
using GDSFCoordRepo2  = Repo<TestItemEntity, "gdsf:coord2",  gt::ManualCleanup>;

} // namespace relais_test


// =============================================================================
// Helper: clean up repos + GDSF global state for each test
// =============================================================================

template<typename... Repos>
void resetRepos() {
    {
        // Excluded from the sweeps, as a pass is: the maintenance thread
        // sweeps on its own while a test leaves the L1 over a budget it set.
        TestInternals::HoldSweepExclusion hold;
        // Unconditional cache clear (not threshold-based purge, which skips entries above threshold=0)
        (TestInternals::resetEntityCacheState<Repos>(), ...);
        // Flush all deferred destructors accumulated in the epoch pool.
        (TestInternals::clearEntityCachePools<Repos>(), ...);
        (TestInternals::resetRepoGDSFState<Repos>(), ...);
    }
    TestInternals::resetGDSF();
    // The periods of activity start now: the next sweep ages nothing the
    // activity of earlier tests left due (see 2.).
    (TestInternals::startAgingNow<Repos>(), ...);
}

/// Reset ALL test repos to ensure clean global threshold.
/// Excludes GDSFRegRepo1/2/3 (tested for registration, must not be pre-registered).
void resetAllTestRepos() {
    resetRepos<GDSFItemRepo, GDSFItemRepo2,
               GDSFShortTTLRepo, GDSFNoTTLRepo,
               GDSFPressureRepo,
               GDSFGhostRepo, GDSFGhostRepo2,
               GDSFCoordRepo1, GDSFCoordRepo2>();
}


// #############################################################################
//
//  1. GDSF - access count tracking
//
// #############################################################################

TEST_CASE("GDSF - access count tracking",
          "[integration][db][gdsf][score]")
{
    TransactionGuard tx;
    resetRepos<GDSFItemRepo>();

    SECTION("[score] find() increments access_count by kCountScale") {
        auto id = insertTestItem("score_item", 10);

        // First find: L1 miss -> DB fetch -> populate cache (access_count = kCountScale)
        sync(GDSFItemRepo::find(id));

        // 10 cache hits: each bumps access_count by kCountScale
        for (int i = 0; i < 10; ++i) {
            sync(GDSFItemRepo::find(id));
        }

        auto meta = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id);
        REQUIRE(meta.has_value());
        // access_count = 1 initial + 10 hits = 11 * kCountScale
        uint32_t expected = 11 * GDSFScoreData::kCountScale;
        REQUIRE(meta->access_count == expected);
    }

    SECTION("[score] access_count starts at kCountScale on first cache population") {
        auto id = insertTestItem("init_score", 20);

        sync(GDSFItemRepo::find(id));

        auto meta = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id);
        REQUIRE(meta.has_value());
        REQUIRE(meta->access_count == GDSFScoreData::kCountScale);
    }

    SECTION("[score] multiple entities accumulate access_counts independently") {
        auto id_a = insertTestItem("score_a", 1);
        auto id_b = insertTestItem("score_b", 2);
        auto id_c = insertTestItem("score_c", 3);

        // Populate all three
        sync(GDSFItemRepo::find(id_a));
        sync(GDSFItemRepo::find(id_b));
        sync(GDSFItemRepo::find(id_c));

        // A: 10 extra hits, B: 1 extra hit, C: 5 extra hits
        for (int i = 0; i < 10; ++i) sync(GDSFItemRepo::find(id_a));
        sync(GDSFItemRepo::find(id_b));
        for (int i = 0; i < 5; ++i) sync(GDSFItemRepo::find(id_c));

        auto ma = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id_a);
        auto mb = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id_b);
        auto mc = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id_c);

        // A (11 total) > C (6 total) > B (2 total)
        REQUIRE(ma->access_count > mc->access_count);
        REQUIRE(mc->access_count > mb->access_count);
    }
}


// #############################################################################
//
//  2. GDSF - aging with the activity
//
// #############################################################################

// A sweep ages the counts of its chunk for the periods of activity since the
// chunk's last sweep (GDSFPolicy::kAgingTicks ticks each, decay_rate per
// period): the same activity ages them the same, however many sweeps run
// meanwhile. Each sweep below is a pass of the repository over every chunk
// (sweepAll). Each section first starts the periods of the repository's
// chunks at the current activity: the sweeps then come a known number of
// ticks into their periods.

namespace {

constexpr uint32_t kOneAccess = GDSFScoreData::kCountScale;
constexpr uint64_t kPeriod = GDSFPolicy::kAgingTicks;

template<typename Repo>
uint32_t countOf(int64_t id) {
    auto meta = TestInternals::getEntityGDSFMetadata<Repo>(id);
    REQUIRE(meta.has_value());
    return meta->access_count;
}

/// `count` aged by one period, as a sweep a period after the last leaves it.
uint32_t agedOnce(uint32_t count) {
    return static_cast<uint32_t>(static_cast<float>(count) * GDSFPolicy::instance().decayRate());
}

/// Stores an item in Repo's L1 and reads it again, `accesses` reads in all.
template<typename Repo>
int64_t storedWithAccesses(const std::string& name, int accesses) {
    auto id = insertTestItem(name, 10);
    for (int i = 0; i < accesses; ++i) sync(Repo::find(id));
    REQUIRE(countOf<Repo>(id) == static_cast<uint32_t>(accesses) * kOneAccess);
    return id;
}

}  // namespace

TEST_CASE("GDSF - aging with the activity",
          "[integration][db][gdsf][decay]")
{
    TransactionGuard tx;
    resetRepos<GDSFItemRepo, GDSFItemRepo2>();

    SECTION("[decay] a period of activity ages a count by decay_rate, once") {
        TestInternals::startAgingNow<GDSFItemRepo>();
        auto id = storedWithAccesses<GDSFItemRepo>("decay_item", 11);

        TestInternals::advanceActivity(1);
        sweepAllAndWait<GDSFItemRepo>();
        CHECK(countOf<GDSFItemRepo>(id) == agedOnce(11 * kOneAccess));

        // The period is spent: the next pass ages nothing.
        sweepAllAndWait<GDSFItemRepo>();
        CHECK(countOf<GDSFItemRepo>(id) == agedOnce(11 * kOneAccess));
    }

    SECTION("[decay] sweeps without activity age nothing") {
        auto& policy = GDSFPolicy::instance();
        TestInternals::startAgingNow<GDSFItemRepo>();
        auto id = storedWithAccesses<GDSFItemRepo>("idle_item", 11);

        for (int i = 0; i < 20; ++i) sweepAllAndWait<GDSFItemRepo>();
        for (long i = 0; i < 2 * policy.chunkCount(); ++i) policy.sweepNow();
        CHECK(countOf<GDSFItemRepo>(id) == 11 * kOneAccess);
    }

    SECTION("[decay] the same activity ages a count the same, however the sweeps split it") {
        TestInternals::startAgingNow<GDSFItemRepo>();
        TestInternals::startAgingNow<GDSFItemRepo2>();
        auto id1 = storedWithAccesses<GDSFItemRepo>("split_1", 100);
        auto id2 = storedWithAccesses<GDSFItemRepo2>("split_2", 100);

        // A period in eight steps, a pass of the first repository after each;
        // the second passes once, at the end.
        for (int i = 0; i < 8; ++i) {
            TestInternals::advanceTicks(kPeriod / 8);
            sweepAllAndWait<GDSFItemRepo>();
        }
        sweepAllAndWait<GDSFItemRepo2>();
        const uint32_t once = agedOnce(100 * kOneAccess);
        CHECK(countOf<GDSFItemRepo>(id1) == once);
        CHECK(countOf<GDSFItemRepo2>(id2) == once);

        // Three periods: a pass of the first after each, one of the second.
        for (int i = 0; i < 3; ++i) {
            TestInternals::advanceActivity(1);
            sweepAllAndWait<GDSFItemRepo>();
        }
        sweepAllAndWait<GDSFItemRepo2>();
        const float dr = GDSFPolicy::instance().decayRate();
        const uint32_t per_period = agedOnce(agedOnce(agedOnce(once)));
        const auto at_once = static_cast<uint32_t>(static_cast<float>(once) * (dr * dr * dr));
        CHECK(countOf<GDSFItemRepo>(id1) == per_period);
        CHECK(countOf<GDSFItemRepo2>(id2) == at_once);
        // Truncated once rather than three times: a unit or two apart.
        CHECK(at_once >= per_period);
        CHECK(at_once - per_period < 3);
    }

    SECTION("[decay] a sweep early or late by less than half a period ages a period") {
        TestInternals::startAgingNow<GDSFItemRepo>();
        auto id = storedWithAccesses<GDSFItemRepo>("jitter_item", 11);

        uint32_t expected = 11 * kOneAccess;
        for (uint64_t ticks : {kPeriod - 512, kPeriod + 1024, kPeriod - 1024}) {
            TestInternals::advanceTicks(ticks);
            sweepAllAndWait<GDSFItemRepo>();
            expected = agedOnce(expected);
            CHECK(countOf<GDSFItemRepo>(id) == expected);
        }
    }
}

// A tier's chunks count their periods from their first sweep, which ages
// them for the periods since the tier was built: the sweeps of a steady
// cadence then come a period apart from the start of their periods, not half
// a period off it, where coming early and late would age none and two in
// turn. GDSFFreshRepo is first read here.
TEST_CASE("GDSF - a chunk's periods start at its first sweep",
          "[integration][db][gdsf][decay]")
{
    TransactionGuard tx;
    // Built by its first read, whose store ticks once.
    auto id = storedWithAccesses<GDSFFreshRepo>("fresh_item", 11);

    // The first pass, half a period after the tier was built: one period.
    TestInternals::advanceTicks(kPeriod / 2 - 1);
    sweepAllAndWait<GDSFFreshRepo>();
    uint32_t expected = agedOnce(11 * kOneAccess);
    CHECK(countOf<GDSFFreshRepo>(id) == expected);

    // Then a pass a period after the last, early and late in turn.
    for (uint64_t ticks : {kPeriod - 256, kPeriod + 256, kPeriod - 256, kPeriod + 256}) {
        TestInternals::advanceTicks(ticks);
        sweepAllAndWait<GDSFFreshRepo>();
        expected = agedOnce(expected);
        CHECK(countOf<GDSFFreshRepo>(id) == expected);
    }
    resetRepos<GDSFFreshRepo>();
}


// #############################################################################
//
//  3. GDSF - eviction decisions
//
// #############################################################################

TEST_CASE("GDSF - eviction decisions",
          "[integration][db][gdsf][eviction]")
{
    TransactionGuard tx;
    resetAllTestRepos();

    SECTION("[eviction] high-access entries survive eviction sweep") {
        auto id_low = insertTestItem("low_score", 1);
        auto id_high = insertTestItem("high_score", 2);

        // Populate both (1 find each)
        sync(GDSFItemRepo::find(id_low));
        sync(GDSFItemRepo::find(id_high));

        // High-access: 100 more accesses
        for (int i = 0; i < 100; ++i) sync(GDSFItemRepo::find(id_high));

        auto score_low = TestInternals::getEntityGDSFScore<GDSFItemRepo>(id_low);
        auto score_high = TestInternals::getEntityGDSFScore<GDSFItemRepo>(id_high);
        REQUIRE(score_low.has_value());
        REQUIRE(score_high.has_value());
        REQUIRE(*score_high > *score_low);

        // Set threshold between the two scores → the pass evicts low, keeps high
        float midpoint = (*score_low + *score_high) / 2.0f;
        TestInternals::setThreshold(midpoint);

        sweepAllAndWait<GDSFItemRepo>();

        auto high_meta = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id_high);
        REQUIRE(high_meta.has_value());

        // Low-access entry should be evicted (score < midpoint)
        auto low_meta = TestInternals::getEntityGDSFMetadata<GDSFItemRepo>(id_low);
        REQUIRE_FALSE(low_meta.has_value());
    }

    SECTION("[eviction] all entries survive when no memory pressure") {
        // Create 5 entries with equal access counts
        std::vector<int64_t> ids;
        for (int i = 0; i < 5; ++i) {
            ids.push_back(insertTestItem("survive_" + std::to_string(i), i));
        }

        // Populate + moderate access count for all
        for (auto id : ids) {
            sync(GDSFItemRepo::find(id));
            for (int j = 0; j < 20; ++j) sync(GDSFItemRepo::find(id));
        }

        size_t before = GDSFItemRepo::size();
        REQUIRE(before == 5);

        // Threshold defaults to 0 → nothing evicted
        sweepAllAndWait<GDSFItemRepo>();
        sweepAllAndWait<GDSFItemRepo>();

        size_t after = GDSFItemRepo::size();
        REQUIRE(after == before);
    }
}


// #############################################################################
//
//  4. GDSF - the cost of a miss: the server's time per statement shape
//
// #############################################################################
//
// An entry is weighed at the time PostgreSQL takes to execute the statement it
// is read by (io::detail::StatementCost): the read by key for an entity, its
// page's statement for a list page, timed on the first execution of a shape,
// then on one in 100. The pieces alone: test_statement_cost; the timed forms
// through the scheduler, direct and fused: test_batch_scheduler_integration,
// "[server-time]".

namespace {

namespace shape_spec = jcailloux::relais::list::spec;
using ShapePageParams = shape_spec::ListQueryParams<TestArticleListDecl>;
using jcailloux::relais::list::SortDirection;

/// The page of the articles of `category`, by view count in `direction`: one
/// statement shape per direction.
auto shapePage(const std::string& category, SortDirection direction = SortDirection::Desc) {
    ShapePageParams p;
    p.limit = 10;
    p.filters.get<"category">() = category;
    p.sort = jcailloux::relais::list::SortSpec<size_t>{1, direction};
    return shape_spec::seal<TestArticleListDecl>(std::move(p));
}

/// The plan of `sql` on `params`, as the node lines of EXPLAIN (COSTS OFF),
/// top down.
std::vector<std::string> planNodes(const std::string& sql, const jcailloux::relais::io::PgParams& params) {
    const std::string text = "EXPLAIN (COSTS OFF) " + sql;
    auto r = sync(relais_test::detail::testPg()->queryParams(text.c_str(), params));
    std::vector<std::string> nodes;
    for (int i = 0; i < r.rows(); ++i) {
        const std::string line(r[i].rawValue(0));
        if (i == 0) { nodes.push_back(line); continue; }
        if (const size_t arrow = line.find("->  "); arrow != std::string::npos)
            nodes.push_back(line.substr(arrow + 4));
    }
    return nodes;
}

/// The statement shape a cached page names.
template<typename Map>
uint32_t pageShape(Map& map, const std::string& key) {
    auto r = map.find(key);
    REQUIRE(r);
    REQUIRE_FALSE(r.isGhost());
    return r.asReal()->metadata.shape;
}

/// What the L1 holds under a page's key.
enum class Held { absent, ghost, entry };
template<typename Map>
Held held(Map& map, const std::string& key) {
    auto r = map.find(key);
    if (!r) return Held::absent;
    return r.isGhost() ? Held::ghost : Held::entry;
}

} // namespace

TEST_CASE("GDSF - an entity is weighed at the server's time to read a row by key",
          "[integration][db][gdsf][shape-cost]")
{
    TransactionGuard tx;
    resetRepos<GDSFItemRepo>();
    auto& cost = TestInternals::keyReadCost<GDSFItemRepo>();
    REQUIRE_FALSE(cost.timed());

    SECTION("[shape-cost] the first read times it; the row comes back whole") {
        const int64_t id = insertTestItem("cost_item", 17);
        auto item = sync(GDSFItemRepo::find(id));
        REQUIRE(item);
        CHECK(item->name == "cost_item");
        CHECK(item->value == 17);
        CHECK(cost.timed());
        const float us = GDSFItemRepo::avgConstructionTime();
        INFO("read by key: " << us << " us");
        CHECK(us > 0.0f);
        CHECK(us < 100'000.0f);
    }

    SECTION("[shape-cost] a findMany is timed per key it reads") {
        // A read of one key, timed: the time of one key read alone.
        const int64_t one = insertTestItem("cost_one", 1);
        REQUIRE(sync(GDSFItemRepo::find(one)));
        REQUIRE(cost.timed());
        const float alone = cost.micros();

        // 2000 absent keys, then three rows, last in the index: the time on
        // the last row is the whole execution's, 2003 keys read.
        std::vector<int64_t> ids;
        for (int64_t k = -2000; k < 0; ++k) ids.push_back(k);
        for (int i = 0; i < 3; ++i) ids.push_back(insertTestItem("cost_many_" + std::to_string(i), i));
        cost.forget();
        auto many = sync(GDSFItemRepo::findMany(std::span<const int64_t>(ids)));
        REQUIRE(many.size() == ids.size());
        for (size_t i = 2000; i < ids.size(); ++i) REQUIRE(many.has(i));
        CHECK_FALSE(many.has(0));
        REQUIRE(cost.timed());
        // Per key, a fraction of a key read alone (which pays the execution's
        // fixed part); the execution's whole time is well above one.
        INFO("alone: " << alone << " us, per key of 2003: " << cost.micros() << " us");
        CHECK(cost.micros() > 0.0f);
        CHECK(cost.micros() * 5 < alone);
    }

    SECTION("[shape-cost] the timed form runs the plan of the plain read") {
        const int64_t id = insertTestItem("cost_plan", 1);
        const auto params = jcailloux::relais::io::PgParams::fromKey(id);
        using Mapping = TestItemEntity::MappingType;
        CHECK(planNodes(cost.timedSingle(), params) == planNodes(Mapping::SQL::select_by_pk, params));
    }
}

TEST_CASE("GDSF - a list page is weighed at the server's time of its shape",
          "[integration][db][gdsf][shape-cost]")
{
    TransactionGuard tx;
    TestInternals::resetListCacheState<TestArticleListRepo>();
    const auto author = insertTestUser("shape_author", "shape@test.com", 0);
    for (int vc = 10; vc <= 30; vc += 10)
        insertTestArticle("shape_cost", author, "shape_" + std::to_string(vc), vc);
    auto& pages = TestInternals::listMapOf<TestArticleListRepo>();

    SECTION("[shape-cost] a page keeps the index of its shape, timed on its first execution") {
        const auto desc = shapePage("shape_cost");
        const auto asc = shapePage("shape_cost", SortDirection::Asc);
        auto& desc_cost = TestInternals::listPageCost<TestArticleListRepo>(desc);
        auto& asc_cost = TestInternals::listPageCost<TestArticleListRepo>(asc);
        REQUIRE(&desc_cost != &asc_cost);
        CHECK(desc_cost.index() >= 1);  // 0: the read by key
        CHECK(asc_cost.index() >= 1);
        desc_cost.forget();
        asc_cost.forget();

        REQUIRE(sync(TestArticleListRepo::query(desc))->size() == 3);
        REQUIRE(sync(TestArticleListRepo::query(asc))->size() == 3);
        CHECK(desc_cost.timed());
        CHECK(asc_cost.timed());
        INFO("desc " << desc_cost.micros() << " us, asc " << asc_cost.micros() << " us");
        CHECK(desc_cost.micros() > 0.0f);
        CHECK(asc_cost.micros() > 0.0f);
        CHECK(pageShape(pages, desc.cacheKey()) == desc_cost.index());
        CHECK(pageShape(pages, asc.cacheKey()) == asc_cost.index());
    }

    SECTION("[shape-cost] an empty page reads as the plain statement does, and is timed") {
        const auto none = shapePage("shape_cost_none");
        auto& cost = TestInternals::listPageCost<TestArticleListRepo>(none);
        cost.forget();
        auto rows = sync(TestArticleListRepo::query(none));
        REQUIRE(rows);
        CHECK(rows->size() == 0);
        CHECK(rows->next_cursor.empty());
        CHECK(cost.timed());
        CHECK(cost.micros() > 0.0f);
    }

    SECTION("[shape-cost] a timed page holds the rows and cursor of the plain one") {
        // Twelve rows: a full first page of ten, with a cursor.
        for (int vc = 40; vc <= 120; vc += 10)
            insertTestArticle("shape_cost", author, "shape_" + std::to_string(vc), vc);
        const auto page = shapePage("shape_cost");
        auto& cost = TestInternals::listPageCost<TestArticleListRepo>(page);

        cost.forget();
        auto timed = sync(TestArticleListRepo::query(page));
        REQUIRE(cost.timed());
        TestInternals::resetListCacheState<TestArticleListRepo>();
        // Timed again one time in 100: the rows are the same either way.
        auto plain = sync(TestArticleListRepo::query(page));
        REQUIRE(timed);
        REQUIRE(plain);
        REQUIRE(timed->size() == 10);
        REQUIRE(plain->size() == 10);
        for (size_t i = 0; i < 10; ++i) {
            CHECK(timed->items[i].id == plain->items[i].id);
            CHECK(timed->items[i].title == plain->items[i].title);
        }
        CHECK(timed->items.front().title == "shape_120");
        CHECK(timed->items.back().title == "shape_30");
        CHECK_FALSE(timed->next_cursor.empty());
        CHECK(timed->next_cursor == plain->next_cursor);
    }

    SECTION("[shape-cost] the timed form runs the plan of the plain page") {
        const auto page = shapePage("shape_cost");
        auto [sql, params] = TestInternals::listQuerySql<TestArticleListRepo>(page);
        auto& cost = TestInternals::listPageCost<TestArticleListRepo>(page);
        auto plain = planNodes(sql, params);
        auto expected = std::vector<std::string>{"Nested Loop Left Join", "Result"};
        expected.insert(expected.end(), plain.begin(), plain.end());
        INFO("plain plan: " << Catch::StringMaker<std::vector<std::string>>::convert(plain));
        CHECK(planNodes(cost.timedSingle(), params) == expected);
    }
}

TEST_CASE("GDSF - a page's score takes the current cost of its shape",
          "[integration][db][gdsf][shape-cost]")
{
    TransactionGuard tx;
    // The threshold set here stays: no sweep but the test's.
    TestInternals::PauseController pause;
    TestInternals::resetListCacheState<TestArticleListRepo>();
    // The test's sweeps retire on this thread, which retires nothing in the
    // pages' pools after: what they evicted would stay in transit, and lower
    // the sweeps' target for the tests that follow. Freed on the way out.
    struct Restore {
        ~Restore() {
            TestInternals::setThreshold(0.0f);
            TestInternals::resetListCacheState<TestArticleListRepo>();
            TestInternals::freeRetired(TestInternals::listMapOf<TestArticleListRepo>());
        }
    } restore;

    const auto author = insertTestUser("score_author", "score@test.com", 0);
    for (int vc = 10; vc <= 30; vc += 10)
        insertTestArticle("shape_score", author, "score_" + std::to_string(vc), vc);
    // Same rows, two shapes: a page by view count descending, one ascending.
    const auto dear = shapePage("shape_score");
    const auto cheap = shapePage("shape_score", SortDirection::Asc);
    auto& dear_cost = TestInternals::listPageCost<TestArticleListRepo>(dear);
    auto& cheap_cost = TestInternals::listPageCost<TestArticleListRepo>(cheap);
    // A page's score is about 16 × its cost / 2 KB: 8000 at 1 s, 1e-5 at 1 ns.
    dear_cost.seed(1e6f);
    cheap_cost.seed(1e-3f);
    auto& pages = TestInternals::listMapOf<TestArticleListRepo>();

    SECTION("[shape-cost] the admission scores a page at its shape's cost") {
        TestInternals::setThreshold(1.0f);
        REQUIRE(sync(TestArticleListRepo::query(dear))->size() == 3);
        REQUIRE(sync(TestArticleListRepo::query(cheap))->size() == 3);
        CHECK(held(pages, dear.cacheKey()) == Held::entry);
        CHECK(held(pages, cheap.cacheKey()) == Held::ghost);
    }

    SECTION("[shape-cost] the sweep scores a page at its shape's cost as it runs") {
        TestInternals::setThreshold(0.0f);
        REQUIRE(sync(TestArticleListRepo::query(dear))->size() == 3);
        REQUIRE(sync(TestArticleListRepo::query(cheap))->size() == 3);
        REQUIRE(held(pages, dear.cacheKey()) == Held::entry);
        REQUIRE(held(pages, cheap.cacheKey()) == Held::entry);

        auto& lists = TestInternals::listCacheOf<TestArticleListRepo>();
        TestInternals::startTierAgingNow(lists.tier());
        auto sweepAll = [&] {
            for (long c = 0; c < static_cast<long>(lists.ChunkCount); ++c) (void)lists.sweep(c);
        };
        TestInternals::setThreshold(1.0f);
        sweepAll();
        CHECK(held(pages, dear.cacheKey()) == Held::entry);
        CHECK(held(pages, cheap.cacheKey()) == Held::ghost);

        // The page stored dear is now cheap: the next sweep reads its new cost.
        dear_cost.seed(1e-3f);
        TestInternals::startTierAgingNow(lists.tier());
        sweepAll();
        CHECK(held(pages, dear.cacheKey()) == Held::ghost);
    }
}


// #############################################################################
//
//  5. GDSF - optional TTL
//
// #############################################################################

TEST_CASE("GDSF - optional TTL",
          "[integration][db][gdsf][ttl]")
{
    TransactionGuard tx;
    resetAllTestRepos();

    SECTION("[ttl] entry evicted when TTL expires regardless of access count") {
        auto id = insertTestItem("ttl_high_score", 10);

        // Populate + many hits -> very high access count
        sync(GDSFShortTTLRepo::find(id));
        for (int i = 0; i < 50; ++i) sync(GDSFShortTTLRepo::find(id));

        REQUIRE(GDSFShortTTLRepo::size() == 1);

        // Wait for 1s TTL to expire (worst-case quantization adds ~1s)
        waitForExpiration(std::chrono::milliseconds{2200});

        // Cleanup should evict despite high access count
        sweepAllAndWait<GDSFShortTTLRepo>();

        REQUIRE(GDSFShortTTLRepo::size() == 0);
    }

    SECTION("[ttl] entry without TTL survives indefinitely if access count is high") {
        auto id = insertTestItem("no_ttl_item", 10);

        sync(GDSFNoTTLRepo::find(id));
        for (int i = 0; i < 50; ++i) sync(GDSFNoTTLRepo::find(id));

        // Wait a long time (relative to normal TTLs)
        waitForExpiration(std::chrono::milliseconds{200});

        // Cleanup: score-based only, no TTL eviction.
        // No memory pressure -> threshold = 0 -> no eviction
        sweepAllAndWait<GDSFNoTTLRepo>();
        sweepAllAndWait<GDSFNoTTLRepo>();

        // Entry should survive (high access count, no TTL, no memory pressure)
        REQUIRE(GDSFNoTTLRepo::size() == 1);
        auto meta = TestInternals::getEntityGDSFMetadata<GDSFNoTTLRepo>(id);
        REQUIRE(meta.has_value());
    }

    SECTION("[ttl] TTL=0 disables TTL-based eviction") {
        auto id = insertTestItem("ttl0_item", 10);

        sync(GDSFNoTTLRepo::find(id));

        auto meta = TestInternals::getEntityGDSFMetadata<GDSFNoTTLRepo>(id);
        REQUIRE(meta.has_value());
        // NoTTL repo uses CacheMetadata<true, false> — no TTL field
        REQUIRE(meta->ttl_expiration_sec == 0);
    }
}


// #############################################################################
//
//  9. GDSF - repo auto-registration
//
// #############################################################################

TEST_CASE("GDSF - repo auto-registration",
          "[integration][db][gdsf][registration]")
{
    TransactionGuard tx;

    SECTION("[registration] repo enrolled on first cache access") {
        size_t before = GDSFPolicy::instance().nbRepos();

        // Force cache() access via warmup (triggers std::call_once enrollment)
        GDSFRegRepo1::warmup();

        REQUIRE(GDSFPolicy::instance().nbRepos() == before + 1);
    }

    SECTION("[registration] nb_repos reflects all registered repos") {
        size_t before = GDSFPolicy::instance().nbRepos();

        // Access two new repos
        GDSFRegRepo2::warmup();
        GDSFRegRepo3::warmup();

        REQUIRE(GDSFPolicy::instance().nbRepos() == before + 2);
    }
}


TEST_CASE("GDSF - what a repo keeps beside its entries counts as its tier does",
          "[gdsf][ledger]")
{
    // The row notes and the list tracker report what they hold to the L1
    // ledger (test_ledger checks the counts) when their tier counts bytes.
    STATIC_REQUIRE(TestInternals::rowNotesCountBytes<GDSFItemRepo>());
    STATIC_REQUIRE(TestInternals::listTrackerCountsBytes<TestArticleListRepo>());
}


// #############################################################################
//
//  10. GDSF - ScoreHistogram
//
// #############################################################################

TEST_CASE("GDSF - ScoreHistogram",
          "[gdsf][histogram]")
{
    SECTION("[histogram] record and thresholdForBytes") {
        ScoreHistogram h{};

        // Record entries with different scores and sizes
        h.record(1.0f, 100);    // score 1.0, 100 bytes
        h.record(10.0f, 200);   // score 10.0, 200 bytes
        h.record(100.0f, 300);  // score 100.0, 300 bytes

        // Total bytes = 600. Threshold for 100 bytes should be around score 1.0
        float t100 = h.thresholdForBytes(100);
        REQUIRE(t100 > 0.0f);

        // Threshold for 300 bytes (100 + 200) should be higher
        float t300 = h.thresholdForBytes(300);
        REQUIRE(t300 > t100);

        // Threshold for 600+ bytes should be very high (all entries below)
        float t600 = h.thresholdForBytes(600);
        REQUIRE(t600 >= t300);
    }

    SECTION("[histogram] a threshold evicts every entry of the buckets it covers, and no other") {
        // fast_log2_approx falls below log2 by up to 0.086, most at a mantissa
        // of 0.44: such a score is recorded in the bucket below the power of
        // two its log2 is past. Scores across the range and past it, and the
        // floats on each side of every bucket's bound.
        std::vector<float> scores;
        for (float v = 0.0005f; v < 1e9f; v *= 1.0173f) scores.push_back(v);
        for (int i = 0; i + 1 < ScoreHistogram::N; ++i) {
            const float b = ScoreHistogram::upperBound(i);
            scores.push_back(b);
            scores.push_back(std::nextafter(b, 0.0f));
        }
        size_t kept = 0, beyond = 0;
        float first_kept = 0.0f;
        for (const float v : scores) {
            ScoreHistogram h{};
            h.record(v, 1);
            const float t = h.thresholdForBytes(1);
            const int i = ScoreHistogram::bucketOf(v);
            if (!(v < t) && kept++ == 0) first_kept = v;
            // The least score past bucket i: one float less is in bucket i.
            if (i + 1 < ScoreHistogram::N
                && (ScoreHistogram::bucketOf(t) != i + 1
                    || ScoreHistogram::bucketOf(std::nextafter(t, 0.0f)) != i)) {
                ++beyond;
            }
        }
        CAPTURE(scores.size(), first_kept);
        CHECK(kept == 0);
        CHECK(beyond == 0);
        CHECK(ScoreHistogram::upperBound(ScoreHistogram::N - 1)
              == std::numeric_limits<float>::infinity());
    }

    SECTION("[histogram] thresholdForBytes returns 0 for target 0") {
        ScoreHistogram h{};
        h.record(1.0f, 100);
        REQUIRE(h.thresholdForBytes(0) == 0.0f);
    }

    SECTION("[histogram] mergeEMA blends two histograms") {
        ScoreHistogram old_h{};
        old_h.record(1.0f, 1000);

        ScoreHistogram new_h{};
        new_h.record(1.0f, 500);

        // Merge with alpha=0.5: result = 0.5 * new + 0.5 * old
        old_h.mergeEMA(new_h, 0.5f);

        // The bucket containing score 1.0 should now be ~750
        float t = old_h.thresholdForBytes(750);
        REQUIRE(t > 0.0f);
    }

    SECTION("[histogram] reset clears all buckets") {
        ScoreHistogram h{};
        h.record(1.0f, 1000);
        h.reset();

        // After reset, histogram is empty — thresholdForBytes returns 0
        // (cold-start guard: avoid nuclear eviction on empty data).
        float t = h.thresholdForBytes(1);
        REQUIRE(t == 0.0f);
    }
}


// #############################################################################
//
//  10b. GDSF - decay over periods
//
// #############################################################################

// A sweep applies the periods of activity since its chunk's last sweep at
// once (see 2.). It leaves what a sweep after each period would: exactly for
// the counts a period takes one unit from, and for a single period; above,
// truncated once rather than per period, by less than 1 / (1 − rate) units
// more. A count that falls among those within the periods loses a unit per
// period left: it reaches 0 less than 1 / (1 − rate) periods after it would.
TEST_CASE("GDSF - periods applied at once leave what a sweep per period would",
          "[gdsf][decay]")
{
    using Decay = jcailloux::relais::cache::detail::Decay;
    constexpr uint32_t kCounts = 4096;
    constexpr uint64_t kPeriods = 200;  // beyond the 64 tabulated; 4095 leaves after 123 at 0.95
    constexpr uint64_t kNotYet = UINT64_MAX;

    for (float rate : {0.95f, 0.9f, 0.5f}) {
        INFO("rate " << rate);
        const uint32_t linear_below = Decay::linearBelow(rate);
        for (uint32_t c = 1; c < linear_below; ++c) {
            REQUIRE(static_cast<uint32_t>(static_cast<float>(c) * rate) == c - 1);
        }
        REQUIRE(static_cast<uint32_t>(static_cast<float>(linear_below) * rate) != linear_below - 1);
        const auto bound = static_cast<uint32_t>(std::ceil(1.0 / (1.0 - rate)));

        std::vector<uint32_t> per_period(kCounts);  // a sweep after each period
        for (uint32_t c = 0; c < kCounts; ++c) per_period[c] = c;
        // The periods after which each count is 0: a sweep after each, or one.
        std::vector<uint64_t> gone_per_period(kCounts, kNotYet), gone_at_once(kCounts, kNotYet);
        size_t wrong = 0;
        std::string first_wrong;
        for (uint64_t k = 0; k <= kPeriods; ++k) {
            const Decay decay = Decay::over(k, rate, linear_below);
            for (uint32_t c = 0; c < kCounts; ++c) {
                const uint32_t at_once = decay.apply(c);
                const uint32_t expected = per_period[c];
                // Rounded floats aside, never below.
                const bool ok = (c < linear_below || k <= 1)
                    ? at_once == expected
                    : at_once + 1 >= expected && at_once < expected + bound;
                if (!ok && wrong++ == 0) {
                    first_wrong = "count " + std::to_string(c) + ", " + std::to_string(k)
                                + " periods: " + std::to_string(at_once) + " at once, "
                                + std::to_string(expected) + " a period at a time";
                }
                if (expected == 0 && gone_per_period[c] == kNotYet) gone_per_period[c] = k;
                if (at_once == 0 && gone_at_once[c] == kNotYet) gone_at_once[c] = k;
                per_period[c] = static_cast<uint32_t>(static_cast<float>(expected) * rate);
            }
        }
        INFO(first_wrong);
        CHECK(wrong == 0);

        size_t late = 0;
        std::string first_late;
        for (uint32_t c = 0; c < kCounts; ++c) {
            REQUIRE(gone_per_period[c] + bound <= kPeriods);
            if (gone_at_once[c] < gone_per_period[c] + bound) continue;
            if (late++ == 0) {
                first_late = "count " + std::to_string(c) + ": 0 after " + std::to_string(gone_per_period[c])
                           + " periods a period at a time, not yet after "
                           + std::to_string(gone_per_period[c] + bound - 1) + " at once";
            }
        }
        INFO(first_late);
        CHECK(late == 0);
    }
    CHECK(Decay::linearBelow(0.95f) == 21);
}


// #############################################################################
//
//  12. GDSF - a write's copy takes over the count, less a write's penalty
//
// #############################################################################
//
// A copy earns the reads it serves. A write's copy takes over the count of the
// key's previous copy, or of its ghost, less one unit (a sixteenth of an
// access) per write: at equal reads, the copy written leaves first; a copy
// read clearly more often keeps its rank however often it is written.

namespace {

/// The count of a repo's entry, read without bumping it.
template<typename Repo>
uint32_t entryCount(int64_t id) {
    auto meta = TestInternals::getEntityGDSFMetadata<Repo>(id);
    REQUIRE(meta.has_value());
    return meta->access_count;
}

/// A patch, whose committed row is stored through.
template<typename Repo>
void writeValue(int64_t id, int32_t value) {
    using jcailloux::relais::entity::set;
    REQUIRE(sync(Repo::patch(id, set<TestItemEntity::Field::value>(value))));
}

/// Reads an item `n` times, the first read storing it.
template<typename Repo>
void readTimes(int64_t id, int n) {
    for (int i = 0; i < n; ++i) REQUIRE(sync(Repo::find(id)));
}

/// Sweeps with the threshold between two entries' scores: the lower one is
/// evicted, the higher one stays.
template<typename Repo>
void sweepBetween(int64_t low, int64_t high) {
    auto s_low = TestInternals::getEntityGDSFScore<Repo>(low);
    auto s_high = TestInternals::getEntityGDSFScore<Repo>(high);
    REQUIRE(s_low.has_value());
    REQUIRE(s_high.has_value());
    REQUIRE(*s_low < *s_high);
    TestInternals::setThreshold((*s_low + *s_high) / 2.0f);
    sweepAllAndWait<Repo>();
    CHECK_FALSE(TestInternals::getEntityGDSFMetadata<Repo>(low).has_value());
    CHECK(TestInternals::getEntityGDSFMetadata<Repo>(high).has_value());
}

} // namespace

TEST_CASE("GDSF - a write's copy takes over the count, less a write's penalty",
          "[integration][db][gdsf][merge]")
{
    TransactionGuard tx;
    resetRepos<GDSFItemRepo>();
    constexpr uint32_t kAccess = GDSFScoreData::kCountScale;

    SECTION("[merge] over a cached copy: its count, less one unit per write") {
        auto id = insertTestItem("merge_item", 10);
        readTimes<GDSFItemRepo>(id, 21);
        REQUIRE(entryCount<GDSFItemRepo>(id) == 21 * kAccess);

        writeValue<GDSFItemRepo>(id, 11);
        CHECK(entryCount<GDSFItemRepo>(id) == 21 * kAccess - 1);
        for (int32_t v = 12; v < 31; ++v) writeValue<GDSFItemRepo>(id, v);
        CHECK(entryCount<GDSFItemRepo>(id) == 21 * kAccess - 20);
        readTimes<GDSFItemRepo>(id, 1);  // a read counts a whole access, as ever
        CHECK(entryCount<GDSFItemRepo>(id) == 22 * kAccess - 20);
    }

    SECTION("[merge] over a ghost: the ghost's count, less one unit") {
        auto id = insertTestItem("merge_ghost", 10);
        TestInternals::seedAvgConstructionTime<GDSFItemRepo>(10.0f);
        TestInternals::setThreshold(100.0f);  // every read ghosted
        readTimes<GDSFItemRepo>(id, 3);
        auto ghost = TestInternals::getGhostData<GDSFItemRepo>(id);
        REQUIRE(ghost.has_value());
        REQUIRE(ghost->access_count == 3 * kAccess);

        writeValue<GDSFItemRepo>(id, 11);
        CHECK(entryCount<GDSFItemRepo>(id) == 3 * kAccess - 1);
    }

    SECTION("[merge] a key the L1 holds nothing of: one access") {
        auto id = insertTestItem("merge_fresh", 10);
        writeValue<GDSFItemRepo>(id, 11);
        CHECK(entryCount<GDSFItemRepo>(id) == kAccess);
    }

    SECTION("[merge] at equal reads, the copy written leaves first") {
        auto written = insertTestItem("equal_w", 1);
        auto kept = insertTestItem("equal_k", 1);
        readTimes<GDSFItemRepo>(written, 10);
        readTimes<GDSFItemRepo>(kept, 10);
        writeValue<GDSFItemRepo>(written, 2);
        sweepBetween<GDSFItemRepo>(written, kept);
    }

    SECTION("[merge] a copy read twice as often keeps its rank through 20 writes") {
        auto hot = insertTestItem("rank_hot", 1);
        auto warm = insertTestItem("rank_wrm", 1);
        readTimes<GDSFItemRepo>(hot, 40);
        readTimes<GDSFItemRepo>(warm, 20);
        for (int32_t v = 2; v < 22; ++v) writeValue<GDSFItemRepo>(hot, v);
        REQUIRE(entryCount<GDSFItemRepo>(hot) == 40 * kAccess - 20);
        sweepBetween<GDSFItemRepo>(warm, hot);
    }

    resetRepos<GDSFItemRepo>();
}


// #############################################################################
//
//  14. GDSF - ghost admission control
//
// #############################################################################

TEST_CASE("GDSF - ghost admission control",
          "[integration][db][gdsf][ghost]")
{
    TransactionGuard tx;

    // Setup: high threshold → ghosts always created (ghost admission is always active)
    resetRepos<GDSFGhostRepo>();
    TestInternals::seedAvgConstructionTime<GDSFGhostRepo>(10.0f);
    TestInternals::setThreshold(100.0f);  // score ~0.76 < 100 → ghost

    SECTION("[ghost] entry ghosted when score < threshold") {
        auto id = insertTestItem("ghost_test", 10);

        // L1 miss → DB fetch → score < 100 → ghost created
        sync(GDSFGhostRepo::find(id));

        REQUIRE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
        // No real entry (getEntityGDSFScore uses asReal() → nullopt for ghosts)
        REQUIRE_FALSE(TestInternals::getEntityGDSFScore<GDSFGhostRepo>(id).has_value());

        auto ghost = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(ghost.has_value());
        REQUIRE(ghost->access_count == GDSFScoreData::kCountScale);
    }

    SECTION("[ghost] counter bumps on repeated misses") {
        auto id = insertTestItem("ghost_bump", 10);

        // 3 finds: each bumps ghost counter by kCountScale
        sync(GDSFGhostRepo::find(id));  // ghost created (count = kCountScale)
        sync(GDSFGhostRepo::find(id));  // ghost bumped  (count = 2 × kCountScale)
        sync(GDSFGhostRepo::find(id));  // ghost bumped  (count = 3 × kCountScale)

        auto ghost = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(ghost.has_value());
        REQUIRE(ghost->access_count == 3 * GDSFScoreData::kCountScale);
    }

    SECTION("[ghost] promoted to real entry when score rises above threshold") {
        auto id = insertTestItem("ghost_promote", 10);

        // Create ghost (threshold = 100)
        sync(GDSFGhostRepo::find(id));
        REQUIRE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));

        // Lower threshold so next find promotes
        TestInternals::setThreshold(0.5f);

        // Find → bumps counter to 2 × kCountScale, score > 0.5 → promotion
        sync(GDSFGhostRepo::find(id));

        REQUIRE_FALSE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
        auto meta = TestInternals::getEntityGDSFMetadata<GDSFGhostRepo>(id);
        REQUIRE(meta.has_value());
        // Counter transferred from ghost: 2 × kCountScale (without ghost flag)
        REQUIRE(meta->access_count == 2 * GDSFScoreData::kCountScale);
    }

    // Cleanup
    resetRepos<GDSFGhostRepo>();
}


// #############################################################################
//
//  14b. GDSF - one admission for every fill from the database
//
// #############################################################################
//
// find(), findMany() and a list page read from the database go through the
// same admission: on the same state, each path stores or ghosts the same way,
// takes the ghost's count when it stores, and ticks the sweep the same way.

namespace {

namespace list_spec = jcailloux::relais::list::spec;
using AdmissionPageParams = list_spec::ListQueryParams<TestArticleListDecl>;

/// The page of the articles of `category`, by view count, descending.
auto admissionPage(const std::string& category) {
    AdmissionPageParams p;
    p.limit = 10;
    p.filters.get<"category">() = category;
    p.sort = jcailloux::relais::list::SortSpec<size_t>{
        1, jcailloux::relais::list::SortDirection::Desc};
    return list_spec::seal<TestArticleListDecl>(std::move(p));
}

/// What the L1 holds under a key.
struct HeldSlot {
    enum Kind { absent, ghost, entry };
    Kind kind = absent;
    uint32_t count = 0;
    bool operator==(const HeldSlot&) const = default;
};

template<typename Map, typename K>
HeldSlot heldSlot(Map& map, const K& key) {
    auto r = map.find(key);
    if (!r) return {};
    if (r.isGhost()) return {HeldSlot::ghost, r.ghostCount()};
    return {HeldSlot::entry, r.asReal()->metadata.gdsfData().rawCount()};
}

} // namespace

template<>
struct Catch::StringMaker<HeldSlot> {
    static std::string convert(const HeldSlot& h) {
        static constexpr const char* kKinds[] = {"absent", "ghost", "entry"};
        return std::string(kKinds[h.kind]) + "(" + std::to_string(h.count) + ")";
    }
};

TEST_CASE("GDSF - every fill from the database passes the same admission",
          "[integration][db][gdsf][ghost][admission]")
{
    TransactionGuard tx;
    auto& policy = GDSFPolicy::instance();
    // The threshold and the budget set here stay: no sweep for the budget.
    TestInternals::PauseController pause;
    resetRepos<GDSFGhostRepo>();
    TestInternals::resetListCacheState<TestArticleListRepo>();
    struct Restore {
        ~Restore() {
            GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory});
            TestInternals::setThreshold(0.0f);
        }
    } restore;

    // One key per path: find(), two rows of one findMany(), a page.
    const int64_t find_id = insertTestItem("admission_find", 1);
    const std::vector<int64_t> many_ids = {insertTestItem("admission_many_a", 2),
                                           insertTestItem("admission_many_b", 3)};
    const auto author = insertTestUser("admission_author", "admission@test.com", 0);
    for (int vc = 10; vc <= 30; vc += 10)
        insertTestArticle("admission", author, "admission_" + std::to_string(vc), vc);
    const auto page = admissionPage("admission");
    const std::string page_key = page.cacheKey();

    auto& items = TestInternals::entityMapOf<GDSFGhostRepo>();
    auto& pages = TestInternals::listMapOf<TestArticleListRepo>();
    auto held = [&] {
        return std::array{heldSlot(items, find_id), heldSlot(items, many_ids[0]),
                          heldSlot(items, many_ids[1]), heldSlot(pages, page_key)};
    };
    auto allHeld = [](HeldSlot::Kind kind, uint32_t count) {
        return std::array<HeldSlot, 4>{{{kind, count}, {kind, count}, {kind, count}, {kind, count}}};
    };

    // One read on each path, each served with its value, stored or not.
    auto readAll = [&] {
        auto one = sync(GDSFGhostRepo::find(find_id));
        REQUIRE(one);
        CHECK(one->name == "admission_find");
        auto many = sync(GDSFGhostRepo::findMany(std::span<const int64_t>(many_ids)));
        REQUIRE(many.size() == 2);
        REQUIRE(many.has(0));
        REQUIRE(many.has(1));
        CHECK(many[0]->name == "admission_many_a");
        CHECK(many[1]->name == "admission_many_b");
        auto rows = sync(TestArticleListRepo::query(page));
        REQUIRE(rows);
        CHECK(rows->size() == 3);
    };
    // The ticks each path counted over `read`: find, findMany (two rows), page.
    auto ticksOf = [&](auto&& read) {
        const uint64_t before = TestInternals::sweepTicks();
        read();
        return TestInternals::sweepTicks() - before;
    };
    auto readTicks = [&] {
        return std::array{
            ticksOf([&] { REQUIRE(sync(GDSFGhostRepo::find(find_id))); }),
            ticksOf([&] { (void)sync(GDSFGhostRepo::findMany(std::span<const int64_t>(many_ids))); }),
            ticksOf([&] { REQUIRE(sync(TestArticleListRepo::query(page))); })};
    };
    constexpr uint32_t kOne = GDSFScoreData::kCountScale;

    SECTION("[admission] a score below the threshold ghosts the fill on every path") {
        TestInternals::setThreshold(std::numeric_limits<float>::max());

        readAll();
        CHECK(held() == allHeld(HeldSlot::ghost, kOne));
        CHECK(GDSFGhostRepo::size() == 0);
        CHECK(TestInternals::listCacheSize<TestArticleListRepo>() == 0);

        // Read again, still below: each ghost counts the access.
        readAll();
        CHECK(held() == allHeld(HeldSlot::ghost, 2 * kOne));
        CHECK(GDSFGhostRepo::size() == 0);
        CHECK(TestInternals::listCacheSize<TestArticleListRepo>() == 0);
    }

    SECTION("[admission] a ghost read again is stored with its count on every path") {
        TestInternals::setThreshold(std::numeric_limits<float>::max());
        readAll();
        REQUIRE(held() == allHeld(HeldSlot::ghost, kOne));

        TestInternals::setThreshold(0.0f);
        readAll();
        CHECK(held() == allHeld(HeldSlot::entry, 2 * kOne));
        CHECK(GDSFGhostRepo::size() == 3);
        CHECK(TestInternals::listCacheSize<TestArticleListRepo>() == 1);
    }

    SECTION("[admission] at the cap, no path stores its fill") {
        TestInternals::setThreshold(0.0f);
        policy.configure({.max_memory = 1});  // no room for anything
        REQUIRE(policy.cappedBytes() >= policy.maxMemory());

        readAll();
        CHECK(held() == allHeld(HeldSlot::ghost, kOne));
        // Qualified, but still no room: each ghost counts the access.
        readAll();
        CHECK(held() == allHeld(HeldSlot::ghost, 2 * kOne));
        CHECK(GDSFGhostRepo::size() == 0);
        CHECK(TestInternals::listCacheSize<TestArticleListRepo>() == 0);
    }

    SECTION("[admission] every path ticks the sweep the same way") {
        // A newcomer ghosted: one tick per key.
        TestInternals::setThreshold(std::numeric_limits<float>::max());
        CHECK(readTicks() == std::array<uint64_t, 3>{1, 2, 1});
        // A ghost read again without qualifying: no tick.
        CHECK(readTicks() == std::array<uint64_t, 3>{0, 0, 0});
        // A ghost that qualifies but finds no room: one tick per key (demand).
        TestInternals::setThreshold(0.0f);
        policy.configure({.max_memory = 1});
        CHECK(readTicks() == std::array<uint64_t, 3>{1, 2, 1});
        // Stored: one tick per key.
        policy.configure({.max_memory = kTestMaxMemory});
        CHECK(readTicks() == std::array<uint64_t, 3>{1, 2, 1});
        CHECK(held() == allHeld(HeldSlot::entry, 4 * kOne));
    }

    resetRepos<GDSFGhostRepo>();
    TestInternals::resetListCacheState<TestArticleListRepo>();
}


// #############################################################################
//
//  16. GDSF - ghost decay and suppression
//
// #############################################################################

TEST_CASE("GDSF - ghost decay and suppression",
          "[integration][db][gdsf][ghost][decay]")
{
    TransactionGuard tx;
    auto& policy = GDSFPolicy::instance();

    // Setup: high threshold → ghosts always created
    resetRepos<GDSFGhostRepo>();
    TestInternals::seedAvgConstructionTime<GDSFGhostRepo>(10.0f);
    TestInternals::setThreshold(100.0f);

    // Each sweep below is a pass of the repository over every chunk, the
    // periods started at the current activity first (see 2.).
    SECTION("[ghost-decay] a period of activity decays a ghost's count") {
        TestInternals::startAgingNow<GDSFGhostRepo>();
        auto id = insertTestItem("ghost_decay_test", 10);
        sync(GDSFGhostRepo::find(id));

        auto before = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(before.has_value());
        REQUIRE(before->access_count == GDSFScoreData::kCountScale);

        TestInternals::advanceActivity(1);
        sweepAllAndWait<GDSFGhostRepo>();

        auto after = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(after.has_value());
        uint32_t expected = static_cast<uint32_t>(
            static_cast<float>(GDSFScoreData::kCountScale) * policy.decayRate());
        REQUIRE(after->access_count == expected);
    }

    SECTION("[ghost-decay] sweeps without activity leave a ghost as it is") {
        TestInternals::startAgingNow<GDSFGhostRepo>();
        auto id = insertTestItem("ghost_idle", 10);
        sync(GDSFGhostRepo::find(id));

        for (int i = 0; i < 2 * static_cast<int>(GDSFScoreData::kCountScale); ++i) {
            sweepAllAndWait<GDSFGhostRepo>();
        }
        auto after = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(after.has_value());
        CHECK(after->access_count == GDSFScoreData::kCountScale);
    }

    SECTION("[ghost-decay] a ghost of one access leaves after 16 periods, a sweep after each") {
        TestInternals::startAgingNow<GDSFGhostRepo>();
        auto id = insertTestItem("ghost_decay_zero", 10);
        sync(GDSFGhostRepo::find(id));

        // A period takes a unit from a count this low.
        int periods = 0;
        while (TestInternals::isGhostEntry<GDSFGhostRepo>(id) && periods < 100) {
            TestInternals::advanceActivity(1);
            sweepAllAndWait<GDSFGhostRepo>();
            ++periods;
        }
        REQUIRE_FALSE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
        CHECK(periods == static_cast<int>(GDSFScoreData::kCountScale));
    }

    SECTION("[ghost-decay] a ghost of one access leaves after 16 periods, in one sweep") {
        TestInternals::startAgingNow<GDSFGhostRepo>();
        auto id = insertTestItem("ghost_decay_once", 10);
        sync(GDSFGhostRepo::find(id));

        TestInternals::advanceActivity(GDSFScoreData::kCountScale - 1);
        sweepAllAndWait<GDSFGhostRepo>();
        auto left = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(left.has_value());
        CHECK(left->access_count == 1);

        TestInternals::advanceActivity(1);
        sweepAllAndWait<GDSFGhostRepo>();
        CHECK_FALSE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
    }

    // Cleanup
    resetRepos<GDSFGhostRepo>();
}


// #############################################################################
//
//  16b. size() live count excludes ghosts
//
// #############################################################################

TEST_CASE("GDSF - size() live count excludes ghosts",
          "[integration][db][gdsf][ghost][size]")
{
    TransactionGuard tx;

    // Setup: high threshold → ghosts created
    resetRepos<GDSFGhostRepo>();
    TestInternals::seedAvgConstructionTime<GDSFGhostRepo>(10.0f);
    TestInternals::setThreshold(100.0f);  // score < 100 → ghost

    SECTION("[size] ghosts excluded from size(), included in totalEntries()") {
        // Insert 3 ghosts
        std::vector<int64_t> ids;
        for (int i = 0; i < 3; ++i) {
            auto id = insertTestItem("size_ghost_" + std::to_string(i), i);
            sync(GDSFGhostRepo::find(id));
            REQUIRE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
            ids.push_back(id);
        }

        REQUIRE(GDSFGhostRepo::size() == 0);
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 3);
    }

    SECTION("[size] promotion increases size()") {
        auto id = insertTestItem("size_promote", 10);
        sync(GDSFGhostRepo::find(id));  // ghost
        REQUIRE(GDSFGhostRepo::size() == 0);
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 1);

        // Lower threshold → next find promotes ghost to real
        TestInternals::setThreshold(0.5f);
        sync(GDSFGhostRepo::find(id));

        REQUIRE_FALSE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
        REQUIRE(GDSFGhostRepo::size() == 1);
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 1);
    }

    SECTION("[size] evict decreases size() for real, not for ghost") {
        // Insert a real entry (threshold = 0 → no ghost)
        TestInternals::setThreshold(0.0f);
        auto real_id = insertTestItem("size_real", 10);
        sync(GDSFGhostRepo::find(real_id));
        REQUIRE_FALSE(TestInternals::isGhostEntry<GDSFGhostRepo>(real_id));
        REQUIRE(GDSFGhostRepo::size() == 1);

        // Raise threshold → create a ghost
        TestInternals::setThreshold(100.0f);
        auto ghost_id = insertTestItem("size_ghost", 20);
        sync(GDSFGhostRepo::find(ghost_id));
        REQUIRE(TestInternals::isGhostEntry<GDSFGhostRepo>(ghost_id));
        REQUIRE(GDSFGhostRepo::size() == 1);  // ghost doesn't count
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 2);

        // Evict ghost → size unchanged
        GDSFGhostRepo::evict(ghost_id);
        REQUIRE(GDSFGhostRepo::size() == 1);
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 1);

        // Evict real → size decreases
        GDSFGhostRepo::evict(real_id);
        REQUIRE(GDSFGhostRepo::size() == 0);
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 0);
    }

    SECTION("[size] mixed real + ghost consistency") {
        // Start with threshold = 0 → insert 2 real entries
        TestInternals::setThreshold(0.0f);
        auto id1 = insertTestItem("size_mix_1", 1);
        auto id2 = insertTestItem("size_mix_2", 2);
        sync(GDSFGhostRepo::find(id1));
        sync(GDSFGhostRepo::find(id2));
        REQUIRE(GDSFGhostRepo::size() == 2);

        // Raise threshold → insert 3 ghosts
        TestInternals::setThreshold(100.0f);
        for (int i = 0; i < 3; ++i) {
            auto id = insertTestItem("size_mix_g_" + std::to_string(i), i + 10);
            sync(GDSFGhostRepo::find(id));
        }

        REQUIRE(GDSFGhostRepo::size() == 2);  // only reals
        REQUIRE(TestInternals::totalEntityCacheEntries<GDSFGhostRepo>() == 5);
    }

    // Cleanup
    resetRepos<GDSFGhostRepo>();
}


// #############################################################################
//
//  17. GDSF - eviction selectivity
//
// #############################################################################

TEST_CASE("GDSF - eviction selectivity",
          "[integration][db][gdsf][eviction][selectivity]")
{
    TransactionGuard tx;

    SECTION("[selectivity] hot entry survives, cold entries evicted") {
        resetRepos<GDSFPressureRepo>();

        // Insert 1 "hot" entry → 100 accesses
        auto hot_id = insertTestItem("hot_entry", 1);
        sync(GDSFPressureRepo::find(hot_id));
        for (int i = 0; i < 100; ++i) sync(GDSFPressureRepo::find(hot_id));

        // Insert 5 "cold" entries → 1 access each
        std::vector<int64_t> cold_ids;
        for (int i = 0; i < 5; ++i) {
            auto id = insertTestItem("cold_" + std::to_string(i), i);
            sync(GDSFPressureRepo::find(id));
            cold_ids.push_back(id);
        }

        // Verify score ordering before eviction
        auto score_hot = TestInternals::getEntityGDSFScore<GDSFPressureRepo>(hot_id);
        auto score_cold = TestInternals::getEntityGDSFScore<GDSFPressureRepo>(cold_ids[0]);
        REQUIRE(score_hot.has_value());
        REQUIRE(score_cold.has_value());
        REQUIRE(*score_hot > *score_cold);

        // Set threshold between cold and hot scores → the pass evicts cold only.
        // This directly tests GDSF selectivity without depending on the
        // eviction curve or the iterative sweep loop.
        float midpoint = (*score_cold + *score_hot) / 2.0f;
        TestInternals::setThreshold(midpoint);

        sweepAllAndWait<GDSFPressureRepo>();

        // Hot entry should survive (score > threshold)
        auto hot_meta = TestInternals::getEntityGDSFMetadata<GDSFPressureRepo>(hot_id);
        REQUIRE(hot_meta.has_value());

        // At least one cold entry evicted (score < threshold)
        REQUIRE(GDSFPressureRepo::size() < 6);

        // Cleanup
        resetRepos<GDSFPressureRepo>();
    }

    SECTION("[selectivity] GDSF score formula verification") {
        resetRepos<GDSFPressureRepo>();

        auto id = insertTestItem("score_verify", 42);

        // First find: L1 miss → DB fetch → cache (access_count = kCountScale)
        sync(GDSFPressureRepo::find(id));

        // Score after 1 access
        auto s1 = TestInternals::getEntityGDSFScore<GDSFPressureRepo>(id);
        REQUIRE(s1.has_value());
        REQUIRE(*s1 > 0.0f);

        // 9 more accesses (total 10 × kCountScale)
        for (int i = 0; i < 9; ++i) sync(GDSFPressureRepo::find(id));

        // Score after 10 accesses: should be 10× the single-access score
        // (same avg_cost, same memoryUsage, 10× access_count)
        auto s10 = TestInternals::getEntityGDSFScore<GDSFPressureRepo>(id);
        REQUIRE(s10.has_value());
        REQUIRE(*s10 == Catch::Approx(10.0f * *s1).epsilon(0.01));

        // Cleanup
        resetRepos<GDSFPressureRepo>();
    }
}


// #############################################################################
//
//  19. GDSF - cross-repo sweep coordination
//
// #############################################################################

TEST_CASE("GDSF - cross-repo sweep coordination",
          "[integration][db][gdsf][coordination]")
{
    TransactionGuard tx;
    auto& policy = GDSFPolicy::instance();
    resetRepos<GDSFCoordRepo1, GDSFCoordRepo2>();

    SECTION("[coordination] global sweep decays counters in all enrolled repos") {
        // The periods of every chunk start at the current activity (see 2.).
        TestInternals::startAgingNow<GDSFCoordRepo1>();
        TestInternals::startAgingNow<GDSFCoordRepo2>();

        // Insert 3 entries in each repo
        std::vector<int64_t> ids1, ids2;
        for (int i = 0; i < 3; ++i) {
            auto id = insertTestItem("coord1_" + std::to_string(i), i);
            sync(GDSFCoordRepo1::find(id));
            ids1.push_back(id);
        }
        for (int i = 0; i < 3; ++i) {
            auto id = insertTestItem("coord2_" + std::to_string(i), i + 10);
            sync(GDSFCoordRepo2::find(id));
            ids2.push_back(id);
        }

        // Access 10 more times each (total 11 per entry: 1 initial + 10)
        for (auto id : ids1) {
            for (int j = 0; j < 10; ++j) sync(GDSFCoordRepo1::find(id));
        }
        for (auto id : ids2) {
            for (int j = 0; j < 10; ++j) sync(GDSFCoordRepo2::find(id));
        }

        // Verify initial counts = 11 × kCountScale
        for (auto id : ids1) REQUIRE(countOf<GDSFCoordRepo1>(id) == 11 * kOneAccess);
        for (auto id : ids2) REQUIRE(countOf<GDSFCoordRepo2>(id) == 11 * kOneAccess);

        // A period of activity; a global sweep (one chunk per repo) and a
        // pass of each repo (every chunk) age each entry by it, once.
        TestInternals::advanceActivity(1);
        policy.sweepNow();
        sweepAllAndWait<GDSFCoordRepo1>();
        sweepAllAndWait<GDSFCoordRepo2>();

        for (auto id : ids1) CHECK(countOf<GDSFCoordRepo1>(id) == agedOnce(11 * kOneAccess));
        for (auto id : ids2) CHECK(countOf<GDSFCoordRepo2>(id) == agedOnce(11 * kOneAccess));
    }

    SECTION("[coordination] nbRepos reflects all enrolled repos") {
        // Ensure both repos are enrolled (warmup triggers call_once registration)
        GDSFCoordRepo1::warmup();
        GDSFCoordRepo2::warmup();

        // At least 2 repos enrolled (may be more from other tests in this TU)
        REQUIRE(policy.nbRepos() >= 2);
    }

    // Cleanup
    resetRepos<GDSFCoordRepo1, GDSFCoordRepo2>();
}


// #############################################################################
//
//  19b. GDSF - the budget bounds the bytes the L1 caches
//
// #############################################################################

TEST_CASE("GDSF - the budget bounds the bytes the L1 caches, not the process",
          "[integration][db][gdsf][budget]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;

    TransactionGuard tx;
    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    // Whatever a section configures, the next test case finds this TU's budget.
    struct RestoreBudget {
        ~RestoreBudget() { GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory}); }
    } restore;

    // What the L1 caches, as the budget counts it: what it holds in transit
    // (served uncached, or evicted and not freed yet) aside.
    auto cached = [] { return L1Ledger::read().cached(); };
    constexpr size_t kEntries = 32;
    const int64_t base = cached();
    for (size_t i = 0; i < kEntries; ++i) {
        sync(GDSFItemRepo::find(insertTestItem("budget_" + std::to_string(i),
                                               static_cast<int32_t>(i))));
    }
    REQUIRE(GDSFItemRepo::size() == kEntries);
    const int64_t held = cached();
    REQUIRE(held > base);

    SECTION("[budget] memory the L1 does not hold evicts nothing") {
        // Room for what the L1 caches and 1 MiB more; the process holds far more.
        policy.configure({.max_memory = static_cast<size_t>(held) + (size_t{1} << 20), .headroom = 0.0f});
        constexpr size_t kBuffer = size_t{64} << 20;
        auto buffer = std::make_unique<char[]>(kBuffer);
        std::memset(buffer.get(), 1, kBuffer);  // resident, not just reserved
        asm volatile("" : : "r"(buffer.get()) : "memory");  // kept, not elided

        for (long i = 0; i < 2 * policy.chunkCount(); ++i) policy.sweepNow();

        CHECK_FALSE(policy.isAboveTarget());
        CHECK(policy.threshold() == 0.0f);
        CHECK(GDSFItemRepo::size() == kEntries);

        // A miss is admitted, not ghosted.
        auto id = insertTestItem("budget_admitted", 99);
        sync(GDSFItemRepo::find(id));
        CHECK_FALSE(TestInternals::isGhostEntry<GDSFItemRepo>(id));
        CHECK(GDSFItemRepo::size() == kEntries + 1);
    }

    SECTION("[budget] the bytes the L1 caches beyond it are evicted") {
        TestInternals::PauseController pause;  // the sweeps here are the test's
        // Room for half the entries: the same cache is now over budget.
        policy.configure({.max_memory = static_cast<size_t>(base + (held - base) / 2), .headroom = 0.0f});

        policy.sweepNow();  // reads the ledger; an empty histogram evicts nothing
        CHECK(policy.isAboveTarget());

        // A miss over budget is ghosted, not admitted.
        auto id = insertTestItem("budget_ghosted", 99);
        sync(GDSFItemRepo::find(id));
        CHECK(TestInternals::isGhostEntry<GDSFItemRepo>(id));

        for (long i = 0; i < 4 * policy.chunkCount() && GDSFItemRepo::size() == kEntries; ++i)
            policy.sweepNow();
        CHECK(GDSFItemRepo::size() < kEntries);
    }

    SECTION("[budget] a load of writes alone brings the L1 back under it") {
        // Writes to one row, stored as a write stores it: nothing is read from
        // the database, and the cache does not grow. A cycle of writes asks
        // for one sweep per chunk, served once the cycle is written: no sweep
        // runs beside a write, and no backlog grows past a cycle (it would
        // drop sweeps).
        constexpr int64_t kHot = -1;  // no row has it
        const auto hot = makeTestItem("budget_hot", 0, "", true, kHot);
        auto writeCycle = [&](size_t writes) {
            {
                TestInternals::HoldSweepExclusion hold;
                for (size_t i = 0; i < writes; ++i)
                    TestInternals::putInCache<GDSFItemRepo>(kHot, hot);
            }
            awaitSweeps();
        };
        const size_t cycle = TestInternals::sweepCycleTicks();
        // What the sweeps evicted and what the writes replaced, freed after
        // each cycle: a retire list holds a cycle's retires at most.
        auto freeRetired = [] {
            TestInternals::freeRetired(TestInternals::entityMapOf<GDSFItemRepo>());
        };

        // Under the budget, the load evicts nothing. The retire lists it fills
        // keep their arrays, which the ledger counts: measured once both of
        // this thread's lists held a cycle of what it retires. A list holds
        // the retires between two moves of the epoch. The advancer paused for
        // the whole section, the epoch moves here only: an advance in the
        // middle of a cycle would hand the third list an array, and grow it,
        // after the measure. One move between two cycles sets the first
        // cycle's list aside (two would free both, and the second cycle would
        // refill the first list); freeing the lists advances the epoch too.
        TestInternals::PauseAdvancer still;
        writeCycle(cycle);
        // One move: a reader of another thread may hold it back a moment.
        bool moved = false;
        for (int i = 0; i < 1000 && !moved; ++i) {
            moved = epoch::internal::get_epoch().update_epoch();
            if (!moved) std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        REQUIRE(moved);
        writeCycle(cycle);
        freeRetired();
        REQUIRE(GDSFItemRepo::size() == kEntries + 1);
        const int64_t loaded = cached();

        // Over budget by a quarter of the entries: the same load brings the L1
        // back under it. An evicted entry leaves a ghost, which costs less.
        // At the cap, a write is refused: its copy is not kept, the one it
        // replaces is evicted, and a refused copy over a resident one retires
        // both. Half cycles: the lists, which keep the arrays a cycle filled,
        // hold no more.
        const auto budget = static_cast<size_t>(loaded - (held - base) / 4);
        policy.configure({.max_memory = budget, .headroom = 0.0f});
        for (int half = 0; half < 8; ++half) {
            writeCycle(cycle / 2);
            freeRetired();
        }
        CHECK(GDSFItemRepo::size() < kEntries);
        CHECK(cached() < static_cast<int64_t>(budget));
    }

    SECTION("[budget] the cached bytes are read again at each decision, sweep or not") {
        {
            TestInternals::PauseController pause;  // no sweep for the budget yet
            policy.configure({.max_memory = static_cast<size_t>(base + (held - base) / 2), .headroom = 0.0f});
            policy.sweepNow();  // reads the ledger; an empty histogram evicts nothing
            REQUIRE(policy.isAboveTarget());

            // The cache empties, behind the sweeps' back.
            {
                TestInternals::HoldSweepExclusion hold;
                TestInternals::resetEntityCacheState<GDSFItemRepo>();
                TestInternals::clearEntityCachePools<GDSFItemRepo>();
            }
            REQUIRE(cached() < base + (held - base) / 2);
            REQUIRE(policy.isAboveTarget());
        }
        // The maintenance thread reads it at its next decision.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (policy.isAboveTarget() && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds{5});
        CHECK_FALSE(policy.isAboveTarget());
    }

    SECTION("[budget] a sweep reads the cached bytes as it starts and as it ends") {
        TestInternals::PauseController pause;  // only the sweep reads them here

        // A histogram to place a threshold: one cycle under no pressure.
        for (long i = 0; i < policy.chunkCount(); ++i) policy.sweepNow();
        REQUIRE(policy.threshold() == 0.0f);
        const int64_t before = cached();
        REQUIRE(TestInternals::budgetCacheBytes() == static_cast<uint64_t>(before));

        // More entries, which no refresh has read yet.
        for (size_t i = 0; i < kEntries; ++i) {
            sync(GDSFItemRepo::find(insertTestItem("budget_more_" + std::to_string(i),
                                                   static_cast<int32_t>(i))));
        }
        const int64_t after = cached();
        REQUIRE(TestInternals::budgetCacheBytes() == static_cast<uint64_t>(before));

        // Room for half of them: over budget only on what the sweep reads as it starts.
        policy.configure({.max_memory = static_cast<size_t>(before + (after - before) / 2), .headroom = 0.0f});
        policy.sweepNow();
        CHECK(policy.threshold() > 0.0f);
        // What it evicted is out of what it reads as it ends.
        CHECK(TestInternals::budgetCacheBytes() == static_cast<uint64_t>(cached()));
    }

    resetAllTestRepos();
}


TEST_CASE("GDSF - what a sweep evicts leaves the budget's count before it is freed",
          "[gdsf][budget][transit]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;

    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    struct RestoreBudget {
        ~RestoreBudget() { GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory}); }
    } restore;
    TestInternals::PauseController pause;  // only the sweeps read the cached bytes here

    // Entries written, not read from the database: all of one score, so that a
    // sweep over budget evicts its whole chunk.
    policy.refreshCacheBytes();
    const uint64_t empty = TestInternals::budgetCacheBytes();
    constexpr int64_t kEntries = 800;
    {
        // The sweeps the writes ask for run once they are written.
        TestInternals::HoldSweepExclusion hold;
        for (int64_t i = 1; i <= kEntries; ++i) {
            TestInternals::putInCache<GDSFItemRepo>(i, makeTestItem("transit_" + std::to_string(i),
                                                                    static_cast<int32_t>(i), "", true, i));
        }
    }
    awaitSweeps();
    // A histogram to place a threshold: one cycle under no pressure.
    for (long i = 0; i < policy.chunkCount(); ++i) policy.sweepNow();
    REQUIRE(GDSFItemRepo::size() == static_cast<size_t>(kEntries));
    // Nothing retired waits: what the sweeps evict from now on is all of the
    // transit that comes.
    TestInternals::freeRetired(TestInternals::entityMapOf<GDSFItemRepo>());
    policy.refreshCacheBytes();
    const uint64_t full = TestInternals::budgetCacheBytes();
    const uint64_t transit_before = policy.transitBytes();
    REQUIRE(full > empty);

    // Over budget by a quarter of a chunk (entries and the table's growth):
    // one sweep's eviction brings the cache back under it.
    const uint64_t chunk = (full - empty) / static_cast<uint64_t>(policy.chunkCount());
    policy.configure({.max_memory = static_cast<size_t>(full - chunk / 4), .headroom = 0.0f});

    {
        // A reader holds the epoch through every sweep: nothing they evict is
        // freed meanwhile.
        auto reader = epoch::EpochGuard::acquire();

        std::vector<size_t> entry_bytes(kEntries + 1);
        for (int64_t i = 1; i <= kEntries; ++i)
            entry_bytes[static_cast<size_t>(i)] = *TestInternals::entityEntryBytes<GDSFItemRepo>(i);
        policy.sweepNow();
        const size_t kept = GDSFItemRepo::size();
        REQUIRE(kept < static_cast<size_t>(kEntries));
        CHECK_FALSE(policy.isAboveTarget());
        // What it evicted, at each entry's own count, less the block of the
        // ghost each leaves: what eviction gave back.
        uint64_t evicted = 0;
        for (int64_t i = 1; i <= kEntries; ++i) {
            if (TestInternals::isGhostEntry<GDSFItemRepo>(i))
                evicted += entry_bytes[static_cast<size_t>(i)] - TestInternals::EntityMap<GDSFItemRepo>::ghostBlockBytes();
        }
        CHECK(evicted > 0);
        CHECK(TestInternals::lastSweepEvicted() == evicted);
        CHECK(policy.transitBytes() > transit_before);
        CHECK(L1Ledger::sum() > static_cast<int64_t>(policy.maxMemory()));  // still held

        // The rest of the cycle sees the cache under the budget: none of it
        // evicts again for what the first sweep evicted.
        for (long i = 1; i < policy.chunkCount(); ++i) policy.sweepNow();
        CHECK(GDSFItemRepo::size() == kept);
        CHECK(policy.threshold() == 0.0f);
    }

    // Freed, out of transit.
    TestInternals::freeRetired(TestInternals::entityMapOf<GDSFItemRepo>());
    policy.refreshCacheBytes();
    CHECK(policy.transitBytes() == transit_before);

    resetAllTestRepos();
}

TEST_CASE("GDSF - the ghosts the maintenance thread drops leave the transit as it frees them",
          "[gdsf][budget][transit][ghost]")
{
    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    TestInternals::PauseController pause;  // the activity's sweeps only
    auto& map = TestInternals::entityMapOf<GDSFItemRepo>();

    // Ghosts of count 0: the next sweep of their chunk drops them, whatever
    // the periods of activity.
    constexpr int64_t kGhosts = 2000;
    {
        TestInternals::HoldSweepExclusion hold;
        for (int64_t i = 1; i <= kGhosts; ++i) REQUIRE(map.insert_ghost(i, 0, 100));
    }
    TestInternals::freeRetired(map);
    policy.refreshCacheBytes();
    const uint64_t transit_before = policy.transitBytes();

    // A cycle of activity: the maintenance thread sweeps every chunk, and
    // retires each ghost's block, in transit.
    jcailloux::relais::cache::detail::L1Ledger::tick(GDSFPolicy::kAgingTicks);
    policy.awaitSweeps();
    for (int64_t i = 1; i <= kGhosts; ++i) REQUIRE_FALSE(map.find(i));

    // It frees what it retired a slice at each turn, as the epoch moves.
    bool freed = false;
    for (int turn = 0; turn < 1000 && !freed; ++turn) {
        TestInternals::awaitReadyFreed();
        policy.refreshCacheBytes();
        freed = policy.transitBytes() <= transit_before;
    }
    CHECK(freed);

    resetAllTestRepos();
}


// #############################################################################
//
//  19g. GDSF - the maintenance thread grows the tables
//
// #############################################################################
//
// An insertion into a tier's table that finds its bucket overfull asks for the
// larger version and goes on: the maintenance thread makes it, links it, and
// copies the blocks no write copies first, between two decisions and between
// the morsels of a sweep, as long as the tables keep within their share of the
// budget. The table grown is a tier's that sweeps for its TTL alone, its keys
// 32-bit: no budget counts its bytes, nor its overflow links (parlay's link
// pool is one per key type, counted once a GDSF map of that type is built).
// A table never shrinks: the tests that compare the bytes the L1 caches with a
// small budget find them as they were. Keys go in by map writes: no tick, no
// sweep.

namespace {

using GrowthTier = jcailloux::relais::cache::detail::CacheTier<
    uint32_t, int, jcailloux::relais::cache::detail::CacheMetadata<false, true>>;

GrowthTier* g_growth_tier = nullptr;

/// The tier whose table the growth tests grow, enrolled with the maintenance
/// thread on first use, never freed, as a repository's. At exit, it stops the
/// maintenance thread before its key type's link pool goes, built after the
/// repositories' and destroyed before them.
struct GrowthTierHolder {
    GrowthTierHolder() {
        g_growth_tier = new GrowthTier();
        g_growth_tier->enroll({
            .self = g_growth_tier,
            .sweep_fn = +[](void*, long) -> size_t { return 0; },
            .size_fn = +[](void*) -> size_t { return 0; },
            .name = "test:growth",
            .release_fn = +[](void* self, size_t n) {
                return static_cast<GrowthTier*>(self)->map().releaseRetired(n);
            },
        });
    }
    ~GrowthTierHolder() { GDSFPolicy::instance().stopMaintenance(); }
};

GrowthTier& growthTier() {
    static GrowthTierHolder holder;
    return *g_growth_tier;
}

/// Upserts keys from `next` on into `map` until its table wants the larger
/// version; returns the first key not upserted.
template<typename Map>
uint32_t keysUntilWanted(Map& map, uint32_t next) {
    for (; TestInternals::wantedGrowthBytes(map) == 0 && next < 10'000'000; ++next)
        map.upsert(next, 0);
    REQUIRE(TestInternals::wantedGrowthBytes(map) > 0);
    return next;
}

/// Waits, 10 s at most, until `map`'s table neither wants a larger version nor
/// grows: the tests run in any order, and one that failed may leave a larger
/// version wanted, which the maintenance thread makes as the budget comes
/// back. Returns its buckets then.
template<typename Map>
long settledBuckets(Map& map) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    while ((TestInternals::wantedGrowthBytes(map) > 0 || TestInternals::growing(map))
           && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    return map.num_buckets();
}

/// Waits, 10 s at most, until `map`'s table has more buckets than `before`.
template<typename Map>
void awaitGrowth(Map& map, long before) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    while (map.num_buckets() == before && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
}

/// A sweep that, armed, stays in its pass on the maintenance thread, looking
/// between its morsels until the watched table has grown, 5 s at most.
struct GrowthWithinSweepProbe {
    static inline std::atomic<bool> armed{false};
    static inline std::atomic<bool> sweeping{false};
    static inline std::atomic<bool> grown{false};
    static inline std::atomic<long> watched_buckets{0};

    static size_t sweep(long) {
        if (!armed.exchange(false)) return 0;
        sweeping.store(true);
        auto& map = growthTier().map();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (std::chrono::steady_clock::now() < deadline) {
            GDSFPolicy::betweenMorsels();
            if (map.num_buckets() != watched_buckets.load()) {
                grown.store(true);
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        sweeping.store(false);
        return 0;
    }
};

}  // namespace

TEST_CASE("GDSF - the maintenance thread makes the larger version a table asks for, and copies it",
          "[gdsf][growth]")
{
    resetAllTestRepos();
    auto& map = growthTier().map();
    const long before = settledBuckets(map);
    uint32_t end = 1;
    {
        // Excluded meanwhile: the maintenance thread neither grows nor sweeps.
        TestInternals::HoldSweepExclusion hold;
        end = keysUntilWanted(map, end);
        // The insertions made no version: their keys go on in the overflow lists.
        for (const uint32_t last = end + 1000; end < last; ++end) map.upsert(end, 0);
        CHECK(map.num_buckets() == before);
        CHECK_FALSE(TestInternals::growing(map));
    }
    // No write from here on: the maintenance thread makes the version, and
    // copies every block.
    awaitGrowth(map, before);
    CHECK(map.num_buckets() == 4 * before);
    CHECK_FALSE(TestInternals::growing(map));
    long missing = 0;
    for (uint32_t k = 1; k < end; ++k)
        if (!map.find(k)) ++missing;
    CHECK(missing == 0);
    resetAllTestRepos();
}

TEST_CASE("GDSF - a table grows within a sweep, between its morsels", "[gdsf][growth]")
{
    resetAllTestRepos();
    auto& policy = GDSFPolicy::instance();
    auto& map = growthTier().map();
    const long before = settledBuckets(map);
    GrowthWithinSweepProbe::watched_buckets.store(before);
    GrowthWithinSweepProbe::grown.store(false);
    GrowthWithinSweepProbe::armed.store(true);
    policy.requestPass(&GrowthWithinSweepProbe::sweep);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while (!GrowthWithinSweepProbe::sweeping.load() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    REQUIRE(GrowthWithinSweepProbe::sweeping.load());

    // The maintenance thread is within the pass: only its looks between two
    // morsels grow the table.
    (void)keysUntilWanted(map, 1);
    policy.awaitSweeps();
    CHECK(GrowthWithinSweepProbe::grown.load());
    CHECK(map.num_buckets() == 4 * before);
    resetAllTestRepos();
}

TEST_CASE("GDSF - a table grows only while the tables keep within their share of the budget",
          "[gdsf][growth][budget]")
{
    resetAllTestRepos();
    auto& policy = GDSFPolicy::instance();
    struct RestoreBudget {
        ~RestoreBudget() { GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory}); }
    } restore;
    auto& map = growthTier().map();
    using Map = std::remove_reference_t<decltype(map)>;
    const long before = settledBuckets(map);
    const size_t own = TestInternals::tableArrayBytes<Map>(static_cast<size_t>(before));
    const size_t wanted = TestInternals::tableArrayBytes<Map>(4 * static_cast<size_t>(before));
    const size_t others = TestInternals::tablesBytes() - own;

    // A budget whose share misses the larger version by a byte.
    policy.configure({.max_memory = GDSFPolicy::kTablesBudgetDivisor * (others + wanted - 1)});
    {
        TestInternals::HoldSweepExclusion hold;
        (void)keysUntilWanted(map, 1);
        REQUIRE(TestInternals::wantedGrowthBytes(map) == wanted);
    }
    // Looked at again at each turn, and left wanting.
    (void)TestInternals::awaitDecision();
    (void)TestInternals::awaitDecision();
    CHECK(map.num_buckets() == before);
    CHECK_FALSE(TestInternals::growing(map));
    CHECK(TestInternals::wantedGrowthBytes(map) == wanted);

    // A byte more: the share holds the larger version.
    policy.configure({.max_memory = GDSFPolicy::kTablesBudgetDivisor * (others + wanted)});
    awaitGrowth(map, before);
    CHECK(map.num_buckets() == 4 * before);
    resetAllTestRepos();
}

// #############################################################################
//
//  19b'. GDSF - the maintenance thread holds the budget on its own
//
// #############################################################################

TEST_CASE("GDSF - over the budget, the L1 goes back under it with no tick",
          "[integration][db][gdsf][budget][controller]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;

    TransactionGuard tx;
    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    struct RestoreBudget {
        ~RestoreBudget() { GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory}); }
    } restore;
    auto cached = [] { return L1Ledger::read().cached(); };

    constexpr size_t kEntries = 64;
    const int64_t base = cached();
    for (size_t i = 0; i < kEntries; ++i) {
        sync(GDSFItemRepo::find(insertTestItem("pressure_" + std::to_string(i),
                                               static_cast<int32_t>(i))));
    }
    REQUIRE(GDSFItemRepo::size() == kEntries);
    const int64_t held = cached();

    // Room for half the entries, and nothing stored from now on: no tick asks
    // for a sweep (a load of hits alone).
    const uint64_t ticks = TestInternals::sweepTicks();
    const auto budget = static_cast<int64_t>(base + (held - base) / 2);
    policy.configure({.max_memory = static_cast<size_t>(budget), .headroom = 0.0f});

    // Within it as the maintenance thread leaves it: the ghosts of a sweep go
    // in after its entries go out, and a reading in between can be within it.
    auto withinAtRest = [&] {
        if (cached() > budget) return false;
        TestInternals::awaitDecision();
        TestInternals::awaitDecision();
        return cached() <= budget;
    };
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while (!withinAtRest() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds{5});
    CHECK(cached() <= budget);
    CHECK(GDSFItemRepo::size() < kEntries);
    CHECK(TestInternals::sweepTicks() == ticks);

    resetAllTestRepos();
}

TEST_CASE("GDSF - the budget's sweeps pause until new bytes come, when what is over it is not theirs to evict",
          "[gdsf][budget][controller]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;
    using namespace std::chrono_literals;

    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    // Bytes the L1 counts and no sweep evicts (as the table's arrays), 7 MiB
    // past a budget of 1 MiB: the pause ends past 1/64 of that, ~112 KiB more.
    // Counted and taken back on this thread.
    constexpr int64_t kUnevictable = int64_t{8} << 20;
    constexpr int64_t kFew = int64_t{16} << 10;
    constexpr int64_t kMore = int64_t{256} << 10;
    int64_t counted = 0;
    struct Restore {
        int64_t& counted;
        ~Restore() {
            L1Ledger::add(-counted);
            GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory});
        }
    } restore{counted};
    auto count = [&counted](int64_t bytes) {
        L1Ledger::add(bytes);
        counted += bytes;
    };
    auto sweepsOver = [](auto span) {
        const uint32_t before = TestInternals::sweepCount();
        std::this_thread::sleep_for(span);
        return TestInternals::sweepCount() - before;
    };
    auto awaitPause = [] {
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (!TestInternals::pressureStalled() && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(1ms);
        return TestInternals::pressureStalled();
    };
    const auto cycle = static_cast<uint32_t>(policy.chunkCount());

    count(kUnevictable);
    policy.configure({.max_memory = size_t{1} << 20});

    // A cycle evicts nothing: the sweeps pause, and none runs while nothing
    // comes in (an empty sweep takes microseconds: in a loop, thousands).
    REQUIRE(awaitPause());
    CHECK(sweepsOver(200ms) == 0);

    // Less than 1/64 of the overshoot more: still paused.
    count(kFew);
    CHECK(sweepsOver(100ms) == 0);

    // Past it: a cycle, which evicts nothing, and the pause again.
    count(kMore);
    CHECK(sweepsOver(200ms) == cycle);
    CHECK(awaitPause());

    // configure() ends it: a cycle.
    policy.configure({.max_memory = size_t{1} << 20});
    CHECK(sweepsOver(200ms) == cycle);

    resetAllTestRepos();
}

TEST_CASE("GDSF - a sweep under pressure aims past the overshoot by what comes in while it runs",
          "[integration][db][gdsf][budget][controller]")
{
    TransactionGuard tx;
    auto& policy = GDSFPolicy::instance();
    TestInternals::PauseController pause;  // the sweeps here are the test's
    resetAllTestRepos();
    struct RestoreBudget {
        ~RestoreBudget() { GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory}); }
    } restore;

    for (int i = 0; i < 64; ++i) {
        sync(GDSFItemRepo::find(insertTestItem("aim_" + std::to_string(i), i)));
    }
    // A histogram to place a threshold: one cycle under no pressure.
    for (long i = 0; i < policy.chunkCount(); ++i) policy.sweepNow();
    REQUIRE(policy.threshold() == 0.0f);

    // A few bytes over the budget: aimed at alone, they take the lowest
    // scores only.
    constexpr uint64_t kOver = 64;
    policy.refreshCacheBytes();
    policy.configure({.max_memory = static_cast<size_t>(TestInternals::budgetCacheBytes() - kOver),
                      .headroom = 0.0f});
    const float nuclear = std::numeric_limits<float>::infinity();
    REQUIRE(policy.persistentHistogram().thresholdForBytes(kOver) < nuclear);

    // A GiB per second comes in, and a sweep takes a second: the sweep aims
    // past everything its chunk holds.
    TestInternals::setInflow(double(1 << 30), 1.0);
    policy.sweepNow();
    CHECK(policy.threshold() == nuclear);

    resetAllTestRepos();
}

TEST_CASE("GDSF - the maintenance thread decides every 100 ms, every 10 ms near the budget, sooner as bytes come in fast",
          "[gdsf][budget][controller]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;
    using namespace std::chrono_literals;

    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    // The bytes cached, known: 4 MiB more, counted and taken back on this thread.
    constexpr int64_t kCounted = int64_t{4} << 20;
    struct Restore {
        ~Restore() {
            L1Ledger::add(-kCounted);
            GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory});
        }
    } restore;
    L1Ledger::add(kCounted);
    const auto cached = static_cast<size_t>(L1Ledger::read().cached());
    // Two decisions without anything coming in: the rate they measure is 0.
    std::this_thread::sleep_for(250ms);

    // The time between decisions, five in a row, and how many of them `pred` holds for.
    auto intervalsWhere = [](auto pred) {
        int n = 0;
        auto last = TestInternals::awaitDecision();
        for (int i = 0; i < 5; ++i) {
            const auto at = TestInternals::awaitDecision();
            if (pred(at - last)) ++n;
            last = at;
        }
        return n;
    };

    // Far under the budget: every 100 ms.
    policy.configure({.max_memory = 4 * cached});
    CHECK(intervalsWhere([](auto d) { return d >= 90ms; }) >= 3);
    // At 95 % of it, still under: every 10 ms.
    policy.configure({.max_memory = cached * 100 / 95});
    CHECK(intervalsWhere([](auto d) { return d < 50ms; }) >= 3);

    // Far under a budget 64 MiB above, and still far after what comes in here,
    // while 64 KiB come in every ms (~60 MB/s): a decision before 1/64 of the
    // budget (~1 MiB) comes in, about every 17 ms.
    policy.configure({.max_memory = cached + (size_t{64} << 20)});
    std::this_thread::sleep_for(250ms);
    std::atomic<bool> coming{true};
    std::thread inflow([&coming] {
        int64_t added = 0;
        while (coming.load(std::memory_order_relaxed)) {
            L1Ledger::add(int64_t{64} << 10);
            added += int64_t{64} << 10;
            std::this_thread::sleep_for(1ms);
        }
        L1Ledger::add(-added);
    });
    std::this_thread::sleep_for(50ms);  // a window of the rate measured
    const int fast = intervalsWhere([](auto d) { return d < 50ms; });
    coming.store(false, std::memory_order_relaxed);
    inflow.join();
    CHECK(fast >= 3);

    resetAllTestRepos();
}

namespace {

/// A registry entry whose sweep, on the maintenance thread, counts bytes in
/// the ledger and looks at the epoch between two morsels, as a long scan
/// does. Inert until armed; disarms itself as it sweeps.
struct LongSweepProbe {
    static constexpr int64_t kBytes = int64_t{1} << 20;
    static inline std::atomic<bool> armed{false};
    static inline std::atomic<int64_t> read_before{-1};
    static inline std::atomic<int64_t> read_after{-1};

    static size_t sweep(long) {
        using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;
        if (!armed.exchange(false)) return 0;
        GDSFPolicy::instance().refreshCacheBytes();
        read_before.store(static_cast<int64_t>(TestInternals::budgetCacheBytes()));
        L1Ledger::add(kBytes);
        // Past the interval of the reads.
        std::this_thread::sleep_for(2 * GDSFPolicy::kRepublishInterval);
        GDSFPolicy::betweenMorsels();
        read_after.store(static_cast<int64_t>(TestInternals::budgetCacheBytes()));
        L1Ledger::add(-kBytes);
        return 0;
    }
    static size_t size() { return 0; }
};

}  // namespace

TEST_CASE("GDSF - a long sweep reads the cached bytes again as it goes",
          "[gdsf][budget][controller]")
{
    static std::once_flag enrolled;
    std::call_once(enrolled, [] {
        GDSFPolicy::instance().enroll({nullptr,
                                       +[](void*, long chunk) { return LongSweepProbe::sweep(chunk); },
                                       +[](void*) { return LongSweepProbe::size(); },
                                       "test:long-sweep"});
    });
    auto& policy = GDSFPolicy::instance();

    LongSweepProbe::armed.store(true);
    policy.requestPass(&LongSweepProbe::sweep);
    policy.awaitSweeps();

    REQUIRE(LongSweepProbe::read_before.load() >= 0);
    // Counted during the pass, read before it ends: what the admissions
    // compare to the budget follows a long sweep.
    CHECK(LongSweepProbe::read_after.load() - LongSweepProbe::read_before.load()
          == LongSweepProbe::kBytes);
}


// #############################################################################
//
//  19h. GDSF - a cache built while the maintenance thread sweeps
//
// #############################################################################
//
// A cache is built on its first read, in the function-local static of its
// accessor, and enrolls from its constructor: its release function is
// published first, then the enrollment waits for the registry, which a sweep
// holds as it scans. Between two morsels of that sweep, the maintenance thread
// calls every release function published, the new one included, which works
// on the cache it was given. Through the accessor, it would wait for the
// construction, which waits for the sweep: neither would ever go on.

namespace {

/// Repositories no other test reads: their first read is this test's.
using FirstReadItemRepo = jcailloux::relais::Repo<TestItemEntity, "gdsf:first-read:item", gt::ManualCleanup>;
using FirstReadListRepo = jcailloux::relais::Repo<TestArticleEntity, "gdsf:first-read:list">;

/// Enrolled with the maintenance thread. Armed, the global sweep that calls
/// it stays in it, the registry held, until a cache enrolled since has
/// published its release function; then it does what the maintenance thread
/// does between two morsels of a sweep, which calls that function.
struct FirstReadProbe {
    static inline std::atomic<bool> armed{false};
    static inline std::atomic<bool> holding{false};
    static inline std::atomic<bool> released{false};
    static inline std::atomic<size_t> releases_before{0};

    static size_t sweep(void*, long) {
        if (!armed.exchange(false)) return 0;
        holding.store(true);
        // What the maintenance thread had ready to free goes first: the
        // release that follows reaches every function within its slice.
        for (int i = 0; i < 1000 && TestInternals::ownReadyToFree(); ++i)
            GDSFPolicy::betweenMorsels();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        while (TestInternals::releaseCount() <= releases_before.load()
               && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        GDSFPolicy::betweenMorsels();
        released.store(true);
        return 0;
    }
    static size_t size(void*) { return 0; }
};

/// Builds a cache for the first time on a thread of its own while the
/// maintenance thread holds a global sweep (FirstReadProbe). Returns whether
/// the sweep called the release functions and went on. A construction that
/// never ends leaves the maintenance thread waiting for it too: the process
/// could not end either, so it ends here.
template<typename Build>
bool builtDuringSweep(Build build) {
    static_assert(GDSFPolicy::kTicksPerSweep > 0, "the activity asks for the sweep");
    static std::once_flag enrolled;
    std::call_once(enrolled, [] {
        GDSFPolicy::instance().enroll({nullptr, &FirstReadProbe::sweep, &FirstReadProbe::size,
                                       "test:first-read"});
    });
    FirstReadProbe::holding.store(false);
    FirstReadProbe::released.store(false);
    FirstReadProbe::releases_before.store(TestInternals::releaseCount());
    FirstReadProbe::armed.store(true);

    // The activity of a sweep: the maintenance thread sweeps a chunk of every
    // repository, the registry held.
    jcailloux::relais::cache::detail::L1Ledger::tick(GDSFPolicy::kTicksPerSweep);
    GDSFPolicy::instance().decideNow();
    const auto held_by = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    while (!FirstReadProbe::holding.load() && std::chrono::steady_clock::now() < held_by)
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    if (!FirstReadProbe::holding.load()) {
        FirstReadProbe::armed.store(false);
        FAIL("no global sweep came");
    }

    std::atomic<bool> built{false};
    std::thread builder([&] {
        build();
        built.store(true);
    });
    const auto built_by = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    while (!built.load() && std::chrono::steady_clock::now() < built_by)
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    if (!built.load()) {
        std::fputs("test_gdsf: a cache built during a sweep and the maintenance thread "
                   "wait for each other\n", stderr);
        std::_Exit(1);
    }
    builder.join();
    return FirstReadProbe::released.load();
}

} // namespace

TEST_CASE("GDSF - a cache built while the maintenance thread sweeps is enrolled",
          "[gdsf][controller][enroll]")
{
    SECTION("[enroll] an entity cache") {
        const size_t before = TestInternals::releaseCount();
        CHECK(builtDuringSweep([] { (void)TestInternals::entityMapOf<FirstReadItemRepo>(); }));
        CHECK(TestInternals::releaseCount() == before + 1);
        CHECK(FirstReadItemRepo::size() == 0);
    }

    SECTION("[enroll] a list cache") {
        const size_t before = TestInternals::releaseCount();
        CHECK(builtDuringSweep([] { (void)TestInternals::listCacheOf<FirstReadListRepo>(); }));
        CHECK(TestInternals::releaseCount() == before + 1);
        CHECK(TestInternals::listCacheSize<FirstReadListRepo>() == 0);
    }
}


// #############################################################################
//
//  19c. GDSF - a forced pass is excluded from a concurrent sweep
//
// #############################################################################
//
// A forced pass sweeps every chunk and writes the histogram the global sweep
// builds: sweepAll() asks the maintenance thread for it, purge() runs it on the
// calling thread. Run under TSan, a pass that ran alongside a sweep reports the
// race.

TEST_CASE("GDSF - a forced pass is excluded from a concurrent sweep",
          "[integration][db][gdsf][purge][sweep-all][tsan]")
{
    TransactionGuard tx;
    resetAllTestRepos();
    auto& policy = GDSFPolicy::instance();

    std::vector<int64_t> ids;
    for (int i = 0; i < 64; ++i) {
        ids.push_back(insertTestItem("excl_" + std::to_string(i), i));
        REQUIRE(sync(GDSFItemRepo::find(ids.back())));
    }
    REQUIRE(GDSFItemRepo::size() == ids.size());

    // Sweeps spaced as ticks space them: a pass waiting for one gets its turn.
    std::atomic<bool> stop{false};
    auto sweeper = [&] {
        while (!stop.load(std::memory_order_relaxed)) {
            policy.sweepNow();
            std::this_thread::sleep_for(std::chrono::microseconds{20});
        }
    };

    SECTION("[purge] run alongside sweeps, it waits for each") {
        std::thread sweeping(sweeper);
        for (int i = 0; i < 100; ++i) (void)purgeDeprecated<GDSFItemRepo>();
        stop.store(true, std::memory_order_relaxed);
        sweeping.join();

        // Under the budget the threshold stays 0: passes and sweeps age the
        // counts, and evict nothing.
        CHECK(policy.threshold() == 0.0f);
        CHECK(GDSFItemRepo::size() == ids.size());
    }

    SECTION("[sweep-all] its passes run alongside sweeps, one at a time") {
        std::thread sweeping(sweeper);
        for (int i = 0; i < 100; ++i) {
            GDSFItemRepo::sweepAll();
            std::this_thread::sleep_for(std::chrono::microseconds{50});
        }
        awaitSweeps();
        stop.store(true, std::memory_order_relaxed);
        sweeping.join();

        CHECK(policy.threshold() == 0.0f);
        CHECK(GDSFItemRepo::size() == ids.size());
    }

    // The bytes a pass reads as it ends, compared with the ledger after it:
    // nothing reads them meanwhile, and no block changes count. A block a
    // pass retires is in transit until the epoch moves twice past it; ready
    // then, it counts as cached until it is freed. The epoch stays: nothing
    // becomes ready, and the maintenance thread, which frees its lists
    // between decisions, has nothing ready left.
    SECTION("[purge] it reads the cached bytes as it ends") {
        TestInternals::PauseController pause;  // only the pass reads them here
        TestInternals::PauseAdvancer still;
        TestInternals::awaitReadyFreed();
        policy.refreshCacheBytes();
        const uint64_t before = TestInternals::budgetCacheBytes();

        TestInternals::setThreshold(1e9f);  // every entry under it
        CHECK(purgeDeprecated<GDSFItemRepo>() == ids.size());
        const int64_t after = jcailloux::relais::cache::detail::L1Ledger::read().cached();
        REQUIRE(static_cast<uint64_t>(after) < before);  // evicted
        CHECK(TestInternals::budgetCacheBytes() == static_cast<uint64_t>(after));
    }

    SECTION("[sweep-all] the pass reads the cached bytes as it ends") {
        TestInternals::PauseController pause;  // only the pass reads them here
        TestInternals::PauseAdvancer still;
        TestInternals::awaitReadyFreed();
        policy.refreshCacheBytes();
        const uint64_t before = TestInternals::budgetCacheBytes();

        TestInternals::setThreshold(1e9f);  // every entry under it
        sweepAllAndWait<GDSFItemRepo>();
        CHECK(GDSFItemRepo::size() == 0);
        const int64_t after = jcailloux::relais::cache::detail::L1Ledger::read().cached();
        REQUIRE(static_cast<uint64_t>(after) < before);  // evicted
        CHECK(TestInternals::budgetCacheBytes() == static_cast<uint64_t>(after));
    }

    resetAllTestRepos();
}


// #############################################################################
//
//  19d. GDSF - the budget is a cap
//
// #############################################################################
//
// The budget caps the bytes the L1 holds, cache and transit: a store takes
// room from its thread's share of what is left under the cap, or is refused.
// The sweeps hold what it caches a margin below, which follows what the cap
// must take in and is never less than the headroom; above that target, a
// write keeps its copy only if its score reaches the threshold.

namespace {

/// An item written, not read: every one of them weighs the same (a name of
/// the same length, held inline).
TestItemEntity capItem(int64_t id) {
    char name[16];
    std::snprintf(name, sizeof(name), "cap_%06lld", static_cast<long long>(id % 1000000));
    return makeTestItem(name, 0, "", true, id);
}

/// The room a store of capItem takes under the cap: its entry and its key's
/// part of the table, as the gate weighs them.
size_t capItemRoom() {
    constexpr int64_t kProbe = 999999;
    TestInternals::putInCache<GDSFItemRepo>(kProbe, capItem(kProbe));
    const auto bytes = TestInternals::entityEntryBytes<GDSFItemRepo>(kProbe);
    REQUIRE(bytes.has_value());
    TestInternals::evict<GDSFItemRepo>(kProbe);
    return TestInternals::EntityTier<GDSFItemRepo>::scoredBytes(kProbe, *bytes);
}

struct RestoreTestBudget {
    ~RestoreTestBudget() {
        GDSFPolicy::instance().configure({.max_memory = kTestMaxMemory});
        TestInternals::setThreshold(0.0f);
    }
};

}  // namespace

TEST_CASE("GDSF - the sweeps hold the cache a headroom below the cap",
          "[gdsf][budget][headroom]")
{
    using jcailloux::relais::cache::detail::sweepTarget;
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;

    SECTION("[headroom] the target is the budget less its headroom, clamped to [0, 0.5]") {
        CHECK(sweepTarget(1000000, 0.03f) == 970000);
        CHECK(sweepTarget(1000000, 0.0f) == 1000000);
        CHECK(sweepTarget(1000000, 0.9f) == 500000);
        CHECK(sweepTarget(1000000, -1.0f) == 1000000);
        CHECK(sweepTarget(1000000, std::numeric_limits<float>::quiet_NaN()) == 1000000);
        CHECK(sweepTarget(0, 0.03f) == 0);
    }

    SECTION("[headroom] less the margin when it is more than the headroom, half the budget at most") {
        CHECK(sweepTarget(1000000, 0.03f, 0) == 970000);
        CHECK(sweepTarget(1000000, 0.03f, 30000) == 970000);
        CHECK(sweepTarget(1000000, 0.03f, 45000) == 955000);
        CHECK(sweepTarget(1000000, 0.0f, 45000) == 955000);
        CHECK(sweepTarget(1000000, 0.0f, 0) == 1000000);
        CHECK(sweepTarget(1000000, 0.0f, 700000) == 500000);
        CHECK(sweepTarget(1000000, 0.0f, UINT64_MAX) == 500000);
        CHECK(sweepTarget(0, 0.0f, 45000) == 0);
    }

    SECTION("[headroom] above the target, under the cap: the sweeps evict down to the target") {
        auto& policy = GDSFPolicy::instance();
        resetAllTestRepos();
        RestoreTestBudget restore;
        auto cached = [] { return L1Ledger::read().cached(); };

        constexpr int64_t kEntries = 64;
        const int64_t base = cached();
        for (int64_t i = 1; i <= kEntries; ++i) TestInternals::putInCache<GDSFItemRepo>(i, capItem(i));
        REQUIRE(GDSFItemRepo::size() == static_cast<size_t>(kEntries));
        const int64_t held = cached();

        // A target at half the entries, a quarter of the budget below it:
        // the cache sits between the two.
        const auto target = static_cast<size_t>(base + (held - base) / 2);
        const size_t budget = target * 4 / 3;
        REQUIRE(budget > static_cast<size_t>(held));
        policy.configure({.max_memory = budget, .headroom = 0.25f});
        REQUIRE(policy.sweepTarget() == sweepTarget(budget, 0.25f));
        REQUIRE(policy.sweepTarget() <= target);

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (cached() > static_cast<int64_t>(policy.sweepTarget())
               && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds{5});
        }
        CHECK(cached() <= static_cast<int64_t>(policy.sweepTarget()));
        CHECK(GDSFItemRepo::size() < static_cast<size_t>(kEntries));

        resetAllTestRepos();
    }
}

TEST_CASE("GDSF - the sweeps' margin follows what the cap must take in",
          "[gdsf][budget][margin]")
{
    using jcailloux::relais::cache::detail::sweepTarget;
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;

    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    RestoreTestBudget restore;
    // The margin a section leaves stays until a reset.
    struct ResetAfter {
        ~ResetAfter() { TestInternals::resetGDSF(); }
    } reset_after;

    constexpr size_t kBudget = size_t{64} << 20;  // 1/64: 1 MiB
    constexpr uint64_t kMiB = uint64_t{1} << 20;
    constexpr uint64_t kAsk = uint64_t{64} << 10;  // per 10 ms: 6.4 MiB/s
    auto near = [](uint64_t a, uint64_t b) { return (a > b ? a - b : b - a) <= 64; };
    // Bytes held in transit, as a sweep's evictions until the epoch frees
    // them.
    struct InTransit {
        int64_t bytes;
        explicit InTransit(uint64_t b) : bytes(static_cast<int64_t>(b)) {
            L1Ledger::add(bytes);
            L1Ledger::addTransit(bytes);
        }
        ~InTransit() {
            L1Ledger::addTransit(-bytes);
            L1Ledger::add(-bytes);
        }
    };

    policy.configure({.max_memory = kBudget, .headroom = 0.0f});
    TestInternals::resetGDSF();
    // The budget, less what the reset's measure found waiting to be freed.
    REQUIRE(policy.sweepTarget() > kBudget - kMiB);

    // Measures far ahead of the maintenance thread's own, then long after:
    // the margin comes down to what waits to be freed now (what this process
    // holds in transit), the rates to 0. Returns what waits so. Under the
    // sweep exclusion.
    auto settle = [&](Clock::time_point& t) {
        t = Clock::now() + 1h;
        TestInternals::measureAt(t);
        t += 10h;
        TestInternals::measureAt(t);
        return policy.cappedBytes() - TestInternals::budgetCacheBytes();
    };

    SECTION("[margin] up at once to the stores' demand and the evictions not freed yet, down by half a second") {
        TestInternals::HoldSweepExclusion hold;
        Clock::time_point t;
        const uint64_t p0 = settle(t);
        REQUIRE(p0 < kMiB);
        REQUIRE(TestInternals::sweepMargin() == p0);
        REQUIRE(policy.sweepTarget() == kBudget - p0);
        // Far below the target, nothing coming: the next decision in 100 ms.
        REQUIRE(TestInternals::budgetCacheBytes() < kBudget / 2);
        TestInternals::setSweepSeconds(0.0);

        // A store asks for room and the cache grows no larger, as a write
        // that replaces a copy: 6.4 MiB/s, 640 KiB over the 100 ms to the
        // next decision.
        REQUIRE(policy.takeRoom(kAsk));
        TestInternals::measureAt(t += 10ms);
        const uint64_t coming = kAsk * 10;
        CHECK(near(TestInternals::sweepMargin(), p0 + coming));
        CHECK(policy.sweepTarget() == kBudget - TestInternals::sweepMargin());

        // What a share in between reads counts at the next measure.
        REQUIRE(policy.takeRoom(kAsk));
        policy.refreshCacheBytes();
        TestInternals::measureAt(t += 10ms);
        CHECK(near(TestInternals::sweepMargin(), p0 + coming));

        // A sweep takes 50 ms: what comes in waits for it too, 150 ms.
        TestInternals::setSweepSeconds(0.05);
        REQUIRE(policy.takeRoom(kAsk));
        TestInternals::measureAt(t += 10ms);
        CHECK(near(TestInternals::sweepMargin(), p0 + kAsk * 15));
        // No longer than 1/64 of the target takes to come in.
        TestInternals::setSweepSeconds(10.0);
        const uint64_t sixty_fourth = policy.sweepTarget() / 64;
        REQUIRE(policy.takeRoom(kAsk));
        TestInternals::measureAt(t += 10ms);
        CHECK(near(TestInternals::sweepMargin(), p0 + sixty_fourth));
        TestInternals::setSweepSeconds(0.0);

        // A sweep's evictions, which the epoch has not freed: the margin
        // rises to them at once. No store since: nothing comes.
        {
            InTransit evicted(2 * kMiB);
            TestInternals::measureAt(t += 10ms);
            CHECK(TestInternals::sweepMargin() == p0 + 2 * kMiB);
            CHECK(policy.sweepTarget() == kBudget - p0 - 2 * kMiB);
        }
        // Freed: down by half the excess per second.
        TestInternals::measureAt(t += 1s);
        CHECK(TestInternals::sweepMargin() == p0 + kMiB);
        TestInternals::measureAt(t += 1s);
        CHECK(TestInternals::sweepMargin() == p0 + kMiB / 2);
        CHECK(policy.sweepTarget() == kBudget - p0 - kMiB / 2);
    }

    SECTION("[margin] never below the headroom; a reset starts it over from it") {
        policy.configure({.max_memory = kBudget, .headroom = 0.25f});
        {
            TestInternals::HoldSweepExclusion hold;
            Clock::time_point t;
            REQUIRE(settle(t) < kMiB);
            CHECK(policy.sweepTarget() == sweepTarget(kBudget, 0.25f));
            InTransit evicted(kBudget / 2 - kMiB);  // past the 16 MiB headroom
            TestInternals::measureAt(t += 10ms);
            CHECK(TestInternals::sweepMargin() > kBudget / 4);
            CHECK(policy.sweepTarget() == kBudget - TestInternals::sweepMargin());
        }
        TestInternals::resetGDSF();
        CHECK(policy.sweepTarget() == sweepTarget(kBudget, 0.25f));
    }

    SECTION("[margin] half the budget at most; a new configuration keeps it") {
        Clock::time_point t;
        {
            TestInternals::HoldSweepExclusion hold;
            REQUIRE(settle(t) < kMiB);
        }
        InTransit evicted(kBudget);
        {
            TestInternals::HoldSweepExclusion hold;
            TestInternals::measureAt(t += 10ms);
            CHECK(TestInternals::sweepMargin() >= kBudget);
            CHECK(policy.sweepTarget() == kBudget / 2);
        }
        // What the cap must take in has not changed.
        policy.configure({.max_memory = kBudget, .headroom = 0.0f});
        CHECK(policy.sweepTarget() == kBudget / 2);
    }

    SECTION("[margin] held while a test holds the decisions") {
        Clock::time_point t;
        uint64_t held_margin;
        {
            TestInternals::HoldSweepExclusion hold;
            REQUIRE(settle(t) < kMiB);
            held_margin = TestInternals::sweepMargin();
        }
        TestInternals::PauseController pause;
        TestInternals::HoldSweepExclusion hold;
        InTransit evicted(2 * kMiB);
        TestInternals::measureAt(t += 10ms);
        CHECK(TestInternals::sweepMargin() == held_margin);
        CHECK(policy.sweepTarget() == kBudget - held_margin);
    }

    SECTION("[margin] the decisions come as often as the stores ask for room") {
        // Far below the target, and nothing comes into the cache: a decision
        // every 100 ms. Stores that ask for room and give it back, as copies
        // refused for their score, at gigabytes per second: one every 1 ms.
        const uint32_t before = TestInternals::decisionCount();
        const auto until = Clock::now() + 200ms;
        while (Clock::now() < until) {
            if (policy.takeRoom(kAsk)) policy.giveBackRoom(kAsk);
        }
        CHECK(TestInternals::decisionCount() - before > 40);
    }
}

TEST_CASE("GDSF - at the cap, stores are refused, whatever their score",
          "[gdsf][budget][cap]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;
    constexpr uint32_t kAccess = GDSFScoreData::kCountScale;

    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    RestoreTestBudget restore;
    const size_t room = capItemRoom();

    SECTION("[cap] the stores take no more than the room shared out, the sweeps held back") {
        // Room for 16 items. No share is given out again while the sweeps
        // are held back: every store comes out of this one. Four writers,
        // one repository each (one cap for all): no two write the same
        // bucket, where parlay's seqlock reads would show under TSan.
        policy.refreshCacheBytes();
        policy.configure({.max_memory = policy.cappedBytes() + 16 * room, .headroom = 0.0f});
        constexpr int kThreads = 4;
        constexpr int kWrites = 100;
        std::array<int, kThreads> kept{};
        std::array<int, kThreads> served{};
        auto writeAll = [&]<typename Repo>(int t) {
            return std::thread([t, &kept, &served] {
                for (int i = 0; i < kWrites; ++i) {
                    const int64_t id = 10000 + t * kWrites + i;
                    const auto outcome = TestInternals::storeAsWrite<Repo>(id, capItem(id));
                    kept[t] += outcome.kept;
                    served[t] += outcome.served;
                }
            });
        };
        {
            TestInternals::HoldSweepExclusion hold;
            std::array writers{writeAll.template operator()<GDSFItemRepo>(0),
                               writeAll.template operator()<GDSFItemRepo2>(1),
                               writeAll.template operator()<GDSFPressureRepo>(2),
                               writeAll.template operator()<GDSFCoordRepo1>(3)};
            for (auto& w : writers) w.join();
        }
        int kept_all = 0;
        for (int t = 0; t < kThreads; ++t) {
            kept_all += kept[t];
            CHECK(served[t] == kWrites);  // refused or not, the write serves its row
        }
        CHECK(kept_all >= 1);
        CHECK(static_cast<size_t>(kept_all) * room <= 16 * room);
        CHECK(GDSFItemRepo::size() + GDSFItemRepo2::size() + GDSFPressureRepo::size()
              + GDSFCoordRepo1::size() == static_cast<size_t>(kept_all));
    }

    SECTION("[cap] a refused write evicts the copy it replaces, and leaves a ghost with its count, or nothing") {
        TestInternals::PauseController pause;
        constexpr int64_t kResident = 1, kFresh = 2;
        REQUIRE(TestInternals::storeAsWrite<GDSFItemRepo>(kResident, capItem(kResident)).kept);
        REQUIRE(entryCount<GDSFItemRepo>(kResident) == kAccess);

        policy.configure({.max_memory = 1});  // no room for anything
        auto outcome = TestInternals::storeAsWrite<GDSFItemRepo>(kResident, capItem(kResident));
        CHECK_FALSE(outcome.kept);
        CHECK(outcome.served);
        auto ghost = TestInternals::getGhostData<GDSFItemRepo>(kResident);
        REQUIRE(ghost.has_value());
        CHECK(ghost->access_count == kAccess - 1);  // a write's copy's count
        CHECK(GDSFItemRepo::size() == 0);

        // Over its ghost: the ghost, less a write's penalty, in its block:
        // the table holds the same ghost.
        auto& map = TestInternals::entityMapOf<GDSFItemRepo>();
        const uintptr_t held_ghost = map.find(kResident).tagged.bits;
        REQUIRE_FALSE(TestInternals::storeAsWrite<GDSFItemRepo>(kResident, capItem(kResident)).kept);
        ghost = TestInternals::getGhostData<GDSFItemRepo>(kResident);
        REQUIRE(ghost.has_value());
        CHECK(ghost->access_count == kAccess - 2);
        CHECK(map.find(kResident).tagged.bits == held_ghost);

        // A key the L1 holds nothing of: nothing (a ghost counts reads).
        const long keys = TestInternals::totalEntityCacheEntries<GDSFItemRepo>();
        outcome = TestInternals::storeAsWrite<GDSFItemRepo>(kFresh, capItem(kFresh));
        CHECK_FALSE(outcome.kept);
        CHECK(outcome.served);
        CHECK_FALSE(TestInternals::getGhostData<GDSFItemRepo>(kFresh).has_value());
        CHECK(TestInternals::totalEntityCacheEntries<GDSFItemRepo>() == keys);
    }

    SECTION("[cap] an update refused frees its copy at once, and the copy it evicts leaves the cache in transit") {
        TestInternals::PauseController pause;
        constexpr int64_t kResident = 4, kFresh = 5;
        REQUIRE(TestInternals::storeAsWrite<GDSFItemRepo>(kResident, capItem(kResident)).kept);
        const size_t entry = room - TestInternals::EntityMap<GDSFItemRepo>::slotBytes(kResident);
        policy.configure({.max_memory = 1});
        // A reader holds the epoch: nothing retired meanwhile is freed.
        auto reader = epoch::EpochGuard::acquire();
        const auto before = L1Ledger::read();
        CHECK_FALSE(TestInternals::storeUnviewed<GDSFItemRepo>(kResident, capItem(kResident)));
        CHECK_FALSE(TestInternals::storeUnviewed<GDSFItemRepo>(kFresh, capItem(kFresh)));
        const auto after = L1Ledger::read();
        // Held as before: the refused copies freed, the evicted one moved
        // from the cache to transit (the ghost it leaves aside: its block).
        using Map = TestInternals::EntityMap<GDSFItemRepo>;
        CHECK(after.held - before.held < static_cast<int64_t>(entry / 2 + Map::ghostBlockBytes()));
        CHECK(after.transit - before.transit >= static_cast<int64_t>(entry));
        CHECK(after.transit - before.transit < static_cast<int64_t>(entry + entry / 2));
        CHECK(TestInternals::isGhostEntry<GDSFItemRepo>(kResident));
        CHECK(TestInternals::totalEntityCacheEntries<GDSFItemRepo>() == 1);  // nothing of kFresh
    }

    SECTION("[cap] the values served without being cached take no room from the stores") {
        TestInternals::PauseController pause;
        // Room for 256 items, shared out twice: an equal part holds one.
        policy.refreshCacheBytes();
        policy.configure({.max_memory = policy.cappedBytes() + 256 * room, .headroom = 0.0f});
        policy.refreshCacheBytes();
        REQUIRE(TestInternals::evenShare() >= room);
        const uint64_t held = policy.heldBytes(), capped = policy.cappedBytes();
        {
            // A reader holds the epoch: the values served stay held, more of
            // them than the room.
            auto reader = epoch::EpochGuard::acquire();
            for (int64_t i = 0; i < 400; ++i) TestInternals::serveUncached<GDSFItemRepo>(capItem(i));
            policy.refreshCacheBytes();
            CHECK(policy.heldBytes() >= held + 300 * room);
            CHECK(policy.cappedBytes() < capped + room);
            CHECK(TestInternals::storeAsWrite<GDSFItemRepo>(1, capItem(1)).kept);
        }
    }

    SECTION("[cap] a refused copy is held in transit until freed, not cached") {
        TestInternals::PauseController pause;
        policy.configure({.max_memory = 1});
        // A reader holds the epoch: nothing retired meanwhile is freed.
        auto reader = epoch::EpochGuard::acquire();
        const auto before = L1Ledger::read();
        REQUIRE_FALSE(TestInternals::storeAsWrite<GDSFItemRepo>(3, capItem(3)).kept);
        const auto after = L1Ledger::read();
        // The entry's bytes, without its key's part of the table.
        const size_t entry = room - TestInternals::EntityMap<GDSFItemRepo>::slotBytes(3);
        CHECK(after.transit - before.transit >= static_cast<int64_t>(entry));
        CHECK(after.cached() - before.cached() < static_cast<int64_t>(room / 2));
    }

    resetAllTestRepos();
}

TEST_CASE("GDSF - above the sweeps' target, a write keeps its copy only if its score reaches the threshold",
          "[gdsf][budget][cap][merge]")
{
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;
    constexpr uint32_t kAccess = GDSFScoreData::kCountScale;

    auto& policy = GDSFPolicy::instance();
    // The threshold set here stays: no sweep for the budget.
    TestInternals::PauseController pause;
    resetAllTestRepos();
    RestoreTestBudget restore;
    TestInternals::seedAvgConstructionTime<GDSFItemRepo>(10.0f);

    constexpr int64_t kHot = 1, kCold = 2;
    TestInternals::putInCache<GDSFItemRepo>(kHot, capItem(kHot));
    TestInternals::putInCache<GDSFItemRepo>(kCold, capItem(kCold));
    for (int i = 0; i < 20; ++i) REQUIRE(sync(GDSFItemRepo::find(kHot)));  // hits, in the L1
    REQUIRE(entryCount<GDSFItemRepo>(kHot) == 21 * kAccess);
    REQUIRE(entryCount<GDSFItemRepo>(kCold) == kAccess);

    // The threshold at the cold copy's score: its write scores less (its
    // count less a write's, a period of decay), the hot one's far more.
    const auto cold_score = TestInternals::getEntityGDSFScore<GDSFItemRepo>(kCold);
    REQUIRE(cold_score.has_value());
    TestInternals::setThreshold(*cold_score);

    // The cache above the target (a quarter below what it caches), well
    // under the cap: room for the stores.
    const auto cached = static_cast<size_t>(L1Ledger::read().cached());
    policy.configure({.max_memory = cached * 3 / 2, .headroom = 0.5f});
    REQUIRE(policy.isAboveTarget());

    SECTION("[cap] a copy scored under the threshold is refused: a ghost keeps its count, its room is given back") {
        const uint64_t share = TestInternals::shareLeft();
        const auto outcome = TestInternals::storeAsWrite<GDSFItemRepo>(kCold, capItem(kCold));
        CHECK_FALSE(outcome.kept);
        CHECK(outcome.served);
        auto ghost = TestInternals::getGhostData<GDSFItemRepo>(kCold);
        REQUIRE(ghost.has_value());
        CHECK(ghost->access_count == kAccess - 1);
        CHECK(TestInternals::shareLeft() == share);
    }

    SECTION("[cap] a copy scored above it is kept, with its count") {
        CHECK(TestInternals::storeAsWrite<GDSFItemRepo>(kHot, capItem(kHot)).kept);
        CHECK(entryCount<GDSFItemRepo>(kHot) == 21 * kAccess - 1);
    }

    SECTION("[cap] under the target, a write keeps its copy whatever its score") {
        policy.configure({.max_memory = kTestMaxMemory});
        REQUIRE_FALSE(policy.isAboveTarget());
        CHECK(TestInternals::storeAsWrite<GDSFItemRepo>(kCold, capItem(kCold)).kept);
        CHECK(entryCount<GDSFItemRepo>(kCold) == kAccess - 1);
    }

    resetAllTestRepos();
}

TEST_CASE("GDSF - a thread whose share is used up asks for another once, and wakes the maintenance thread once",
          "[gdsf][budget][cap]")
{
    auto& policy = GDSFPolicy::instance();
    // The decisions share nothing out: the shares stay as configure() left them.
    TestInternals::PauseController pause;
    resetAllTestRepos();
    RestoreTestBudget restore;

    // A store kept first: the share given next counts from a new total.
    REQUIRE(TestInternals::storeAsWrite<GDSFItemRepo>(1, capItem(1)).kept);
    policy.configure({.max_memory = 1});  // no room for anything
    // The maintenance thread woken, then held at the exclusion: it rests
    // again only once past it, and the flag is the test's until then.
    TestInternals::HoldSweepExclusion hold;
    policy.decideNow();
    while (!TestInternals::controllerAwake()) std::this_thread::yield();

    // Resting: the first refusal wakes it.
    const uint32_t asked = TestInternals::sharesAsked();
    TestInternals::lowerAwakeFlag();
    REQUIRE_FALSE(TestInternals::storeAsWrite<GDSFItemRepo>(2, capItem(2)).kept);
    CHECK(TestInternals::sharesAsked() == asked + 1);

    // Awake from then on: the threads refused next wake nothing.
    std::vector<std::thread> others;
    for (int64_t t = 0; t < 7; ++t) {
        others.emplace_back([t] {
            (void)TestInternals::storeAsWrite<GDSFItemRepo>(10 + t, capItem(10 + t));
        });
    }
    for (auto& o : others) o.join();
    CHECK(TestInternals::sharesAsked() == asked + 1);

    // Resting again, but this thread asked under this share already.
    TestInternals::lowerAwakeFlag();
    REQUIRE_FALSE(TestInternals::storeAsWrite<GDSFItemRepo>(3, capItem(3)).kept);
    CHECK(TestInternals::sharesAsked() == asked + 1);
}

TEST_CASE("GDSF - a thread whose share is used up gets another soon, though the maintenance thread rests",
          "[gdsf][budget][cap]")
{
    using namespace std::chrono_literals;
    using L1Ledger = jcailloux::relais::cache::detail::L1Ledger;

    auto& policy = GDSFPolicy::instance();
    resetAllTestRepos();
    RestoreTestBudget restore;
    const size_t room = capItemRoom();

    // Far enough under the target that the maintenance thread decides every
    // 100 ms, nothing coming in: room for 512 items.
    const auto cached = static_cast<size_t>(L1Ledger::read().cached());
    const size_t budget = std::max(cached + 512 * room, cached * 5 / 4);
    policy.configure({.max_memory = budget, .headroom = 0.0f});
    std::this_thread::sleep_for(250ms);  // two decisions: it rests
    // Resting, its flag lowered: a thread whose share is used up wakes it
    // (it works for microseconds per decision).
    bool rests = false;
    for (int i = 0; i < 50 && !rests; ++i) {
        rests = !TestInternals::controllerAwake();
        if (!rests) std::this_thread::sleep_for(1ms);
    }
    CHECK(rests);

    // A thread stores until refused twice (its first refusal takes from the
    // reserve), then waits for a new share.
    std::chrono::steady_clock::duration waited{};
    bool got = false;
    std::thread writer([&] {
        int refusals = 0;
        for (int64_t id = 1; refusals < 2 && id < 100000; ++id) {
            if (!TestInternals::storeAsWrite<GDSFItemRepo>(id, capItem(id)).kept) ++refusals;
        }
        const auto refused_at = std::chrono::steady_clock::now();
        while (TestInternals::shareLeft() == 0 && std::chrono::steady_clock::now() - refused_at < 1s)
            std::this_thread::sleep_for(100us);
        got = TestInternals::shareLeft() > 0;
        waited = std::chrono::steady_clock::now() - refused_at;
    });
    writer.join();
    CHECK(got);
    CHECK(waited < 50ms);  // woken: not at its next decision

    resetAllTestRepos();
}

TEST_CASE("GDSF - the room is shared out between the threads by what each asked for",
          "[gdsf][budget][cap]")
{
    auto& policy = GDSFPolicy::instance();
    TestInternals::PauseController pause;  // the shares here are the test's
    resetAllTestRepos();
    RestoreTestBudget restore;
    policy.refreshCacheBytes();
    const size_t budget = policy.cappedBytes() + (size_t{64} << 20);
    policy.configure({.max_memory = budget, .headroom = 0.0f});

    // Two threads, one asking for ten times what the other asks for.
    std::latch started{3}, shared{1}, asked{3}, reshared{1};
    std::atomic<uint64_t> left_a{0}, left_b{0};
    auto worker = [&](int kib, std::atomic<uint64_t>& left) {
        return std::thread([&, kib] {
            (void)TestInternals::shareLeft();  // a line before the first share
            started.count_down();
            shared.wait();
            for (int i = 0; i < kib; ++i) (void)policy.takeRoom(1024);
            asked.count_down();
            reshared.wait();
            left.store(TestInternals::shareLeft());
        });
    };
    std::thread a = worker(1000, left_a);
    std::thread b = worker(100, left_b);
    started.arrive_and_wait();
    policy.refreshCacheBytes();  // the first share sees both
    shared.count_down();
    asked.arrive_and_wait();
    policy.refreshCacheBytes();  // the second weighs what each asked for since
    const uint64_t room = budget - policy.cappedBytes();
    const uint64_t even = TestInternals::evenShare();
    const uint64_t main_left = TestInternals::shareLeft();
    reshared.count_down();
    a.join();
    b.join();

    // The thread that asked for nothing since has the equal part alone.
    CHECK(main_left == even);
    REQUIRE(left_a.load() > even);
    REQUIRE(left_b.load() > even);
    CHECK(left_a.load() - even > 5 * (left_b.load() - even));
    // The shares and the reserve add up to the room at most.
    CHECK(left_a.load() + left_b.load() + main_left + TestInternals::shareReserve() <= room);
}

TEST_CASE("GDSF - a thread's first refusal takes an equal part from the reserve",
          "[gdsf][budget][cap]")
{
    auto& policy = GDSFPolicy::instance();
    TestInternals::PauseController pause;  // the shares here are the test's
    resetAllTestRepos();
    RestoreTestBudget restore;
    const size_t room = capItemRoom();

    // Threads enough that an equal part of the room below holds no item:
    // each takes its line, and keeps it until the end.
    constexpr int kLines = 16;
    std::latch lined{kLines + 1}, done{1};
    std::vector<std::thread> liners;
    for (int i = 0; i < kLines; ++i) {
        liners.emplace_back([&] {
            (void)TestInternals::shareLeft();
            lined.count_down();
            done.wait();
        });
    }
    lined.arrive_and_wait();
    struct Release {
        std::latch& done;
        std::vector<std::thread>& liners;
        ~Release() {
            done.count_down();
            for (auto& l : liners) l.join();
        }
    } release{done, liners};

    // Room for 8 items: one in the reserve, the rest in parts too small for
    // one. Shared out twice: none asked for anything since the first.
    policy.refreshCacheBytes();
    policy.configure({.max_memory = policy.cappedBytes() + 8 * room, .headroom = 0.0f});
    policy.refreshCacheBytes();
    REQUIRE(TestInternals::evenShare() < room);
    const uint64_t reserve = TestInternals::shareReserve();
    REQUIRE(reserve >= room);

    // A thread as one the share did not see: its part, if any, holds no item.
    std::array<bool, 2> kept{};
    std::thread fresh([&kept] {
        kept[0] = TestInternals::storeAsWrite<GDSFItemRepo>(1, capItem(1)).kept;
        kept[1] = TestInternals::storeAsWrite<GDSFItemRepo>(2, capItem(2)).kept;
    });
    fresh.join();
    CHECK(kept[0]);        // from the reserve
    CHECK_FALSE(kept[1]);  // once per thread: the second asks, and waits for a share
    CHECK(TestInternals::shareReserve() == reserve - room);
}


// #############################################################################
//
//  20. Entry bytes — what one L1 entry holds
//
// #############################################################################

namespace {

using jcailloux::relais::detail::AllocatorProbe;
using jcailloux::relais::detail::BlockSizes;
using jcailloux::relais::detail::blockBytes;
using jcailloux::relais::detail::heapBytes;
using TestOrderEntity = ::entity::generated::TestOrderEntity;
using TestArrayRwEntity = ::entity::generated::TestArrayRwEntity;
using TestSharedNoteEntity = ::entity::generated::TestSharedNoteEntity;
using ItemPage = jcailloux::relais::list::ListWrapper<TestItemEntity>;

// 40 characters: past libstdc++'s 15-character inline buffer, so on the heap
// with capacity 40, in one block of 41 bytes (the terminator included).
const std::string kLong(40, 'x');
constexpr size_t kLongBytes = 41;

relais_test::TestAddress makeAddress() {
    relais_test::TestAddress a;
    a.street = kLong;                  // 41
    a.city = "Paris";                  // inline: 0
    a.zip_code = "75001";              // inline: 0
    a.geo.metadata.source = kLong;     // 41, two structs down
    return a;
}
constexpr size_t kAddressBytes = 2 * kLongBytes;

/// A struct glaze sees through an explicit glz::meta object.
struct MetaListed { std::string label; int32_t rank = 0; std::vector<std::string> notes; };

/// A callable whose members say what it holds, as a WeighedFunction keeps one.
struct HoldsHeap {
    std::string name;
    std::vector<int64_t> ids;
    bool operator()(int64_t id) const { return std::ranges::find(ids, id) != ids.end(); }
};

/// An entity whose mapping is written by hand, without heapBytes: its
/// members are counted through glaze's reflection of the struct.
struct Note { int64_t id = 0; std::string text; std::vector<std::string> tags; };
struct NoteMapping {
    static constexpr bool read_only = true;
    struct TraitsType { enum class Field : uint8_t {}; };
    template<typename E> static auto key(const E& e) noexcept { return e.id; }
    template<typename E>
    static std::optional<E> fromRow(const jcailloux::relais::io::PgResult::Row&) { return std::nullopt; }
    template<typename E>
    static jcailloux::relais::io::PgParams toInsertParams(const E&) { return {}; }
    template<typename T>
    static constexpr auto glaze_value = glz::object("id", &T::id, "text", &T::text, "tags", &T::tags);
};
using NoteEntity = jcailloux::relais::Entity<Note, NoteMapping>;

template<typename Mapping, typename Struct>
concept MappingCountsHeap = requires(const Struct& s) { Mapping::heapBytes(s); };

/// While alive, the calling thread weighs each block at the bytes it requests:
/// the blocks each rule names, and their sizes, against a count by hand.
class WeighRequests {
public:
    WeighRequests() { BlockSizes::setTestSizes(&sizes()); }
    ~WeighRequests() { BlockSizes::setTestSizes(nullptr); }
    WeighRequests(const WeighRequests&) = delete;
    WeighRequests& operator=(const WeighRequests&) = delete;

private:
    static const BlockSizes& sizes() {
        // An allocator whose blocks cannot be read: each weighs its request.
        static const auto* blind = new BlockSizes(AllocatorProbe{nullptr, nullptr, nullptr, nullptr});
        return *blind;
    }
};

/// The room the recorded blocks take: each one's usable size, as the allocator
/// reports it, and the header in front of it, as the test knows it for this
/// allocator (each is under 128 KiB, glibc's lowest mmap threshold: all on the
/// heap).
size_t heldBy(const relais_test::RecordHeldBlocks& recorded) {
    size_t held = 0;
    for (const auto& b : recorded.blocks()) {
        held += malloc_usable_size(b.block) + relais_test::heapBlockHeader();
    }
    return held;
}

/// The room a copy of `v` holds, and what heapBytes counts for it: a copy
/// allocates exactly its final storage, at the copy's own capacities.
template<typename T>
std::pair<size_t, size_t> heldAndCounted(const T& v) {
    relais_test::RecordHeldBlocks recorded;
    T copy = v;
    recorded.stop();
    return {heldBy(recorded), heapBytes(copy)};
}

/// The same for the value `make` builds: unlike a copy, it keeps capacities
/// beyond the size.
template<typename Make>
std::pair<size_t, size_t> builtAndCounted(Make make) {
    relais_test::RecordHeldBlocks recorded;
    auto v = make();
    recorded.stop();
    return {heldBy(recorded), heapBytes(v)};
}

constexpr size_t roundUp(size_t n, size_t step) { return (n + step - 1) / step * step; }

/// An allocator for BlockSizes to read: each block keeps its request in front
/// of it, and whether a resize made it. Fresh turns the request of a block
/// allocated as is into the usable size reported, Shrunk that of a block
/// resized to it; a null Shrunk fails each resize. Live counts the blocks not
/// yet released.
template<size_t (*Fresh)(size_t), size_t (*Shrunk)(size_t) = Fresh>
struct FakeMalloc {
    struct Front { size_t request; bool resized; };
    static constexpr size_t kFront = 16;
    static_assert(sizeof(Front) <= kFront);
    static inline thread_local long live = 0;

    static void* make(size_t n, bool resized) {
        auto* p = static_cast<char*>(std::malloc(kFront + n));
        const Front front{n, resized};
        std::memcpy(p, &front, sizeof front);
        ++live;
        return p + kFront;
    }
    static void* allocate(size_t n) { return make(n, false); }
    static void* resize(void* p, size_t n) {
        if constexpr (Shrunk == nullptr) {
            return nullptr;
        } else {
            release(p);
            return make(n, true);
        }
    }
    static void release(void* p) {
        --live;
        std::free(static_cast<char*>(p) - kFront);
    }
    static size_t usable(const void* p) {
        Front front;
        std::memcpy(&front, static_cast<const char*>(p) - kFront, sizeof front);
        if constexpr (Shrunk == nullptr) return Fresh(front.request);
        else return front.resized ? Shrunk(front.request) : Fresh(front.request);
    }
    static constexpr AllocatorProbe kProbe{&allocate, &resize, &release, &usable};

    /// The table BlockSizes reads from this allocator, every block it took
    /// given back.
    static std::unique_ptr<BlockSizes> read(const AllocatorProbe& probe = kProbe) {
        const long before = live;
        auto sizes = std::make_unique<BlockSizes>(probe);
        CHECK(live == before);
        return sizes;
    }
};

/// Classes of 16 bytes, metadata out of the block (jemalloc's small classes).
size_t classesOf16(size_t n) { return roundUp(n, 16); }
/// Classes of 12 bytes: some 8-byte slices hold two of them.
size_t classesOf12(size_t n) { return roundUp(n, 12); }
/// The request itself, as a sanitizer reports it.
size_t requestedSize(size_t n) { return n; }
/// Classes of 16, with every fourth block of a request served 16 bytes larger,
/// as glibc serves one from a free block it does not split.
size_t oneLarger(size_t n) {
    static thread_local size_t served = 0;
    return roundUp(n, 16) + (served++ % 4 == 0 ? 16 : 0);
}
/// Classes of 16, each block served from the next class, as glibc serves a
/// request when no block of its class is free.
size_t classUp(size_t n) { return roundUp(n, 16) + 16; }
/// The large block BlockSizes shrinks, kept whole.
size_t keptWhole(size_t) { return BlockSizes::kShrunkFrom; }
/// glibc's: a chunk of max(32, ⌈n + 8⌉₁₆) bytes less its size word; from
/// 128 KiB, a block mapped on its own, of whole pages less two words.
size_t glibcLike(size_t n) {
    if (n >= 128 * 1024) return roundUp(n + 16, 4096) - 16;
    return std::max<size_t>(32, roundUp(n + 8, 16)) - 8;
}
/// glibc's, with every fourth block of a request served from a free chunk
/// 16 bytes larger, whole, as glibc serves one when the rest would be too
/// small to split.
size_t glibcServedWhole(size_t n) {
    static thread_local size_t served = 0;
    return glibcLike(n) + (served++ % 4 == 0 ? 16 : 0);
}

/// What BlockSizes reads from glibc while it serves a request of 1 to 24 bytes
/// from a chunk of 48, whole (FreeChunksOfTheNextClass<32>).
struct NextClassReading {
    bool took = false;          // every free chunk of 32 and 48 bytes taken
    size_t served_one = 0;      // the usable size a request of 1 then gets
    bool size_word = false;
    size_t granularity = 0;
    size_t mismatches = 0;      // requests the table weighs off glibc's classes
    size_t first = 0;           // the first of them
    size_t most_one = 0;        // the most room it weighs a request of 1 at
};

/// Builds that state, then reads the classes, in a child process.
std::optional<NextClassReading> readInNextClassState() {
    return relais_test::inChildProcess<NextClassReading>([] {
        NextClassReading r;
        relais_test::FreeChunksOfTheNextClass<32> state;
        r.took = state.took();
        void* one = std::malloc(1);
        r.served_one = malloc_usable_size(one);
        std::free(one);
        auto sizes = std::make_unique<BlockSizes>(jcailloux::relais::detail::kMallocProbe);
        r.size_word = sizes->hasSizeWord();
        r.granularity = sizes->granularity();
        for (size_t n = 1; n <= BlockSizes::kTableLimit; ++n) {
            // glibc's chunk: max(32, ⌈n + 8⌉₁₆) bytes, its size word included.
            if (sizes->bytes(n) != std::max<size_t>(32, roundUp(n + 8, 16)) && r.mismatches++ == 0) {
                r.first = n;
            }
        }
        r.most_one = sizes->mostBytes(1);
        return r;
    });
}

/// Every request up to the table's limit weighs what `expected` says, as
/// `weigh` weighs it.
template<typename Weigh, typename Expected>
void checkWeights(Weigh weigh, Expected expected) {
    size_t mismatches = 0, first = 0;
    for (size_t n = 1; n <= BlockSizes::kTableLimit; ++n) {
        if (weigh(n) != expected(n) && mismatches++ == 0) first = n;
    }
    size_t weighed = first ? weigh(first) : 0;
    size_t wanted = first ? expected(first) : 0;
    CAPTURE(first, weighed, wanted);
    CHECK(mismatches == 0);
}

/// The same for the table: each request at its class.
template<typename Expected>
void checkTable(const BlockSizes& sizes, Expected expected) {
    checkWeights([&](size_t n) { return sizes.bytes(n); }, expected);
}

/// The same for a block out of reach: each request at the most room it may take.
template<typename Expected>
void checkMost(const BlockSizes& sizes, Expected expected) {
    checkWeights([&](size_t n) { return sizes.mostBytes(n); }, expected);
}

thread_local std::string tl_logged;
void captureLog(jcailloux::relais::log::Level, const char* msg, size_t len) {
    tl_logged.assign(msg, len);
}

using jcailloux::relais::BlockWeigher;

/// A container of another library: one block it allocates with new[], and a
/// label. relais has no rule for it: its HeapBytes says what it holds.
class Buffer {
public:
    Buffer() = default;
    explicit Buffer(size_t capacity, std::string label = {})
        : data_(new char[capacity]), capacity_(capacity), label_(std::move(label)) {}
    Buffer(const Buffer& o) : Buffer(o.capacity_, o.label_) {}
    Buffer& operator=(const Buffer&) = delete;
    ~Buffer() { delete[] data_; }

    [[nodiscard]] const char* data() const noexcept { return data_; }
    [[nodiscard]] size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] const std::string& label() const noexcept { return label_; }

private:
    char* data_ = nullptr;
    size_t capacity_ = 0;
    std::string label_;
};

/// A struct glaze weighs member by member, down to the Buffer's HeapBytes.
struct Shelf {
    std::string name;
    Buffer buffer;
};

/// A type whose block is out of reach: its library keeps the address to
/// itself. Its HeapBytes weighs the block at the most room it may take.
constexpr size_t kSealedBytes = 100;
class Sealed {
public:
    Sealed() : bytes_(std::make_unique<std::array<char, kSealedBytes>>()) {}
    Sealed(const Sealed&) : Sealed() {}
    Sealed& operator=(const Sealed&) = delete;

private:
    std::unique_ptr<std::array<char, kSealedBytes>> bytes_;
};

/// Shapes held through their base: relais refuses a std::unique_ptr to a
/// polymorphic type, whose object may be larger than the type pointed to.
/// Each shape knows its own block.
struct Shape {
    virtual ~Shape() = default;
    [[nodiscard]] virtual size_t heldBytes(BlockWeigher& w) const = 0;
};
struct Circle final : Shape {
    std::string name;
    explicit Circle(std::string n) : name(std::move(n)) {}
    // `new Circle` made the block: `this` is its start.
    [[nodiscard]] size_t heldBytes(BlockWeigher& w) const override {
        return w.block(this, sizeof(Circle)) + w(name);
    }
};

/// A struct glaze could weigh: its HeapBytes adds 1000 bytes that reflection
/// could not give, so the count shows which of the two weighed it.
struct Labelled { std::string text; };
constexpr size_t kLabelledExtra = 1000;

/// An entity whose struct has a HeapBytes: it is consulted before the
/// mapping's heapBytes, which says 7 here.
struct Memo { int64_t id = 0; std::string text; };
struct MemoMapping {
    static constexpr bool read_only = true;
    struct TraitsType { enum class Field : uint8_t {}; };
    template<typename E> static auto key(const E& e) noexcept { return e.id; }
    template<typename E>
    static std::optional<E> fromRow(const jcailloux::relais::io::PgResult::Row&) { return std::nullopt; }
    template<typename E>
    static jcailloux::relais::io::PgParams toInsertParams(const E&) { return {}; }
    template<typename T>
    static constexpr auto glaze_value = glz::object("id", &T::id, "text", &T::text);
    static size_t heapBytes(const Memo&) { return 7; }
};
using MemoEntity = jcailloux::relais::Entity<Memo, MemoMapping>;

/// An entity whose struct frees nothing, so owns nothing.
struct Tally { int64_t id = 0; int64_t count = 0; };
struct TallyMapping {
    static constexpr bool read_only = true;
    struct TraitsType { enum class Field : uint8_t {}; };
    template<typename E> static auto key(const E& e) noexcept { return e.id; }
    template<typename E>
    static std::optional<E> fromRow(const jcailloux::relais::io::PgResult::Row&) { return std::nullopt; }
    template<typename E>
    static jcailloux::relais::io::PgParams toInsertParams(const E&) { return {}; }
    template<typename T>
    static constexpr auto glaze_value = glz::object("id", &T::id, "count", &T::count);
};
using TallyEntity = jcailloux::relais::Entity<Tally, TallyMapping>;

/// A hasher that holds state: relais refuses the hash containers that use it.
struct SeededHash {
    uint64_t seed = 0;
    size_t operator()(int64_t k) const { return std::hash<int64_t>{}(k) ^ seed; }
};

/// A deleter other than the default one: relais refuses the pointers that use it.
struct FreeDeleter {
    void operator()(int* p) const { std::free(p); }
};

/// Another library's type, without a default constructor.
class Ticket {
public:
    explicit Ticket(std::string code) : code_(std::move(code)) {}
    [[nodiscard]] const std::string& code() const noexcept { return code_; }

private:
    std::string code_;
};

/// glaze counts an aggregate's members by initializing it from the front:
/// the Ticket, after the first member, stops the count at 0.
struct TicketHolder { std::string name; Ticket ticket; };
/// The same members, listed in a glz::meta: glaze counts nothing.
struct ListedTicketHolder { std::string name; Ticket ticket; };
/// The Ticket first: each count initializes it, and the rest by default.
struct TicketFirst { Ticket ticket; std::string name; };
/// No member, though its destructor does something: nothing held.
struct NoMembers { ~NoMembers() {} };

}  // namespace

template<>
struct glz::meta<MetaListed> {
    using T = MetaListed;
    static constexpr auto value = glz::object("label", &T::label, "rank", &T::rank, "notes", &T::notes);
};

template<>
struct glz::meta<ListedTicketHolder> {
    using T = ListedTicketHolder;
    static constexpr auto value = glz::object("name", &T::name, "ticket", &T::ticket);
};

template<>
struct jcailloux::relais::HeapBytes<Ticket> {
    size_t operator()(const Ticket& t, BlockWeigher& w) const { return w(t.code()); }
};

template<>
struct jcailloux::relais::HeapBytes<Buffer> {
    size_t operator()(const Buffer& b, BlockWeigher& w) const {
        return w.block(b.data(), b.capacity()) + w(b.label());
    }
};

template<>
struct jcailloux::relais::HeapBytes<Sealed> {
    size_t operator()(const Sealed&, BlockWeigher& w) const {
        return w.unread<kSealedBytes>();
    }
};

template<>
struct jcailloux::relais::HeapBytes<std::unique_ptr<Shape>> {
    size_t operator()(const std::unique_ptr<Shape>& shape, BlockWeigher& w) const {
        return shape ? shape->heldBytes(w) : 0;
    }
};

template<>
struct jcailloux::relais::HeapBytes<Labelled> {
    size_t operator()(const Labelled& l, BlockWeigher& w) const {
        return w(l.text) + kLabelledExtra;
    }
};

template<>
struct jcailloux::relais::HeapBytes<Memo> {
    size_t operator()(const Memo& m, BlockWeigher& w) const { return w(m.text); }
};

TEST_CASE("Entry bytes - heapBytes names every block a value owns, at its request",
          "[gdsf][entry-bytes]")
{
    WeighRequests requests;

    SECTION("[entry-bytes] strings: inline when short, one block of capacity + 1 on the heap") {
        REQUIRE(kLong.capacity() == 40);
        CHECK(heapBytes(std::string("short")) == 0);
        CHECK(heapBytes(kLong) == kLongBytes);
    }

    SECTION("[entry-bytes] optional: what the value holds, nothing when empty") {
        CHECK(heapBytes(std::optional<std::string>{}) == 0);
        CHECK(heapBytes(std::optional<std::string>{"short"}) == 0);
        CHECK(heapBytes(std::optional<std::string>{kLong}) == kLongBytes);
    }

    SECTION("[entry-bytes] text[]: the string array and each string's heap") {
        TestArrayRwEntity e;
        e.tag_ids = {1, 2, 3};             // one block of 3 × 8
        e.labels = {kLong, "ab"};          // one of 2 × sizeof(string), one of 41
        REQUIRE(e.tag_ids.capacity() == 3);
        REQUIRE(e.labels.capacity() == 2);

        size_t heap = 3 * sizeof(int64_t) + 2 * sizeof(std::string) + kLongBytes;
        CHECK(e.memoryUsage() == sizeof(TestArrayRwEntity) + heap);
    }

    SECTION("[entry-bytes] json_field members: nested structs, vector<string>") {
        TestOrderEntity o;
        o.label = kLong;                                   // 41
        o.metadata.str = std::string(20, '1');             // 21
        o.created_at = "2026-11-18";                       // inline: no block
        o.address = makeAddress();                         // two of 41
        o.history = {makeAddress()};                       // 1 × sizeof, two of 41
        o.quantities = {1, 2, 3};                          // 3 × 4
        o.tags = {kLong, "x"};                             // 2 × sizeof, 41
        REQUIRE(o.history.capacity() == 1);
        REQUIRE(o.quantities.capacity() == 3);
        REQUIRE(o.tags.capacity() == 2);

        size_t heap = kLongBytes + 21
            + kAddressBytes
            + sizeof(relais_test::TestAddress) + kAddressBytes
            + 3 * sizeof(int32_t)
            + 2 * sizeof(std::string) + kLongBytes;
        CHECK(o.memoryUsage() == sizeof(TestOrderEntity) + heap);
    }

    SECTION("[entry-bytes] list page: items at capacity, their heap, the cursor") {
        auto makePage = [](const std::string& cursor) {
            TestItemEntity item;
            item.name = kLong;             // 41
            item.description = "short";   // inline: no block
            ItemPage page;
            page.items.reserve(2);
            page.items.push_back(item);
            page.items.push_back(item);
            page.next_cursor = cursor;
            return page;
        };
        size_t items = 2 * sizeof(TestItemEntity) + 2 * kLongBytes;

        CHECK(makePage(kLong).memoryUsage() == sizeof(ItemPage) + items + kLongBytes);
        CHECK(makePage("c1").memoryUsage() == sizeof(ItemPage) + items);  // inline cursor
    }

    SECTION("[entry-bytes] lists: one node per element, its links then its value") {
        // Two links, then the string; one link, then the integer.
        CHECK(heapBytes(std::list<std::string>{kLong, "a"})
              == 2 * (2 * sizeof(void*) + sizeof(std::string)) + kLongBytes);
        CHECK(heapBytes(std::forward_list<int64_t>{1, 2, 3}) == 3 * (sizeof(void*) + sizeof(int64_t)));
        CHECK(heapBytes(std::list<std::string>{}) == 0);
        CHECK(heapBytes(std::forward_list<std::string>{}) == 0);
    }

#if defined(__GLIBCXX__)
    SECTION("[entry-bytes] deque: its map, and a buffer per slot from the first element's to the one past the last") {
        // libstdc++'s map starts with room for 8 buffers; a buffer holds 512
        // bytes of elements, or one element when it is larger.
        constexpr size_t kMap = 8 * sizeof(void*);
        CHECK(heapBytes(std::deque<int64_t>{}) == kMap + 512);            // one buffer, empty
        CHECK(heapBytes(std::deque<int64_t>{1, 2, 3}) == kMap + 512);
        CHECK(heapBytes(std::deque<int64_t>(64, 1)) == kMap + 2 * 512);   // the one past: a second
        CHECK(heapBytes(std::deque<std::string>(20, kLong))                // 16 strings a buffer
              == kMap + 2 * 512 + 20 * kLongBytes);
        CHECK(heapBytes(std::deque<std::array<char, 600>>(3)) == kMap + 4 * 600);
    }
#endif

    SECTION("[entry-bytes] types with a trivial destructor own nothing") {
        CHECK(heapBytes(std::string_view(kLong)) == 0);    // borrows, owns nothing
        CHECK(heapBytes(std::chrono::system_clock::now()) == 0);
        CHECK(heapBytes(std::array<int64_t, 4>{1, 2, 3, 4}) == 0);
        CHECK(heapBytes(std::optional<int64_t>{7}) == 0);
        CHECK(heapBytes(relais_test::Priority::High) == 0);
    }

    SECTION("[entry-bytes] a struct whose members glaze does not see is refused, not weighed 0") {
        namespace hb = jcailloux::relais::detail::heap_bytes;
        STATIC_REQUIRE(hb::reflection_sees_no_member<TicketHolder>);
        STATIC_REQUIRE_FALSE(hb::reflection_sees_no_member<ListedTicketHolder>);
        STATIC_REQUIRE_FALSE(hb::reflection_sees_no_member<TicketFirst>);
        STATIC_REQUIRE_FALSE(hb::reflection_sees_no_member<NoMembers>);
        STATIC_REQUIRE_FALSE(hb::reflection_sees_no_member<relais_test::TestAddress>);
        CHECK(heapBytes(ListedTicketHolder{kLong, Ticket(kLong)}) == 2 * kLongBytes);
        CHECK(heapBytes(TicketFirst{Ticket(kLong), kLong}) == 2 * kLongBytes);
        CHECK(heapBytes(NoMembers{}) == 0);
    }

    SECTION("[entry-bytes] a hand-written mapping is counted through reflection") {
        STATIC_REQUIRE_FALSE(MappingCountsHeap<NoteMapping, Note>);
        STATIC_REQUIRE(MappingCountsHeap<TestOrderEntity::MappingType, relais_test::TestOrder>);
        NoteEntity n;
        n.text = kLong;                    // 41
        n.tags = {kLong, "x"};             // 2 × sizeof(string), 41
        CHECK(n.memoryUsage() == sizeof(NoteEntity)
              + kLongBytes + 2 * sizeof(std::string) + kLongBytes);
    }

    SECTION("[entry-bytes] only a GDSF map counts, and stores only for free") {
        using jcailloux::relais::cache::detail::ChunkMap;
        using jcailloux::relais::cache::detail::CacheMetadata;
        using Uncounted = ChunkMap<int64_t, TestItemEntity, CacheMetadata<true, false>, true, false>;
        using Counted = ChunkMap<int64_t, TestItemEntity, CacheMetadata<true, false>, true, true>;
        using CountedTtl = ChunkMap<int64_t, TestItemEntity, CacheMetadata<true, true>, true, true>;
        STATIC_REQUIRE_FALSE(Uncounted::kStoresBytes);
        STATIC_REQUIRE(Counted::kStoresBytes);
        STATIC_REQUIRE_FALSE(CountedTtl::kStoresBytes);
        // Storing the count never makes the entry bigger.
        STATIC_REQUIRE(sizeof(Counted::CacheEntry) == sizeof(Uncounted::CacheEntry));
    }
}

#if defined(__GLIBCXX__)
TEST_CASE("Entry bytes - heapBytes matches the blocks libstdc++ allocates",
          "[gdsf][entry-bytes]")
{
    auto check = [](const auto& v) {
        auto [held, counted] = heldAndCounted(v);
        CHECK(counted == held);
    };

    SECTION("[entry-bytes] containers") {
        check(std::vector<std::string>{kLong, "a", kLong});
        check(std::vector<bool>(100, true));
        check(std::map<std::string, std::string>{{kLong, kLong}, {"a", "b"}});
        check(std::set<long double>{1.0L, 2.0L});              // 16-byte aligned nodes
        check(std::unordered_map<std::string, int>{{kLong, 1}, {"k", 2}});  // hash kept
        check(std::unordered_map<int, std::string>{{1, kLong}, {2, "k"}});  // hash not kept
        check(std::unordered_set<std::string>{kLong, "a"});
        check(std::multimap<int, std::string>{{1, kLong}, {1, kLong}});
        std::unordered_map<int, int> reserved;
        reserved.reserve(100);                                  // buckets, no node
        check(reserved);
        check(std::vector<std::vector<std::string>>{{kLong}, {}, {kLong, "a"}});
        check(std::list<std::string>{kLong, "a", kLong});
        check(std::list<long double>{1.0L, 2.0L});              // 16-byte aligned nodes
        check(std::forward_list<std::string>{kLong, "a"});
        check(std::deque<int64_t>{});                           // its map and one buffer
        check(std::deque<std::string>(100, kLong));             // seven buffers
        check(std::deque<std::array<char, 600>>(3));            // one element a buffer
    }

    SECTION("[entry-bytes] capacity beyond size") {
        // A copy allocates only the size: these are measured as built.
        auto checkBuilt = [](auto make) {
            auto [held, counted] = builtAndCounted(make);
            CHECK(counted == held);
        };
        checkBuilt([] { std::string s; s.reserve(100); s = "abc"; return s; });
        checkBuilt([] { std::vector<int32_t> v; v.reserve(10); v.push_back(1); return v; });
        checkBuilt([] {
            std::vector<std::string> v;
            v.reserve(4);
            v.emplace_back(kLong);
            return v;
        });
        checkBuilt([] {
            std::unordered_map<int, std::string> m;
            m.reserve(50);
            m.emplace(1, kLong);
            return m;
        });
        checkBuilt([] {
            TestOrderEntity o;
            o.tags.reserve(8);
            o.tags.emplace_back(kLong);
            o.label.reserve(64);
            return o;
        });
        checkBuilt([] {
            // The map grows at the front; the buffers at the back are freed,
            // the map keeps its size.
            std::deque<int64_t> d;
            for (int64_t i = 0; i < 2'000; ++i) d.push_front(i);
            for (int i = 0; i < 1'900; ++i) d.pop_back();
            return d;
        });
        checkBuilt([] {
            std::deque<std::string> d(100, kLong);
            d.clear();                                  // one buffer kept, and the map
            return d;
        });
        checkBuilt([] {
            std::deque<std::string> d(100, kLong);
            std::deque<std::string> taken = std::move(d);
            return d;                                   // a map and a buffer of its own
        });
    }

    SECTION("[entry-bytes] wrappers and aggregates") {
        check(std::variant<int64_t, std::string>{kLong});
        check(std::tuple<std::string, int32_t, std::string>{kLong, 1, kLong});
        check(std::pair<std::string, std::string>{kLong, "a"});
        check(std::array<std::string, 2>{kLong, "a"});
        check(std::optional<std::vector<std::string>>{std::vector<std::string>{kLong}});
        check(glz::raw_json{std::string(50, '1')});
        check(MetaListed{kLong, 1, {kLong, "a"}});              // glz::meta object
        check(makeAddress());                                   // reflected aggregate
    }

    SECTION("[entry-bytes] std::unique_ptr: the block of the object, and what it owns") {
        auto [held, counted] = builtAndCounted([] {
            auto o = std::make_unique<TestOrderEntity>();
            o->label = kLong;
            o->tags = {kLong, "x"};
            return o;
        });
        CHECK(counted == held);
        CHECK(heapBytes(std::unique_ptr<TestOrderEntity>{}) == 0);
    }

    SECTION("[entry-bytes] WeighedFunction: the callable's block, and what it owns") {
        using Fn = jcailloux::relais::detail::WeighedFunction<bool(int64_t)>;
        auto make = [] { return Fn(HoldsHeap{kLong, {1, 2, 3}}); };
        auto [held, counted] = builtAndCounted(make);
        CHECK(counted == held);
        check(make());  // a copy holds a callable of its own
        CHECK(heapBytes(Fn{}) == 0);
    }

    SECTION("[entry-bytes] generated entity with json_field members") {
        TestOrderEntity o;
        o.label = kLong;
        o.metadata.str = std::string(20, '1');
        o.address = makeAddress();
        o.history = {makeAddress(), makeAddress()};
        o.quantities = {1, 2, 3};
        o.tags = {kLong, "x"};
        // An entity is counted by its memoryUsage(), read on the copy whose
        // blocks were recorded: the original's blocks may differ in room.
        auto [held, counted] = heldAndCounted(o);
        CHECK(counted == held);
    }
}
#endif

/// The most room a block of N bytes may take, as BlockWeigher::unread weighs
/// it, is no less than the room of any block of N bytes malloc serves.
template<size_t N>
void checkUnreadBound() {
    BlockWeigher w;
    CHECK(w.unread<N>() == BlockSizes::process().mostBytes(N));
    std::array<void*, 64> blocks{};
    size_t most = 0;
    for (void*& p : blocks) {
        p = std::malloc(N);
        most = std::max(most, malloc_usable_size(p) + relais_test::heapBlockHeader());
    }
    for (void* p : blocks) std::free(p);
    CAPTURE(N, most);
    CHECK(w.unread<N>() >= most);
}

TEST_CASE("Entry bytes - a HeapBytes specialization weighs a type relais has no rule for",
          "[gdsf][entry-bytes]")
{
    namespace hb = jcailloux::relais::detail::heap_bytes;

    SECTION("[entry-bytes] it names the blocks; each weighs its request when blocks are not read") {
        WeighRequests requests;
        BlockWeigher w;
        CHECK(heapBytes(Buffer(100, kLong)) == 100 + kLongBytes);
        CHECK(heapBytes(Buffer(100, "short")) == 100);
        CHECK(heapBytes(Buffer{}) == 0);                    // no block
        CHECK(heapBytes(Sealed{}) == kSealedBytes);         // the most room: its request here
        CHECK(heapBytes(std::unique_ptr<Shape>(std::make_unique<Circle>(kLong)))
              == sizeof(Circle) + kLongBytes);
        CHECK(heapBytes(std::unique_ptr<Shape>{}) == 0);
        CHECK(w.block(nullptr, 64) == 0);
    }

    SECTION("[entry-bytes] relais's rules reach it, and it reaches relais's rules") {
        WeighRequests requests;
        std::vector<Buffer> buffers;
        buffers.reserve(2);
        buffers.emplace_back(10);
        buffers.emplace_back(20, kLong);
        CHECK(heapBytes(buffers) == 2 * sizeof(Buffer) + 10 + 20 + kLongBytes);
        CHECK(heapBytes(Shelf{kLong, Buffer(30, kLong)}) == kLongBytes + 30 + kLongBytes);
        CHECK(heapBytes(std::optional<Buffer>(std::in_place, 40)) == 40);
    }

    SECTION("[entry-bytes] it comes before glaze's reflection, and before an entity's mapping") {
        WeighRequests requests;
        STATIC_REQUIRE(glz::reflectable<Labelled>);
        CHECK(heapBytes(Labelled{kLong}) == kLongBytes + kLabelledExtra);
        STATIC_REQUIRE(MappingCountsHeap<MemoMapping, Memo>);
        MemoEntity memo;
        memo.text = kLong;
        CHECK(memo.memoryUsage() == sizeof(MemoEntity) + kLongBytes);
    }

    SECTION("[entry-bytes] on a generated entity's struct, it weighs a member that has no rule") {
        // The generated count would refuse the std::shared_ptr: it is not
        // compiled while the struct's specialization takes its place.
        WeighRequests requests;
        STATIC_REQUIRE(MappingCountsHeap<TestSharedNoteEntity::MappingType, relais_test::TestSharedNote>);
        TestSharedNoteEntity note;
        note.title = kLong;
        CHECK(note.memoryUsage() == sizeof(TestSharedNoteEntity) + kLongBytes);
        note.body = std::make_shared<std::string>(kLong);
        CHECK(note.memoryUsage() == sizeof(TestSharedNoteEntity) + kLongBytes
              + relais_test::kSharedStringBlock + kLongBytes);
    }

    SECTION("[entry-bytes] relais weighs its own types through it") {
        using Fn = jcailloux::relais::detail::WeighedFunction<bool(int64_t)>;
        using LedgerKeys = jcailloux::relais::cache::detail::LedgerSet<
            int64_t, jcailloux::relais::cache::detail::AutoHash<int64_t>, true>;
        STATIC_REQUIRE(hb::has_heap_bytes_rule<NoteEntity>);
        STATIC_REQUIRE(hb::has_heap_bytes_rule<TestOrderEntity>);
        STATIC_REQUIRE(hb::has_heap_bytes_rule<ItemPage>);
        STATIC_REQUIRE(hb::has_heap_bytes_rule<jcailloux::relais::list::detail::Cursor>);
        STATIC_REQUIRE(hb::has_heap_bytes_rule<Fn>);
        STATIC_REQUIRE(hb::has_heap_bytes_rule<LedgerKeys>);
        // An entity whose struct frees nothing owns nothing: no rule needed.
        STATIC_REQUIRE_FALSE(hb::has_heap_bytes_rule<TallyEntity>);
        CHECK(TallyEntity{}.memoryUsage() == sizeof(TallyEntity));
        STATIC_REQUIRE_FALSE(hb::has_heap_bytes_rule<std::string>);
    }

    SECTION("[entry-bytes] the types relais weighs itself, which a specialization may not") {
        STATIC_REQUIRE(hb::weighed_by_relais<int64_t>);
        STATIC_REQUIRE(hb::weighed_by_relais<Tally>);                        // frees nothing
        STATIC_REQUIRE(hb::weighed_by_relais<std::string>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::vector<std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::vector<bool>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::map<int64_t, std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::list<std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::deque<std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::unordered_map<int64_t, std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::optional<std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::variant<int64_t, std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::pair<std::string, int64_t>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::tuple<std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::array<std::string, 2>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::unique_ptr<std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<glz::raw_json>);
        // Refused, or without a rule: a specialization weighs them.
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::pmr::string>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::pmr::vector<int64_t>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::unordered_map<int64_t, int64_t, SeededHash>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::unique_ptr<Shape>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::unique_ptr<int, FreeDeleter>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<
            std::vector<int64_t, jcailloux::relais::cache::detail::LedgerAllocator<int64_t>>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::shared_ptr<std::string>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<Buffer>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<Labelled>);              // a struct
    }

#if defined(__GLIBCXX__)
    SECTION("[entry-bytes] it matches the blocks the value holds") {
        auto check = [](const auto& v) {
            auto [held, counted] = heldAndCounted(v);
            CHECK(counted == held);
        };
        check(Buffer(100, kLong));
        check(Buffer(5'000));
        check(Shelf{kLong, Buffer(30, kLong)});
        check(std::vector<std::optional<Buffer>>{std::nullopt, Buffer(64, kLong)});
        auto [held, counted] = builtAndCounted([] {
            return std::unique_ptr<Shape>(std::make_unique<Circle>(kLong));
        });
        CHECK(counted == held);
    }
#endif

    SECTION("[block-bytes] block() reads the block itself, not its request") {
        auto roomOf = [](const void* block) {
            return malloc_usable_size(const_cast<void*>(block)) + relais_test::heapBlockHeader();
        };
        std::optional<Buffer> buffer;
        {
            relais_test::GenerousNew generous;
            buffer.emplace(5'000, kLong);
        }
        CHECK(heapBytes(*buffer) == roomOf(buffer->data()) + roomOf(buffer->label().data()));
        CHECK(heapBytes(*buffer) > blockBytes(5'000) + blockBytes(kLongBytes));

        // operator new(0) still hands out a block: it is read too.
        void* empty = ::operator new(0);
        CHECK(BlockWeigher{}.block(empty, 0) == roomOf(empty));
        ::operator delete(empty);
    }

    SECTION("[block-bytes] unread() weighs the most room a block out of reach may take") {
        checkUnreadBound<1>();
        checkUnreadBound<24>();
        checkUnreadBound<64>();
        checkUnreadBound<kSealedBytes>();
        checkUnreadBound<1'000>();
        checkUnreadBound<BlockSizes::kTableLimit>();
        auto [held, counted] = builtAndCounted([] { return Sealed{}; });
        CHECK(counted == BlockWeigher{}.unread<kSealedBytes>());
        CHECK(counted >= held);
    }
}

TEST_CASE("Block bytes - each block weighs the room the allocator gives it",
          "[gdsf][block-bytes]")
{
    using relais_test::TestMalloc;
    using relais_test::testMalloc;
    using relais_test::heapBlockHeader;
    using relais_test::mappedBlockHeader;

    SECTION("[block-bytes] the malloc in use is the one the test's registration names") {
        // Each exports a function of its own; glibc's malloc none of them.
        bool jemalloc = dlsym(RTLD_DEFAULT, "mallctl") != nullptr;
        bool mimalloc = dlsym(RTLD_DEFAULT, "mi_version") != nullptr;
        bool tcmalloc = dlsym(RTLD_DEFAULT, "tc_version") != nullptr;
        switch (testMalloc()) {
            case TestMalloc::Glibc:     CHECK_FALSE(jemalloc); CHECK_FALSE(mimalloc); CHECK_FALSE(tcmalloc); break;
            case TestMalloc::Jemalloc:  CHECK(jemalloc);       CHECK_FALSE(mimalloc); CHECK_FALSE(tcmalloc); break;
            case TestMalloc::Mimalloc:  CHECK_FALSE(jemalloc); CHECK(mimalloc);       CHECK_FALSE(tcmalloc); break;
            case TestMalloc::Tcmalloc:  CHECK_FALSE(jemalloc); CHECK_FALSE(mimalloc); CHECK(tcmalloc);       break;
            case TestMalloc::Sanitizer: SUCCEED("the sanitizer's own malloc");                               break;
        }
    }

    SECTION("[block-bytes] the table holds each request's class: no block of it takes less") {
        // A fresh block may be larger than its class under glibc (a free block
        // 16 bytes larger, handed out whole); never under the others.
        bool exact_classes = testMalloc() != TestMalloc::Glibc;
        size_t smaller = 0, larger = 0;
        for (size_t n = 1; n <= BlockSizes::kTableLimit; ++n) {
            void* p = std::malloc(n);
            size_t room = malloc_usable_size(p) + heapBlockHeader();
            std::free(p);
            if (blockBytes(n) > room) ++smaller;
            if (exact_classes && blockBytes(n) < room) ++larger;
        }
        CHECK(smaller == 0);
        CHECK(larger == 0);
        CHECK(blockBytes(0) == 0);  // no block
    }

    SECTION("[block-bytes] a block out of reach weighs no less than any block of its request") {
        const auto& sizes = BlockSizes::process();
        // Four blocks of each request: under glibc, a block may be served from
        // a free block 16 bytes larger, whole (FreeChunksOfTheNextClass).
        size_t under = 0, first = 0;
        for (size_t n = 1; n <= BlockSizes::kTableLimit; ++n) {
            std::array<void*, 4> blocks{};
            for (void*& p : blocks) p = std::malloc(n);
            for (void* p : blocks) {
                size_t room = malloc_usable_size(p) + heapBlockHeader();
                if (sizes.mostBytes(n) < room && under++ == 0) first = n;
            }
            for (void* p : blocks) std::free(p);
        }
        CAPTURE(first);
        CHECK(under == 0);
        CHECK(sizes.mostBytes(0) == 0);  // no block
        // Only glibc hands out more than the class.
        size_t over = testMalloc() == TestMalloc::Glibc ? 16 : 0;
        checkMost(sizes, [&](size_t n) { return sizes.bytes(n) + over; });
    }

    SECTION("[block-bytes] each allocator's classes, as the test knows them") {
        const auto& sizes = BlockSizes::process();
        switch (testMalloc()) {
            case TestMalloc::Glibc:
                // A chunk of max(32, ⌈n + 8⌉₁₆) bytes: the request, the size
                // word (8) in front of it, rounded to 16, never under 32.
                CHECK(sizes.hasSizeWord());
                CHECK(sizes.granularity() == 8);
                CHECK(sizes.reports() == BlockSizes::Reports::Classes);
                checkTable(sizes, [](size_t n) { return std::max<size_t>(32, roundUp(n + 8, 16)); });
                break;
            case TestMalloc::Jemalloc:
            case TestMalloc::Mimalloc:
            case TestMalloc::Tcmalloc:
                // Classes on multiples of 8, the metadata out of the block.
                CHECK_FALSE(sizes.hasSizeWord());
                CHECK(sizes.granularity() == 8);
                CHECK(sizes.reports() == BlockSizes::Reports::Classes);
                CHECK(sizes.bytes(1) == 8);
                CHECK(sizes.bytes(9) == 16);
                break;
            case TestMalloc::Sanitizer:
                // The request itself, read byte by byte.
                CHECK_FALSE(sizes.hasSizeWord());
                CHECK(sizes.granularity() == 1);
                CHECK(sizes.reports() == BlockSizes::Reports::Requests);
                checkTable(sizes, requestedSize);
                break;
        }
    }

    SECTION("[block-bytes] free chunks of the next class only: the table still holds the classes") {
        if (testMalloc() != TestMalloc::Glibc) {
            SUCCEED("glibc's free lists");
            return;
        }
        const auto reading = readInNextClassState();
        REQUIRE(reading.has_value());
        REQUIRE(reading->took);
        CHECK(reading->served_one == 40);  // the state is the one described
        CHECK(reading->size_word);
        CHECK(reading->granularity == 8);
        CAPTURE(reading->first);
        CHECK(reading->mismatches == 0);
        // The block served whole takes the most room the table weighs a block
        // out of reach at: its class, 32, and the 16 bytes left in it.
        CHECK(reading->most_one == reading->served_one + heapBlockHeader());
    }

    SECTION("[block-bytes] a string's or a vector's block is read on itself, not weighed by its request") {
        // Blocks twice the size they ask for: only a read of the block sees
        // the difference.
        std::vector<char> v;
        std::string str;
        {
            relais_test::GenerousNew generous;
            v.reserve(5'000);
            str.reserve(5'000);
        }
        CHECK(heapBytes(v) == malloc_usable_size(v.data()) + heapBlockHeader());
        CHECK(heapBytes(v) > blockBytes(5'000));
        CHECK(heapBytes(str) == malloc_usable_size(str.data()) + heapBlockHeader());
        CHECK(heapBytes(str) > blockBytes(5'001));
    }

#if defined(__GLIBCXX__)
    SECTION("[block-bytes] a bucket array is read on itself, not weighed by its request") {
        namespace hb = jcailloux::relais::detail::heap_bytes;
        std::unordered_set<int64_t> set;
        {
            relais_test::GenerousNew generous;
            set.reserve(500);               // the bucket array alone
        }
        const void* array = hb::bucketArray(set);
        CHECK(heapBytes(set) == malloc_usable_size(const_cast<void*>(array)) + heapBlockHeader());
        CHECK(heapBytes(set) > blockBytes(set.bucket_count() * sizeof(void*)));
    }

    SECTION("[block-bytes] a list's node, a deque's map and buffers are read on themselves") {
        namespace hb = jcailloux::relais::detail::heap_bytes;
        auto roomOf = [](const void* block) {
            return malloc_usable_size(const_cast<void*>(block)) + heapBlockHeader();
        };
        std::list<int64_t> list;
        std::optional<std::deque<int64_t>> deque;
        {
            relais_test::GenerousNew generous;
            list.push_back(1);
            deque.emplace(3, 1);            // the map and one buffer
        }
        CHECK(heapBytes(list) == roomOf(hb::nodeBlock<decltype(list)>(list.begin())));
        CHECK(heapBytes(list) > blockBytes(hb::kListNodeBytes<int64_t>));
        const auto map = hb::dequeMap(*deque);
        CHECK(heapBytes(*deque) == roomOf(map.block) + roomOf(*deque->begin()._M_node));
        CHECK(heapBytes(*deque) > blockBytes(map.size * sizeof(void*)) + blockBytes(512));
    }
#endif

#if defined(__GLIBCXX__)
    SECTION("[block-bytes] the blocks read are the value's own: nodes, bucket arrays, bit words, a deque's") {
        namespace hb = jcailloux::relais::detail::heap_bytes;
        auto onlyBlock = [](const relais_test::RecordHeldBlocks& recorded) {
            REQUIRE(recorded.blocks().size() == 1);
            return static_cast<const void*>(recorded.blocks()[0].block);
        };
        {
            std::map<int64_t, int64_t> m;
            relais_test::RecordHeldBlocks recorded;
            m.emplace(1, 1);
            recorded.stop();
            CHECK(hb::nodeBlock<decltype(m)>(m.begin()) == onlyBlock(recorded));
        }
        {
            std::unordered_set<int64_t> set;
            set.reserve(1);                 // the bucket array first
            relais_test::RecordHeldBlocks recorded;
            set.insert(1);
            recorded.stop();
            CHECK(hb::nodeBlock<decltype(set)>(set.begin()) == onlyBlock(recorded));
        }
        {
            std::unordered_map<std::string, int64_t> map;
            relais_test::RecordHeldBlocks recorded;
            map.reserve(100);               // the bucket array alone
            recorded.stop();
            STATIC_REQUIRE(hb::kBucketArrayAtHand<decltype(map)>);
            CHECK(hb::bucketArray(map) == onlyBlock(recorded));
        }
        {
            // A single bucket lives inside the container: no block of its own.
            std::unordered_set<int64_t> set;
            REQUIRE(set.bucket_count() == 1);
            const auto* inside = static_cast<const char*>(hb::bucketArray(set));
            const auto* start = reinterpret_cast<const char*>(&set);
            CHECK((inside >= start && inside < start + sizeof set));
        }
        {
            relais_test::RecordHeldBlocks recorded;
            std::vector<bool> bits(100, true);
            recorded.stop();
            CHECK(hb::bitWords(bits) == onlyBlock(recorded));
        }
        {
            std::list<int64_t> list;
            relais_test::RecordHeldBlocks recorded;
            list.push_back(1);
            recorded.stop();
            CHECK(hb::nodeBlock<decltype(list)>(list.begin()) == onlyBlock(recorded));
        }
        {
            std::forward_list<int64_t> list;
            relais_test::RecordHeldBlocks recorded;
            list.push_front(1);
            recorded.stop();
            CHECK(hb::nodeBlock<decltype(list)>(list.begin()) == onlyBlock(recorded));
        }
        {
            // A deque holds its map, of the size read at its start, and a
            // buffer for each slot from the first element's to the one past
            // the last's: nothing else.
            relais_test::RecordHeldBlocks recorded;
            std::deque<int64_t> deque;
            for (int64_t i = 0; i < 2'000; ++i) deque.push_front(i);   // the map grows
            for (int i = 0; i < 1'000; ++i) deque.pop_back();
            recorded.stop();
            const auto& held = recorded.blocks();
            auto heldAt = [&](const void* block) {
                return std::ranges::find(held, block, [](const auto& b) -> const void* { return b.block; });
            };
            const auto map = hb::dequeMap(deque);
            CHECK(map.size > 8);
            const auto mapBlock = heldAt(map.block);
            REQUIRE(mapBlock != held.end());
            CHECK(mapBlock->requested == map.size * sizeof(void*));
            size_t buffers = 0;
            for (auto slot = deque.begin()._M_node; slot <= deque.end()._M_node; ++slot, ++buffers) {
                const auto buffer = heldAt(*slot);
                REQUIRE(buffer != held.end());
                CHECK(buffer->requested == 512);
            }
            CHECK(held.size() == 1 + buffers);
        }
    }
#endif

    SECTION("[block-bytes] past the table's limit, still on the heap") {
        auto check = [](const auto& v) {
            auto [held, counted] = heldAndCounted(v);
            CHECK(counted == held);
        };
        check(std::string(20'000, 'x'));
        check(std::vector<int64_t>(10'000, 1));
        check(std::vector<bool>(200'000, true));
        check(std::vector<TestItemEntity>(200));   // a list page's items
#if defined(__GLIBCXX__)
        check(std::deque<int64_t>(200'000, 1));    // a map of 3,128 addresses
#endif
        CHECK(blockBytes(20'000) == 20'000);       // without the block: its request
    }

    SECTION("[block-bytes] a block mapped on its own carries its own header") {
        // Beyond glibc's highest mmap threshold (32 MiB on 64-bit), a block is
        // always mapped on its own. Reserved, its pages are never touched.
        std::string s;
        s.reserve(size_t{256} << 20);
        size_t usable = malloc_usable_size(s.data());
        CHECK(heapBytes(s) == usable + mappedBlockHeader());
        if (testMalloc() == TestMalloc::Glibc) {
            // Whole pages, two words of which are the header.
            CHECK(usable % 16 == 0);
            CHECK((usable + 16) % static_cast<size_t>(sysconf(_SC_PAGESIZE)) == 0);
        }
    }

    SECTION("[block-bytes] the table is read once, then frozen") {
        const auto& sizes = BlockSizes::process();
        CHECK(&sizes == &BlockSizes::process());
        std::vector<size_t> before(BlockSizes::kTableLimit + 1);
        for (size_t n = 1; n <= BlockSizes::kTableLimit; ++n) before[n] = sizes.bytes(n);

        // Move the allocator's state: under glibc, freeing a mapped block
        // raises the mmap threshold to its size.
        std::free(std::malloc(size_t{1} << 20));
        std::vector<void*> blocks;
        for (size_t n = 1; n <= 1000; ++n) blocks.push_back(std::malloc(n * 16));
        for (void* p : blocks) std::free(p);

        checkTable(sizes, [&](size_t n) { return before[n]; });
    }
}

TEST_CASE("Block bytes - reading an allocator", "[gdsf][block-bytes]")
{
    SECTION("[block-bytes] one class per 8-byte slice: a table by slice") {
        using Fake = FakeMalloc<classesOf16>;
        auto sizes = Fake::read();
        CHECK(sizes->granularity() == 8);
        CHECK_FALSE(sizes->hasSizeWord());  // 16, 32…: 0 modulo 16
        CHECK(sizes->reports() == BlockSizes::Reports::Classes);
        checkTable(*sizes, classesOf16);

        // A block at hand is read on itself, whatever the request says.
        void* block = Fake::allocate(50);
        CHECK(sizes->bytes(41, block) == 64);
        CHECK(sizes->bytes(41) == 48);
        Fake::release(block);
        block = Fake::allocate(20'001);
        CHECK(sizes->bytes(20'001, block) == 20'016);
        CHECK(sizes->bytes(20'001) == 20'001);  // past the table, no block: the request
        Fake::release(block);
    }

    SECTION("[block-bytes] a size word: one in front of a heap block, two of a mapped one") {
        using Fake = FakeMalloc<glibcLike>;
        auto sizes = Fake::read();
        CHECK(sizes->granularity() == 8);
        CHECK(sizes->hasSizeWord());
        CHECK(sizes->reports() == BlockSizes::Reports::Classes);
        checkTable(*sizes, [](size_t n) { return std::max<size_t>(32, roundUp(n + 8, 16)); });

        void* heap = Fake::allocate(20'001);
        CHECK(sizes->bytes(20'001, heap) == 20'016);      // usable 20,008, one word
        Fake::release(heap);
        void* mapped = Fake::allocate(200'000);
        CHECK(sizes->bytes(200'000, mapped) == 200'704);  // 49 pages: usable, two words
        Fake::release(mapped);
    }

    SECTION("[block-bytes] a block out of reach: the most room its allocator may serve it") {
        // A size word: a block may be served 16 bytes over its class, whole.
        using Glibc = FakeMalloc<glibcServedWhole, glibcLike>;
        auto glibc = Glibc::read();
        REQUIRE(glibc->hasSizeWord());
        checkMost(*glibc, [](size_t n) { return std::max<size_t>(32, roundUp(n + 8, 16)) + 16; });
        // Of four blocks of each request, one is served whole: it reaches the
        // bound, and none passes it.
        size_t under = 0, below = 0, first = 0;
        for (size_t n = 1; n <= BlockSizes::kTableLimit; ++n) {
            size_t most = 0;
            for (int i = 0; i < 4; ++i) {
                void* p = Glibc::allocate(n);
                most = std::max(most, glibc->bytes(n, p));
                Glibc::release(p);
            }
            if (glibc->mostBytes(n) < most && under++ == 0) first = n;
            if (glibc->mostBytes(n) > most) ++below;
        }
        CAPTURE(first);
        CHECK(under == 0);
        CHECK(below == 0);
        CHECK(glibc->mostBytes(0) == 0);  // no block

        // The metadata out of the block: each block from its class, no more.
        auto classes = FakeMalloc<classesOf16>::read();
        REQUIRE_FALSE(classes->hasSizeWord());
        checkMost(*classes, classesOf16);
        auto exact = FakeMalloc<requestedSize>::read();
        checkMost(*exact, requestedSize);
    }

#if defined(__GLIBCXX__)
    SECTION("[block-bytes] libstdc++ shows where each node is: the read says nothing of a bound") {
        namespace log = jcailloux::relais::log;
        auto previous = log::getCallback();
        log::setCallback(&captureLog);
        tl_logged.clear();
        auto sizes = FakeMalloc<glibcLike>::read();
        log::setCallback(previous);
        CHECK(tl_logged.empty());
    }
#endif

    SECTION("[block-bytes] every fresh block from the next class: the shrunk block reads the class") {
        auto sizes = FakeMalloc<classUp, classesOf16>::read();
        CHECK(sizes->granularity() == 8);
        checkTable(*sizes, classesOf16);
    }

    SECTION("[block-bytes] a shrunk block kept whole, or not shrunk: the fresh blocks read the class") {
        // One fresh block of four served 16 bytes larger: the least of them
        // is the class.
        auto whole = FakeMalloc<oneLarger, keptWhole>::read();
        CHECK(whole->granularity() == 8);
        checkTable(*whole, classesOf16);

        using Failing = FakeMalloc<classesOf16, nullptr>;
        auto failing = Failing::read();
        CHECK(failing->granularity() == 8);
        checkTable(*failing, classesOf16);
    }

    SECTION("[block-bytes] slices that hold two classes: read byte by byte") {
        // Classes still: each spans requests.
        auto by12 = FakeMalloc<classesOf12>::read();
        CHECK(by12->granularity() == 1);
        CHECK(by12->reports() == BlockSizes::Reports::Classes);
        checkTable(*by12, classesOf12);

        // Each request at its own size: the allocator reports the requests.
        auto exact = FakeMalloc<requestedSize>::read();
        CHECK(exact->granularity() == 1);
        CHECK_FALSE(exact->hasSizeWord());
        CHECK(exact->reports() == BlockSizes::Reports::Requests);
        checkTable(*exact, requestedSize);
    }

    SECTION("[block-bytes] no usable size to read: each block at its request, nothing said") {
        namespace log = jcailloux::relais::log;
        AllocatorProbe blind = FakeMalloc<classesOf16>::kProbe;
        blind.usable = nullptr;
        auto previous = log::getCallback();
        log::setCallback(&captureLog);
        tl_logged.clear();
        auto sizes = FakeMalloc<classesOf16>::read(blind);
        log::setCallback(previous);

        // A budget is warned of it (GDSFPolicy), not the read.
        CHECK(tl_logged.empty());
        CHECK(sizes->reports() == BlockSizes::Reports::Nothing);
        checkTable(*sizes, requestedSize);
        void* block = FakeMalloc<classesOf16>::allocate(50);
        CHECK(sizes->bytes(41, block) == 41);
        FakeMalloc<classesOf16>::release(block);
    }

    SECTION("[block-bytes] what a budget is warned of: blocks weighed below their room") {
        using jcailloux::relais::detail::kSanitizerMalloc;
        using jcailloux::relais::detail::undercountWarning;
        constexpr std::string_view kRequests = "this allocator reports the bytes each block requests";
        constexpr std::string_view kNothing = "this platform does not report the room a block takes";

        // Its classes: each block at its room, nothing to warn of.
        CHECK(undercountWarning(*FakeMalloc<classesOf16>::read()).empty());
        CHECK(undercountWarning(*FakeMalloc<glibcLike>::read()).empty());
        CHECK(undercountWarning(*FakeMalloc<classesOf12>::read()).empty());

        // The requests: each block below its room, but a sanitizer's malloc
        // serves a test build, which knows it.
        const auto requests = undercountWarning(*FakeMalloc<requestedSize>::read());
        if constexpr (kSanitizerMalloc) {
            CHECK(requests.empty());
        } else {
            CHECK(requests.find(kRequests) != std::string_view::npos);
            CHECK(requests.find("budget") != std::string_view::npos);
        }

        // No size at all: whatever the build.
        AllocatorProbe blind = FakeMalloc<classesOf16>::kProbe;
        blind.usable = nullptr;
        const auto nothing = undercountWarning(*FakeMalloc<classesOf16>::read(blind));
        CHECK(nothing.find(kNothing) != std::string_view::npos);
        CHECK(nothing.find("budget") != std::string_view::npos);

        // relais tells a sanitizer build as the tests do; the allocators the
        // tests run under leave nothing to warn of.
        CHECK(kSanitizerMalloc == (testMalloc() == TestMalloc::Sanitizer));
        CHECK(undercountWarning(BlockSizes::process()).empty());
    }
}

#if defined(__GLIBCXX__)
TEST_CASE("Entry bytes - node formulas are libstdc++'s node types",
          "[gdsf][entry-bytes]")
{
    namespace hb = jcailloux::relais::detail::heap_bytes;
    using StrPair = std::pair<const std::string, std::string>;
    using IntPair = std::pair<const int, int>;

    // Tree nodes: four words of base, then the value at its alignment.
    STATIC_REQUIRE(hb::kTreeNodeBytes<char> == sizeof(std::_Rb_tree_node<char>));
    STATIC_REQUIRE(hb::kTreeNodeBytes<IntPair> == sizeof(std::_Rb_tree_node<IntPair>));
    STATIC_REQUIRE(hb::kTreeNodeBytes<StrPair> == sizeof(std::_Rb_tree_node<StrPair>));
    STATIC_REQUIRE(hb::kTreeNodeBytes<long double> == sizeof(std::_Rb_tree_node<long double>));

    // List nodes: two links, then the value; forward list nodes: one link.
    STATIC_REQUIRE(hb::kListNodeBytes<char> == sizeof(std::_List_node<char>));
    STATIC_REQUIRE(hb::kListNodeBytes<int> == sizeof(std::_List_node<int>));
    STATIC_REQUIRE(hb::kListNodeBytes<std::string> == sizeof(std::_List_node<std::string>));
    STATIC_REQUIRE(hb::kListNodeBytes<long double> == sizeof(std::_List_node<long double>));
    STATIC_REQUIRE(hb::kForwardListNodeBytes<char> == sizeof(std::_Fwd_list_node<char>));
    STATIC_REQUIRE(hb::kForwardListNodeBytes<int> == sizeof(std::_Fwd_list_node<int>));
    STATIC_REQUIRE(hb::kForwardListNodeBytes<std::string> == sizeof(std::_Fwd_list_node<std::string>));
    STATIC_REQUIRE(hb::kForwardListNodeBytes<long double>
                   == sizeof(std::_Fwd_list_node<long double>));

    // A forward list node's value: one link past the node's start, at its own
    // alignment.
    auto valueOffset = [](const auto& node) {
        return static_cast<size_t>(reinterpret_cast<const char*>(node._M_valptr())
                                   - reinterpret_cast<const char*>(&node));
    };
    std::_Fwd_list_node<char> narrow;
    std::_Fwd_list_node<std::string> string;
    std::_Fwd_list_node<long double> wide;
    CHECK(valueOffset(narrow) == hb::kNodeValueOffset<1, char>);
    CHECK(valueOffset(string) == hb::kNodeValueOffset<1, std::string>);
    CHECK(valueOffset(wide) == hb::kNodeValueOffset<1, long double>);
    STATIC_REQUIRE(hb::kNodeValueOffset<1, long double> == 16);

    // Each container's nodes are its family's.
    STATIC_REQUIRE(hb::kNodeBytesOf<std::multiset<char>, char> == hb::kTreeNodeBytes<char>);
    STATIC_REQUIRE(hb::kNodeBytesOf<std::list<char>, char> == hb::kListNodeBytes<char>);
    STATIC_REQUIRE(hb::kNodeBytesOf<std::forward_list<char>, char> == hb::kForwardListNodeBytes<char>);

    // Hash nodes: the next link, the value, the hash when it is kept.
    STATIC_REQUIRE(hb::kHashNodeBytes<IntPair, false>
                   == sizeof(std::__detail::_Hash_node<IntPair, false>));
    STATIC_REQUIRE(hb::kHashNodeBytes<IntPair, true>
                   == sizeof(std::__detail::_Hash_node<IntPair, true>));
    STATIC_REQUIRE(hb::kHashNodeBytes<StrPair, true>
                   == sizeof(std::__detail::_Hash_node<StrPair, true>));
    STATIC_REQUIRE(hb::kHashNodeBytes<long double, false>
                   == sizeof(std::__detail::_Hash_node<long double, false>));

    // Which keys keep their hash: strings do (slow hash), integers do not.
    STATIC_REQUIRE(hb::kCachesHash<std::string, std::hash<std::string>>);
    STATIC_REQUIRE_FALSE(hb::kCachesHash<int, std::hash<int>>);
}
#endif

TEST_CASE("Entry bytes - one count per entry, stored or recomputed",
          "[integration][db][gdsf][entry-bytes]")
{
    TransactionGuard tx;

    // GDSF alone leaves a free word in an 8-aligned entry's header: the count
    // is stored there. GDSF + TTL fills the header: it is recomputed.
    using StoredMap = TestInternals::EntityMap<GDSFNoTTLRepo>;
    using RecomputedMap = TestInternals::EntityMap<GDSFItemRepo>;
    STATIC_REQUIRE(StoredMap::kStoresBytes);
    STATIC_REQUIRE_FALSE(RecomputedMap::kStoresBytes);
    STATIC_REQUIRE(RecomputedMap::kCountsBytes);

    SECTION("[entry-bytes] the stored count is what the entry's blocks hold") {
        resetRepos<GDSFNoTTLRepo>();
        auto id = insertTestItem(kLong, 1, kLong);
        auto v = sync(GDSFNoTTLRepo::find(id));
        REQUIRE(v);

        auto bytes = TestInternals::entityEntryBytes<GDSFNoTTLRepo>(id);
        auto pool_block = TestInternals::entityPoolBlockBytes<GDSFNoTTLRepo>(id);
        REQUIRE(bytes.has_value());
        REQUIRE(pool_block.has_value());
        CHECK(*bytes == *TestInternals::entityHeldBytes<GDSFNoTTLRepo>(id));
        CHECK(*bytes == *pool_block + heapBytes(*v));
        CHECK(v->memoryUsage() >= sizeof(TestItemEntity) + 2 * kLongBytes);
        resetRepos<GDSFNoTTLRepo>();
    }

    SECTION("[entry-bytes] the recomputed count is what the entry's blocks hold") {
        resetRepos<GDSFItemRepo>();
        auto id = insertTestItem(kLong, 1, kLong);
        auto v = sync(GDSFItemRepo::find(id));
        REQUIRE(v);

        auto bytes = TestInternals::entityEntryBytes<GDSFItemRepo>(id);
        auto pool_block = TestInternals::entityPoolBlockBytes<GDSFItemRepo>(id);
        REQUIRE(bytes.has_value());
        REQUIRE(pool_block.has_value());
        CHECK(*bytes == *pool_block + heapBytes(*v));
        CHECK(*bytes == *TestInternals::entityEntryBytes<GDSFItemRepo>(id));  // the same again
        resetRepos<GDSFItemRepo>();
    }

    SECTION("[entry-bytes] the sweep weighs an entry with the same count") {
        resetRepos<GDSFNoTTLRepo>();
        auto id = insertTestItem(kLong, 1, kLong);
        auto v = sync(GDSFNoTTLRepo::find(id));
        REQUIRE(v);
        size_t entry_bytes = *TestInternals::entityEntryBytes<GDSFNoTTLRepo>(id);
        using Tier = TestInternals::EntityTier<GDSFNoTTLRepo>;

        // Kept: the histogram records what evicting the entry by its score
        // would free, the entry less the block of the ghost it would leave.
        TestInternals::setThreshold(0.0f);
        REQUIRE(TestInternals::buildingHistogramBytes() == 0);
        sweepAllAndWait<GDSFNoTTLRepo>();
        CHECK(TestInternals::buildingHistogramBytes() == entry_bytes - Tier::Map::ghostBlockBytes());
        REQUIRE(TestInternals::entityEntryBytes<GDSFNoTTLRepo>(id).has_value());

        // Evicted: the ghost left behind weighs what admission weighed.
        TestInternals::setThreshold(1e9f);
        sweepAllAndWait<GDSFNoTTLRepo>();
        auto ghost = TestInternals::getGhostData<GDSFNoTTLRepo>(id);
        REQUIRE(ghost.has_value());
        CHECK(ghost->estimated_bytes == Tier::scoredBytes(id, entry_bytes));
        resetRepos<GDSFNoTTLRepo>();
    }

    SECTION("[entry-bytes] a ghost weighs what its entry would") {
        resetRepos<GDSFGhostRepo>();
        TestInternals::seedAvgConstructionTime<GDSFGhostRepo>(10.0f);
        TestInternals::setThreshold(100.0f);  // every candidate is ghosted

        auto id = insertTestItem(kLong, 1, kLong);
        auto v = sync(GDSFGhostRepo::find(id));
        REQUIRE(v);
        auto ghost = TestInternals::getGhostData<GDSFGhostRepo>(id);
        REQUIRE(ghost.has_value());

        using Map = TestInternals::EntityMap<GDSFGhostRepo>;
        using Tier = TestInternals::EntityTier<GDSFGhostRepo>;
        CHECK(ghost->estimated_bytes == Tier::scoredBytes(id, Map::entryBytes(*v)));
        CHECK(ghost->estimated_bytes == Map::entryBytes(*v) + Map::slotBytes(id));
        // Before the entry exists, its pool block weighs the class of its size.
        CHECK(Map::entryBytes(*v)
              == blockBytes(Map::kEntryOverhead + sizeof(TestItemEntity)) + heapBytes(*v));
        resetRepos<GDSFGhostRepo>();
    }

    SECTION("[entry-bytes] a ghost that goes frees its slot and its block") {
        resetRepos<GDSFGhostRepo>();
        TestInternals::seedAvgConstructionTime<GDSFGhostRepo>(10.0f);
        TestInternals::setThreshold(100.0f);  // every candidate is ghosted
        TestInternals::startAgingNow<GDSFGhostRepo>();

        auto id = insertTestItem(kLong, 1, kLong);
        REQUIRE(sync(GDSFGhostRepo::find(id)));
        REQUIRE(TestInternals::getGhostData<GDSFGhostRepo>(id)->access_count == GDSFScoreData::kCountScale);

        // The periods that take a ghost of one access to 0: the sweep drops
        // it, and records what that frees.
        TestInternals::advanceActivity(GDSFScoreData::kCountScale);
        REQUIRE(TestInternals::buildingHistogramBytes() == 0);
        sweepAllAndWait<GDSFGhostRepo>();
        REQUIRE_FALSE(TestInternals::isGhostEntry<GDSFGhostRepo>(id));
        using Map = TestInternals::EntityMap<GDSFGhostRepo>;
        CHECK(TestInternals::buildingHistogramBytes() == Map::slotBytes(id) + Map::ghostBlockBytes());
        resetRepos<GDSFGhostRepo>();
    }
}

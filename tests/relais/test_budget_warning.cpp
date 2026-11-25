// The warnings of the memory budget, as the process's policy gives them:
//   - the L1 weighs its blocks below the room they take: once, as the first
//     budget is set, from RELAIS_L1_MAX_MEMORY as the policy is built or from
//     configure(); never without a budget, nor without GDSF;
//   - the build and the budget do not go together (a budget without GDSF,
//     GDSF without a budget): once, as the first L1 is built.
// The policy is the process's, built on first use: one test case, run in a
// process of its own per registration (with the variable set or not; with
// GDSF or without). Its blocks are weighed with a table that has no size to
// read, whatever the allocator.

#include <catch2/catch_test_macros.hpp>

#include <jcailloux/relais/cache/CacheMetadata.h>
#include <jcailloux/relais/cache/CacheTier.h>
#include <jcailloux/relais/cache/GDSFPolicy.h>

#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace {

namespace log = jcailloux::relais::log;
using jcailloux::relais::cache::GDSFPolicy;
using jcailloux::relais::cache::detail::budgetPairingWarning;
using jcailloux::relais::detail::AllocatorProbe;
using jcailloux::relais::detail::BlockSizes;
using jcailloux::relais::detail::kMallocProbe;
using jcailloux::relais::detail::undercountWarning;

// An L1, as a repository builds its own on first use.
using Tier = jcailloux::relais::cache::detail::CacheTier<
    int64_t, std::string, jcailloux::relais::cache::detail::CacheMetadata<false, false>>;

// The budget the registration with RELAIS_L1_MAX_MEMORY sets.
constexpr size_t kEnvBudget = 1048576;

struct Logged {
    log::Level level;
    std::string text;
};

std::mutex g_logged_mu;
std::vector<Logged> g_logged;

void capture(log::Level level, const char* msg, size_t len) {
    std::lock_guard lock(g_logged_mu);
    g_logged.push_back({level, std::string(msg, len)});
}

/// How many times `text` was logged so far, each at the Warn level.
size_t logged(std::string_view text) {
    std::lock_guard lock(g_logged_mu);
    size_t n = 0;
    for (const auto& l : g_logged) {
        if (l.text != text) continue;
        CHECK(l.level == log::Level::Warn);
        ++n;
    }
    return n;
}

/// Everything logged so far.
size_t loggedInAll() {
    std::lock_guard lock(g_logged_mu);
    return g_logged.size();
}

}  // namespace

TEST_CASE("Budget warning - once, as the first budget is set or the first L1 built",
          "[gdsf][budget-warning]") {
    // No size to read: each block below its room, under any allocator.
    AllocatorProbe blind = kMallocProbe;
    blind.usable = nullptr;
    static const BlockSizes sizes{blind};
    REQUIRE(sizes.reports() == BlockSizes::Reports::Nothing);
    const std::string_view undercount = undercountWarning(sizes);
    REQUIRE_FALSE(undercount.empty());
    BlockSizes::setTestSizes(&sizes);
    log::setCallback(&capture);

    const char* env = std::getenv("RELAIS_L1_MAX_MEMORY");
    const bool from_env = env != nullptr;
    if (from_env) REQUIRE(std::string_view{env} == std::to_string(kEnvBudget));
    constexpr bool gdsf = GDSFPolicy::enabled;
    const std::string_view without_budget = budgetPairingWarning(true, 0);
    const std::string_view without_gdsf = budgetPairingWarning(false, 1);
    REQUIRE_FALSE(without_budget.empty());
    REQUIRE_FALSE(without_gdsf.empty());
    CHECK(budgetPairingWarning(true, 1).empty());
    CHECK(budgetPairingWarning(false, 0).empty());

    // Built here, its budget read from the variable.
    auto& policy = GDSFPolicy::instance();
    CHECK(policy.maxMemory() == (from_env ? kEnvBudget : 0));
    const size_t undercounts = gdsf && from_env ? 1 : 0;
    CHECK(logged(undercount) == undercounts);

    // No budget given: none set yet, or the variable's.
    policy.configure({});
    CHECK(logged(undercount) == undercounts);

    // The first L1: the build and the budget go together, or are warned of.
    static Tier& first = *new Tier();  // reachable for the process, as a repository's
    (void)first;
    const size_t unpaired_budget = gdsf && !from_env ? 1 : 0;
    const size_t unpaired_gdsf = !gdsf && from_env ? 1 : 0;
    CHECK(logged(without_budget) == unpaired_budget);
    CHECK(logged(without_gdsf) == unpaired_gdsf);
    // Once: not as the next L1 is built.
    static Tier& second = *new Tier();
    (void)second;
    CHECK(logged(without_budget) == unpaired_budget);
    CHECK(logged(without_gdsf) == unpaired_gdsf);

    // A budget: warned of, once.
    policy.configure({.max_memory = 2 * kEnvBudget});
    CHECK(logged(undercount) == (gdsf ? 1 : 0));
    policy.configure({.max_memory = 3 * kEnvBudget});
    CHECK(logged(undercount) == (gdsf ? 1 : 0));

    // Nothing else.
    CHECK(loggedInAll() == logged(undercount) + unpaired_budget + unpaired_gdsf);

    log::setCallback(nullptr);
    BlockSizes::setTestSizes(nullptr);
}

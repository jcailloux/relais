// The warning a memory budget calls for when the L1 weighs its blocks below
// the room they take: given once, as the first budget is set, from
// RELAIS_L1_MAX_MEMORY as the policy is built or from configure(); never
// without a budget, nor without GDSF. The policy is the process's, built on
// first use: one test case, run in a process of its own per registration (with
// the variable set or not; with GDSF or without). Its blocks are weighed with a
// table that has no size to read, whatever the allocator.

#include <catch2/catch_test_macros.hpp>

#include <jcailloux/relais/cache/GDSFPolicy.h>

#include <cstdlib>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace {

namespace log = jcailloux::relais::log;
using jcailloux::relais::cache::GDSFPolicy;
using jcailloux::relais::detail::AllocatorProbe;
using jcailloux::relais::detail::BlockSizes;
using jcailloux::relais::detail::kMallocProbe;
using jcailloux::relais::detail::undercountWarning;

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

/// The warnings of the budget logged so far, at their level, as relais writes
/// them for `sizes`.
size_t warnings(const BlockSizes& sizes) {
    std::lock_guard lock(g_logged_mu);
    size_t n = 0;
    for (const auto& l : g_logged) {
        if (l.text.find("budget") == std::string::npos) continue;
        CHECK(l.level == log::Level::Warn);
        CHECK(l.text == undercountWarning(sizes));
        ++n;
    }
    return n;
}

}  // namespace

TEST_CASE("Budget warning - once, as the first budget is set", "[gdsf][budget-warning]") {
    // No size to read: each block below its room, under any allocator.
    AllocatorProbe blind = kMallocProbe;
    blind.usable = nullptr;
    static const BlockSizes sizes{blind};
    REQUIRE(sizes.reports() == BlockSizes::Reports::Nothing);
    REQUIRE_FALSE(undercountWarning(sizes).empty());
    BlockSizes::setTestSizes(&sizes);
    log::setCallback(&capture);

    const char* env = std::getenv("RELAIS_L1_MAX_MEMORY");
    const bool from_env = env != nullptr;
    if (from_env) REQUIRE(std::string_view{env} == std::to_string(kEnvBudget));
    constexpr bool gdsf = GDSFPolicy::enabled;

    // Built here, its budget read from the variable.
    auto& policy = GDSFPolicy::instance();
    CHECK(policy.maxMemory() == (from_env ? kEnvBudget : 0));
    const size_t first = gdsf && from_env ? 1 : 0;
    CHECK(warnings(sizes) == first);

    // No budget given: none set yet, or the variable's.
    policy.configure({});
    CHECK(warnings(sizes) == first);

    // A budget: warned of, once.
    policy.configure({.max_memory = 2 * kEnvBudget});
    CHECK(warnings(sizes) == (gdsf ? 1 : 0));
    policy.configure({.max_memory = 3 * kEnvBudget});
    CHECK(warnings(sizes) == (gdsf ? 1 : 0));

    log::setCallback(nullptr);
    BlockSizes::setTestSizes(nullptr);
}

/**
 * test_maintenance.cpp
 *
 * The maintenance thread: it decides the sweeps and runs them, never the
 * thread that ticks. No database: a registry entry of the test (a probe)
 * records each sweep it takes part in, and can hold it. This build has no
 * GDSF: the activity's sweeps only (the budget's are in test_gdsf.cpp).
 *
 *   1. A tick never runs a sweep: the maintenance thread does
 *   2. A cycle of ticks sweeps each chunk once
 *   3. A backlog is served up to one cycle
 *   4. Ticks short of a sweep's count ask for none
 *   5. At most a cycle of the activity's sweeps per period
 *   6. The ticks of every thread count, a thread that ended included
 *   7. A forced pass waiting for a sweep goes before the next one
 *   8. A sweep that throws is dropped, the next ones are served
 *   9. A reset drops the sweeps not served yet
 *  10. A requested pass returns at once, and goes before the next sweep
 *  11. Two requests made before the pass starts ask for one pass
 *  12. A request made during the pass asks for another
 *  13. A pass that throws is dropped, the next sweeps are served
 *  14. A reset drops the passes not served yet
 *  15. The decisions' arithmetic: the wait, the target under pressure, the inflow
 */

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <mutex>
#include <cmath>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <pthread.h>
#endif

#include <jcailloux/relais/Log.h>
#include <jcailloux/relais/cache/GDSFPolicy.h>
#include <jcailloux/relais/repository/Repo.h>

#include "fixtures/RelaisTestAccessors.h"

namespace {

using jcailloux::relais::cache::GDSFPolicy;
using relais_test::TestInternals;
using namespace std::chrono_literals;

/// A registry entry that records each sweep it takes part in. Enrolled once;
/// armed for one test by its constructor, disarmed by its destructor.
struct Probe {
    struct Sweep {
        long chunk;
        std::thread::id thread;
        std::string thread_name;  // where the system names threads
        std::chrono::steady_clock::time_point at;
    };

    static inline std::mutex mu;
    static inline std::vector<Sweep> sweeps;  // under mu
    static inline std::atomic<bool> armed{false};
    static inline std::atomic<bool> hold{false};
    static inline std::atomic<uint32_t> entered{0};
    static inline std::atomic<int> throws{0};  // sweeps left that throw

    static size_t sweep(long chunk) {
        if (!armed.load(std::memory_order_acquire)) return 0;
        std::string name;
#if defined(__linux__)
        char buf[16] = {};
        if (::pthread_getname_np(::pthread_self(), buf, sizeof buf) == 0) name = buf;
#endif
        {
            std::lock_guard lock(mu);
            sweeps.push_back({chunk, std::this_thread::get_id(), std::move(name),
                              std::chrono::steady_clock::now()});
        }
        entered.fetch_add(1);
        entered.notify_all();
        // Bounded: a sweep run on the ticking thread would block it for good.
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (hold.load(std::memory_order_acquire)
               && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        if (throws.load() > 0) {
            throws.fetch_sub(1);
            throw std::runtime_error("probe");
        }
        return 0;
    }

    static size_t size() { return 0; }

    Probe() {
        static std::once_flag enrolled;
        std::call_once(enrolled, [] {
            GDSFPolicy::instance().enroll({&sweep, &size, "test:probe"});
        });
        // No request pending, cursor and tick counter at 0.
        GDSFPolicy::instance().resetForTesting();
        {
            std::lock_guard lock(mu);
            sweeps.clear();
        }
        entered.store(0);
        hold.store(false);
        throws.store(0);
        armed.store(true, std::memory_order_release);
    }

    ~Probe() {
        hold.store(false, std::memory_order_release);
        GDSFPolicy::instance().awaitSweeps();
        armed.store(false, std::memory_order_release);
    }

    Probe(const Probe&) = delete;
    Probe& operator=(const Probe&) = delete;

    static std::vector<Sweep> taken() {
        std::lock_guard lock(mu);
        return sweeps;
    }

    /// True once n sweeps have entered the probe, within 2 s.
    static bool awaitEntered(uint32_t n) {
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (entered.load() < n) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(1ms);
        }
        return true;
    }
};

void tick(size_t n) {
    for (size_t i = 0; i < n; ++i) GDSFPolicy::instance().tickInsertion();
}

size_t ticksPerSweep() { return GDSFPolicy::kTicksPerSweep; }

size_t chunkCount() {
    return static_cast<size_t>(GDSFPolicy::instance().chunkCount());
}

}  // namespace

// #############################################################################
//
//  1. A tick never runs a sweep: the maintenance thread does
//
// #############################################################################

TEST_CASE("Maintenance - a tick never runs a sweep: the maintenance thread does",
          "[maintenance]")
{
    Probe probe;
    Probe::hold.store(true);

    tick(ticksPerSweep() - 1);
    const auto t0 = std::chrono::steady_clock::now();
    tick(1);  // a sweep's count
    const auto tick_time = std::chrono::steady_clock::now() - t0;

    // The probe holds the sweep for 2 s: a tick that ran it would last as long.
    CHECK(tick_time < 100ms);
    REQUIRE(Probe::awaitEntered(1));
    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == 1);
    CHECK(sweeps[0].chunk == 0);
    CHECK(sweeps[0].thread != std::this_thread::get_id());
}

// #############################################################################
//
//  2. A cycle of ticks sweeps each chunk once
//
// #############################################################################

TEST_CASE("Maintenance - a cycle of ticks sweeps each chunk once",
          "[maintenance]")
{
    Probe probe;

    tick(TestInternals::sweepCycleTicks());
    GDSFPolicy::instance().awaitSweeps();

    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == chunkCount());
    for (size_t i = 0; i < sweeps.size(); ++i) {
        CHECK(sweeps[i].chunk == static_cast<long>(i));
        CHECK(sweeps[i].thread == sweeps[0].thread);
    }
    CHECK(sweeps[0].thread != std::this_thread::get_id());
#if defined(__linux__)
    CHECK(sweeps[0].thread_name == "relais-sweep");
#endif
}

// #############################################################################
//
//  3. A backlog is served up to one cycle
//
// #############################################################################

TEST_CASE("Maintenance - a backlog is served up to one cycle",
          "[maintenance]")
{
    Probe probe;
    {
        // The maintenance thread waits for the exclusion: three cycles pile up.
        TestInternals::HoldSweepExclusion held;
        tick(3 * TestInternals::sweepCycleTicks());
    }
    GDSFPolicy::instance().awaitSweeps();

    // The oldest two cycles are dropped; each chunk is swept once.
    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == chunkCount());
    for (size_t i = 0; i < sweeps.size(); ++i) {
        CHECK(sweeps[i].chunk == static_cast<long>(i));
    }
}

// #############################################################################
//
//  4. Ticks short of a sweep's count ask for none
//
// #############################################################################

TEST_CASE("Maintenance - ticks short of a sweep's count ask for none",
          "[maintenance]")
{
    Probe probe;

    tick(ticksPerSweep() - 1);
    GDSFPolicy::instance().decideNow();
    // The decision asked for, and the next ones, a period apart.
    std::this_thread::sleep_for(2 * GDSFPolicy::kActivityPeriod + 50ms);
    CHECK(Probe::taken().empty());

    tick(1);
    GDSFPolicy::instance().awaitSweeps();
    CHECK(Probe::taken().size() == 1);
}

// #############################################################################
//
//  5. At most a cycle of the activity's sweeps per period
//
// #############################################################################

TEST_CASE("Maintenance - at most a cycle of the activity's sweeps per period",
          "[maintenance]")
{
    Probe probe;

    tick(TestInternals::sweepCycleTicks());
    GDSFPolicy::instance().awaitSweeps();
    tick(TestInternals::sweepCycleTicks());
    GDSFPolicy::instance().awaitSweeps();

    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == 2 * chunkCount());
    for (size_t i = 0; i < sweeps.size(); ++i) {
        CHECK(sweeps[i].chunk == static_cast<long>(i % chunkCount()));
    }
    // The second cycle waits for the end of the period the first one opened,
    // a few microseconds before the first sweep.
    CHECK(sweeps[chunkCount()].at - sweeps.front().at >= GDSFPolicy::kActivityPeriod - 5ms);
}

// #############################################################################
//
//  6. The ticks of every thread count, a thread that ended included
//
// #############################################################################

TEST_CASE("Maintenance - the ticks of every thread count, a thread that ended included",
          "[maintenance]")
{
    Probe probe;
    const uint64_t before = GDSFPolicy::instance().ticks();

    // A sweep's count, split between threads that end before the sweep.
    constexpr size_t kThreads = 4;
    const size_t each = ticksPerSweep() / kThreads;
    REQUIRE(each * kThreads == ticksPerSweep());
    std::vector<std::thread> threads;
    for (size_t t = 0; t < kThreads; ++t) threads.emplace_back([each] { tick(each); });
    for (auto& thread : threads) thread.join();

    CHECK(GDSFPolicy::instance().ticks() == before + ticksPerSweep());
    GDSFPolicy::instance().awaitSweeps();
    CHECK(Probe::taken().size() == 1);
}

// #############################################################################
//
//  7. A forced pass waiting for a sweep goes before the next one
//
// #############################################################################

TEST_CASE("Maintenance - a forced pass waiting for a sweep goes before the next one",
          "[maintenance][purge]")
{
    Probe probe;
    Probe::hold.store(true);
    tick(2 * ticksPerSweep());  // two sweeps: the first is held
    REQUIRE(Probe::awaitEntered(1));

    std::atomic<std::thread::id> pass_thread{};
    std::thread pass([&] {
        pass_thread.store(std::this_thread::get_id());
        (void)GDSFPolicy::instance().sweepEveryChunk(&Probe::sweep);
    });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (TestInternals::passesWaiting() == 0
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    REQUIRE(TestInternals::passesWaiting() == 1);
    Probe::hold.store(false);
    pass.join();
    GDSFPolicy::instance().awaitSweeps();

    // The held sweep, the pass over every chunk, then the second sweep.
    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == 2 + chunkCount());
    const auto maintenance = sweeps.front().thread;
    CHECK(sweeps.front().chunk == 0);
    for (size_t i = 0; i < chunkCount(); ++i) {
        CHECK(sweeps[1 + i].thread == pass_thread.load());
        CHECK(sweeps[1 + i].chunk == static_cast<long>(i));
    }
    CHECK(sweeps.back().thread == maintenance);
    CHECK(sweeps.back().chunk == 1);
}

// #############################################################################
//
//  8. A sweep that throws is dropped, the next ones are served
//
// #############################################################################

namespace {
std::atomic<int> g_errors_logged{0};
void countErrors(jcailloux::relais::log::Level level, const char*, size_t) {
    if (level == jcailloux::relais::log::Level::Error) g_errors_logged.fetch_add(1);
}
}  // namespace

TEST_CASE("Maintenance - a sweep that throws is logged, and the next ones are served",
          "[maintenance]")
{
    namespace log = jcailloux::relais::log;
    const auto previous = log::getCallback();
    log::setCallback(&countErrors);
    g_errors_logged.store(0);
    {
        Probe probe;
        Probe::throws.store(1);

        tick(TestInternals::sweepCycleTicks());
        GDSFPolicy::instance().awaitSweeps();

        CHECK(Probe::taken().size() == chunkCount());
        CHECK(Probe::throws.load() == 0);
    }
    log::setCallback(previous);
    CHECK(g_errors_logged.load() == 1);
}

// #############################################################################
//
//  9. A reset drops the sweeps not served yet
//
// #############################################################################

TEST_CASE("Maintenance - a reset drops the sweeps not served yet",
          "[maintenance]")
{
    Probe probe;
    Probe::hold.store(true);
    tick(2 * ticksPerSweep());  // two sweeps: the first is held
    REQUIRE(Probe::awaitEntered(1));

    // Waits for the held sweep, and goes before the second one.
    std::thread reset([] { GDSFPolicy::instance().resetForTesting(); });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (TestInternals::passesWaiting() == 0
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    REQUIRE(TestInternals::passesWaiting() == 1);
    Probe::hold.store(false);
    reset.join();
    GDSFPolicy::instance().awaitSweeps();

    CHECK(Probe::taken().size() == 1);
}

// #############################################################################
//
//  10. A requested pass returns at once, and goes before the next sweep
//
// #############################################################################

namespace {
void requestPass() { GDSFPolicy::instance().requestPass(&Probe::sweep); }
}  // namespace

TEST_CASE("Maintenance - a requested pass returns at once, and goes before the next sweep",
          "[maintenance][sweep-all]")
{
    Probe probe;
    Probe::hold.store(true);
    tick(2 * ticksPerSweep());  // two sweeps: the first is held
    REQUIRE(Probe::awaitEntered(1));

    const auto t0 = std::chrono::steady_clock::now();
    requestPass();
    const auto request_time = std::chrono::steady_clock::now() - t0;
    // The probe holds the sweep for 2 s: a request that waited for it would
    // last as long.
    CHECK(request_time < 100ms);
    Probe::hold.store(false);
    GDSFPolicy::instance().awaitSweeps();

    // The held sweep, the pass over every chunk, then the second sweep, all on
    // the maintenance thread.
    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == 2 + chunkCount());
    CHECK(sweeps.front().chunk == 0);
    for (size_t i = 0; i < chunkCount(); ++i) {
        CHECK(sweeps[1 + i].chunk == static_cast<long>(i));
    }
    CHECK(sweeps.back().chunk == 1);
    for (const auto& sweep : sweeps) CHECK(sweep.thread == sweeps.front().thread);
    CHECK(sweeps.front().thread != std::this_thread::get_id());
}

// #############################################################################
//
//  11. Two requests made before the pass starts ask for one pass
//
// #############################################################################

TEST_CASE("Maintenance - two requests made before the pass starts ask for one pass",
          "[maintenance][sweep-all]")
{
    Probe probe;
    Probe::hold.store(true);
    tick(ticksPerSweep());  // one sweep, held: the pass cannot start
    REQUIRE(Probe::awaitEntered(1));

    requestPass();
    requestPass();
    Probe::hold.store(false);
    GDSFPolicy::instance().awaitSweeps();

    CHECK(Probe::taken().size() == 1 + chunkCount());
}

// #############################################################################
//
//  12. A request made during the pass asks for another
//
// #############################################################################

TEST_CASE("Maintenance - a request made during the pass asks for another",
          "[maintenance][sweep-all]")
{
    Probe probe;
    Probe::hold.store(true);
    requestPass();  // starts at once, held on its first chunk
    REQUIRE(Probe::awaitEntered(1));

    requestPass();  // the second pass sweeps what the first may have missed
    Probe::hold.store(false);
    GDSFPolicy::instance().awaitSweeps();

    const auto sweeps = Probe::taken();
    REQUIRE(sweeps.size() == 2 * chunkCount());
    for (size_t i = 0; i < sweeps.size(); ++i) {
        CHECK(sweeps[i].chunk == static_cast<long>(i % chunkCount()));
    }
}

// #############################################################################
//
//  13. A pass that throws is dropped, the next sweeps are served
//
// #############################################################################

TEST_CASE("Maintenance - a pass that throws is logged, and the next sweeps are served",
          "[maintenance][sweep-all]")
{
    namespace log = jcailloux::relais::log;
    const auto previous = log::getCallback();
    log::setCallback(&countErrors);
    g_errors_logged.store(0);
    {
        Probe probe;
        Probe::throws.store(1);

        requestPass();
        GDSFPolicy::instance().awaitSweeps();
        CHECK(Probe::taken().size() == 1);  // the pass ends on the chunk that throws

        tick(TestInternals::sweepCycleTicks());
        GDSFPolicy::instance().awaitSweeps();
        CHECK(Probe::taken().size() == 1 + chunkCount());
    }
    log::setCallback(previous);
    CHECK(g_errors_logged.load() == 1);
}

// #############################################################################
//
//  14. A reset drops the passes not served yet
//
// #############################################################################

TEST_CASE("Maintenance - a reset drops the passes not served yet",
          "[maintenance][sweep-all]")
{
    Probe probe;
    Probe::hold.store(true);
    tick(ticksPerSweep());  // one sweep, held: the pass waits
    REQUIRE(Probe::awaitEntered(1));
    requestPass();

    // Waits for the held sweep, and goes before the pass.
    std::thread reset([] { GDSFPolicy::instance().resetForTesting(); });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (TestInternals::passesWaiting() == 0
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    REQUIRE(TestInternals::passesWaiting() == 1);
    Probe::hold.store(false);
    reset.join();
    GDSFPolicy::instance().awaitSweeps();
    CHECK(Probe::taken().size() == 1);

    // Not merged with the pass dropped: a new request is served.
    requestPass();
    GDSFPolicy::instance().awaitSweeps();
    CHECK(Probe::taken().size() == 1 + chunkCount());
}

// #############################################################################
//
//  15. The decisions' arithmetic: the wait, the target under pressure, the inflow
//
// #############################################################################

TEST_CASE("Maintenance - the decisions' arithmetic",
          "[maintenance][controller]")
{
    namespace detail = jcailloux::relais::cache::detail;

    SECTION("[controller] a decision every 100 ms, every 10 ms from 90 % of the budget") {
        CHECK(detail::decisionWait(0, 0, 0.0) == 100ms);
        CHECK(detail::decisionWait(size_t{1} << 30, 0, 1e9) == 100ms);  // no budget
        CHECK(detail::decisionWait(899, 1000, 0.0) == 100ms);
        CHECK(detail::decisionWait(900, 1000, 0.0) == 10ms);
        CHECK(detail::decisionWait(2000, 1000, 0.0) == 10ms);
    }

    SECTION("[controller] sooner while bytes come in fast: 1/64 of the budget, 1 ms at least") {
        constexpr size_t kBudget = size_t{64} << 20;  // 1/64: 1 MiB
        constexpr double kMiB = double(1 << 20);
        CHECK(detail::decisionWait(0, kBudget, 1 * kMiB) == 100ms);    // 1 s: no sooner
        CHECK(detail::decisionWait(0, kBudget, 20 * kMiB) == 50ms);
        CHECK(detail::decisionWait(0, kBudget, 200 * kMiB) == 5ms);
        CHECK(detail::decisionWait(kBudget, kBudget, 20 * kMiB) == 10ms);  // near: 10 ms already
        CHECK(detail::decisionWait(kBudget, kBudget, 200 * kMiB) == 5ms);
        CHECK(detail::decisionWait(0, kBudget, 4096 * kMiB) == 1ms);   // 0.24 ms: the floor
    }

    SECTION("[controller] under pressure, the overshoot and what comes in during a sweep") {
        CHECK(detail::evictionTarget(1000, 1000, 1e6, 0.01) == 0);  // at the budget
        CHECK(detail::evictionTarget(1500, 0, 1e6, 0.01) == 0);     // no budget
        CHECK(detail::evictionTarget(1500, 1000, 0.0, 0.01) == 500);
        CHECK(detail::evictionTarget(1500, 1000, 1e6, 0.0) == 500);
        CHECK(detail::evictionTarget(1500, 1000, 1e6, 0.01) == 500 + 10'000);
    }

    SECTION("[controller] the inflow: the cached bytes gained and what the sweeps evicted, per second") {
        detail::InflowMeter meter;
        const auto t0 = std::chrono::steady_clock::time_point{} + std::chrono::hours{1};
        auto near = [](double a, double b) { return std::abs(a - b) < 1.0; };

        meter.measure(10'000, 0, t0);
        meter.measure(11'000, 0, t0 + 4ms);  // the window is open: no rate yet
        CHECK(meter.rate() == 0.0);
        // 500 bytes more than at the start, 1500 evicted: 2000 came in over 10 ms.
        meter.measure(10'500, 1'500, t0 + 10ms);
        CHECK(near(meter.rate(), 200'000.0));
        // A new window opens: the last one closed stays.
        meter.measure(10'500, 0, t0 + 11ms);
        CHECK(near(meter.rate(), 200'000.0));
        // More left than came in: nothing comes in.
        meter.measure(9'500, 0, t0 + 21ms);
        CHECK(meter.rate() == 0.0);
    }
}

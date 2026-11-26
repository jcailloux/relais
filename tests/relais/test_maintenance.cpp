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
 *  15. The decisions' arithmetic: the wait, the target under pressure, the inflow,
 *      the epoch's wait
 *
 * The epoch, which the maintenance thread advances for every thread (a
 * retire, on a request's path, only pushes and frees):
 *  16. A block is freed at its thread's next retire, two advances after it
 *  17. A reader keeps what was retired after it until it leaves; the time it
 *      holds the epoch is published
 *  18. At rest, the epoch does not advance
 *  19. An advance per so many retires, at most one per millisecond
 *  20. An advancer that runs late: a thread steps on its own
 *  21. The epoch advances while the maintenance thread scans a long chunk
 *  22. What the maintenance thread's sweeps retire is freed with no other sweep
 *  23. A thread that stalls a moment does not hold the advances back
 */

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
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
#include <jcailloux/relais/cache/ChunkMap.h>
#include <jcailloux/relais/cache/GDSFPolicy.h>
#include <jcailloux/relais/repository/Repo.h>
#include <utils/epoch.h>

#include "fixtures/RelaisTestAccessors.h"

namespace {

using jcailloux::relais::cache::GDSFPolicy;
using relais_test::TestInternals;
using namespace std::chrono_literals;

/// Counts its destructions: a pool destroys a block as it frees it.
struct Freed {
    static inline std::atomic<long> count{0};
    ~Freed() { count.fetch_add(1, std::memory_order_relaxed); }
};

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
    // Blocks each sweep retires into pool(), on the thread that sweeps.
    static inline std::atomic<int> retires_per_sweep{0};
    // Run once by the next sweep, on the thread that sweeps.
    static inline std::atomic<std::function<void()>*> during{nullptr};

    /// Allocated on the heap and never freed, as relais's pools are: the
    /// maintenance thread frees its lists there (see release).
    static epoch::memory_pool<Freed>& pool() {
        static auto* p = new epoch::memory_pool<Freed>();
        return *p;
    }

    /// The registry entry's release_fn: frees what the calling thread
    /// retired into pool() and no reader can still see.
    static bool release() { return pool().release_retired(); }

    static size_t sweep(long chunk) {
        if (!armed.load(std::memory_order_acquire)) return 0;
        for (int i = retires_per_sweep.load(); i > 0; --i) pool().Retire(pool().New());
        if (auto* f = during.exchange(nullptr, std::memory_order_acq_rel)) (*f)();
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
        // Enrolled once, as a tier is: the maintenance thread stops at exit,
        // before the epoch it advances goes (statics end in reverse order).
        static struct Enrolled {
            Enrolled() { GDSFPolicy::instance().enroll({&sweep, &size, "test:probe", &release}); }
            ~Enrolled() { GDSFPolicy::instance().stopMaintenance(); }
        } enrolled;
        // No request pending, cursor and tick counter at 0.
        GDSFPolicy::instance().resetForTesting();
        {
            std::lock_guard lock(mu);
            sweeps.clear();
        }
        entered.store(0);
        hold.store(false);
        throws.store(0);
        retires_per_sweep.store(0);
        during.store(nullptr);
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

long epochNow() { return epoch::internal::get_epoch().get_current(); }

/// Asks the maintenance thread to decide, every 2 ms, until the epoch
/// reaches `target`: true once it does, within 2 s.
bool awaitEpoch(long target) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (epochNow() < target) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        GDSFPolicy::instance().decideNow();
        std::this_thread::sleep_for(2ms);
    }
    return true;
}

/// Retires `n` blocks into `pool` on the calling thread.
void retire(epoch::memory_pool<Freed>& pool, long n) {
    for (long i = 0; i < n; ++i) pool.Retire(pool.New());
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

    SECTION("[epoch] the epoch looked at within 10 ms while blocks are retired, 100 ms at rest") {
        auto near = [](std::chrono::nanoseconds a, std::chrono::nanoseconds b) {
            return a - b < 1us && b - a < 1us;
        };
        // At rest: nothing retired for 100 ms, whatever the rate read before.
        CHECK(detail::epochWait(0.0, 0, 100ms) == 100ms);
        CHECK(detail::epochWait(1e6, 0, 1s) == 100ms);
        // Retired a moment ago, no rate since (a thread that stalled): 10 ms.
        CHECK(detail::epochWait(0.0, 0, 0ms) == 10ms);
        CHECK(detail::epochWait(0.0, 0, 20ms) == 10ms);
        // The time the rest of the count takes: here the whole count in 4 ms.
        constexpr uint64_t kCount = detail::kAdvanceRetires;
        constexpr double kRate = static_cast<double>(kCount) * 250.0;
        CHECK(near(detail::epochWait(kRate, 0, 0ms), 4ms));
        CHECK(near(detail::epochWait(kRate, kCount / 2, 0ms), 2ms));
        // No longer than 10 ms at a low rate, no sooner than 1 ms at a high one.
        CHECK(detail::epochWait(kRate / 10, 0, 0ms) == 10ms);
        CHECK(detail::epochWait(kRate * 10, 0, 0ms) == 1ms);
        CHECK(detail::epochWait(kRate, 2 * kCount, 0ms) == 1ms);  // more than the count pending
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

// #############################################################################
//
//  16. A block is freed at its thread's next retire, two advances after it
//
// #############################################################################

TEST_CASE("Maintenance - a retired block is freed at its thread's next retire, two advances after it",
          "[maintenance][epoch]")
{
    Probe probe;
    REQUIRE(epoch::internal::get_epoch().has_advancer());
    epoch::memory_pool<Freed> pool;
    const long freed = Freed::count.load();

    retire(pool, 1);
    const long retired_at = epochNow();
    // The maintenance thread advances the epoch twice after a retire, with
    // nothing retired since.
    REQUIRE(awaitEpoch(retired_at + 2));
    retire(pool, 1);
    CHECK(Freed::count.load() == freed + 1);
}

// #############################################################################
//
//  17. A reader keeps what was retired after it until it leaves; the time it
//      holds the epoch is published
//
// #############################################################################

TEST_CASE("Maintenance - a reader keeps what was retired after it until it leaves, and how long it holds the epoch is published",
          "[maintenance][epoch]")
{
    Probe probe;
    auto& policy = GDSFPolicy::instance();
    epoch::memory_pool<Freed> pool;
    const long freed = Freed::count.load();

    long retired_at = 0;
    {
        auto reader = epoch::EpochGuard::acquire();
        retire(pool, 1);
        retired_at = epochNow();
        // The epoch moves once at most past the reader's: an advance fails,
        // and the time since is published.
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (policy.epochHeldFor() == 0ns && std::chrono::steady_clock::now() < deadline) {
            policy.decideNow();
            std::this_thread::sleep_for(2ms);
        }
        REQUIRE(policy.epochHeldFor() > 0ns);
        std::this_thread::sleep_for(10ms);
        CHECK(policy.epochHeldFor() >= 10ms);
        CHECK(epochNow() <= retired_at + 1);
        retire(pool, 1);
        CHECK(Freed::count.load() == freed);
    }

    REQUIRE(awaitEpoch(retired_at + 2));
    retire(pool, 1);
    CHECK(Freed::count.load() >= freed + 1);
    CHECK(policy.epochHeldFor() == 0ns);
}

// #############################################################################
//
//  18. At rest, the epoch does not advance
//
// #############################################################################

TEST_CASE("Maintenance - at rest, the epoch does not advance",
          "[maintenance][epoch]")
{
    Probe probe;
    // A decision asked for, past the bound of one advance per interval: each
    // could advance the epoch.
    auto decide = [] {
        std::this_thread::sleep_for(2 * GDSFPolicy::kAdvanceInterval);
        GDSFPolicy::instance().decideNow();
        TestInternals::awaitDecision();
    };
    // What earlier tests retired gets its two advances first; then decisions
    // in a row leave the epoch where it is.
    long last = epochNow();
    int quiet = 0;
    for (int i = 0; i < 100 && quiet < 5; ++i) {
        decide();
        const long now = epochNow();
        quiet = now == last ? quiet + 1 : 0;
        last = now;
    }
    REQUIRE(quiet == 5);

    for (int i = 0; i < 20; ++i) decide();
    CHECK(epochNow() == last);
}

// #############################################################################
//
//  19. An advance per so many retires, at most one per millisecond
//
// #############################################################################

TEST_CASE("Maintenance - the epoch advances once per so many retires, at most once per millisecond",
          "[maintenance][epoch]")
{
    Probe probe;
    constexpr long kRetires = static_cast<long>(GDSFPolicy::kAdvanceRetires);

    SECTION("[epoch] an advance per kAdvanceRetires retires") {
        epoch::memory_pool<Freed> pool;
        // An eighth of the count each millisecond: an advance due every 8 ms
        // or so, well under the bound. The maintenance thread reads the rate
        // of retires as it wakes, at its next decision after a rest (100 ms
        // at most): the count starts once it follows them.
        constexpr int kCounts = 8;
        auto pace = [&pool](std::chrono::milliseconds span) {
            const auto end = std::chrono::steady_clock::now() + span;
            while (std::chrono::steady_clock::now() < end) {
                retire(pool, kRetires / 8);
                std::this_thread::sleep_for(1ms);
            }
        };
        pace(250ms);
        const long before = epochNow();
        for (int i = 0; i < 8 * kCounts; ++i) {
            retire(pool, kRetires / 8);
            std::this_thread::sleep_for(1ms);
        }
        const long advances = epochNow() - before;
        INFO(advances << " advances for " << kCounts << " counts of retires");
        CHECK(advances >= kCounts / 2);
        CHECK(advances <= 2 * kCounts + 2);
    }

    SECTION("[epoch] at most one per kAdvanceInterval, while the maintenance thread sweeps too") {
        // Twice the count each millisecond, from another thread: an advance
        // due twice per millisecond.
        std::atomic<bool> stop{false};
        std::thread retirer([&stop] {
            epoch::memory_pool<Freed> pool;
            auto next = std::chrono::steady_clock::now();
            while (!stop.load()) {
                retire(pool, 2 * kRetires);
                next += 1ms;
                std::this_thread::sleep_until(next);
            }
        });
        // A sweep that looks at the epoch as often as it can, for 100 ms.
        std::atomic<long> advances{-1};
        std::atomic<long> elapsed_ms{0};
        std::function<void()> sweep = [&advances, &elapsed_ms] {
            const long from = epochNow();
            const auto t0 = std::chrono::steady_clock::now();
            while (std::chrono::steady_clock::now() - t0 < 100ms) {
                GDSFPolicy::betweenMorsels();
            }
            advances.store(epochNow() - from);
            elapsed_ms.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t0).count());
        };
        Probe::during.store(&sweep);
        tick(ticksPerSweep());
        GDSFPolicy::instance().awaitSweeps();
        stop.store(true);
        retirer.join();

        INFO(advances.load() << " advances in " << elapsed_ms.load() << " ms");
        CHECK(advances.load() >= 5);  // as it swept
        CHECK(advances.load() <= elapsed_ms.load() + 1);
    }
}

// #############################################################################
//
//  20. An advancer that runs late: a thread steps on its own
//
// #############################################################################

TEST_CASE("Maintenance - while the advancer runs late, a thread steps on its own once it waited long enough",
          "[maintenance][epoch]")
{
    Probe probe;
    auto& ep = epoch::internal::get_epoch();
    constexpr long kFallback = epoch::memory_pool<Freed>::fallback_retires;
    constexpr long kStep = 10;
    const long scan = kStep * ((epoch::internal::num_workers() + 7) / 8 + 1);
    epoch::memory_pool<Freed> pool;
    const long freed = Freed::count.load();

    TestInternals::PauseAdvancer late;
    const auto state = ep.epoch_state.load();
    const long before = epochNow();

    // A retire only pushes, until the lists waited fallback_retires retires.
    retire(pool, kFallback);
    CHECK(ep.epoch_state.load() == state);
    CHECK(epochNow() == before);

    // Then a step every 10 retires, until the epoch moves: a scan, and a step
    // that catches up with the advancer's last advance.
    long n = 0;
    while (epochNow() == before && n < 1'000'000) {
        retire(pool, 1);
        ++n;
    }
    CHECK(epochNow() == before + 1);
    CHECK(n <= scan + 2 * kStep);

    // Once it moved, the lists wait again before they step; the next move
    // frees what was retired before the first.
    while (Freed::count.load() == freed && n < 1'000'000) {
        retire(pool, 1);
        ++n;
    }
    CHECK(Freed::count.load() > freed);
    CHECK(n <= kFallback + 2 * scan + 3 * kStep);
}

// #############################################################################
//
//  21. The epoch advances while the maintenance thread scans a long chunk
//
// #############################################################################

TEST_CASE("Maintenance - the epoch advances while the maintenance thread scans a long chunk",
          "[maintenance][epoch]")
{
    using Map = jcailloux::relais::cache::detail::ChunkMap<int64_t, int64_t>;
    // Never freed: the map's table is not (see ~ChunkMap).
    static Map& map = *new Map();
    Probe probe;
    constexpr long kRetires = static_cast<long>(GDSFPolicy::kAdvanceRetires);

    // Eight morsels at least, scanned in about 400 ms.
    int64_t keys = 0;
    while (map.num_buckets() < 8 * Map::kMorselBuckets) {
        (void)map.upsert(keys, keys);
        ++keys;
    }
    const auto per_entry = std::chrono::nanoseconds{400ms} / keys;

    std::atomic<long> started{-1};
    std::atomic<long> highest{-1};
    std::function<void()> sweep = [&] {
        (void)map.cleanup_chunk(0, 1, [&](const int64_t&, auto) {
            const long now = epochNow();
            long expected = -1;
            started.compare_exchange_strong(expected, now);
            if (now > highest.load()) highest.store(now);
            const auto until = std::chrono::steady_clock::now() + per_entry;
            while (std::chrono::steady_clock::now() < until) {}
            return false;
        });
    };

    // While the scan runs, two counts of retires, each after the epoch
    // moved for the one before: no thread steps on its own (fewer than
    // fallback_retires), the maintenance thread advances between morsels.
    std::thread retirer([&] {
        epoch::memory_pool<Freed> pool;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (started.load() < 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        const long from = started.load();
        for (long target = from + 1; target <= from + 2; ++target) {
            retire(pool, kRetires);
            while (epochNow() < target && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(1ms);
            }
        }
    });

    Probe::during.store(&sweep);
    tick(ticksPerSweep());
    GDSFPolicy::instance().awaitSweeps();
    retirer.join();

    INFO(keys << " entries in " << map.num_buckets() << " buckets");
    REQUIRE(started.load() >= 0);
    // Two advances while the scan read the chunk: no guard held it back.
    CHECK(highest.load() >= started.load() + 2);
}

// #############################################################################
//
//  22. What the maintenance thread's sweeps retire is freed with no other sweep
//
// #############################################################################

TEST_CASE("Maintenance - what the maintenance thread's sweeps retire is freed with no other sweep",
          "[maintenance][epoch]")
{
    Probe probe;
    constexpr long kRetired = 100;
    const long freed = Freed::count.load();

    Probe::retires_per_sweep.store(kRetired);
    tick(ticksPerSweep());
    GDSFPolicy::instance().awaitSweeps();
    Probe::retires_per_sweep.store(0);
    REQUIRE(Probe::taken().size() == 1);

    // Freed after the advances that follow, by the thread that retired them.
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (Freed::count.load() < freed + kRetired && std::chrono::steady_clock::now() < deadline) {
        GDSFPolicy::instance().decideNow();
        std::this_thread::sleep_for(2ms);
    }
    CHECK(Freed::count.load() == freed + kRetired);
    CHECK(Probe::taken().size() == 1);
}

// #############################################################################
//
//  23. A thread that stalls a moment does not hold the advances back
//
// #############################################################################

TEST_CASE("Maintenance - a thread that stalls a moment does not hold the advances back once it retires again",
          "[maintenance][epoch]")
{
    Probe probe;
    epoch::memory_pool<Freed> pool;
    constexpr long kRetires = static_cast<long>(GDSFPolicy::kAdvanceRetires);

    // Retires at a steady pace: the maintenance thread follows them.
    const auto steady_end = std::chrono::steady_clock::now() + 100ms;
    while (std::chrono::steady_clock::now() < steady_end) {
        retire(pool, kRetires / 8);
        std::this_thread::sleep_for(1ms);
    }
    // A stall, as when the scheduler preempts the thread: nothing retired for
    // 20 ms. Then a decision: the next one is 100 ms away, and the rate of
    // retires the maintenance thread read last is none.
    std::this_thread::sleep_for(20ms);
    GDSFPolicy::instance().decideNow();
    TestInternals::awaitDecision();
    const long from = epochNow();

    // The thread retires a count again: the epoch advances within the wait
    // kept while retires are recent, not at the next decision.
    const auto t0 = std::chrono::steady_clock::now();
    retire(pool, kRetires);
    while (epochNow() == from && std::chrono::steady_clock::now() - t0 < 500ms) {
        std::this_thread::sleep_for(1ms);
    }
    const auto took = std::chrono::steady_clock::now() - t0;
    INFO(std::chrono::duration_cast<std::chrono::milliseconds>(took).count() << " ms to the next advance");
    CHECK(epochNow() > from);
    CHECK(took < 60ms);
}

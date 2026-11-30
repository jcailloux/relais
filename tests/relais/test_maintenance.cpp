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
 *
 * The epoch, which relais-clock advances for every thread (a retire, on a
 * request's path, only pushes and frees):
 *  16. A block is freed at its thread's next retire, two advances after it
 *  17. A reader keeps what was retired after it until it leaves; the time it
 *      holds the epoch is published, and the advances it holds back issue
 *      one membarrier
 *  18. At rest, the epoch does not advance
 *  19. At most one advance per millisecond, while blocks wait for one
 *  20. An advancer that runs late: a thread steps on its own
 *  21. The epoch advances while the maintenance thread scans a long chunk
 *  22. What the maintenance thread's sweeps retire is freed with no other sweep
 *  23. At rest, relais-clock waits for the next retire, which wakes it; a wake
 *      it misses is caught at the end of its rest
 *  24. While a sweep runs, the epoch advances and what a thread retires is
 *      freed
 *  25. The maintenance thread frees what its sweeps retired a slice at a
 *      time: a pass waits no longer for the exclusion
 *  26. A long sweep frees what it retired as it goes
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
using Advancer = jcailloux::relais::cache::detail::EpochAdvancer;
using relais_test::TestInternals;
using namespace std::chrono_literals;

/// Counts its destructions: a pool destroys a block as it frees it.
struct Freed {
    static inline std::atomic<long> count{0};
    // How long each destruction takes, to make a release last (0: at once).
    static inline std::atomic<long> destroy_ns{0};
    ~Freed() {
        if (const long ns = destroy_ns.load(std::memory_order_relaxed)) {
            const auto until = std::chrono::steady_clock::now() + std::chrono::nanoseconds{ns};
            while (std::chrono::steady_clock::now() < until) {}
        }
        count.fetch_add(1, std::memory_order_relaxed);
    }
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

    /// The registry entry's release_fn: frees up to n blocks of what the
    /// calling thread retired into pool() and no reader can still see.
    static epoch::retired_left release(size_t n) { return pool().release_retired(n); }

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
        // Enrolled once, as a tier is, the epoch's advances started first as
        // a tier starts them: the maintenance thread stops at exit, then
        // relais-clock's advances, before the epoch goes (statics end in
        // reverse order).
        static struct Enrolled {
            Enrolled() {
                Advancer::ensureStarted();
                GDSFPolicy::instance().enroll({
                    nullptr,
                    +[](void*, long chunk) { return sweep(chunk); },
                    +[](void*) { return size(); },
                    "test:probe",
                    +[](void*, size_t n) { return release(n); },
                });
            }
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

/// True once the epoch reaches `target`, within 2 s.
bool awaitEpoch(long target) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (epochNow() < target) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

/// True once the epoch stood still for 20 ms, within 2 s: what was retired
/// before had its two advances.
bool awaitQuietEpoch() {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    long last = epochNow();
    auto since = std::chrono::steady_clock::now();
    while (std::chrono::steady_clock::now() - since < 20ms) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(1ms);
        if (const long now = epochNow(); now != last) {
            last = now;
            since = std::chrono::steady_clock::now();
        }
    }
    return true;
}

/// True once a block retired after `before` (the epoch read before its
/// retire) can be freed: the epoch moved twice past `before`, and stands
/// still. The block was counted in `before` or a later epoch, which the test
/// does not know: relais-clock advances until it is free, and stops.
bool awaitFreeable(long before) {
    return awaitEpoch(before + 2) && awaitQuietEpoch();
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

    SECTION("[controller] the stores' demand: bytes counted by the caller, per second") {
        detail::InflowMeter meter;
        const auto t0 = std::chrono::steady_clock::time_point{} + std::chrono::hours{1};
        auto near = [](double a, double b) { return std::abs(a - b) < 1.0; };

        meter.add(5'000, t0);  // starts the window: not counted
        meter.add(1'000, t0 + 4ms);
        CHECK(meter.rate() == 0.0);
        meter.add(2'000, t0 + 10ms);  // 3000 over 10 ms
        CHECK(near(meter.rate(), 300'000.0));
        meter.add(0, t0 + 20ms);
        CHECK(meter.rate() == 0.0);
    }

    SECTION("[controller] the margin: what waits to be freed, and what comes in until the next decision") {
        using detail::Margin;
        CHECK(Margin::needed(0, 0.0, 10ms) == 0);
        CHECK(Margin::needed(4'000, 0.0, 10ms) == 4'000);
        CHECK(Margin::needed(0, 1e6, 10ms) == 10'000);
        CHECK(Margin::needed(4'000, 1e6, 10ms) == 14'000);
        CHECK(Margin::needed(4'000, 1e6, 0ms) == 4'000);
        CHECK(Margin::needed(UINT64_MAX - 10, 1e6, 10ms) == UINT64_MAX);  // saturates
        CHECK(Margin::needed(0, 1e30, 1000ms) == static_cast<uint64_t>(1e18));
    }

    SECTION("[controller] what comes in waits for the next decision and a sweep, no longer than 1/64 takes") {
        using detail::Margin;
        constexpr size_t kTarget = size_t{64} << 20;  // 1/64: 1 MiB
        constexpr double kMiB = double(1 << 20);
        auto near = [](std::chrono::nanoseconds a, std::chrono::nanoseconds b) {
            return std::chrono::abs(a - b) <= 1us;
        };
        CHECK(near(Margin::unseen(10ms, 0.0, kTarget, 0.0), 10ms));
        CHECK(near(Margin::unseen(10ms, 0.02, kTarget, 0.0), 30ms));     // no rate: no bound
        CHECK(near(Margin::unseen(10ms, -1.0, kTarget, 0.0), 10ms));
        CHECK(near(Margin::unseen(10ms, 0.02, kTarget, 10 * kMiB), 30ms));
        CHECK(near(Margin::unseen(10ms, 0.5, kTarget, 10 * kMiB), 100ms));  // 1 MiB at 10 MiB/s
        CHECK(Margin::unseen(10ms, 0.5, kTarget, 200 * kMiB) == 10ms);       // 5 ms: the wait
    }

    SECTION("[controller] the margin rises at once, and falls back by half a second") {
        using detail::Margin;
        static_assert(Margin::kHalfLife == 1000ms);
        const auto t0 = std::chrono::steady_clock::time_point{} + std::chrono::hours{1};
        Margin m;
        CHECK(m.bytes() == 0);
        CHECK(m.follow(800'000, t0) == 800'000);           // the first measure
        CHECK(m.follow(1'000'000, t0 + 1ms) == 1'000'000);  // up: at once
        // Down: halfway to what is needed per half-life.
        CHECK(m.follow(200'000, t0 + 1001ms) == 600'000);
        CHECK(m.follow(200'000, t0 + 2001ms) == 400'000);
        CHECK(m.follow(0, t0 + 3001ms) == 200'000);
        // Never below what is needed, however long it waited.
        CHECK(m.follow(150'000, t0 + 3001ms + std::chrono::hours{1}) == 150'000);
        // Up again from there, at once.
        CHECK(m.follow(500'000, t0 + 3002ms + std::chrono::hours{1}) == 500'000);
        // A measure stamped before the last one (a test's own clock): it stays.
        CHECK(m.follow(100'000, t0 + 2002ms + std::chrono::hours{1}) == 500'000);
        CHECK(m.bytes() == 500'000);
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

    // relais-clock advances the epoch twice after a retire, with nothing
    // retired since.
    const long before = epochNow();
    retire(pool, 1);
    REQUIRE(awaitFreeable(before));
    retire(pool, 1);
    CHECK(Freed::count.load() == freed + 1);
}

// #############################################################################
//
//  17. A reader keeps what was retired after it until it leaves; the time it
//      holds the epoch is published, and the advances it holds back issue
//      one membarrier
//
// #############################################################################

TEST_CASE("Maintenance - a reader keeps what was retired after it until it leaves, and how long it holds the epoch is published",
          "[maintenance][epoch]")
{
    Probe probe;
    auto& ep = epoch::internal::get_epoch();
    epoch::memory_pool<Freed> pool;
    const long freed = Freed::count.load();

    const long before = epochNow();
    long retired_at = 0;
    {
        auto reader = epoch::EpochGuard::acquire();
        retire(pool, 1);
        retired_at = epochNow();
        // The epoch moves once at most past the reader's: an advance fails,
        // and the time since is published.
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (Advancer::epochHeldFor() == 0ns && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        REQUIRE(Advancer::epochHeldFor() > 0ns);
        const unsigned long barriers = ep.barriers.load();
        std::this_thread::sleep_for(10ms);
        CHECK(Advancer::epochHeldFor() >= 10ms);
        // Tried again every millisecond meanwhile, with no other membarrier:
        // the one issued in this epoch made visible what it had to.
        CHECK(ep.barriers.load() == barriers);
        CHECK(epochNow() <= retired_at + 1);
        retire(pool, 1);
        CHECK(Freed::count.load() == freed);
    }

    REQUIRE(awaitFreeable(before));
    retire(pool, 1);
    CHECK(Freed::count.load() >= freed + 1);
    CHECK(Advancer::epochHeldFor() == 0ns);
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
    // What earlier tests retired gets its two advances first.
    REQUIRE(awaitQuietEpoch());
    const long last = epochNow();

    // Then neither time nor the maintenance thread's decisions move it.
    std::this_thread::sleep_for(20ms);
    for (int i = 0; i < 20; ++i) {
        GDSFPolicy::instance().decideNow();
        TestInternals::awaitDecision();
    }
    CHECK(epochNow() == last);
}

// #############################################################################
//
//  19. At most one advance per millisecond, while blocks wait for one
//
// #############################################################################

TEST_CASE("Maintenance - the epoch advances at most once per millisecond, while blocks wait for one",
          "[maintenance][epoch]")
{
    Probe probe;
    // Thousands of blocks each millisecond, from another thread: an advance
    // is wanted all the time.
    std::atomic<bool> stop{false};
    std::thread retirer([&stop] {
        epoch::memory_pool<Freed> pool;
        auto next = std::chrono::steady_clock::now();
        while (!stop.load()) {
            retire(pool, 2048);
            next += 1ms;
            std::this_thread::sleep_until(next);
        }
    });
    std::this_thread::sleep_for(10ms);
    const long from = epochNow();
    const auto t0 = std::chrono::steady_clock::now();
    std::this_thread::sleep_for(100ms);
    const long advances = epochNow() - from;
    const long elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    stop.store(true);
    retirer.join();

    INFO(advances << " advances in " << elapsed_ms << " ms");
    CHECK(advances <= elapsed_ms + 1);
    CHECK(advances >= elapsed_ms / 10);  // at the interval's pace, loosely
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

    // While the scan runs, a block retired, then another once the epoch
    // moved: relais-clock advances meanwhile, if no guard holds it back.
    std::thread retirer([&] {
        epoch::memory_pool<Freed> pool;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (started.load() < 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        const long from = started.load();
        for (long target = from + 1; target <= from + 2; ++target) {
            retire(pool, 1);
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

    // Freed after the two advances that follow, by the thread that retired
    // them, which looks at its lists as the epoch moves: not at its next
    // decision, 100 ms after the sweep's.
    const auto t0 = std::chrono::steady_clock::now();
    while (Freed::count.load() < freed + kRetired && std::chrono::steady_clock::now() - t0 < 2s) {
        std::this_thread::sleep_for(1ms);
    }
    const auto took = std::chrono::steady_clock::now() - t0;
    INFO(std::chrono::duration_cast<std::chrono::milliseconds>(took).count() << " ms to free them");
    CHECK(Freed::count.load() == freed + kRetired);
    CHECK(took < 50ms);
    CHECK(Probe::taken().size() == 1);
}

// #############################################################################
//
//  23. At rest, relais-clock waits for the next retire, which wakes it; a
//      wake it misses is caught at the end of its rest
//
// #############################################################################

TEST_CASE("Maintenance - at rest, relais-clock waits for the next retire, which wakes it",
          "[maintenance][epoch]")
{
    Probe probe;
    auto& ep = epoch::internal::get_epoch();
    epoch::memory_pool<Freed> pool;
    auto now = [] { return std::chrono::steady_clock::now(); };

    // It rests once nothing was retired for kRest.
    const auto retired_at = now();
    retire(pool, 1);
    const auto deadline = retired_at + 2s;
    while (!ep.resting.load() && now() < deadline) std::this_thread::sleep_for(1ms);
    REQUIRE(ep.resting.load());
    CHECK(now() - retired_at >= Advancer::kRest);

    SECTION("[epoch] the next retire wakes it: the epoch advances at once") {
        const long from = epochNow();
        const auto t0 = now();
        retire(pool, 1);
        CHECK_FALSE(ep.resting.load());  // taken down by the retire
        while (epochNow() == from && now() - t0 < 500ms) std::this_thread::sleep_for(100us);
        const auto took = now() - t0;
        INFO(std::chrono::duration_cast<std::chrono::microseconds>(took).count() << " µs to the advance");
        CHECK(epochNow() > from);
        CHECK(took < 20ms);  // not at the end of its rest
    }

    SECTION("[epoch] a wake it misses: the epoch advances at the end of its rest") {
        // As a retire that missed the flag: taken down by hand, nothing woken.
        // The rest ends within kRest, or sooner as the thread wakes to
        // refresh the clock.
        ep.resting.store(false);
        const long from = epochNow();
        const auto t0 = now();
        retire(pool, 1);
        while (epochNow() == from && now() - t0 < 500ms) std::this_thread::sleep_for(1ms);
        const auto took = now() - t0;
        INFO(std::chrono::duration_cast<std::chrono::milliseconds>(took).count() << " ms to the advance");
        CHECK(epochNow() > from);
        CHECK(took <= Advancer::kRest + 50ms);
    }
}

// #############################################################################
//
//  24. While a sweep runs, the epoch advances and what a thread retires is
//      freed
//
// #############################################################################

TEST_CASE("Maintenance - while a sweep runs, the epoch advances and what a thread retires is freed",
          "[maintenance][epoch]")
{
    Probe probe;
    epoch::memory_pool<Freed> pool;
    const long freed = Freed::count.load();

    // A sweep that holds the maintenance thread.
    Probe::hold.store(true);
    tick(ticksPerSweep());
    REQUIRE(Probe::awaitEntered(1));

    const long before = epochNow();
    retire(pool, 1);
    REQUIRE(awaitFreeable(before));
    retire(pool, 1);
    CHECK(Freed::count.load() == freed + 1);
    CHECK(Probe::entered.load() == 1);  // the sweep still held
}

// #############################################################################
//
//  25. The maintenance thread frees what its sweeps retired a slice at a
//      time: a pass waits no longer for the exclusion
//
// #############################################################################

TEST_CASE("Maintenance - the maintenance thread frees what its sweeps retired a slice at a time",
          "[maintenance][epoch]")
{
    Probe probe;
    // 100 000 blocks of 2 µs each: 200 ms to free them all.
    constexpr long kRetired = 100'000;
    struct SlowFrees {
        SlowFrees() { Freed::destroy_ns.store(2'000); }
        ~SlowFrees() { Freed::destroy_ns.store(0); }
    } slow;
    const long freed = Freed::count.load();
    {
        // A reader holds the epoch back as the sweep retires them: none is
        // freed yet, the maintenance thread's lists hold them all.
        auto reader = epoch::EpochGuard::acquire();
        Probe::retires_per_sweep.store(kRetired);
        tick(ticksPerSweep());
        GDSFPolicy::instance().awaitSweeps();
        Probe::retires_per_sweep.store(0);
        CHECK(Freed::count.load() == freed);
    }

    // While the maintenance thread frees them, a forced pass takes the
    // exclusion again and again: it waits for a slice at most.
    std::chrono::nanoseconds longest{0};
    int takes = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (Freed::count.load() < freed + kRetired && std::chrono::steady_clock::now() < deadline) {
        const auto t0 = std::chrono::steady_clock::now();
        {
            TestInternals::HoldSweepExclusion pass;
        }
        longest = std::max<std::chrono::nanoseconds>(longest, std::chrono::steady_clock::now() - t0);
        ++takes;
        std::this_thread::sleep_for(1ms);
    }

    INFO(takes << " passes, the longest wait " <<
         std::chrono::duration_cast<std::chrono::microseconds>(longest).count() << " µs");
    CHECK(Freed::count.load() == freed + kRetired);
    CHECK(takes >= 10);  // the release took a while
    CHECK(longest < 20ms);
}

// #############################################################################
//
//  26. A long sweep frees what it retired as it goes
//
// #############################################################################

TEST_CASE("Maintenance - a long sweep frees what it retired as it goes",
          "[maintenance][epoch]")
{
    Probe probe;
    constexpr long kRetired = 100;
    const long freed = Freed::count.load();

    // A sweep that retires, then reads on for a second at most, between two
    // morsels each millisecond, until what it retired is freed.
    std::atomic<bool> freed_in_sweep{false};
    std::function<void()> sweep = [&] {
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        while (std::chrono::steady_clock::now() < deadline) {
            GDSFPolicy::betweenMorsels();
            if (Freed::count.load() >= freed + kRetired) {
                freed_in_sweep.store(true);
                return;
            }
            std::this_thread::sleep_for(1ms);
        }
    };
    Probe::retires_per_sweep.store(kRetired);
    Probe::during.store(&sweep);
    tick(ticksPerSweep());
    GDSFPolicy::instance().awaitSweeps();
    Probe::retires_per_sweep.store(0);

    CHECK(freed_in_sweep.load());
}

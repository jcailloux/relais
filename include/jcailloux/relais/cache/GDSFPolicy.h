#ifndef JCX_RELAIS_CACHE_GDSF_POLICY_H
#define JCX_RELAIS_CACHE_GDSF_POLICY_H

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <stop_token>
#include <string_view>
#include <thread>
#include <vector>

#include <utils/epoch.h>
#include <utils/threads/thread_id_pool.h>

#include "jcailloux/relais/cache/CacheMetadata.h"
#include "jcailloux/relais/cache/L1Ledger.h"
#include "jcailloux/relais/cache/Metrics.h"
#include "jcailloux/relais/runtime/RuntimeThread.h"
#include "jcailloux/relais/BlockBytes.h"
#include "jcailloux/relais/Log.h"

#ifndef RELAIS_GDSF_ENABLED
#define RELAIS_GDSF_ENABLED 0
#endif

#ifndef RELAIS_CLEANUP_FREQUENCY_LOG2
#define RELAIS_CLEANUP_FREQUENCY_LOG2 9
#endif

#ifdef RELAIS_BUILDING_TESTS
namespace relais_test { struct TestInternals; }
#endif

namespace jcailloux::relais::cache {

// =========================================================================
// Configuration
// =========================================================================

struct GDSFConfig {
    float decay_rate = 0.95f;                // x0.95 per period of activity (GDSFPolicy::kAgingTicks)
    float histogram_alpha = 0.3f;            // EMA smoothing for histogram merges
    size_t max_memory = 0;                   // L1 memory budget in bytes (0 = from env / unlimited)
    long chunk_count = 8;                    // number of chunks for all ChunkMaps (uniform)
};

namespace detail {

// =========================================================================
// fast_log2_approx — IEEE 754 bit manipulation (~1-2ns, branchless)
// =========================================================================

inline float fast_log2_approx(float x) {
    uint32_t bits;
    std::memcpy(&bits, &x, 4);
    return static_cast<float>(bits >> 23) - 127.0f
         + static_cast<float>(bits & 0x7FFFFF) * (1.0f / 8388608.0f);
}

// =========================================================================
// ScoreHistogram — 128 log2 buckets for memory-aware eviction
// =========================================================================
//
// Covers scores from 2^-10 (~0.001) to 2^23.25 (~10M), clamped at both ends.
// Each bucket stores cumulative bytes of entries in that score range.
// O(1) recording via fast_log2_approx, O(N) threshold computation. A
// threshold evicts exactly the entries recorded in the buckets it covers
// (see upperBound).
// Size: 128 x 8B = 1KB.

struct ScoreHistogram {
    static constexpr int N = 128;                 // 128 log2 buckets covering [2^-10 .. 2^23.25]
    static constexpr float kLogMin = -10.0f;     // log2(0.001) ~ -10
    static constexpr float kLogMax = 23.25f;     // log2(10M) ~ 23.25
    static constexpr float kInvStep = static_cast<float>(N) / (kLogMax - kLogMin);

    uint64_t bytes[N] = {};

    void reset() { std::memset(bytes, 0, sizeof(bytes)); }

    /// The bucket a score is recorded in (0 for a score of 0 or below).
    static int bucketOf(float score) {
        return (score <= 0.0f) ? 0
            : std::clamp(static_cast<int>((fast_log2_approx(score) - kLogMin) * kInvStep),
                         0, N - 1);
    }

    /// Record an entry (score, byte size) into the appropriate bucket.
    void record(float score, size_t entry_bytes) {
        bytes[bucketOf(score)] += entry_bytes;
    }

    /// The least score recorded past bucket `i`: a score is below it exactly
    /// when it is recorded in bucket `i` or below. fast_log2_approx is linear
    /// in the bits of the float (bits / 2^23 − 127) and falls below log2 by up
    /// to 0.086, a third of a bucket: the bound is found on the bits, as the
    /// buckets are. The exact power of two would leave the scores of the
    /// bucket's upper third above it. +inf for the last bucket, where the
    /// largest scores are recorded.
    static float upperBound(int i) {
        if (i >= N - 1) return std::numeric_limits<float>::infinity();
        const double bound = static_cast<double>(kLogMin)
                           + static_cast<double>(i + 1) / static_cast<double>(kInvStep);
        auto bits = static_cast<uint32_t>(std::ceil((bound + 127.0) * 8388608.0));
        // bucketOf computes in float: step to its exact boundary.
        while (bucketOf(fromBits(bits - 1)) > i) --bits;
        while (bucketOf(fromBits(bits)) <= i) ++bits;
        return fromBits(bits);
    }

    /// Find the threshold score such that entries below it total >= target_bytes:
    /// the upper bound of the bucket where the bytes, walked low-to-high,
    /// reach the target, so that it evicts every entry of the buckets it
    /// covers.
    /// Returns 0 on cold start (empty histogram) to avoid nuclear eviction.
    /// Returns +inf when the histogram is populated but the target exceeds its
    /// total — evict everything in this chunk; the next sweeps evict more
    /// chunks as needed.
    float thresholdForBytes(size_t target_bytes) const {
        if (target_bytes == 0) return 0.0f;
        uint64_t cumul = 0;
        for (int i = 0; i < N; ++i) {
            cumul += bytes[i];
            if (cumul >= target_bytes) return upperBound(i);
        }
        // Cold start (empty histogram): return 0 to avoid nuclear eviction.
        return (cumul > 0) ? upperBound(N - 1) : 0.0f;
    }

    /// Exponential moving average merge: this = alpha * newer + (1 - alpha) * this.
    void mergeEMA(const ScoreHistogram& newer, float alpha) {
        float one_minus_alpha = 1.0f - alpha;
        for (int i = 0; i < N; ++i) {
            bytes[i] = static_cast<uint64_t>(
                alpha * static_cast<float>(newer.bytes[i])
              + one_minus_alpha * static_cast<float>(bytes[i]));
        }
    }

private:
    static float fromBits(uint32_t bits) {
        float f;
        std::memcpy(&f, &bits, 4);
        return f;
    }
};

// =========================================================================
// Decay — what whole periods of activity take from the access counts
// =========================================================================
//
// A period multiplies a count by the decay rate, truncated: below
// `linear_below`, that takes one unit away (21 at 0.95). A sweep applies the
// periods since its chunk's last sweep at once, and leaves what as many
// sweeps of one period each would leave, however the sweeps split them:
//   - below `linear_below`, exactly: a unit per period;
//   - above, the count times rate^periods, truncated once, a little above
//     what a truncation per period leaves (by less than 1 / (1 − rate)
//     units: 20 at 0.95), until it falls below `linear_below`, from which
//     each period left takes a unit: it reaches 0 less than 1 / (1 − rate)
//     periods after a sweep per period would take it there.
// One period, as at the default cadence, decays exactly as one sweep of a
// period does.

struct Decay {
    static constexpr uint64_t kTabulated = 64;  // periods with their rate^j at hand

    uint64_t periods = 0;
    uint32_t linear_below = 1;
    float rate = 1.0f;
    float factor = 1.0f;                        // rate^periods
    std::array<float, kTabulated + 1> power{};  // rate^j, j ≤ min(periods, kTabulated)

    /// The decay of `periods` periods at `rate` (see GDSFPolicy::decayOver).
    static Decay over(uint64_t periods, float rate, uint32_t linear_below) noexcept {
        Decay d;
        d.periods = periods;
        d.linear_below = linear_below;
        d.rate = rate;
        if (periods < 2) {
            d.factor = periods == 1 ? rate : 1.0f;
            return d;
        }
        const uint64_t tabulated = std::min(periods, kTabulated);
        d.power[0] = 1.0f;
        for (uint64_t j = 1; j <= tabulated; ++j) d.power[j] = d.power[j - 1] * rate;
        d.factor = periods <= kTabulated
            ? d.power[periods]
            : static_cast<float>(std::pow(static_cast<double>(rate), static_cast<double>(periods)));
        return d;
    }

    [[nodiscard]] uint32_t apply(uint32_t count) const noexcept {
        if (periods == 0) return count;
        // Below linear_below from the start: a unit per period (the rule
        // below, for j = 0), the most frequent counts (ghosts, entries of an
        // access or two) spared the product and the search.
        if (count < linear_below) return minus(count, periods);
        const float c = static_cast<float>(count);
        const auto decayed = static_cast<uint32_t>(c * factor);
        if (decayed >= linear_below || periods == 1) return decayed;
        // Fell below linear_below within the periods: at the first period j
        // that takes it there, then a unit per period left.
        uint64_t j;
        float at_j;
        if (c * power[kTabulated < periods ? kTabulated : periods] < static_cast<float>(linear_below)) {
            uint64_t lo = 1, hi = std::min(periods, kTabulated);
            while (lo < hi) {
                const uint64_t mid = (lo + hi) / 2;
                if (c * power[mid] < static_cast<float>(linear_below)) hi = mid;
                else lo = mid + 1;
            }
            j = lo;
            at_j = c * power[j];
        } else {
            // Beyond the tabulated periods: a count of 560 or more at 0.95.
            const double first = std::ceil(std::log(static_cast<double>(linear_below) / c)
                                           / std::log(static_cast<double>(rate)));
            j = first >= static_cast<double>(periods) ? periods
              : first > static_cast<double>(kTabulated) ? static_cast<uint64_t>(first)
              : kTabulated + 1;
            at_j = static_cast<float>(c * std::pow(static_cast<double>(rate), static_cast<double>(j)));
        }
        const auto below = std::min(static_cast<uint32_t>(at_j), linear_below - 1);
        return minus(below, periods - j);
    }

    /// The counts a period takes one unit from, at `rate`: below it, count ×
    /// rate, truncated, is count − 1. Bounded: a rate near 1 keeps the rest
    /// on the product.
    static uint32_t linearBelow(float rate) noexcept {
        constexpr uint32_t kMax = uint32_t{1} << 16;
        uint32_t c = 1;
        while (c < kMax && static_cast<uint32_t>(static_cast<float>(c) * rate) == c - 1) ++c;
        return c;
    }

private:
    static uint32_t minus(uint32_t count, uint64_t units) noexcept {
        return count > units ? count - static_cast<uint32_t>(units) : 0;
    }
};

// =========================================================================
// Type-erased repo entry for the global registry
// =========================================================================

struct RepoRegistryEntry {
    size_t (*sweep_fn)(long chunk_id);  // sweeps the chunk, returns the entries it removed
    size_t (*size_fn)();              // current L1 cache size (entry count)
    const char* name;                 // compile-time repo name (for logging)
};

/// What the first L1 built warns of when the build and the memory budget do
/// not go together: GDSF eviction is what holds the L1 at its budget, and the
/// budget is what GDSF evicts for. A budget without GDSF holds nothing; GDSF
/// without a budget evicts no entry by its score, and weighs each for nothing.
/// Empty when they go together.
[[nodiscard]] inline std::string_view budgetPairingWarning(bool gdsf, size_t budget) noexcept {
    if (gdsf && budget == 0) {
        return "relais: this build has GDSF (RELAIS_GDSF_ENABLED) but no memory budget: no L1 "
               "entry is evicted by its score, and each is weighed for nothing. Set "
               "RELAIS_L1_MAX_MEMORY, or call GDSFPolicy::configure() with a max_memory before "
               "the first repository is used";
    }
    if (!gdsf && budget > 0) {
        return "relais: a memory budget is set (RELAIS_L1_MAX_MEMORY or GDSFPolicy::configure()), "
               "but this build has no GDSF: nothing holds the L1 at it. Build with "
               "-DRELAIS_GDSF_ENABLED=1, or bound the L1 with l1_ttl alone";
    }
    return {};
}

}  // namespace detail

// =========================================================================
// GDSFPolicy — global singleton managing GDSF eviction coordination
// =========================================================================
//
// Leaking singleton (never destroyed) to avoid static destruction order
// issues: cache entry dtors may fire after static singletons are destroyed.
//
// Thread-safe: all public methods are safe to call concurrently.
//
// Eviction strategy:
//   1. Each repo sweeps 1 chunk (ghost decay, TTL expiration, score-based eviction)
//   2. Building histogram merged into persistent histogram_ via EMA
//
// The global sweep runs on the maintenance thread, never on a thread that
// serves requests: a tick asks for it and returns (see tickInsertion). One
// sweep at a time for the whole process: sweep_mu_ excludes the maintenance
// thread's sweeps and the forced passes.

class GDSFPolicy {
public:
    /// Compile-time GDSF toggle. Controls if constexpr guards in LocalRepo/ListMixin.
    /// When false, all GDSF code paths (metadata, scoring, ghosts) are eliminated.
    static constexpr bool enabled = RELAIS_GDSF_ENABLED;

    /// Compile-time cleanup frequency: sweep every 2^N insertions.
    /// 0 = disabled. Default 9 = every 512 insertions.
    /// The mask is an immediate in the `and` instruction — sub-nanosecond check.
    static constexpr uint8_t kCleanupFrequencyLog2 = RELAIS_CLEANUP_FREQUENCY_LOG2;
    static constexpr size_t kCleanupMask = kCleanupFrequencyLog2 > 0
        ? (size_t{1} << kCleanupFrequencyLog2) - 1 : ~size_t{0};

    static GDSFPolicy& instance() {
        static auto* p = new GDSFPolicy();
        return *p;
    }

    /// Configure the policy. Call once at startup before any repo access.
    /// Excluded from the sweeps, which read it.
    void configure(const GDSFConfig& cfg) {
        bool budget;
        {
            std::lock_guard exclusion(sweep_mu_);
            config_ = cfg;
            linear_below_ = detail::Decay::linearBelow(cfg.decay_rate);
            if (cfg.max_memory > 0) max_memory_ = cfg.max_memory;
            budget = max_memory_ > 0;
        }
        if (budget) warnOfUndercount();
    }

    const GDSFConfig& config() const { return config_; }

    /// Runtime L1 memory budget (bytes). Read once from RELAIS_L1_MAX_MEMORY env
    /// var at construction, overridable via configure(). Returns 0 if unset (no limit).
    size_t maxMemory() const { return max_memory_; }

    /// Warns, once, when the build and the budget do not go together
    /// (detail::budgetPairingWarning). Called as each L1 is built: configure()
    /// comes before the first repository is used, so the budget is known by
    /// then. Not on any request's path.
    void warnOfUnpairedBudget() {
        if (unpaired_warned_.exchange(true, std::memory_order_relaxed)) return;
        const std::string_view why = detail::budgetPairingWarning(enabled, max_memory_);
        if (!why.empty()) RELAIS_LOG_WARN << why;
    }

    /// True when the bytes the L1 caches (+ extra) would exceed the budget:
    /// cached + admitted_since_refresh + extra ≥ budget. The cached bytes are
    /// read from the L1 ledger at each refresh (see refreshCacheBytes); what
    /// was admitted since bridges the gap. Memory the L1 does not hold never
    /// counts, whatever the allocator; nor does what it holds in transit.
    /// Pass est_bytes as extra to pre-check that an admission won't overshoot.
    /// Cost: 2 relaxed loads + add (~2ns). Only called on cache miss path.
    bool isOverBudget(uint64_t extra = 0) const {
        if (max_memory_ == 0) return false;
        return cache_bytes_.load(std::memory_order_relaxed)
             + admitted_since_refresh_.load(std::memory_order_relaxed)
             + extra
             >= max_memory_;
    }

    /// Record admitted bytes.  Called on real L1 insertion only (not ghosts).
    void recordAdmission(uint32_t est_bytes) {
        admitted_since_refresh_.fetch_add(est_bytes, std::memory_order_relaxed);
    }

    /// Reads the bytes the L1 caches (L1Ledger::read: what it holds, less
    /// what it holds in transit) into the value the budget compares, and
    /// restarts the admissions it bridges: the sums hold them. An admission
    /// under way meanwhile is seen at the next refresh at the latest. Called
    /// by each sweep, before and after it evicts, and every 100 ms by
    /// RuntimeThread. Cost: one cache line per thread.
    ///
    /// What a sweep evicts leaves the cached bytes as it goes, freed or not:
    /// a reader that holds the epoch delays its release, not the next
    /// sweep's view, which would evict it a second time.
    void refreshCacheBytes() noexcept {
        if constexpr (enabled) {
            admitted_since_refresh_.store(0, std::memory_order_relaxed);
            // Sums read while other threads allocate and free move: near an
            // empty cache they can read below zero for an instant.
            const auto r = detail::L1Ledger::read();
            const int64_t cached = r.cached();
            cache_bytes_.store(cached > 0 ? static_cast<uint64_t>(cached) : 0,
                               std::memory_order_relaxed);
            transit_bytes_.store(r.transit > 0 ? static_cast<uint64_t>(r.transit) : 0,
                                 std::memory_order_relaxed);
        }
    }

    /// The bytes the L1 held in transit at the last refresh: what it served
    /// without storing it, and what a sweep evicted that the epoch has not
    /// freed yet. Held, not cached: the budget does not count them.
    uint64_t transitBytes() const noexcept {
        return transit_bytes_.load(std::memory_order_relaxed);
    }

    /// Number of chunks (uniform across all ChunkMaps).
    long chunkCount() const { return config_.chunk_count; }

    /// The factor an access count decays by per period of activity
    /// (kAgingTicks). Decay controls score aging (how fast old access
    /// patterns fade). A constant rate preserves relative score
    /// differentiation: after N periods at rate r, ratio A/B is unchanged.
    /// Pressure-adaptive decay destroyed differentiation under load
    /// (0.25^3 ≈ 0.016 — all scores converge to zero in 3 sweeps).
    float decayRate() const {
        return config_.decay_rate;
    }

    /// One period of activity, in ticks (see tickInsertion): the counts
    /// decay by decayRate() per period, however many sweeps run meanwhile.
    /// Under pressure the sweeps run more often, to find what to evict: the
    /// memory of the scores does not shorten with them. 4096 is one cycle of
    /// sweeps at the default cadence (a sweep per 512 ticks, 8 chunks): a
    /// sweep at that cadence ages its chunk by decayRate(), once.
    static constexpr uint64_t kAgingTicks = 4096;

    /// The ticks counted since the process started: the activity the counts
    /// age with. Never goes back. Relaxed: a sweep reads it as it starts a
    /// chunk.
    uint64_t ticks() const noexcept {
        return insertion_counter_.load(std::memory_order_relaxed);
    }

    /// What `periods` periods of activity take from the counts (see
    /// detail::Decay). Read by the sweeps, excluded from configure().
    detail::Decay decayOver(uint64_t periods) const noexcept {
        return detail::Decay::over(periods, config_.decay_rate, linear_below_);
    }

    // =====================================================================
    // Deterministic Cleanup Trigger
    // =====================================================================

    /// Tick the global insertion counter, the activity the counts age with
    /// (see kAgingTicks). Every kCleanupMask+1 ticks, asks the maintenance
    /// thread for a global sweep and returns: the sweep never runs on the
    /// ticking thread. Tick sources (see CacheTier::tickSweep):
    ///   - Entry stored: a fill admitted from the database, or a write, which
    ///     the budget does not gate — maintenance sweeps
    ///   - New ghost (a fill not admitted, key seen first) — tracking
    ///   - Qualified ghost re-access (over budget, score ≥ threshold) — eviction demand
    ///   - List modification tracked
    /// Counted with the sweeps disabled too: the forced passes age the counts
    /// with it.
    void tickInsertion() {
        const uint64_t tick = insertion_counter_.fetch_add(1, std::memory_order_relaxed);
        if (kCleanupFrequencyLog2 > 0 && (tick & kCleanupMask) == kCleanupMask) {
            requestSweep();
        }
    }

    // =====================================================================
    // Repo Registry
    // =====================================================================

    /// Register a repo for global coordination (threshold, sweep).
    /// Called once per LocalRepo instantiation via std::call_once.
    /// The first enrollment starts the maintenance thread. The owner of an
    /// entry calls stopMaintenance() before it destroys what its sweep
    /// touches.
    void enroll(detail::RepoRegistryEntry entry) {
        {
            std::unique_lock lock(registry_mutex_);
            registry_.push_back(std::move(entry));
        }
        std::lock_guard lock(maintenance_mu_);
        if (!maintenance_.joinable() && !maintenance_stopped_) startMaintenance();
    }

    /// Stops the maintenance thread and waits for the sweep in progress.
    /// Called as the first enrolled tier is destroyed at exit: no sweep runs
    /// once a tier, a tracker or the epoch goes. Final: no sweep is served
    /// after it; the ticks keep counting. Idempotent.
    void stopMaintenance() noexcept {
        std::jthread thread;
        {
            std::lock_guard lock(maintenance_mu_);
            maintenance_stopped_ = true;
            thread = std::move(maintenance_);
        }
        if (!thread.joinable()) return;
        thread.request_stop();
        // Wakes the thread where it waits for a request.
        requested_.fetch_add(1, std::memory_order_release);
        requested_.notify_one();
        thread.join();
    }

    size_t nbRepos() const {
        std::shared_lock lock(registry_mutex_);
        return registry_.size();
    }

    // =====================================================================
    // Threshold (cached, updated during sweep)
    // =====================================================================

    /// Current eviction threshold. Set by sweep(), read by cleanup predicates.
    float threshold() const {
        return cached_threshold_.load(std::memory_order_relaxed);
    }

    // =====================================================================
    // Cycle Interval (EMA-smoothed full sweep cycle time)
    // =====================================================================

    /// Average time for a full sweep cycle (all chunks), in microseconds.
    /// EMA-smoothed (α=0.2, half-life ≈ 3 cycles).
    float avgCycleIntervalUs() const {
        return avg_cycle_interval_us_.load(std::memory_order_relaxed);
    }

    // =====================================================================
    // Histogram Recording (during sweep, protected by sweep_mu_)
    // =====================================================================

    /// Record an entry into the building histogram during sweep.
    /// Called by cleanup predicates for ALL entries (evicted + kept).
    /// Only called during a sweep or a forced pass, both under sweep_mu_.
    void recordEntry(float score, size_t entry_bytes) {
        building_histogram_.record(score, entry_bytes);
    }

    // =====================================================================
    // Global Sweep
    // =====================================================================

    /// Forced pass: `sweep_fn` (one repo's sweep) on every chunk, on the
    /// calling thread, excluded from the global sweep. It removes what a sweep
    /// removes, against the current threshold, ages the counts and the ghosts
    /// as a sweep does, and records into the building histogram, which the
    /// next global sweep resets before it records: the threshold does not
    /// move. Waits for the sweep or pass in progress; the maintenance thread
    /// lets it go before its next sweep. Returns the entries removed.
    size_t sweepEveryChunk(size_t (*sweep_fn)(long chunk_id)) {
        auto exclusion = lockForPass();
        return passLocked(sweep_fn);
    }

    /// Asks the maintenance thread for the forced pass of `sweep_fn` (see
    /// sweepEveryChunk) and returns: the caller never waits for a sweep. A
    /// request made while the pass of `sweep_fn` is queued asks for nothing
    /// more; the thread takes the pass off the queue as it starts it, so a
    /// request made during the pass asks for another, which sees what the
    /// first one missed. The passes asked for go before the next sweep. None
    /// is served once the thread is stopped.
    /// Cost: a lock, a look over the queue (one slot per repo at most), and,
    /// unless merged, a push, an increment and a notify.
    void requestPass(size_t (*sweep_fn)(long chunk_id)) {
        {
            // The pass sees what was written before the request: the thread
            // takes it under this lock.
            std::lock_guard lock(passes_mu_);
            if (std::find(pass_queue_.begin(), pass_queue_.end(), sweep_fn)
                    != pass_queue_.end()) {
                return;
            }
            pass_queue_.push_back(sweep_fn);
            // Under passes_mu_: a pass in the queue is counted in requested_
            // (see serveSweeps).
            requested_.fetch_add(1, std::memory_order_release);
        }
        requested_.notify_one();
    }

#if RELAIS_ENABLE_METRICS
    const detail::SweepCounters& sweepCounters() const noexcept { return sweep_counters_; }
    detail::SweepCounters& sweepCounters() noexcept { return sweep_counters_; }
#endif

private:
    GDSFPolicy() : max_memory_(readMaxMemoryFromEnv()) {
        // Without GDSF nothing reads the cached bytes: no hook.
        // Release-store the hook last: a background-thread reader that acquire-
        // loads it then sees this fully-constructed policy.
        if constexpr (enabled) {
            runtime::detail::RuntimeThread::on_tick.store(
                [] () noexcept { GDSFPolicy::instance().refreshCacheBytes(); },
                std::memory_order_release);
        }
        if (max_memory_ > 0) warnOfUndercount();
    }

    /// Warns, once, when this allocator leaves the L1 weighing its blocks
    /// below the room they take, so that it may hold more than its budget
    /// (undercountWarning, BlockBytes.h). Called as a budget is set; reads the
    /// allocator's classes if no weighing has yet. Without GDSF, no budget
    /// holds the L1: nothing to warn of.
    void warnOfUndercount() {
        if constexpr (enabled) {
            if (undercount_warned_.exchange(true, std::memory_order_relaxed)) return;
            const std::string_view why = ::jcailloux::relais::detail::undercountWarning(
                ::jcailloux::relais::detail::BlockSizes::process());
            if (!why.empty()) RELAIS_LOG_WARN << why;
        }
    }

    /// Global sweep: iterates all repos, sweeps one chunk per repo. The caller
    /// holds sweep_mu_.
    void sweepLocked() {
#if RELAIS_ENABLE_METRICS
        auto sweep_t0 = std::chrono::steady_clock::now();
#endif

        // 1. Advance global chunk cursor — all repos sweep the SAME chunk.
        long chunk_id = sweep_cursor_.fetch_add(1, std::memory_order_relaxed)
                        % config_.chunk_count;

        // 2. Track cycle interval (full rotation of all chunks).
        if (chunk_id == 0) {
            auto now = std::chrono::steady_clock::now();
            if (last_cycle_tp_ != std::chrono::steady_clock::time_point{}) {
                auto elapsed_us = static_cast<float>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        now - last_cycle_tp_).count());
                float prev = avg_cycle_interval_us_.load(std::memory_order_relaxed);
                avg_cycle_interval_us_.store(
                    prev == 0.0f ? elapsed_us
                                 : kCycleAlpha * elapsed_us + (1.0f - kCycleAlpha) * prev,
                    std::memory_order_relaxed);
            }
            last_cycle_tp_ = now;
        }

        // 3. Compute eviction threshold from the bytes the L1 caches beyond
        //    the budget. The histogram records what an eviction gives back to
        //    the ledger (each entry's own count), so the two are in one unit.
        //    The histogram represents one average chunk (EMA-smoothed), so
        //    thresholdForBytes(overshoot) returns the score below which enough
        //    bytes exist to cover the full overshoot.  When overshoot exceeds
        //    the chunk's total, the threshold goes nuclear (evict all) — this
        //    is correct bang-bang behaviour that converges quickly.
        //    Histogram discretisation naturally over-targets (~×1.2 per bucket),
        //    compensating for inter-sweep admissions.
        {
            float threshold = 0.0f;
            if constexpr (enabled) {
                refreshCacheBytes();
                const uint64_t cached = cache_bytes_.load(std::memory_order_relaxed);
                if (max_memory_ > 0 && cached > max_memory_) {
                    threshold = histogram_.thresholdForBytes(cached - max_memory_);
                }
            }
            cached_threshold_.store(threshold, std::memory_order_relaxed);
        }

        // 4. Sweep all repos on that chunk (records into building_histogram_)
        building_histogram_.reset();
        {
            std::shared_lock rlock(registry_mutex_);
            for (const auto& entry : registry_) {
                entry.sweep_fn(chunk_id);
            }
        }

        // 5. Merge building histogram into persistent (EMA)
        histogram_.mergeEMA(building_histogram_, config_.histogram_alpha);

        // 6. Read the bytes the L1 caches once the evicted entries are gone,
        //    so isOverBudget() reflects them at once.
        refreshCacheBytes();

#if RELAIS_ENABLE_METRICS
        auto sweep_ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - sweep_t0).count());
        sweep_counters_.record(sweep_ns);
#endif
    }

    /// Asks the maintenance thread for one global sweep. The notify makes a
    /// system call only when the thread sleeps: 1-2 µs, once every
    /// kCleanupMask+1 ticks.
    void requestSweep() noexcept {
        // Release: the sweep that serves this request sees what the ticking
        // thread wrote before it (the entry it stored, the modification it
        // tracked).
        requested_.fetch_add(1, std::memory_order_release);
        requested_.notify_one();
    }

    /// Starts the maintenance thread, under maintenance_mu_, as the first tier
    /// enrolls. The epoch and parlay's pool of thread ids are built first, on
    /// this thread, while that tier is under construction: they outlive every
    /// enrolled tier, and so the thread, stopped as the first one goes.
    void startMaintenance() {
        (void)epoch::internal::get_epoch();
        (void)parlay::num_thread_ids();
        maintenance_ = std::jthread([this](std::stop_token stop) { serveSweeps(stop); });
    }

    /// The forced pass: sweep_fn on every chunk. The caller holds sweep_mu_.
    size_t passLocked(size_t (*sweep_fn)(long chunk_id)) {
        size_t removed = 0;
        for (long chunk_id = 0; chunk_id < config_.chunk_count; ++chunk_id) {
            removed += sweep_fn(chunk_id);
        }
        // As a sweep ends: what the pass evicted is seen by isOverBudget() at once.
        refreshCacheBytes();
        return removed;
    }

    /// The maintenance thread, until stopped: the passes asked for (see
    /// requestPass), then one global sweep per request. More than a cycle of
    /// sweeps behind (a sweep per chunk), it drops the oldest requests: each
    /// chunk is still swept once per cycle of ticks, and the delay never
    /// exceeds one cycle.
    ///
    /// requested_ counts the sweeps and the passes asked for, served_ those
    /// served: with no pass queued, their difference is the sweeps due.
    void serveSweeps(const std::stop_token& stop) {
        runtime::detail::nameThisThread("relais-sweep");
        // Holds parlay's pool of thread ids until the thread ends.
        (void)parlay::my_thread_id();
        for (;;) {
            const uint32_t requested = requested_.load(std::memory_order_acquire);
            if (stop.stop_requested()) return;
            if (requested == served_.load(std::memory_order_relaxed)) {
                requested_.wait(requested, std::memory_order_acquire);
                continue;
            }
            yieldToPasses();
            std::lock_guard exclusion(sweep_mu_);
            uint32_t served = served_.load(std::memory_order_relaxed);
            size_t (*pass)(long) = nullptr;
            uint32_t due;
            {
                std::lock_guard lock(passes_mu_);
                if (!pass_queue_.empty()) {
                    // Off the queue as it starts: a request from now on asks
                    // for another pass.
                    pass = pass_queue_.front();
                    pass_queue_.erase(pass_queue_.begin());
                }
                due = requested_.load(std::memory_order_acquire);
            }
            if (pass) {
                try {
                    (void)passLocked(pass);
                } catch (...) {
                    logSweepFailure("a requested sweep pass");
                }
            } else {
                if (due == served) continue;  // a reset dropped them
                const auto cycle = static_cast<uint32_t>(config_.chunk_count);
                if (due - served > cycle) served = due - cycle;
                try {
                    sweepLocked();
                } catch (...) {
                    // A sweep that fails (an allocation) is dropped, and the
                    // next one starts over: the thread must not end.
                    logSweepFailure("a maintenance sweep");
                }
            }
            // Release: a thread that waits for this sweep or pass sees its
            // effects.
            served_.store(served + 1, std::memory_order_release);
            served_.notify_all();
        }
    }

    /// Takes sweep_mu_ for a forced pass. While a pass waits for it, the
    /// maintenance thread does not start another sweep: the pass waits for
    /// the sweep in progress at most.
    [[nodiscard]] std::unique_lock<std::mutex> lockForPass() {
        passes_waiting_.fetch_add(1);
        // Once the lock is held (or its wait has thrown).
        struct Arrived {
            std::atomic<uint32_t>& waiting;
            ~Arrived() {
                waiting.fetch_sub(1);
                waiting.notify_all();
            }
        } arrived{passes_waiting_};
        return std::unique_lock(sweep_mu_);
    }

    /// Waits while a forced pass waits for sweep_mu_: a pass counts itself
    /// before it waits for the lock, and goes before the next sweep.
    void yieldToPasses() noexcept {
        for (uint32_t waiting; (waiting = passes_waiting_.load()) != 0; ) {
            passes_waiting_.wait(waiting);
        }
    }

    /// Called in a catch handler, on the maintenance thread. Logging may
    /// allocate: it never throws out of here.
    static void logSweepFailure(const char* what) noexcept {
        try {
            try {
                throw;
            } catch (const std::exception& e) {
                RELAIS_LOG_ERROR << "relais: " << what << " failed: " << e.what();
            } catch (...) {
                RELAIS_LOG_ERROR << "relais: " << what << " failed";
            }
        } catch (...) {}
    }

    static size_t readMaxMemoryFromEnv() {
        if (auto* env = std::getenv("RELAIS_L1_MAX_MEMORY")) {
            char* end = nullptr;
            auto v = std::strtoull(env, &end, 10);
            if (end != env && v > 0) return static_cast<size_t>(v);
        }
        return 0;
    }

    /// Reset all global state for test isolation, between two sweeps. The
    /// sweeps and passes not served yet are dropped: none is pending after it.
    void reset() {
        auto exclusion = lockForPass();
        cached_threshold_.store(0.0f, std::memory_order_relaxed);
        histogram_.reset();
        building_histogram_.reset();
        // The activity goes on, the tiers age their chunks with it; the next
        // sweep is asked for a full count of ticks after the reset.
        if constexpr (kCleanupFrequencyLog2 > 0) {
            const uint64_t ticks = insertion_counter_.load(std::memory_order_relaxed);
            insertion_counter_.store((ticks + kCleanupMask) & ~uint64_t{kCleanupMask},
                                     std::memory_order_relaxed);
        }
        sweep_cursor_.store(0, std::memory_order_relaxed);
        last_cycle_tp_ = {};
        avg_cycle_interval_us_.store(0.0f, std::memory_order_relaxed);
        refreshCacheBytes();
#if RELAIS_ENABLE_METRICS
        sweep_counters_.reset();
#endif
        {
            std::lock_guard lock(passes_mu_);
            pass_queue_.clear();
            served_.store(requested_.load(std::memory_order_relaxed), std::memory_order_release);
        }
        served_.notify_all();
        // Registry and max_memory_ intentionally NOT cleared.
    }

    GDSFConfig config_{};
    uint32_t linear_below_ = detail::Decay::linearBelow(GDSFConfig{}.decay_rate);
    size_t max_memory_;
    // Set as the first budget is: warnOfUndercount has run.
    std::atomic<bool> undercount_warned_{false};
    // Set as the first L1 is built: warnOfUnpairedBudget has run.
    std::atomic<bool> unpaired_warned_{false};

    // Repo registry (reader-writer lock: enroll=write, threshold/sweep=read)
    mutable std::shared_mutex registry_mutex_;
    std::vector<detail::RepoRegistryEntry> registry_;

    // Histogram-based threshold
    detail::ScoreHistogram histogram_{};           // persistent, EMA-smoothed
    detail::ScoreHistogram building_histogram_{};  // temporary, rebuilt each sweep
    std::atomic<float> cached_threshold_{0.0f};

    // Deterministic insertion counter (replaces probabilistic hash-based
    // trigger), and the activity the counts age with: never goes back.
    std::atomic<uint64_t> insertion_counter_{0};

    // Global chunk cursor — all repos sweep the same chunk per sweep round.
    std::atomic<uint32_t> sweep_cursor_{0};

    // Cycle interval tracking (protected by sweep_mu_)
    static constexpr float kCycleAlpha = 0.2f;  // EMA α — half-life ≈ 3 cycles
    std::chrono::steady_clock::time_point last_cycle_tp_{};
    std::atomic<float> avg_cycle_interval_us_{0.0f};

    // The bytes the L1 caches and those it holds in transit, as the last
    // refresh read them from the ledger, and the bytes admitted since (see
    // refreshCacheBytes). isOverBudget() compares cached + admitted to the
    // budget.
    std::atomic<uint64_t> cache_bytes_{0};
    std::atomic<uint64_t> transit_bytes_{0};
    std::atomic<uint64_t> admitted_since_refresh_{0};

    // One sweep at a time: held by the maintenance thread for each global
    // sweep, and by each forced pass. Never taken on the request path.
    std::mutex sweep_mu_;
    // Forced passes waiting for sweep_mu_ (see lockForPass).
    std::atomic<uint32_t> passes_waiting_{0};

    // Global sweeps requested by the ticks, and passes by requestPass, served
    // by the maintenance thread. served_ changes under sweep_mu_ only.
    std::atomic<uint32_t> requested_{0};
    std::atomic<uint32_t> served_{0};

    // The passes asked for and not started, oldest first; one per sweep_fn at
    // most. A push and its increment of requested_ are made under passes_mu_.
    std::mutex passes_mu_;
    std::vector<size_t (*)(long chunk_id)> pass_queue_;

    // The maintenance thread. The policy is never destroyed: the thread is
    // stopped by stopMaintenance() only.
    std::mutex maintenance_mu_;
    std::jthread maintenance_;
    bool maintenance_stopped_ = false;

#if RELAIS_ENABLE_METRICS
    detail::SweepCounters sweep_counters_;
#endif

#ifdef RELAIS_BUILDING_TESTS
    friend struct ::relais_test::TestInternals;
public:
    /// Reset all global state for test isolation (test-only).
    void resetForTesting() { reset(); }

    /// Waits until the maintenance thread has served the sweeps and the passes
    /// requested before the call; at once if it does not run (test-only).
    void awaitSweeps() {
        const uint32_t due = requested_.load(std::memory_order_relaxed);
        {
            std::lock_guard lock(maintenance_mu_);
            if (!maintenance_.joinable()) return;
        }
        for (uint32_t served;
             static_cast<int32_t>(due - (served = served_.load(std::memory_order_acquire))) > 0; ) {
            served_.wait(served, std::memory_order_acquire);
        }
    }

    /// awaitSweeps(), then one global sweep on the calling thread, under the
    /// exclusion (test-only).
    void sweepNow() {
        awaitSweeps();
        auto exclusion = lockForPass();
        sweepLocked();
    }

    /// Expose histograms for testing.
    detail::ScoreHistogram& persistentHistogram() { return histogram_; }
    const detail::ScoreHistogram& persistentHistogram() const { return histogram_; }
    detail::ScoreHistogram& buildingHistogram() { return building_histogram_; }
#endif
};

}  // namespace jcailloux::relais::cache

#endif  // JCX_RELAIS_CACHE_GDSF_POLICY_H

#ifndef JCX_RELAIS_CACHE_GDSF_POLICY_H
#define JCX_RELAIS_CACHE_GDSF_POLICY_H

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <condition_variable>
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
#include <utility>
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
    // Frees what the calling thread retired from the repo's pools and no
    // reader can still see; returns whether its lists there still hold
    // blocks. Called by the maintenance thread after each advance of the
    // epoch, for what its sweeps retired (see GDSFPolicy::advanceEpochLocked).
    // Null: nothing to free.
    bool (*release_fn)() = nullptr;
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

/// How long the maintenance thread waits when no sweep is due: 100 ms, and
/// 10 ms once the bytes the L1 caches reach 90 % of the budget, so that the
/// pressure is seen soon after it comes. Shorter while bytes come in fast: no
/// longer than 1/kDecisionInflowFraction of the budget takes to come in at
/// `inflow` bytes per second, so that so much at most comes in unseen, and
/// 1 ms at least. A decision costs a few microseconds.
inline constexpr uint64_t kDecisionInflowFraction = 64;
[[nodiscard]] inline std::chrono::nanoseconds decisionWait(uint64_t cached, size_t budget,
                                                           double inflow) noexcept {
    using namespace std::chrono;
    nanoseconds wait = milliseconds{100};
    if (budget == 0) return wait;
    if (cached >= budget - budget / 10) wait = milliseconds{10};
    if (inflow > 0.0) {
        const double seconds = static_cast<double>(budget / kDecisionInflowFraction) / inflow;
        if (seconds < duration<double>(wait).count()) {
            wait = std::max<nanoseconds>(duration_cast<nanoseconds>(duration<double>(seconds)),
                                         milliseconds{1});
        }
    }
    return wait;
}

/// The bytes a sweep under pressure aims to evict: those cached beyond the
/// budget, and what comes in at `inflow` bytes per second over `horizon`
/// seconds, the time a sweep takes. The next measure comes after the sweep:
/// aiming at the overshoot alone, it would find what came in meanwhile over
/// the budget again. 0 under the budget.
[[nodiscard]] inline uint64_t evictionTarget(uint64_t cached, size_t budget,
                                             double inflow, double horizon) noexcept {
    if (budget == 0 || cached <= budget) return 0;
    // Bounded: past it, the threshold evicts the whole chunk all the same.
    const double coming = inflow > 0.0 && horizon > 0.0 ? std::min(inflow * horizon, 1e18) : 0.0;
    return cached - budget + static_cast<uint64_t>(coming);
}

/// The rate at which bytes come into the L1, in bytes per second: what the
/// cached bytes gained between two measures, plus what the sweeps evicted
/// meanwhile, which left them. Read over windows of kWindow at least, the
/// last one closed kept: a sweep or a decision measures far more often, on
/// intervals too short to mean a rate. Bytes that leave without a sweep (a
/// write's replaced copy freed, a drain of copies an uncertain write touched)
/// lower it; a window where more left than came in reads as 0.
struct InflowMeter {
    static constexpr std::chrono::milliseconds kWindow{10};

    /// Bytes per second over the last window closed.
    [[nodiscard]] double rate() const noexcept { return rate_; }

    /// A measure at `now`: `cached` the bytes the L1 caches, `evicted` the bytes
    /// the sweeps evicted since the previous measure.
    void measure(int64_t cached, uint64_t evicted,
                 std::chrono::steady_clock::time_point now) noexcept {
        if (started_) {
            bytes_ += cached - last_cached_ + static_cast<int64_t>(evicted);
            window_ += now - last_at_;
            if (window_ >= kWindow) {
                const double seconds = std::chrono::duration<double>(window_).count();
                rate_ = bytes_ > 0 ? static_cast<double>(bytes_) / seconds : 0.0;
                bytes_ = 0;
                window_ = {};
            }
        }
        started_ = true;
        last_cached_ = cached;
        last_at_ = now;
    }

private:
    bool started_ = false;
    int64_t last_cached_ = 0;
    std::chrono::steady_clock::time_point last_at_{};
    int64_t bytes_ = 0;                        // came in, over the open window
    std::chrono::steady_clock::duration window_{};
    double rate_ = 0.0;
};

/// The epoch's advances (see GDSFPolicy::advanceEpochLocked): one per
/// kAdvanceRetires blocks the process retires, at most one per
/// kAdvanceInterval.
inline constexpr uint64_t kAdvanceRetires = epoch::internal::epoch_s::advancer_period;
inline constexpr std::chrono::milliseconds kAdvanceInterval{1};

/// While blocks were retired within kRetiresQuiet, the maintenance thread
/// looks at the epoch every kActiveEpochWait at least (see epochWait).
inline constexpr std::chrono::milliseconds kRetiresQuiet{100};
inline constexpr std::chrono::milliseconds kActiveEpochWait{10};

/// How long the maintenance thread waits before it looks at the epoch again:
/// the time the next kAdvanceRetires retires take at `rate` per second,
/// `pending` of them counted already, and kAdvanceInterval at least. While
/// blocks were retired within kRetiresQuiet (`since_retired`), no longer than
/// kActiveEpochWait, whatever the rate: a thread that stalls a moment (one
/// the scheduler preempts) reads as no rate at all, and the advances would
/// wait for the next decision meanwhile while it retires again. At rest, the
/// decisions' longest wait, 100 ms.
[[nodiscard]] inline std::chrono::nanoseconds epochWait(double rate, uint64_t pending,
                                                        std::chrono::nanoseconds since_retired) noexcept {
    using namespace std::chrono;
    if (since_retired >= kRetiresQuiet) return milliseconds{100};
    nanoseconds wait = kActiveEpochWait;
    if (rate > 0.0) {
        const double left = static_cast<double>(kAdvanceRetires - std::min(pending, kAdvanceRetires));
        wait = std::min<nanoseconds>(wait, duration_cast<nanoseconds>(duration<double>(left / rate)));
    }
    return std::max<nanoseconds>(wait, kAdvanceInterval);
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
// The maintenance thread decides the sweeps and runs them, never a thread
// that serves requests: a request only counts a tick on its own line (see
// tickInsertion). It measures what the L1 caches, sweeps under the budget's
// pressure or for the activity, and measures again after each sweep (see
// decideLocked). One sweep at a time for the whole process: sweep_mu_
// excludes the maintenance thread's sweeps and the forced passes.
//
// The maintenance thread also advances the epoch, for every thread, and
// frees what its own sweeps retired (see advanceEpochLocked): a request that
// retires a block (a value it replaced, evicted or served uncached) pushes it
// on its thread's list, and frees a block or two of those the epoch moved
// past twice.

class GDSFPolicy {
public:
    /// Compile-time GDSF toggle. Controls if constexpr guards in LocalRepo/ListMixin.
    /// When false, all GDSF code paths (metadata, scoring, ghosts) are eliminated.
    static constexpr bool enabled = RELAIS_GDSF_ENABLED;

    /// The activity's sweeps: one per 2^N ticks (kTicksPerSweep), at most a
    /// cycle of them (a sweep per chunk) per kActivityPeriod. 0: none, the
    /// budget's sweeps and the forced passes only. Default 9: one per 512
    /// ticks.
    static constexpr uint8_t kCleanupFrequencyLog2 = RELAIS_CLEANUP_FREQUENCY_LOG2;
    static constexpr uint64_t kTicksPerSweep =
        kCleanupFrequencyLog2 > 0 ? uint64_t{1} << kCleanupFrequencyLog2 : 0;

    /// At most a cycle of the activity's sweeps per period: at a high rate of
    /// ticks they would run back to back, a core busy for little, since the
    /// counts age with the ticks however many sweeps run (see kAgingTicks).
    /// The budget's sweeps are not bounded by it.
    static constexpr std::chrono::milliseconds kActivityPeriod{100};

    /// The budget's sweeps pause after a cycle of them that evicted no more
    /// than 1/kStallFraction of the overshoot it started with: what is left
    /// over the budget is not theirs to evict (the table's arrays, what the
    /// L1 keeps beside its entries), and sweeping the whole cache again would
    /// find as little. The pause ends as the cached bytes grow past that
    /// fraction again (new bytes, which may be evicted), as the L1 goes back
    /// under the budget, or at configure(); the activity's sweeps go on
    /// meanwhile. Only evictions count: what a cycle also frees, the list
    /// trackers' drained modifications, it frees in full, and what comes
    /// after is new bytes, each counted as a tick.
    static constexpr uint64_t kStallFraction = 64;

    /// The epoch's advances (see advanceEpochLocked): one per kAdvanceRetires
    /// blocks the process retires, and before a decision until two followed
    /// the last block retired; at most one per kAdvanceInterval, none at rest.
    /// Each is a full scan of the threads, with one membarrier (Linux).
    static constexpr uint64_t kAdvanceRetires = detail::kAdvanceRetires;
    static constexpr std::chrono::milliseconds kAdvanceInterval = detail::kAdvanceInterval;

    /// While a sweep runs, the bytes the budget compares are read again about
    /// this often (see betweenMorsels): the admissions do not wait for the
    /// end of a long sweep to see them.
    static constexpr std::chrono::milliseconds kRepublishInterval{1};

    static GDSFPolicy& instance() {
        static auto* p = new GDSFPolicy();
        return *p;
    }

    /// Configure the policy. Call once at startup before any repo access.
    /// Excluded from the sweeps, which read it.
    /// The maintenance thread decides at once on the new budget.
    void configure(const GDSFConfig& cfg) {
        bool budget;
        {
            std::lock_guard exclusion(sweep_mu_);
            config_ = cfg;
            linear_below_ = detail::Decay::linearBelow(cfg.decay_rate);
            if (cfg.max_memory > 0) max_memory_ = cfg.max_memory;
            budget = max_memory_ > 0;
            pressure_stalled_ = false;
        }
        if (budget) warnOfUndercount();
        wake();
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
    /// under way meanwhile is seen at the next refresh at the latest. The
    /// maintenance thread reads them so at each decision, and each sweep
    /// before and after it evicts (see measureLocked). Cost: one cache line
    /// per thread.
    ///
    /// What a sweep evicts leaves the cached bytes as it goes, freed or not:
    /// a reader that holds the epoch delays its release, not the next
    /// sweep's view, which would evict it a second time.
    void refreshCacheBytes() noexcept {
        if constexpr (enabled) (void)publish(detail::L1Ledger::read());
    }

    /// The bytes the L1 held in transit at the last refresh: what it served
    /// without storing it, and what a sweep evicted that the epoch has not
    /// freed yet. Held, not cached: the budget does not count them.
    uint64_t transitBytes() const noexcept {
        return transit_bytes_.load(std::memory_order_relaxed);
    }

    /// How long a reader has held the epoch back: since the maintenance
    /// thread's first advance that a reader still in the previous epoch
    /// failed, zero once one succeeds. Meanwhile nothing retired is freed:
    /// what the L1 evicts stays in transit, and what writes replace stays
    /// counted as cached, for as long as the reader keeps its view.
    std::chrono::nanoseconds epochHeldFor() const noexcept {
        const int64_t since = epoch_held_since_.load(std::memory_order_relaxed);
        if (since == 0) return std::chrono::nanoseconds::zero();
        return std::chrono::steady_clock::now().time_since_epoch()
             - std::chrono::nanoseconds{since};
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
    /// age with. Never goes back. A walk over one line per thread (see
    /// L1Ledger): read as a tier is built and as a sweep starts a chunk,
    /// never on a request's path.
    uint64_t ticks() const noexcept {
        return detail::L1Ledger::ticks();
    }

    /// What `periods` periods of activity take from the counts (see
    /// detail::Decay). Read by the sweeps, excluded from configure().
    detail::Decay decayOver(uint64_t periods) const noexcept {
        return detail::Decay::over(periods, config_.decay_rate, linear_below_);
    }

    // =====================================================================
    // Deterministic Cleanup Trigger
    // =====================================================================

    /// Counts a tick of activity: the activity the counts age with (see
    /// kAgingTicks), and the activity's sweeps follow (see decideLocked). On
    /// the calling thread's own line (L1Ledger::tick): a relaxed load and
    /// store, no line shared between cores, no wake-up; the maintenance
    /// thread sums the lines as it decides. Tick sources (see
    /// CacheTier::tickSweep):
    ///   - Entry stored: a fill admitted from the database, or a write, which
    ///     the budget does not gate — maintenance sweeps
    ///   - New ghost (a fill not admitted, key seen first) — tracking
    ///   - Qualified ghost re-access (over budget, score ≥ threshold) — eviction demand
    ///   - List modification tracked
    /// Counted with the sweeps disabled too: the forced passes age the counts
    /// with it.
    void tickInsertion() noexcept {
        detail::L1Ledger::tick();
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
        if (entry.release_fn) {
            std::lock_guard lock(releases_mu_);
            releases_.push_back(entry.release_fn);
        }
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
        // Wakes the thread where it waits for its next decision.
        thread.request_stop();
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

    /// Record the bytes a tier's scan selected for eviction, at each entry's
    /// own count as the histogram records it: the pressure's progress and the
    /// rate at which bytes come in read them (see decideLocked). Called by
    /// each tier as its chunk is scanned, during a sweep or a forced pass,
    /// both under sweep_mu_.
    void recordEvicted(uint64_t bytes) noexcept {
        sweep_evicted_ += bytes;
        evicted_since_measure_ += bytes;
    }

    /// Called by a scan between two morsels of its chunk, its epoch guard
    /// released, and by its removals every so often (see
    /// ChunkMap::cleanup_chunk). On the maintenance thread, which scans only
    /// within a sweep or a pass: the epoch advances if due (see
    /// advanceEpochLocked), and the bytes the budget compares are read again
    /// about every kRepublishInterval, however long the sweep. Elsewhere (a
    /// pass on its caller's thread, the drain of what an uncertain write may
    /// have changed): nothing, but a thread-local load.
    static void betweenMorsels() {
        if (on_maintenance_thread_) instance().betweenMorselsLocked();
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
    /// unless merged, a push and a notify.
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
            passes_requested_.fetch_add(1, std::memory_order_relaxed);
        }
        wake_.notify_one();
    }

#if RELAIS_ENABLE_METRICS
    const detail::SweepCounters& sweepCounters() const noexcept { return sweep_counters_; }
    detail::SweepCounters& sweepCounters() noexcept { return sweep_counters_; }
#endif

private:
    GDSFPolicy() : max_memory_(readMaxMemoryFromEnv()) {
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
    /// holds sweep_mu_. Returns the bytes it evicted (see recordEvicted).
    uint64_t sweepLocked() {
        const auto sweep_t0 = std::chrono::steady_clock::now();

        // 1. Advance global chunk cursor — all repos sweep the SAME chunk.
        long chunk_id = sweep_cursor_.fetch_add(1, std::memory_order_relaxed)
                        % config_.chunk_count;

        // 2. Track cycle interval (full rotation of all chunks).
        if (chunk_id == 0) {
            if (last_cycle_tp_ != std::chrono::steady_clock::time_point{}) {
                auto elapsed_us = static_cast<float>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        sweep_t0 - last_cycle_tp_).count());
                float prev = avg_cycle_interval_us_.load(std::memory_order_relaxed);
                avg_cycle_interval_us_.store(
                    prev == 0.0f ? elapsed_us
                                 : kCycleAlpha * elapsed_us + (1.0f - kCycleAlpha) * prev,
                    std::memory_order_relaxed);
            }
            last_cycle_tp_ = sweep_t0;
        }

        // 3. Compute eviction threshold from the bytes the L1 caches beyond
        //    the budget, and what comes in while the sweep runs (see
        //    detail::evictionTarget). The histogram records what an eviction
        //    gives back to the ledger (each entry's own count), so the two
        //    are in one unit. The histogram represents one average chunk
        //    (EMA-smoothed), so thresholdForBytes(target) returns the score
        //    below which enough bytes exist to cover the target. When the
        //    target exceeds the chunk's total, the threshold goes nuclear
        //    (evict all) — this is correct bang-bang behaviour that converges
        //    quickly.
        {
            float threshold = 0.0f;
            if constexpr (enabled) {
                measureLocked(sweep_t0);
                const uint64_t target = detail::evictionTarget(
                    cache_bytes_.load(std::memory_order_relaxed), max_memory_,
                    inflow_.rate(), sweep_seconds_);
                if (target > 0) threshold = histogram_.thresholdForBytes(target);
            }
            cached_threshold_.store(threshold, std::memory_order_relaxed);
        }

        // 4. Sweep all repos on that chunk (records into building_histogram_,
        //    and what they evict into sweep_evicted_)
        building_histogram_.reset();
        sweep_evicted_ = 0;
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
        const auto sweep_t1 = std::chrono::steady_clock::now();
        if constexpr (enabled) measureLocked(sweep_t1);

        // 7. The time a sweep takes: the horizon of the next one's target.
        const double seconds = std::chrono::duration<double>(sweep_t1 - sweep_t0).count();
        sweep_seconds_ = sweep_seconds_ == 0.0
            ? seconds : kCycleAlpha * seconds + (1.0 - kCycleAlpha) * sweep_seconds_;

#if RELAIS_ENABLE_METRICS
        sweep_counters_.record(static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(sweep_t1 - sweep_t0).count()));
#endif
        return sweep_evicted_;
    }

    /// Reads the bytes the L1 caches and those in transit, as
    /// refreshCacheBytes() does, and returns what it caches.
    int64_t publish(const detail::L1Ledger::Reading& r) noexcept {
        admitted_since_refresh_.store(0, std::memory_order_relaxed);
        // Sums read while other threads allocate and free move: near an
        // empty cache they can read below zero for an instant.
        const int64_t cached = r.cached();
        cache_bytes_.store(cached > 0 ? static_cast<uint64_t>(cached) : 0,
                           std::memory_order_relaxed);
        transit_bytes_.store(r.transit > 0 ? static_cast<uint64_t>(r.transit) : 0,
                             std::memory_order_relaxed);
        return cached;
    }

    /// refreshCacheBytes(), and a measure of the rate at which bytes come in
    /// (see detail::InflowMeter). The caller holds sweep_mu_.
    void measureLocked(std::chrono::steady_clock::time_point now) noexcept {
        const int64_t cached = publish(detail::L1Ledger::read());
        inflow_.measure(cached, std::exchange(evicted_since_measure_, 0), now);
        published_at_ = now;
    }

    /// Starts the maintenance thread, under maintenance_mu_, as the first tier
    /// enrolls. The epoch and parlay's pool of thread ids are built first, on
    /// this thread, while that tier is under construction: they outlive every
    /// enrolled tier, and so the thread, stopped as the first one goes. The
    /// thread is the epoch's advancer from here on, until it ends (see
    /// serveSweeps).
    void startMaintenance() {
        auto& ep = epoch::internal::get_epoch();
        (void)parlay::num_thread_ids();
        ep.attach_advancer();
        try {
            maintenance_ = std::jthread([this](std::stop_token stop) { serveSweeps(stop); });
        } catch (...) {
            ep.detach_advancer();
            throw;
        }
    }

    /// The forced pass: sweep_fn on every chunk. The caller holds sweep_mu_.
    size_t passLocked(size_t (*sweep_fn)(long chunk_id)) {
        size_t removed = 0;
        for (long chunk_id = 0; chunk_id < config_.chunk_count; ++chunk_id) {
            removed += sweep_fn(chunk_id);
        }
        // As a sweep ends: what the pass evicted is seen by isOverBudget() at once.
        if constexpr (enabled) measureLocked(std::chrono::steady_clock::now());
        return removed;
    }

    /// The maintenance thread, until stopped: one decision after another
    /// (see decideLocked), each under the exclusion, which a forced pass
    /// waiting for it takes first; between two, the wait the decision asks
    /// for, which a pass asked for, configure() or a stop request ends
    /// sooner. The epoch's advances keep a clock of their own: the thread
    /// also wakes when one is due (see epochWait), and advances the epoch
    /// then and before each decision (see advanceEpochLocked).
    void serveSweeps(const std::stop_token& stop) {
        runtime::detail::nameThisThread("relais-sweep");
        // Holds parlay's pool of thread ids until the thread ends.
        (void)parlay::my_thread_id();
        // The epoch's advancer while the thread runs, attached as it was
        // started: the requests' retires take no step of their own meanwhile
        // (see epoch_s::attach_advancer).
        struct Detach {
            ~Detach() { epoch::internal::get_epoch().detach_advancer(); }
        } advancer;
        on_maintenance_thread_ = true;
        auto decide_at = std::chrono::steady_clock::now();
        while (!stop.stop_requested()) {
            yieldToPasses();
            auto now = std::chrono::steady_clock::now();
            const bool deciding = now >= decide_at;
            std::chrono::nanoseconds wait{};
            {
                std::lock_guard exclusion(sweep_mu_);
                advanceEpochLocked(now, deciding);
                if (deciding) {
                    wait = decideLocked();
                    // Release: a thread that waits for this decision sees its
                    // effects (see awaitSweeps).
                    activity_mark_seen_.store(activity_mark_, std::memory_order_release);
                }
            }
            if (deciding) {
                decisions_.fetch_add(1, std::memory_order_release);
                decisions_.notify_all();
                if (wait <= std::chrono::nanoseconds::zero()) continue;
                now = std::chrono::steady_clock::now();
                decide_at = now + wait;
            }
            std::unique_lock lock(passes_mu_);
            if (wake_.wait_until(lock, stop, std::min(decide_at, now + epochWait(now)),
                                 [this] { return wake_asked_ || !pass_queue_.empty(); })) {
                decide_at = now;  // at once
            }
            wake_asked_ = false;
        }
    }

    /// Advances the epoch for every thread when an advance is due, then frees
    /// this thread's own retire lists (each repo's release_fn): what its
    /// sweeps retired, which no request frees. A block is freed at its
    /// thread's next retire once two advances followed its own. Due once the
    /// process retired kAdvanceRetires blocks since the last attempt; and
    /// before a decision (`deciding`), until two advances followed the last
    /// block retired, and while this thread's lists hold blocks. At most one
    /// per kAdvanceInterval; none at rest. An advance that a reader holds
    /// back starts the time epochHeldFor() reads, and is tried again when due
    /// again. The maintenance thread, under sweep_mu_: a test frees every
    /// thread's lists under it.
    void advanceEpochLocked(std::chrono::steady_clock::time_point now, bool deciding) {
        if (advancerPausedForTesting()) return;
        auto& ep = epoch::internal::get_epoch();
        // Read before the advance: what it counts was retired before.
        const uint64_t retired = ep.retires();
        // The rate of retires, over kAdvanceInterval at least, and the last
        // read that saw some.
        if (now - retires_read_at_ >= kAdvanceInterval) {
            if (retired != retires_read_) retired_at_ = now;
            const double seconds = std::chrono::duration<double>(now - retires_read_at_).count();
            retire_rate_ = retires_read_at_ == std::chrono::steady_clock::time_point{} ? 0.0
                         : static_cast<double>(retired - retires_read_) / seconds;
            retires_read_ = retired;
            retires_read_at_ = now;
        }
        const bool due = retired - retires_at_attempt_ >= kAdvanceRetires
                      || (deciding && (retired != retires_two_advances_ || own_retired_));
        if (!due || now - advanced_at_ < kAdvanceInterval) return;
        advanced_at_ = now;
        retires_at_attempt_ = retired;
        if (ep.update_epoch()) {
            retires_two_advances_ = std::exchange(retires_one_advance_, retired);
            epoch_held_since_.store(0, std::memory_order_relaxed);
        } else if (epoch_held_since_.load(std::memory_order_relaxed) == 0) {
            epoch_held_since_.store(
                std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count(),
                std::memory_order_relaxed);
        }
        own_retired_ = releaseOwnRetired();
    }

    /// betweenMorsels() on the maintenance thread, within a sweep: under
    /// sweep_mu_.
    void betweenMorselsLocked() {
        const auto now = std::chrono::steady_clock::now();
        advanceEpochLocked(now, false);
        if constexpr (enabled) {
            if (now - published_at_ >= kRepublishInterval) {
                published_at_ = now;
                (void)publish(detail::L1Ledger::read());
            }
        }
    }

    /// The time until the maintenance thread looks at the epoch again (see
    /// detail::epochWait), from what the last read of the retires found.
    std::chrono::nanoseconds epochWait(std::chrono::steady_clock::time_point now) const noexcept {
        const uint64_t pending = retires_read_ > retires_at_attempt_
            ? retires_read_ - retires_at_attempt_ : 0;
        return detail::epochWait(retire_rate_, pending, now - retired_at_);
    }

    /// Each repo's release_fn (see RepoRegistryEntry), on the calling thread.
    /// Returns whether its lists still hold blocks.
    bool releaseOwnRetired() {
        bool held = false;
        std::lock_guard lock(releases_mu_);
        for (auto* release : releases_) held = release() || held;
        return held;
    }

    /// One decision, under sweep_mu_:
    ///   1. a pass asked for (see requestPass), which goes first;
    ///   2. the bytes the L1 caches read again (see measureLocked);
    ///   3. the budget's pressure: over the budget, a sweep, and the next
    ///      decision at once, until the L1 is back under it; after a cycle of
    ///      sweeps that evicted almost nothing, a pause until new bytes come
    ///      in (see kStallFraction);
    ///   4. the activity: a sweep per kTicksPerSweep ticks counted since the
    ///      last, a cycle of them at most (older ones are dropped: each chunk
    ///      is still swept once per cycle of ticks), and a cycle at most per
    ///      kActivityPeriod. Any sweep serves one of them: it does what they
    ///      are for (expiry, the counts' aging, the list tracker's drain).
    /// Returns zero after a pass or a sweep, the time to wait when none is due.
    std::chrono::nanoseconds decideLocked() {
        size_t (*pass)(long) = nullptr;
        {
            std::lock_guard lock(passes_mu_);
            if (!pass_queue_.empty()) {
                // Off the queue as it starts: a request from now on asks for
                // another pass.
                pass = pass_queue_.front();
                pass_queue_.erase(pass_queue_.begin());
            }
        }
        if (pass) {
            try {
                (void)passLocked(pass);
            } catch (...) {
                logSweepFailure("a requested sweep pass");
            }
            passes_served_.fetch_add(1, std::memory_order_release);
            return std::chrono::nanoseconds::zero();
        }

        const auto now = std::chrono::steady_clock::now();
        if constexpr (enabled) {
            if (!pausedForTesting()) measureLocked(now);
        }
        const uint64_t activity_due = activityDueLocked(ticks());

        if (pressure_stalled_) {
            const uint64_t cached = cache_bytes_.load(std::memory_order_relaxed);
            if (cached <= max_memory_ || cached > pressure_resume_above_) pressure_stalled_ = false;
        }
        if (pressureDue()) {
            if (pressure_sweeps_ == 0) {
                pressure_overshoot_ = cache_bytes_.load(std::memory_order_relaxed) - max_memory_;
            }
            pressure_evicted_ += sweepServing(activity_due, "a sweep under pressure");
            if (++pressure_sweeps_ >= static_cast<uint64_t>(config_.chunk_count)) {
                const uint64_t step = pressure_overshoot_ / kStallFraction;
                if (pressure_evicted_ <= step) {
                    pressure_stalled_ = true;
                    pressure_resume_above_ =
                        cache_bytes_.load(std::memory_order_relaxed) + std::max<uint64_t>(step, 1);
                }
                pressure_sweeps_ = 0;
                pressure_evicted_ = 0;
            }
            return std::chrono::nanoseconds::zero();
        }
        pressure_sweeps_ = 0;
        pressure_evicted_ = 0;

        std::chrono::nanoseconds wait = detail::decisionWait(
            cache_bytes_.load(std::memory_order_relaxed), max_memory_, inflow_.rate());
        if (activity_due > 0) {
            if (now - activity_window_ >= kActivityPeriod) {
                activity_window_ = now;
                activity_sweeps_ = 0;
            }
            if (activity_sweeps_ < static_cast<uint64_t>(config_.chunk_count)) {
                ++activity_sweeps_;
                (void)sweepServing(activity_due, "a maintenance sweep");
                return std::chrono::nanoseconds::zero();
            }
            wait = std::min(wait, std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      activity_window_ + kActivityPeriod - now));
        }
        return wait;
    }

    /// Over the budget, and its sweeps not paused (see kStallFraction).
    bool pressureDue() const noexcept {
        if constexpr (!enabled) {
            return false;
        } else {
            return !pressure_stalled_ && !pausedForTesting() && max_memory_ > 0
                && cache_bytes_.load(std::memory_order_relaxed) > max_memory_;
        }
    }

    /// The activity's sweeps due at `ticks` (see decideLocked): drops the
    /// ones older than a cycle.
    uint64_t activityDueLocked(uint64_t ticks) noexcept {
        if constexpr (kTicksPerSweep == 0) {
            return 0;
        } else {
            if (ticks <= activity_mark_) return 0;
            const auto cycle = static_cast<uint64_t>(config_.chunk_count);
            const uint64_t due = (ticks - activity_mark_) / kTicksPerSweep;
            if (due <= cycle) return due;
            activity_mark_ += (due - cycle) * kTicksPerSweep;
            return cycle;
        }
    }

    /// A global sweep, which serves one of the activity's sweeps if any is
    /// due. Returns the bytes it evicted. A sweep that fails (an allocation)
    /// is dropped, and the next one starts over: the thread must not end.
    uint64_t sweepServing(uint64_t activity_due, const char* what) {
        uint64_t evicted = 0;
        try {
            evicted = sweepLocked();
        } catch (...) {
            logSweepFailure(what);
        }
        if (activity_due > 0) activity_mark_ += kTicksPerSweep;
        return evicted;
    }

    /// Ends the maintenance thread's wait: it decides at once.
    void wake() {
        {
            std::lock_guard lock(passes_mu_);
            wake_asked_ = true;
        }
        wake_.notify_one();
    }

#ifdef RELAIS_BUILDING_TESTS
    // While set, the maintenance thread neither measures between sweeps nor
    // sweeps for the budget: only the activity's sweeps and the passes run,
    // and what a test sets by hand (a threshold, a budget) stays until they
    // do (see TestInternals::PauseController).
    static inline std::atomic<bool> paused_for_testing_{false};
    static bool pausedForTesting() noexcept {
        return paused_for_testing_.load(std::memory_order_relaxed);
    }
#else
    static constexpr bool pausedForTesting() noexcept { return false; }
#endif

#ifdef RELAIS_BUILDING_TESTS
    // While set, the maintenance thread stays the epoch's advancer and does
    // not advance it: as an advancer that runs late (see
    // TestInternals::PauseAdvancer).
    static inline std::atomic<bool> advancer_paused_for_testing_{false};
    static bool advancerPausedForTesting() noexcept {
        return advancer_paused_for_testing_.load(std::memory_order_relaxed);
    }
#else
    static constexpr bool advancerPausedForTesting() noexcept { return false; }
#endif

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
    /// The activity goes on, the tiers age their chunks with it: the ticks
    /// stay, and the next activity's sweep is due a full count of ticks
    /// after the reset.
    void reset() {
        auto exclusion = lockForPass();
        cached_threshold_.store(0.0f, std::memory_order_relaxed);
        histogram_.reset();
        building_histogram_.reset();
        activity_mark_ = detail::L1Ledger::ticks();
        activity_mark_seen_.store(activity_mark_, std::memory_order_release);
        activity_window_ = {};
        activity_sweeps_ = 0;
        pressure_sweeps_ = 0;
        pressure_evicted_ = 0;
        pressure_overshoot_ = 0;
        pressure_stalled_ = false;
        pressure_resume_above_ = 0;
        sweep_cursor_.store(0, std::memory_order_relaxed);
        last_cycle_tp_ = {};
        avg_cycle_interval_us_.store(0.0f, std::memory_order_relaxed);
        sweep_seconds_ = 0.0;
        sweep_evicted_ = 0;
        evicted_since_measure_ = 0;
        inflow_ = {};
        if constexpr (enabled) measureLocked(std::chrono::steady_clock::now());
#if RELAIS_ENABLE_METRICS
        sweep_counters_.reset();
#endif
        {
            std::lock_guard lock(passes_mu_);
            pass_queue_.clear();
            passes_served_.store(passes_requested_.load(std::memory_order_relaxed),
                                 std::memory_order_release);
        }
        decisions_.fetch_add(1, std::memory_order_release);
        decisions_.notify_all();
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

    // Global chunk cursor — all repos sweep the same chunk per sweep round.
    std::atomic<uint32_t> sweep_cursor_{0};

    // Cycle interval tracking (protected by sweep_mu_)
    static constexpr float kCycleAlpha = 0.2f;  // EMA α — half-life ≈ 3 cycles
    std::chrono::steady_clock::time_point last_cycle_tp_{};
    std::atomic<float> avg_cycle_interval_us_{0.0f};

    // The decisions' state, under sweep_mu_ (see decideLocked).
    // The activity: the ticks its sweeps have served, and its window.
    uint64_t activity_mark_ = 0;
    std::chrono::steady_clock::time_point activity_window_{};
    uint64_t activity_sweeps_ = 0;  // in the window
    // The budget's pressure: the cycle of its sweeps under way.
    uint64_t pressure_sweeps_ = 0;
    uint64_t pressure_evicted_ = 0;
    uint64_t pressure_overshoot_ = 0;  // as the cycle started
    bool pressure_stalled_ = false;      // paused (see kStallFraction)
    uint64_t pressure_resume_above_ = 0;  // the cached bytes that end the pause
    // What the sweeps evict (see recordEvicted), the rate at which bytes come
    // in, and the time a sweep takes (EMA, kCycleAlpha), in seconds.
    uint64_t sweep_evicted_ = 0;          // by the sweep under way
    uint64_t evicted_since_measure_ = 0;  // since the last measure
    detail::InflowMeter inflow_{};
    double sweep_seconds_ = 0.0;

    // The bytes the L1 caches and those it holds in transit, as the last
    // refresh read them from the ledger, and the bytes admitted since (see
    // refreshCacheBytes). isOverBudget() compares cached + admitted to the
    // budget.
    std::atomic<uint64_t> cache_bytes_{0};
    std::atomic<uint64_t> transit_bytes_{0};
    std::atomic<uint64_t> admitted_since_refresh_{0};
    // As the last refresh under sweep_mu_ read them (see betweenMorsels).
    std::chrono::steady_clock::time_point published_at_{};

    // The epoch's advances, by the maintenance thread alone (see
    // advanceEpochLocked): the process's retires as the last attempt read
    // them, and as the last two advances did; as the last read of their rate
    // did, and that rate, per second; whether this thread's lists held blocks
    // after the last attempt.
    uint64_t retires_at_attempt_ = 0;
    uint64_t retires_one_advance_ = 0;
    uint64_t retires_two_advances_ = 0;
    std::chrono::steady_clock::time_point advanced_at_{};
    uint64_t retires_read_ = 0;
    std::chrono::steady_clock::time_point retires_read_at_{};
    std::chrono::steady_clock::time_point retired_at_{};  // the last read that saw retires
    double retire_rate_ = 0.0;
    bool own_retired_ = false;
    // Since when a reader holds the epoch back, in nanoseconds of
    // steady_clock; 0 while it advances (see epochHeldFor).
    std::atomic<int64_t> epoch_held_since_{0};
    // The release_fn of every repo enrolled with one (see releaseOwnRetired):
    // apart from the registry, whose lock a sweep holds as it scans.
    std::mutex releases_mu_;
    std::vector<bool (*)()> releases_;
    // Set on the maintenance thread (see betweenMorsels).
    static inline thread_local bool on_maintenance_thread_ = false;

    // One sweep at a time: held by the maintenance thread for each global
    // sweep, and by each forced pass. Never taken on the request path.
    std::mutex sweep_mu_;
    // Forced passes waiting for sweep_mu_ (see lockForPass).
    std::atomic<uint32_t> passes_waiting_{0};

    // The passes asked for (not merged) and served, and the maintenance
    // thread's decisions, with the activity's mark as each one left it: what
    // a test waits on (see awaitSweeps).
    std::atomic<uint32_t> passes_requested_{0};
    std::atomic<uint32_t> passes_served_{0};
    std::atomic<uint32_t> decisions_{0};
    std::atomic<uint64_t> activity_mark_seen_{0};

    // The passes asked for and not started, oldest first; one per sweep_fn at
    // most. Under passes_mu_, with the request that ends the maintenance
    // thread's wait.
    std::mutex passes_mu_;
    std::vector<size_t (*)(long chunk_id)> pass_queue_;
    std::condition_variable_any wake_;
    bool wake_asked_ = false;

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

    /// Asks the maintenance thread to decide at once (test-only).
    void decideNow() { wake(); }

    /// Waits until the maintenance thread has served the passes asked for
    /// before the call, and the activity's sweeps that the ticks counted
    /// before it ask for (a cycle at most, a cycle per kActivityPeriod); at
    /// once if it does not run. The budget's sweeps are not waited for. 10 s
    /// at most: a test that waits longer fails on what it checks next, it
    /// does not hang. The thread decides at least every 100 ms (test-only).
    void awaitSweeps() {
        {
            std::lock_guard lock(maintenance_mu_);
            if (!maintenance_.joinable()) return;
        }
        const uint32_t passes = passes_requested_.load(std::memory_order_relaxed);
        const uint64_t ticks_due = ticks();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        wake();
        for (;;) {
            const uint32_t decisions = decisions_.load(std::memory_order_acquire);
            const bool passes_served = static_cast<int32_t>(
                passes - passes_served_.load(std::memory_order_acquire)) <= 0;
            const bool sweeps_served = kTicksPerSweep == 0
                || ticks_due < activity_mark_seen_.load(std::memory_order_acquire) + kTicksPerSweep;
            if (passes_served && sweeps_served) return;
            if (std::chrono::steady_clock::now() >= deadline) return;
            decisions_.wait(decisions, std::memory_order_acquire);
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

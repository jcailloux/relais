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
#include "jcailloux/relais/cache/EpochAdvancer.h"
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
    // The least part of the budget the sweeps keep free: they evict down to
    // max_memory less a margin, which follows what the cap must take in (see
    // detail::Margin), and is never below max_memory × headroom; the stores
    // fill the rest, up to the cap (see GDSFPolicy::takeRoom). Clamped to
    // [0, 0.5], as the margin is.
    float headroom = 0.03f;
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

// Each callback receives `self`, the cache the entry was enrolled for, and
// works on it alone: the maintenance thread calls them while it sweeps, the
// registry held, and a cache is enrolled while it is being built (from its
// constructor, inside the function-local static its accessor builds it in).
// A callback that went back through that accessor would wait for the end of
// the construction, which waits for the registry: neither would ever go on.

struct RepoRegistryEntry {
    void* self;                                    // the cache enrolled, already built
    size_t (*sweep_fn)(void* self, long chunk_id); // sweeps the chunk, returns the entries it removed
    size_t (*size_fn)(void* self);                 // current L1 cache size (entry count)
    const char* name;                              // compile-time repo name (for logging)
    // Frees up to n blocks from each of the repo's pools of what the calling
    // thread retired there and no reader can still see; returns what its
    // lists there still hold. Called by the maintenance thread, a slice at a
    // time, for what its sweeps retired (see
    // GDSFPolicy::releaseOwnRetiredLocked). Null: nothing to free.
    epoch::retired_left (*release_fn)(void* self, size_t n) = nullptr;
};

/// A table whose growth the maintenance thread makes (see
/// GDSFPolicy::enrollTable): the larger versions it wants, and the blocks no
/// write copies into them.
struct TableRegistryEntry {
    void* table;
    // The bytes the arrays of its current version take.
    size_t (*bytes)(void* table);
    // The bytes the arrays of the larger version it wants would take; 0 if
    // it wants none, or has it already.
    size_t (*wanted)(void* table);
    // One step of its growth until `until`, which makes the version it wants
    // only if may_create; returns whether work is left.
    bool (*grow)(void* table, bool may_create, std::chrono::steady_clock::time_point until);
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

/// The level the sweeps hold the bytes the L1 caches at: the budget, less its
/// headroom (GDSFConfig::headroom, clamped to [0, 0.5]). 0 without a budget.
[[nodiscard]] inline size_t sweepTarget(size_t budget, float headroom) noexcept {
    const float h = headroom > 0.0f ? std::min(headroom, 0.5f) : 0.0f;  // NaN: 0
    return budget - static_cast<size_t>(std::round(static_cast<double>(budget) * static_cast<double>(h)));
}

/// The same, less `margin` bytes when they are more than the headroom (see
/// Margin), half the budget at most.
[[nodiscard]] inline size_t sweepTarget(size_t budget, float headroom, uint64_t margin) noexcept {
    const size_t floor = sweepTarget(budget, headroom);
    return std::min(floor, budget - static_cast<size_t>(std::min<uint64_t>(margin, budget / 2)));
}

/// How long the maintenance thread waits when no sweep is due: 100 ms, and
/// 10 ms once the bytes the L1 caches reach 90 % of the sweeps' target, so
/// that the pressure is seen soon after it comes. Shorter while bytes come in
/// fast: no longer than 1/kDecisionInflowFraction of the target takes to come
/// in at `inflow` bytes per second, so that so much at most comes in unseen,
/// and 1 ms at least. The maintenance thread passes the faster of what enters
/// the cache and what the stores ask for under the cap (the room is shared
/// out at each decision). A decision costs a few microseconds.
inline constexpr uint64_t kDecisionInflowFraction = 64;
[[nodiscard]] inline std::chrono::nanoseconds decisionWait(uint64_t cached, size_t target,
                                                           double inflow) noexcept {
    using namespace std::chrono;
    nanoseconds wait = milliseconds{100};
    if (target == 0) return wait;
    if (cached >= target - target / 10) wait = milliseconds{10};
    if (inflow > 0.0) {
        const double seconds = static_cast<double>(target / kDecisionInflowFraction) / inflow;
        if (seconds < duration<double>(wait).count()) {
            wait = std::max<nanoseconds>(duration_cast<nanoseconds>(duration<double>(seconds)),
                                         milliseconds{1});
        }
    }
    return wait;
}

/// The bytes a sweep under pressure aims to evict: those cached beyond the
/// sweeps' target, and what comes in at `inflow` bytes per second over
/// `horizon` seconds, the time a sweep takes. The next measure comes after the
/// sweep: aiming at the overshoot alone, it would find what came in meanwhile
/// over the target again. 0 under the target.
[[nodiscard]] inline uint64_t evictionTarget(uint64_t cached, size_t target,
                                             double inflow, double horizon) noexcept {
    if (target == 0 || cached <= target) return 0;
    // Bounded: past it, the threshold evicts the whole chunk all the same.
    const double coming = inflow > 0.0 && horizon > 0.0 ? std::min(inflow * horizon, 1e18) : 0.0;
    return cached - target + static_cast<uint64_t>(coming);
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
        const int64_t came = cached - last_cached_ + static_cast<int64_t>(evicted);
        last_cached_ = cached;
        add(came, now);
    }

    /// A measure at `now` of `bytes` that came in since the previous one,
    /// counted by the caller: what the stores asked for under the cap (see
    /// GDSFPolicy::demand_). The first measure starts the first window.
    void add(int64_t bytes, std::chrono::steady_clock::time_point now) noexcept {
        if (started_) {
            bytes_ += bytes;
            window_ += now - last_at_;
            if (window_ >= kWindow) {
                const double seconds = std::chrono::duration<double>(window_).count();
                rate_ = bytes_ > 0 ? static_cast<double>(bytes_) / seconds : 0.0;
                bytes_ = 0;
                window_ = {};
            }
        }
        started_ = true;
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

/// The part of the budget the sweeps keep free under the cap, in bytes: what
/// the cap must take in that the sweeps cannot evict. Two parts, both read
/// at each measure:
///   - the bytes the L1 holds in transit and did not serve: what a sweep
///     evicted and the epoch has not freed yet. Held until freed, and no
///     sweep makes room by evicting them again;
///   - what comes in before a sweep evicts as much: `rate` bytes per
///     second, the faster of what enters the cache and what the stores ask
///     for under the cap, over the wait to the next decision and the time a
///     sweep takes (see unseen). The room is shared out at each decision: a
///     store takes from it until the next one.
/// It rises to what they need at once, and falls back toward it by half
/// every kHalfLife: the room a burst took is given back to the cache over
/// seconds, and a burst that comes back soon finds it. The sweeps' target is
/// the budget less this margin, or less the headroom when more (see
/// sweepTarget): the headroom covers what no rate shows, a sweep that
/// evicts more or less than it aimed at, as one chunk's threshold does.
struct Margin {
    static constexpr std::chrono::milliseconds kHalfLife{1000};

    /// How long what comes in waits before a sweep evicts as much: the wait
    /// to the next decision, `wait`, and the time a sweep takes, `sweep`
    /// seconds, as long as 1/kDecisionInflowFraction of `target` takes to
    /// come in at `rate` bytes per second at most, as the decisions' wait
    /// (see decisionWait), and no shorter than `wait`. Past that bound, a
    /// sweep that takes longer runs behind what comes in: a larger margin
    /// would have it evict more, and take longer still.
    [[nodiscard]] static std::chrono::nanoseconds unseen(std::chrono::nanoseconds wait, double sweep,
                                                         size_t target, double rate) noexcept {
        using namespace std::chrono;
        double seconds = duration<double>(wait).count() + (sweep > 0.0 ? sweep : 0.0);
        if (rate > 0.0) {
            seconds = std::min(seconds, static_cast<double>(target / kDecisionInflowFraction) / rate);
        }
        return std::max(wait, duration_cast<nanoseconds>(duration<double>(seconds)));
    }

    /// What the two parts need now.
    [[nodiscard]] static uint64_t needed(uint64_t pending, double rate,
                                         std::chrono::nanoseconds unseen) noexcept {
        const double coming = rate > 0.0
            ? std::min(rate * std::chrono::duration<double>(unseen).count(), 1e18) : 0.0;
        const auto c = static_cast<uint64_t>(coming);
        return pending > UINT64_MAX - c ? UINT64_MAX : pending + c;
    }

    /// The margin after a measure at `now` that needs `need` bytes.
    uint64_t follow(uint64_t need, std::chrono::steady_clock::time_point now) noexcept {
        if (need >= bytes_ || !started_) {
            bytes_ = need;
        } else if (now > at_) {
            const double halves = std::chrono::duration<double>(now - at_)
                                / std::chrono::duration<double>(kHalfLife);
            const double kept = static_cast<double>(bytes_ - need) * std::exp2(-halves);
            bytes_ = need + static_cast<uint64_t>(kept);
        }
        started_ = true;
        at_ = now;
        return bytes_;
    }

    [[nodiscard]] uint64_t bytes() const noexcept { return bytes_; }

private:
    bool started_ = false;
    uint64_t bytes_ = 0;
    std::chrono::steady_clock::time_point at_{};
};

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
// excludes the maintenance thread's sweeps and the forced passes. It also
// grows the tables of the tiers it sweeps (see growLocked): an insertion that
// finds its bucket overfull asks for the larger version and goes on, and the
// thread makes it and copies the blocks no write copies first.
//
// The budget is a cap on the bytes the L1 holds, its cache and what it let go
// of, the values it served without storing them aside: a store takes room
// from its thread's share of what is left under it, or is refused (see
// takeRoom). The sweeps hold what it caches a margin below the cap, which
// follows what the cap must take in (see detail::Margin); above that target,
// a store keeps its copy only if its score reaches the threshold. The
// maintenance thread shares the room out, and sets the margin, at each
// measure.
//
// The epoch advances on relais-clock (see EpochAdvancer): a request that
// retires a block (a value it replaced, evicted or served uncached) pushes it
// on its thread's list, and frees a block or two of those the epoch moved
// past twice. The maintenance thread frees what its own sweeps retired, a
// slice at a time (see releaseOwnRetiredLocked).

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
    /// over the target is not theirs to evict (the table's arrays, what the
    /// L1 keeps beside its entries), and sweeping the whole cache again would
    /// find as little. The pause ends as the cached bytes grow past that
    /// fraction again (new bytes, which may be evicted), as the L1 goes back
    /// under the target, or at configure(); the activity's sweeps go on
    /// meanwhile. Only evictions count: what a cycle also frees, the list
    /// trackers' drained modifications, it frees in full, and what comes
    /// after is new bytes, each counted as a tick.
    static constexpr uint64_t kStallFraction = 64;

    /// The maintenance thread frees what its sweeps retired a slice of at
    /// most this long at a time (see releaseOwnRetiredLocked): between two
    /// morsels of a sweep, which it delays no longer, and as it waits, where
    /// a forced pass waits no longer for the exclusion.
    static constexpr std::chrono::microseconds kReleaseSlice{500};
    /// The blocks a slice frees from each pool between two looks at the
    /// clock.
    static constexpr size_t kReleaseBatch = 64;

    /// While a sweep runs, the bytes the budget compares are read again about
    /// this often (see betweenMorsels): the admissions do not wait for the
    /// end of a long sweep to see them.
    static constexpr std::chrono::milliseconds kRepublishInterval{1};

    /// The maintenance thread grows the tables a step of at most this long at
    /// a time (see growLocked): it decides between two, and a forced pass
    /// waits no longer for the exclusion.
    static constexpr std::chrono::milliseconds kGrowthSlice{1};

    /// The current versions of the L1's tables take at most 1/8 of the
    /// budget, together: a larger version that would take them past it is
    /// not made, and the keys of an overfull bucket go on in its overflow
    /// list, 32 bytes per key past the 3 a bucket holds, freed as the keys
    /// go. A table grows at 3 to 7 keys per bucket, and never shrinks:
    /// without the share, keys of 60 bytes under a budget of 16 MB would grow
    /// a table to the whole budget, and leave the cache empty; after a burst
    /// of keys, a table keeps the share at most. No share without a budget.
    static constexpr size_t kTablesBudgetDivisor = 8;

    static GDSFPolicy& instance() {
        static auto* p = new GDSFPolicy();
        return *p;
    }

    /// Configure the policy. Call once at startup before any repo access.
    /// Excluded from the sweeps, which read it. The room under the new
    /// budget is shared out at once (see refreshCacheBytes), and the
    /// maintenance thread decides at once on it.
    void configure(const GDSFConfig& cfg) {
        bool budget;
        {
            std::lock_guard exclusion(sweep_mu_);
            config_ = cfg;
            linear_below_ = detail::Decay::linearBelow(cfg.decay_rate);
            if (cfg.max_memory > 0) max_memory_.store(cfg.max_memory, std::memory_order_relaxed);
            const size_t max = max_memory_.load(std::memory_order_relaxed);
            target_.store(detail::sweepTarget(max, cfg.headroom, margin_.bytes()),
                          std::memory_order_relaxed);
            budget = max > 0;
            pressure_stalled_ = false;
            if constexpr (enabled) (void)publish();
        }
        if (budget) warnOfUndercount();
        wake();
    }

    const GDSFConfig& config() const { return config_; }

    /// Runtime L1 memory budget (bytes). Read once from RELAIS_L1_MAX_MEMORY env
    /// var at construction, overridable via configure(). Returns 0 if unset (no limit).
    /// The cap of the bytes the L1 holds, its stores refused at it (see
    /// takeRoom).
    size_t maxMemory() const { return max_memory_.load(std::memory_order_relaxed); }

    /// The level the sweeps hold the bytes the L1 caches at: the budget less
    /// its margin (see detail::Margin), or less its headroom when more (see
    /// GDSFConfig::headroom). Set at each measure. 0 without a budget.
    size_t sweepTarget() const noexcept { return target_.load(std::memory_order_relaxed); }

    /// Warns, once, when the build and the budget do not go together
    /// (detail::budgetPairingWarning). Called as each L1 is built: configure()
    /// comes before the first repository is used, so the budget is known by
    /// then. Not on any request's path.
    void warnOfUnpairedBudget() {
        if (unpaired_warned_.exchange(true, std::memory_order_relaxed)) return;
        const std::string_view why = detail::budgetPairingWarning(enabled, maxMemory());
        if (!why.empty()) RELAIS_LOG_WARN << why;
    }

    /// True when the bytes the L1 caches, as the last refresh read them,
    /// are above the sweeps' target: the sweeps evict for the budget, and a
    /// store keeps its copy only if its score reaches the threshold. Memory
    /// the L1 does not hold never counts, whatever the allocator; nor does
    /// what it holds in transit. Two relaxed loads.
    bool isAboveTarget() const noexcept {
        const size_t target = target_.load(std::memory_order_relaxed);
        return target > 0 && cache_bytes_.load(std::memory_order_relaxed) > target;
    }

    /// Takes room for a store of `bytes` under the cap: the budget bounds
    /// the bytes the L1 holds, its cache and what it let go of and has not
    /// freed yet, the values it served without storing them aside (see
    /// L1Ledger::Reading::capped). False when the calling
    /// thread's share of the room left at the last refresh is used up (see
    /// L1Ledger::readAndShare): the store is refused, whatever its score. A
    /// thread's first refusal takes an equal part from the share's reserve
    /// instead, if it holds enough (see borrow): a thread whose id came after
    /// the share has no share, and its first store is not refused for it.
    /// The first refusal since the share asks the maintenance thread for a
    /// new one, waking it if it rests (see askForShare). True without a
    /// budget. Two relaxed loads and a store, on the thread's own line.
    bool takeRoom(uint64_t bytes) noexcept {
        if (max_memory_.load(std::memory_order_relaxed) == 0) return true;
        const auto took = detail::L1Ledger::take(bytes);
        if (took == detail::L1Ledger::Take::taken) return true;
        return refusedRoom(bytes, took);
    }

    /// Gives back the room takeRoom(bytes) took for a store that did not go
    /// in after all.
    void giveBackRoom(uint64_t bytes) noexcept {
        if (max_memory_.load(std::memory_order_relaxed) == 0) return;
        detail::L1Ledger::giveBack(bytes);
    }

    /// Reads the bytes the L1 holds and those it caches (L1Ledger: what it
    /// holds, less what it holds in transit) into the values the budget
    /// compares, and shares the room left under the cap out between the
    /// threads (see takeRoom). A store under way meanwhile is seen at the
    /// next refresh at the latest. The maintenance thread refreshes them so
    /// at each decision, each sweep before and after it evicts (see
    /// measureLocked), and about every kRepublishInterval during a long
    /// sweep. Cost: two walks of one cache line per thread.
    ///
    /// What a sweep evicts leaves the cached bytes as it goes, freed or not:
    /// a reader that holds the epoch delays its release, not the next
    /// sweep's view, which would evict it a second time. It stays held until
    /// freed: the stores' room waits for its release.
    void refreshCacheBytes() noexcept {
        if constexpr (enabled) (void)publish();
    }

    /// The bytes the L1 held in transit at the last refresh: what it served
    /// without storing it, and what a sweep evicted that the epoch has not
    /// freed yet. Held, not cached: the sweeps do not count them; the cap
    /// does.
    uint64_t transitBytes() const noexcept {
        return transit_bytes_.load(std::memory_order_relaxed);
    }

    /// The bytes the L1 held at the last refresh: what it caches and what it
    /// holds in transit.
    uint64_t heldBytes() const noexcept {
        return held_bytes_.load(std::memory_order_relaxed);
    }

    /// The bytes the cap bounds, at the last refresh: what the L1 held, less
    /// the values it served without storing them.
    uint64_t cappedBytes() const noexcept {
        return capped_bytes_.load(std::memory_order_relaxed);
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
    ///   - Entry stored: a fill admitted from the database, or a write,
    ///     stored or refused — maintenance sweeps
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

    /// Register a repo for global coordination (threshold, sweep), from the
    /// constructor of its cache: the entry's callbacks may be called from
    /// then on, on the cache it names (see RepoRegistryEntry). The first
    /// enrollment starts the maintenance thread. The owner of an entry calls
    /// stopMaintenance() before it destroys what its sweep touches.
    void enroll(detail::RepoRegistryEntry entry) {
        if (entry.release_fn) {
            std::lock_guard lock(releases_mu_);
            releases_.push_back({entry.release_fn, entry.self});
        }
        {
            std::unique_lock lock(registry_mutex_);
            registry_.push_back(std::move(entry));
        }
        std::lock_guard lock(maintenance_mu_);
        if (!maintenance_.joinable() && !maintenance_stopped_) startMaintenance();
    }

    /// Hands a table's growth to the maintenance thread (see growLocked).
    /// Called as its tier enrolls, before the table is shared; the table
    /// outlives the thread (never freed).
    void enrollTable(detail::TableRegistryEntry entry) {
        std::lock_guard lock(tables_mu_);
        tables_.push_back(entry);
    }

    /// Called by an insertion that finds its bucket overfull, once per
    /// version of an enrolled table: the maintenance thread grows it at once.
    static void askForGrowth() { instance().wake(); }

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
    /// within a sweep or a pass: a slice of what its sweeps retired is freed
    /// (see releaseOwnRetiredLocked), the bytes the budget compares are read
    /// again about every kRepublishInterval, however long the sweep, and the
    /// tables' growth takes a step (see growLocked): a table that wants to
    /// grow does not wait for the end of a sweep.
    /// Elsewhere (a pass on its caller's thread, the drain of what an
    /// uncertain write may have changed): nothing, but a thread-local load.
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
    GDSFPolicy()
        : max_memory_(readMaxMemoryFromEnv()),
          target_(detail::sweepTarget(max_memory_.load(std::memory_order_relaxed),
                                      GDSFConfig{}.headroom)) {
        if (maxMemory() > 0) warnOfUndercount();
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
        //    the sweeps' target, and what comes in while the sweep runs (see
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
                    cache_bytes_.load(std::memory_order_relaxed), sweepTarget(),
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
                entry.sweep_fn(entry.self, chunk_id);
            }
        }

        // 5. Merge building histogram into persistent (EMA)
        histogram_.mergeEMA(building_histogram_, config_.histogram_alpha);

        // 6. Read the bytes the L1 caches once the evicted entries are gone,
        //    so isAboveTarget() reflects them at once.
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

    /// What publish() read: the bytes the L1 caches, and, for a measure, what
    /// the stores asked for under the cap since the previous measure.
    struct Published {
        int64_t cached = 0;
        uint64_t asked = 0;
    };

    /// Reads the bytes the L1 holds, caches and holds in transit, and shares
    /// the room left under the cap out, as refreshCacheBytes() does. What the
    /// stores asked for since the previous share adds up until a measure
    /// takes it (`measure`). One share at a time (share_mu_): a test
    /// refreshes on its own thread while the maintenance thread decides.
    /// Without room to walk the threads (an allocation failed), the shares
    /// stay as they were.
    Published publish(bool measure = false) noexcept {
        detail::L1Ledger::Reading r;
        Published p;
        try {
            std::lock_guard one_at_a_time(share_mu_);
            const auto shared = detail::L1Ledger::readAndShare(maxMemory());
            r = shared.reading;
            reserve_.even.store(shared.even, std::memory_order_relaxed);
            reserve_.bytes.store(shared.reserve, std::memory_order_relaxed);
            asked_unmeasured_ += shared.asked;
            if (measure) p.asked = std::exchange(asked_unmeasured_, 0);
        } catch (...) {
            r = detail::L1Ledger::read();
        }
        // Sums read while other threads allocate and free move: near an
        // empty cache they can read below zero for an instant.
        const int64_t cached = r.cached();
        cache_bytes_.store(cached > 0 ? static_cast<uint64_t>(cached) : 0,
                           std::memory_order_relaxed);
        transit_bytes_.store(r.transit > 0 ? static_cast<uint64_t>(r.transit) : 0,
                             std::memory_order_relaxed);
        held_bytes_.store(r.held > 0 ? static_cast<uint64_t>(r.held) : 0,
                          std::memory_order_relaxed);
        const int64_t capped = r.capped();
        capped_bytes_.store(capped > 0 ? static_cast<uint64_t>(capped) : 0,
                            std::memory_order_relaxed);
        p.cached = cached;
        return p;
    }

    /// refreshCacheBytes(), a measure of the rates at which bytes come in
    /// and the stores ask for room (see detail::InflowMeter), and the margin
    /// and the sweeps' target that follow (see detail::Margin). The caller
    /// holds sweep_mu_.
    void measureLocked(std::chrono::steady_clock::time_point now) noexcept {
        const Published p = publish(true);
        inflow_.measure(p.cached, std::exchange(evicted_since_measure_, 0), now);
        demand_.add(static_cast<int64_t>(p.asked), now);
        published_at_ = now;
        followMarginLocked(now);
    }

    /// The faster of the rate at which bytes come into the cache and the one
    /// at which the stores ask for room under the cap, in bytes per second:
    /// a write that replaces a copy asks for room and leaves the cache as
    /// large, a ghost enters the cache and asks for none. The caller holds
    /// sweep_mu_.
    double comingRateLocked() const noexcept {
        return std::max(inflow_.rate(), demand_.rate());
    }

    /// Sets the margin from the last measure, and the sweeps' target with it
    /// (see detail::Margin): what the L1 holds in transit and did not serve
    /// (what the cap bounds, less what it caches), and what comes in until a
    /// sweep evicts as much (see detail::Margin::unseen). Not while a test
    /// holds the decisions (see
    /// PauseController): what it sets by hand stays. The caller holds
    /// sweep_mu_.
    void followMarginLocked(std::chrono::steady_clock::time_point now) noexcept {
        const size_t max = max_memory_.load(std::memory_order_relaxed);
        if (max == 0 || pausedForTesting()) return;
        const uint64_t cached = cache_bytes_.load(std::memory_order_relaxed);
        const uint64_t capped = capped_bytes_.load(std::memory_order_relaxed);
        const double rate = comingRateLocked();
        const size_t target = sweepTarget();
        const std::chrono::nanoseconds unseen = detail::Margin::unseen(
            detail::decisionWait(cached, target, rate), sweep_seconds_, target, rate);
        const uint64_t need = detail::Margin::needed(capped > cached ? capped - cached : 0, rate, unseen);
        target_.store(detail::sweepTarget(max, config_.headroom, margin_.follow(need, now)),
                      std::memory_order_relaxed);
    }

    /// takeRoom() past the calling thread's share: the reserve, once per
    /// thread, then a refusal, which asks for a new share once per share.
    /// Out of line: the stores that find room pay for none of it.
    [[gnu::noinline]] bool refusedRoom(uint64_t bytes, detail::L1Ledger::Take took) noexcept {
        if (borrow(bytes)) return true;
        if (took == detail::L1Ledger::Take::ask) askForShare();
        return false;
    }

    /// Takes room for `bytes` from the share's reserve (see
    /// L1Ledger::readAndShare), once per thread: an equal part of the last
    /// share, or `bytes` if more, as long as the reserve holds them. For the
    /// thread whose id the share did not see: it had no share. A thread that
    /// used its own share up borrows once in its life, and asks from then on.
    /// A compare-and-swap on a line the stores never touch otherwise.
    bool borrow(uint64_t bytes) noexcept {
        if (borrowed_) return false;
        borrowed_ = true;
        const uint64_t wanted = std::max(bytes, reserve_.even.load(std::memory_order_relaxed));
        uint64_t left = reserve_.bytes.load(std::memory_order_relaxed);
        uint64_t part;
        do {
            if (left < bytes) return false;
            part = std::min(wanted, left);
        } while (!reserve_.bytes.compare_exchange_weak(left, left - part, std::memory_order_relaxed));
        detail::L1Ledger::extend(part);
        return detail::L1Ledger::take(bytes) == detail::L1Ledger::Take::taken;
    }

    /// Asks the maintenance thread for a new share of the room under the cap
    /// (see takeRoom): a thread whose share is used up, once per share. While
    /// the thread works, it shares the room out again at its next refresh;
    /// resting, it is woken, once per rest: the first thread to raise the
    /// flag wakes it, the others read it raised (test, then exchange). A
    /// refused store that finds it raised costs a relaxed load. A wake-up
    /// missed as the thread goes to rest waits for its next decision.
    void askForShare() noexcept {
        if (awake_.load(std::memory_order_relaxed)
            || awake_.exchange(true, std::memory_order_relaxed)) {
            return;
        }
        shares_asked_.fetch_add(1, std::memory_order_relaxed);
        try {
            wake();
        } catch (...) {
            // The lock failed: the thread decides at the end of its wait.
        }
    }

    /// Starts the maintenance thread, under maintenance_mu_, as the first tier
    /// enrolls. The epoch and parlay's pool of thread ids are built first, on
    /// this thread, while that tier is under construction: they outlive every
    /// enrolled tier, and so the thread, stopped as the first one goes. The
    /// room under the cap is shared out first, between the threads that
    /// already have an id: their stores take room before its first decision.
    void startMaintenance() {
        (void)epoch::internal::get_epoch();
        (void)parlay::num_thread_ids();
        if constexpr (enabled) (void)publish();
        maintenance_ = std::jthread([this](std::stop_token stop) { serveSweeps(stop); });
    }

    /// The forced pass: sweep_fn on every chunk. The caller holds sweep_mu_.
    size_t passLocked(size_t (*sweep_fn)(long chunk_id)) {
        size_t removed = 0;
        for (long chunk_id = 0; chunk_id < config_.chunk_count; ++chunk_id) {
            removed += sweep_fn(chunk_id);
        }
        // As a sweep ends: what the pass evicted is seen by isAboveTarget() at once.
        if constexpr (enabled) measureLocked(std::chrono::steady_clock::now());
        return removed;
    }

    /// The maintenance thread, until stopped: one decision after another
    /// (see decideLocked), each under the exclusion, which a forced pass
    /// waiting for it takes first; between two, the wait the decision asks
    /// for, which a pass asked for, configure(), a thread whose share of the
    /// room is used up (see askForShare), a table that wants to grow (see
    /// askForGrowth) or a stop request ends sooner. Each turn first frees a
    /// slice of what its sweeps retired; the wait is shorter while its lists
    /// hold some (see releaseAt). Each turn ends with a step of the tables'
    /// growth, and no wait while one is under way (see growLocked).
    void serveSweeps(const std::stop_token& stop) {
        runtime::detail::nameThisThread("relais-sweep");
        // Holds parlay's pool of thread ids until the thread ends.
        (void)parlay::my_thread_id();
        on_maintenance_thread_ = true;
        auto decide_at = std::chrono::steady_clock::now();
        while (!stop.stop_requested()) {
            yieldToPasses();
            auto now = std::chrono::steady_clock::now();
            const bool deciding = now >= decide_at;
            std::chrono::nanoseconds wait{};
            bool growing = false;
            {
                std::lock_guard exclusion(sweep_mu_);
                releaseOwnRetiredLocked();
                if (deciding) {
                    wait = decideLocked();
                    // Release: a thread that waits for this decision sees its
                    // effects (see awaitSweeps).
                    activity_mark_seen_.store(activity_mark_, std::memory_order_release);
                }
                growing = growLocked();
            }
            if (deciding) {
                decisions_.fetch_add(1, std::memory_order_release);
                decisions_.notify_all();
                if (wait <= std::chrono::nanoseconds::zero()) continue;
                now = std::chrono::steady_clock::now();
                decide_at = now + wait;
            }
            if (growing) continue;
            std::unique_lock lock(passes_mu_);
            // Lowered under the lock the wake-up takes: a thread that asks
            // for a share from now on wakes this wait (see askForShare).
            awake_.store(false, std::memory_order_relaxed);
            if (wake_.wait_until(lock, stop, releaseAt(now, decide_at),
                                 [this] { return wake_asked_ || !pass_queue_.empty(); })) {
                decide_at = now;  // at once
            }
            awake_.store(true, std::memory_order_relaxed);
            wake_asked_ = false;
        }
    }

    /// Frees what this thread retired into each repo's pools and no reader
    /// can still see (each repo's release_fn): what its sweeps retired, which
    /// no request frees. A slice of kReleaseSlice at most, kReleaseBatch
    /// blocks per pool between two looks at the clock; the rest at the next
    /// slice (see releaseAt). The maintenance thread, under sweep_mu_: a test
    /// frees every thread's lists under it.
    void releaseOwnRetiredLocked() {
        const auto until = std::chrono::steady_clock::now() + kReleaseSlice;
        epoch::retired_left left{};
        std::lock_guard lock(releases_mu_);
        for (const auto& release : releases_) {
            if (std::chrono::steady_clock::now() >= until) {
                left.ready = true;  // not looked at: maybe some
                break;
            }
            epoch::retired_left repo{};
            do {
                repo = release.fn(release.self, kReleaseBatch);
            } while (repo.ready && std::chrono::steady_clock::now() < until);
            left.ready = left.ready || repo.ready;
            left.waiting = left.waiting || repo.waiting;
        }
        own_left_ = left;
    }

    /// One step of the tables' growth (see enrollTable), under sweep_mu_,
    /// kGrowthSlice at most: for each table, the larger version it wants,
    /// made if the current versions of all the tables, with it in place of
    /// the table's own, stay within the budget's share (see
    /// kTablesBudgetDivisor); then the blocks no write copies into it.
    /// Returns whether work is left. A version left wanting by the share is
    /// looked at again at each turn: made once it fits (a budget raised).
    bool growLocked() {
        std::lock_guard lock(tables_mu_);
        if (tables_.empty()) return false;
        const auto until = std::chrono::steady_clock::now() + kGrowthSlice;
        const size_t cap = maxMemory() / kTablesBudgetDivisor;
        size_t current = 0;
        if (cap > 0) {
            for (const auto& t : tables_) current += t.bytes(t.table);
        }
        bool more = false;
        for (const auto& t : tables_) {
            bool may_create = false;
            if (const size_t wanted = t.wanted(t.table); wanted > 0) {
                const size_t own = t.bytes(t.table);
                may_create = cap == 0 || current - own + wanted <= cap;
                if (may_create && cap > 0) current = current - own + wanted;
            }
            try {
                more = t.grow(t.table, may_create, until) || more;
            } catch (...) {
                logSweepFailure("a table's growth");
            }
            if (std::chrono::steady_clock::now() >= until) return true;
        }
        return more;
    }

    /// When the maintenance thread frees its lists again, at its next
    /// decision at the latest: at once while blocks are ready, after the next
    /// advance of the epoch while others wait for one.
    std::chrono::steady_clock::time_point releaseAt(std::chrono::steady_clock::time_point now,
                                                    std::chrono::steady_clock::time_point decide_at) const noexcept {
        if (own_left_.ready) return now;
        if (own_left_.waiting) return std::min(decide_at, now + detail::EpochAdvancer::kInterval);
        return decide_at;
    }

    /// betweenMorsels() on the maintenance thread, within a sweep: under
    /// sweep_mu_.
    void betweenMorselsLocked() {
        releaseOwnRetiredLocked();
        (void)growLocked();
        if constexpr (enabled) {
            const auto now = std::chrono::steady_clock::now();
            if (now - published_at_ >= kRepublishInterval) {
                published_at_ = now;
                (void)publish();
            }
        }
    }

    /// One decision, under sweep_mu_:
    ///   1. a pass asked for (see requestPass), which goes first;
    ///   2. the bytes the L1 caches read again, and the room under the cap
    ///      shared out (see measureLocked);
    ///   3. the budget's pressure: above the sweeps' target, a sweep, and the
    ///      next decision at once, until the L1 is back under it; after a cycle of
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
            if (cached <= sweepTarget() || cached > pressure_resume_above_) pressure_stalled_ = false;
        }
        if (pressureDue()) {
            if (pressure_sweeps_ == 0) {
                pressure_overshoot_ = cache_bytes_.load(std::memory_order_relaxed) - sweepTarget();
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
            cache_bytes_.load(std::memory_order_relaxed), sweepTarget(), comingRateLocked());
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
            return !pressure_stalled_ && !pausedForTesting() && isAboveTarget();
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
        demand_ = {};
        margin_ = {};
        target_.store(detail::sweepTarget(max_memory_.load(std::memory_order_relaxed),
                                          config_.headroom), std::memory_order_relaxed);
        if constexpr (enabled) {
            {
                std::lock_guard one_at_a_time(share_mu_);
                asked_unmeasured_ = 0;
            }
            measureLocked(std::chrono::steady_clock::now());
        }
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
        // Registry and max_memory_ intentionally NOT cleared; the margin starts
        // over, from the headroom.
    }

    GDSFConfig config_{};
    uint32_t linear_below_ = detail::Decay::linearBelow(GDSFConfig{}.decay_rate);
    // The cap, and the sweeps' target (see sweepTarget). Written by configure()
    // alone; read on the stores' path.
    std::atomic<size_t> max_memory_;
    std::atomic<size_t> target_;
    // Set as the first budget is: warnOfUndercount has run.
    std::atomic<bool> undercount_warned_{false};
    // Set as the first L1 is built: warnOfUnpairedBudget has run.
    std::atomic<bool> unpaired_warned_{false};

    // Repo registry (reader-writer lock: enroll=write, threshold/sweep=read)
    mutable std::shared_mutex registry_mutex_;
    std::vector<detail::RepoRegistryEntry> registry_;

    // The tables whose growth the maintenance thread makes (see growLocked).
    std::mutex tables_mu_;
    std::vector<detail::TableRegistryEntry> tables_;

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
    // in, the one at which the stores ask for room under the cap, the margin
    // that follows them (see followMarginLocked), and the time a sweep takes
    // (EMA, kCycleAlpha), in seconds.
    uint64_t sweep_evicted_ = 0;          // by the sweep under way
    uint64_t evicted_since_measure_ = 0;  // since the last measure
    detail::InflowMeter inflow_{};
    detail::InflowMeter demand_{};
    detail::Margin margin_{};
    double sweep_seconds_ = 0.0;

    // The bytes the L1 caches, those it holds in transit, those it holds,
    // and those the cap bounds, as the last refresh read them from the ledger
    // (see refreshCacheBytes). isAboveTarget() compares what it caches to the
    // sweeps' target.
    std::atomic<uint64_t> cache_bytes_{0};
    std::atomic<uint64_t> transit_bytes_{0};
    std::atomic<uint64_t> held_bytes_{0};
    std::atomic<uint64_t> capped_bytes_{0};
    // As the last refresh under sweep_mu_ read them (see betweenMorsels).
    std::chrono::steady_clock::time_point published_at_{};
    // One share of the room under the cap at a time (see publish), and what
    // the stores asked for since the last measure, under it.
    std::mutex share_mu_;
    uint64_t asked_unmeasured_ = 0;

    // Raised while the maintenance thread works, lowered as it rests: a
    // thread whose share is used up wakes it only when it finds it lowered
    // (see askForShare). Alone on its line: every refused store reads it.
    alignas(64) std::atomic<bool> awake_{true};
    // The wake-ups asked so (test-only reading).
    std::atomic<uint32_t> shares_asked_{0};
    // What the last share set aside for the threads it did not see, and the
    // equal part a borrow takes (see borrow).
    struct alignas(64) Reserve {
        std::atomic<uint64_t> bytes{0};
        std::atomic<uint64_t> even{0};
    } reserve_;
    // Set as the thread borrows from the reserve, or fails to.
    static inline thread_local bool borrowed_ = false;

    // What the maintenance thread's lists held after its last slice (see
    // releaseOwnRetiredLocked): read and written by that thread alone.
    epoch::retired_left own_left_{};
    // The release_fn of every repo enrolled with one, and the cache it is
    // called on (see releaseOwnRetiredLocked): apart from the registry, whose
    // lock a sweep holds as it scans.
    struct Release {
        epoch::retired_left (*fn)(void* self, size_t n);
        void* self;
    };
    std::mutex releases_mu_;
    std::vector<Release> releases_;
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

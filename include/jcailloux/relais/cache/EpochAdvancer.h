#ifndef JCX_RELAIS_CACHE_EPOCH_ADVANCER_H
#define JCX_RELAIS_CACHE_EPOCH_ADVANCER_H

#include <atomic>
#include <chrono>
#include <cstdint>

#include <utils/epoch.h>

#include "jcailloux/relais/runtime/RuntimeThread.h"

namespace relais_test { struct TestInternals; }

namespace jcailloux::relais::cache::detail {

// =========================================================================
// EpochAdvancer — the epoch's advances, for every thread, on relais-clock
// =========================================================================
//
// A block an L1 retires (a value a request replaced, evicted or served
// uncached; what a sweep evicted) is freed once no reader can still see it:
// two advances of the epoch after its retire, by the thread that retired it,
// a block or two at each of its next retires. The advances run on
// relais-clock (runtime::detail::RuntimeThread), never on a thread that
// serves requests: at most one per kInterval, and only while blocks retired
// wait for one: blocks counted while the epoch is e are free once it reaches
// e + 2. Each is a full scan of the threads and the tickets, with one
// membarrier (Linux) at most per epoch. Nothing retired for kRest: the thread
// rests until the next retire wakes it, or kRest at most.
//
// The signal is the sum of the threads' counts of retires, each on the
// thread's own line: a retire writes nothing shared. While the advancer is
// attached, a thread that retires steps the epoch on its own only after it
// retired many blocks without seeing it move (the epoch's fallback): an
// advancer held up does not hold the release up for long.

class EpochAdvancer {
public:
    /// At most one advance per interval.
    static constexpr std::chrono::milliseconds kInterval{1};
    /// Nothing retired for this long: the thread rests, as long at most.
    static constexpr std::chrono::milliseconds kRest{100};

    /// Starts the advances, once per process: relais-clock is the epoch's
    /// advancer from then on (see epoch_s::attach_advancer), until the end of
    /// the program, before the epoch goes. Called by every L1 as it is built.
    static void ensureStarted() {
        static const Started started;
    }

    /// How long a reader has held the epoch back: since the first advance
    /// that a reader still in the previous epoch failed, zero once one
    /// succeeds. Meanwhile nothing retired is freed: what the L1 evicts stays
    /// in transit, and what writes replace stays counted as cached, for as
    /// long as the reader keeps its view.
    static std::chrono::nanoseconds epochHeldFor() noexcept {
        const int64_t since = held_since_.load(std::memory_order_relaxed);
        if (since == 0) return std::chrono::nanoseconds::zero();
        return std::chrono::steady_clock::now().time_since_epoch()
             - std::chrono::nanoseconds{since};
    }

private:
    /// Built once, after the epoch and parlay's pool of thread ids, which it
    /// builds first: it ends before them (statics end in reverse order), and
    /// the task with it.
    struct Started {
        Started() {
            auto& ep = epoch::internal::get_epoch();
            (void)parlay::num_thread_ids();
            runtime::detail::RuntimeThread::ensureStarted();
            ep.attach_advancer(&runtime::detail::RuntimeThread::wake);
            runtime::detail::RuntimeThread::setTask(&run);
        }
        ~Started() {
            runtime::detail::RuntimeThread::clearTask();
            auto& ep = epoch::internal::get_epoch();
            ep.rest(false);
            ep.detach_advancer();
        }
        Started(const Started&) = delete;
        Started& operator=(const Started&) = delete;
    };

    /// The task, on relais-clock: an advance while blocks retired wait for
    /// one; the next run in kInterval, or kRest once at rest. An advance that
    /// a reader holds back starts the time epochHeldFor() reads, and is tried
    /// again at the next run.
    static std::chrono::nanoseconds run(std::chrono::steady_clock::time_point now) noexcept {
        if (pausedForTesting()) return kInterval;
        auto& ep = epoch::internal::get_epoch();
        // Read before the advance: what it counts was retired before.
        const uint64_t retired = ep.retires();
        if (retired != retires_seen_) {
            retires_seen_ = retired;
            retired_at_ = now;
            // Read after the counts: what they count was retired in this
            // epoch or an earlier one.
            free_at_ = ep.get_current() + 2;
            ep.rest(false);  // up, if a retire missed the rest
        }
        if (ep.get_current() < free_at_) {
            if (ep.update_epoch()) {
                held_since_.store(0, std::memory_order_relaxed);
            } else if (held_since_.load(std::memory_order_relaxed) == 0) {
                held_since_.store(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count(),
                    std::memory_order_relaxed);
            }
            return kInterval;
        }
        // Nothing waits, whoever advanced the epoch: no reader holds it back.
        if (held_since_.load(std::memory_order_relaxed) != 0) held_since_.store(0, std::memory_order_relaxed);
        if (now - retired_at_ < kRest) return kInterval;
        // At rest: the next retire wakes the thread. One that came as the
        // flag went up is seen here, or at the end of the rest.
        ep.rest(true);
        if (ep.retires() != retired) {
            ep.rest(false);
            return kInterval;
        }
        return kRest;
    }

#ifdef RELAIS_BUILDING_TESTS
    // While set, relais-clock stays the epoch's advancer and does not advance
    // it: as an advancer that runs late (see TestInternals::PauseAdvancer).
    static inline std::atomic<bool> paused_for_testing_{false};
    static bool pausedForTesting() noexcept {
        return paused_for_testing_.load(std::memory_order_relaxed);
    }
    friend struct ::relais_test::TestInternals;
#else
    static constexpr bool pausedForTesting() noexcept { return false; }
#endif

    // Read and written by relais-clock alone, in run(): the process's retires
    // as the last run read them, the time of the last run that saw them
    // move, and the epoch from which no reader can see what they count.
    static inline uint64_t retires_seen_ = 0;
    static inline std::chrono::steady_clock::time_point retired_at_{};
    static inline long free_at_ = 0;
    // Since when a reader holds the epoch back, in nanoseconds of
    // steady_clock; 0 while it advances (see epochHeldFor).
    static inline std::atomic<int64_t> held_since_{0};
};

}  // namespace jcailloux::relais::cache::detail

#endif  // JCX_RELAIS_CACHE_EPOCH_ADVANCER_H

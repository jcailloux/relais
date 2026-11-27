#ifndef JCX_RELAIS_RUNTIME_THREAD_H
#define JCX_RELAIS_RUNTIME_THREAD_H

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <stop_token>
#include <thread>

#if defined(__linux__)
#include <pthread.h>
#endif

#include "jcailloux/relais/runtime/CachedClock.h"

namespace relais_test { struct TestInternals; }

namespace jcailloux::relais::runtime::detail {

/// Names the calling thread (15 characters at most), where the system lets a
/// thread be named. A thread relais starts carries its own name, not the one
/// of the thread that started it (an application's event loop).
inline void nameThisThread(const char* name) noexcept {
#if defined(__linux__)
    (void)::pthread_setname_np(::pthread_self(), name);
#else
    (void)name;
#endif
}

/// RuntimeThread — relais's background thread for light periodic work,
/// `relais-clock`.
///
/// It refreshes the cached clock about every 100 ms, and runs the task it is
/// given (see setTask) at the pace the task asks for: each run returns the
/// time until the next one. wake() ends its wait at once. It never asks the
/// allocator anything.
struct RuntimeThread {
    /// The clock's refresh interval in microseconds (constexpr, usable for
    /// normalization).
    static constexpr float kIntervalUs =
        static_cast<float>(std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::milliseconds{100}).count());

    /// A task run on the thread: given the time of its run, it returns the
    /// time until the next one (100 ms at most are kept).
    using Task = std::chrono::nanoseconds (*)(std::chrono::steady_clock::time_point now) noexcept;

    /// Ensure the background thread is running (idempotent via call_once).
    static void ensureStarted() {
        std::call_once(start_flag_, [] {
            thread_ = std::jthread{[](std::stop_token stop) { serve(stop); }};
        });
    }

    /// Runs `task` on the thread from now on, at once first. One task at
    /// most: it replaces the one set before.
    static void setTask(Task task) noexcept {
        {
            std::lock_guard lock(mu_);
            task_ = task;
            woken_ = true;
        }
        cv_.notify_one();
    }

    /// Once it returns, the task runs no more: for its owner, before what the
    /// task reads is destroyed. Waits for the run in progress.
    static void clearTask() noexcept {
        std::lock_guard lock(mu_);
        task_ = nullptr;
    }

    /// Ends the thread's wait: the task runs at once. From any thread; waits
    /// for the run in progress, if any.
    static void wake() noexcept {
        {
            std::lock_guard lock(mu_);
            woken_ = true;
        }
        cv_.notify_one();
    }

private:
    using Clock = std::chrono::steady_clock;
    static constexpr auto kInterval = std::chrono::milliseconds{100};

    /// The thread, until stopped. The task runs under mu_: clearTask() waits
    /// for it, and a wake() asked meanwhile is seen as the run ends.
    static void serve(const std::stop_token& stop) {
        nameThisThread("relais-clock");
        // A stop request ends the wait at once.
        std::stop_callback on_stop(stop, [] { wake(); });
        std::unique_lock lock(mu_);
        auto clock_at = Clock::now();
        CachedClock::tick();
        while (!stop.stop_requested()) {
            const auto now = Clock::now();
            if (now - clock_at >= kInterval) {
                CachedClock::tick();
                clock_at = now;
            }
            auto next = clock_at + kInterval;
            if (task_ != nullptr) {
                next = std::min(next, now + std::min<std::chrono::nanoseconds>(task_(now), kInterval));
            }
            cv_.wait_until(lock, next, [&stop] { return woken_ || stop.stop_requested(); });
            woken_ = false;
        }
    }

    // Built before the thread, they are destroyed after it ends.
    static inline std::mutex mu_;
    static inline std::condition_variable cv_;
    static inline Task task_ = nullptr;  // under mu_
    static inline bool woken_ = false;   // under mu_

    static inline std::jthread thread_;
    static inline std::once_flag start_flag_;

#ifdef RELAIS_BUILDING_TESTS
    friend struct ::relais_test::TestInternals;
#endif
};

}  // namespace jcailloux::relais::runtime::detail

#endif  // JCX_RELAIS_RUNTIME_THREAD_H

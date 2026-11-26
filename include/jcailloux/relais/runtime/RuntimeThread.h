#ifndef JCX_RELAIS_RUNTIME_THREAD_H
#define JCX_RELAIS_RUNTIME_THREAD_H

#include <chrono>
#include <mutex>
#include <thread>

#if defined(__linux__)
#include <pthread.h>
#endif

#include "jcailloux/relais/runtime/CachedClock.h"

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

/// RuntimeThread — single background thread for periodic runtime tasks.
///
/// One jthread ticks every 100ms: it refreshes the cached clock. It never asks
/// the allocator anything. New tasks: add a call in the loop body.
struct RuntimeThread {
    /// Tick interval in microseconds (constexpr, usable for normalization).
    static constexpr float kIntervalUs =
        static_cast<float>(std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::milliseconds{100}).count());

    /// Ensure the background thread is running (idempotent via call_once).
    static void ensureStarted() {
        std::call_once(start_flag_, [] {
            thread_ = std::jthread{[](std::stop_token st) {
                nameThisThread("relais-clock");
                while (!st.stop_requested()) {
                    CachedClock::tick();
                    std::this_thread::sleep_for(kInterval);
                }
            }};
        });
    }

private:
    static constexpr auto kInterval = std::chrono::milliseconds{100};

    static inline std::jthread thread_;
    static inline std::once_flag start_flag_;
};

}  // namespace jcailloux::relais::runtime::detail

#endif  // JCX_RELAIS_RUNTIME_THREAD_H
#pragma once

/**
 * BenchEngine.h
 *
 * Reusable micro-benchmark engine for relais performance tests.
 * Provides sample-based and duration-based benchmarking with formatted output.
 *
 * Environment variables:
 *   BENCH_SAMPLES=N     — samples per latency benchmark (default: 500)
 *   BENCH_DURATION_S=N  — seconds per duration benchmark (default: 10)
 *   BENCH_PIN_CPU=N     — pin main thread to core N (default: no pinning)
 *   BENCH_CSV=path      — also append one `case;variant;metric;value` line per
 *                         result, values unrounded (default: no file)
 *
 * A multi-threaded measurement pins its i-th worker thread to the i-th CPU
 * the process may run on, round robin: under `taskset -c 0,2,4,6,8,10`, six
 * workers run on CPUs 0, 2, 4, 6, 8 and 10, a seventh on CPU 0 again.
 *
 * Next to time, each measurement reports the work it did per operation (see
 * IoCounter.h): pg_op, pg_prepare_op, heap_op. Unlike time, these do
 * not depend on the load of the machine.
 */

#include "jcailloux/relais/io/Task.h"
#include "jcailloux/relais/cache/GDSFPolicy.h"

#include "IoCounter.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <latch>
#include <numeric>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <sched.h>

#include <catch2/interfaces/catch_interfaces_capture.hpp>

namespace relais_bench {

namespace io = jcailloux::relais::io;

// =============================================================================
// Benchmark environment setup (runs before main via static init)
// =============================================================================
//
// BENCH_PIN_CPU=N  — pin main thread to core N (default: no pinning)
//                    Use for single-thread latency tests: BENCH_PIN_CPU=2 ./bench "[l1]"
//                    Omit for multi-threaded throughput tests.
//
// Automatically checks CPU governor and warns if not "performance".
//

/// The CPUs the process may run on (taskset, cpuset), read once at start,
/// before BENCH_PIN_CPU narrows the main thread's.
inline const std::vector<int>& processCpus() {
    static const std::vector<int> cpus = [] {
        std::vector<int> v;
        cpu_set_t set;
        CPU_ZERO(&set);
        if (sched_getaffinity(0, sizeof(set), &set) == 0)
            for (int c = 0; c < CPU_SETSIZE; ++c)
                if (CPU_ISSET(c, &set)) v.push_back(c);
        if (v.empty()) v.push_back(0);
        return v;
    }();
    return cpus;
}

/// Pins the calling thread, the i-th worker of a measurement, to the i-th of
/// processCpus(), round robin.
inline void pinWorker(int i) {
    const auto& cpus = processCpus();
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpus[static_cast<size_t>(i) % cpus.size()], &mask);
    sched_setaffinity(0, sizeof(mask), &mask);
}

static const bool bench_env_ready = [] {
    (void)processCpus();

    // 1. Optional CPU pinning
    if (auto* env = std::getenv("BENCH_PIN_CPU")) {
        int core = std::atoi(env);
        cpu_set_t mask;
        CPU_ZERO(&mask);
        CPU_SET(core, &mask);
        if (sched_setaffinity(0, sizeof(mask), &mask) == 0) {
            std::fprintf(stderr, "  [bench] pinned to CPU %d\n", core);
        } else {
            std::fprintf(stderr, "  [bench] WARNING: failed to pin to CPU %d\n", core);
        }
    }

    // 2. Check CPU governor
    int cpu = 0;
    if (auto* env = std::getenv("BENCH_PIN_CPU")) cpu = std::atoi(env);
    std::string path = "/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/cpufreq/scaling_governor";
    if (std::ifstream gov(path); gov.is_open()) {
        std::string g;
        std::getline(gov, g);
        if (g == "performance") {
            std::fprintf(stderr, "  [bench] CPU governor: performance\n");
        } else {
            std::fprintf(stderr,
                "  [bench] WARNING: CPU governor is '%s', not 'performance'\n"
                "          Run: sudo cpupower frequency-set -g performance\n", g.c_str());
        }
    }

    // 3. Check turbo boost (Intel + AMD)
    for (auto* turbo_path : {
        "/sys/devices/system/cpu/intel_pstate/no_turbo",
        "/sys/devices/system/cpu/cpufreq/boost"
    }) {
        if (std::ifstream f(turbo_path); f.is_open()) {
            int val = 0;
            f >> val;
            // Intel: no_turbo=0 means turbo ON. AMD: boost=1 means turbo ON.
            bool turbo_on = (std::string(turbo_path).find("no_turbo") != std::string::npos)
                            ? (val == 0) : (val == 1);
            if (turbo_on) {
                std::fprintf(stderr,
                    "  [bench] WARNING: turbo boost is ON (frequency varies with temperature)\n"
                    "          Disable: echo 1 | sudo tee /sys/devices/system/cpu/intel_pstate/no_turbo\n"
                    "              or: echo 0 | sudo tee /sys/devices/system/cpu/cpufreq/boost\n");
            } else {
                std::fprintf(stderr, "  [bench] turbo boost: disabled\n");
            }
            break;
        }
    }

    return true;
}();

template<typename T>
inline void doNotOptimize(const T& val) {
    asm volatile("" : : "r,m"(val) : "memory");
}

// =============================================================================
// Machine-readable output
// =============================================================================
//
// BENCH_CSV=path appends `case;variant;metric;value` lines: `case` is the
// running Catch2 test case, `variant` names the row within it (table title and
// row label), `value` is the unrounded double. The human-readable output is
// unchanged. Metrics: ops_s, median_us, p99_us, min_us, max_us, avg_us, and
// where a bench reports them, allocs_op and hit_pct.

inline std::FILE* csvFile() {
    static std::FILE* f = [] () -> std::FILE* {
        auto* path = std::getenv("BENCH_CSV");
        return (path && *path) ? std::fopen(path, "a") : nullptr;
    }();
    return f;
}

inline std::string csvField(std::string s) {
    for (auto& c : s)
        if (c == ';' || c == '\n') c = ',';
    const auto first = s.find_first_not_of(' ');
    if (first == std::string::npos) return {};
    return s.substr(first, s.find_last_not_of(' ') - first + 1);
}

inline void csv(const std::string& variant, const char* metric, double value) {
    auto* f = csvFile();
    if (!f) return;
    std::fprintf(f, "%s;%s;%s;%.17g\n",
                 csvField(Catch::getResultCapture().getCurrentTestName()).c_str(),
                 csvField(variant).c_str(), metric, value);
    std::fflush(f);
}

/// Work per operation of a measurement (see IoCounter.h).
inline void csvWork(const std::string& variant, const io_count::PerOp& w) {
    if (!w.valid) return;
    csv(variant, "pg_op", w.pg_exec);
    csv(variant, "pg_prepare_op", w.pg_prepare);
    if (io_count::heap_source) csv(variant, "heap_op", w.heap);
}

// =============================================================================
// Micro-benchmark engine
// =============================================================================

inline constexpr int WARMUP = 50;

inline int benchSamples() {
    static int n = [] {
        if (auto* env = std::getenv("BENCH_SAMPLES"))
            if (int v = std::atoi(env); v > 0) return v;
        return 500;
    }();
    return n;
}

using Clock = std::chrono::steady_clock;

struct BenchResult {
    std::string name;
    double median_us;
    double p99_us;
    double mean_us;
    double min_us;
    double max_us;
    io_count::PerOp work{};
};

inline BenchResult computeStats(const std::string& name, std::vector<double>& times) {
    std::sort(times.begin(), times.end());
    auto n = static_cast<int>(times.size());
    double median = times[n / 2];
    double p99 = times[static_cast<int>(n * 0.99)];
    double mean = std::accumulate(times.begin(), times.end(), 0.0) / n;
    return {name, median, p99, mean, times.front(), times.back()};
}

template<typename Fn>
inline BenchResult bench(const std::string& name, Fn&& fn) {
    for (int i = 0; i < WARMUP; ++i) fn();

    const int samples = benchSamples();
    std::vector<double> times(samples);
    const auto before = io_count::snapshot();
    for (int i = 0; i < samples; ++i) {
        auto t0 = Clock::now();
        fn();
        times[i] = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
    }
    const auto after = io_count::snapshot();

    auto r = computeStats(name, times);
    r.work = io_count::perOp(before, after, samples);
    return r;
}

template<typename SetupFn, typename Fn>
inline BenchResult benchWithSetup(
        const std::string& name, SetupFn&& setup, Fn&& fn) {
    for (int i = 0; i < WARMUP; ++i) { setup(); fn(); }

    const int samples = benchSamples();
    std::vector<double> times(samples);
    // Counted around fn only: setup's work is not the operation's.
    io_count::Counts spent;
    for (int i = 0; i < samples; ++i) {
        setup();
        const auto c0 = io_count::snapshot();
        auto t0 = Clock::now();
        fn();
        times[i] = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
        const auto c1 = io_count::snapshot();
        spent.pg_exec += c1.pg_exec - c0.pg_exec;
        spent.pg_prepare += c1.pg_prepare - c0.pg_prepare;
        spent.heap += c1.heap - c0.heap;
    }

    auto r = computeStats(name, times);
    r.work = io_count::perOp({}, spent, samples);
    return r;
}

// Coroutine variants — used by I/O layer benchmarks (bench_io_pg)
// where the overhead (~40ns) is negligible vs μs-scale I/O round-trips.

template<typename Fn>
inline io::Task<BenchResult> benchAsync(const std::string& name, Fn&& fn) {
    for (int i = 0; i < WARMUP; ++i) co_await fn();

    const int samples = benchSamples();
    std::vector<double> times(samples);
    const auto before = io_count::snapshot();
    for (int i = 0; i < samples; ++i) {
        auto t0 = Clock::now();
        co_await fn();
        times[i] = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
    }
    const auto after = io_count::snapshot();

    auto r = computeStats(name, times);
    r.work = io_count::perOp(before, after, samples);
    co_return r;
}


// =============================================================================
// Formatting utilities
// =============================================================================

inline std::string fmtDuration(double us) {
    std::ostringstream out;
    out << std::fixed;
    if (us < 1.0)            out << std::setprecision(0) << us * 1000 << " ns";
    else if (us < 1'000)     out << std::setprecision(1) << us << " us";
    else if (us < 1'000'000) out << std::setprecision(2) << us / 1'000 << " ms";
    else                     out << std::setprecision(2) << us / 1'000'000 << " s";
    return out.str();
}

inline std::string fmtOps(double ops) {
    std::ostringstream out;
    out << std::fixed;
    if (ops >= 1'000'000)  out << std::setprecision(1) << ops / 1'000'000 << "M ops/s";
    else if (ops >= 1'000) out << std::setprecision(1) << ops / 1'000 << "K ops/s";
    else                   out << std::setprecision(0) << ops << " ops/s";
    return out.str();
}

inline std::string formatTable(const std::string& title,
                               const std::vector<BenchResult>& results) {
    size_t max_name = 0;
    for (const auto& r : results)
        max_name = std::max(max_name, r.name.size());
    max_name += 2;

    std::ostringstream out;
    auto w = static_cast<int>(max_name + 55);
    auto bar = std::string(w, '-');

    auto samples = benchSamples();
    out << "\n  " << bar << "\n"
        << "  " << title;
    auto pad = w - static_cast<int>(title.size())
                 - static_cast<int>(std::to_string(samples).size()) - 11;
    if (pad > 0) out << std::string(pad, ' ');
    out << "(" << samples << " samples)\n"
        << "  " << bar << "\n"
        << "  " << std::left << std::setw(static_cast<int>(max_name + 1)) << ""
        << std::right
        << std::setw(10) << "median"
        << std::setw(10) << "min"
        << std::setw(12) << "p99"
        << std::setw(10) << "max" << "\n"
        << "  " << bar << "\n";

    for (const auto& r : results) {
        const auto variant = title + " | " + r.name;
        csv(variant, "median_us", r.median_us);
        csv(variant, "p99_us", r.p99_us);
        csv(variant, "min_us", r.min_us);
        csv(variant, "max_us", r.max_us);
        csvWork(variant, r.work);
        out << "   " << std::left << std::setw(static_cast<int>(max_name)) << r.name
            << std::right
            << std::setw(10) << fmtDuration(r.median_us)
            << std::setw(10) << fmtDuration(r.min_us)
            << std::setw(12) << fmtDuration(r.p99_us)
            << std::setw(10) << fmtDuration(r.max_us)
            << "\n";
    }

    out << "  " << bar;
    return out.str();
}

/// Work per operation of the last measureParallel, read by formatThroughput
/// (measureParallel returns the elapsed time only).
inline io_count::PerOp last_parallel_work{};

template<typename Fn>
inline auto measureParallel(int num_threads, int ops_per_thread, Fn&& fn) {
    std::latch ready{num_threads};
    std::latch go{1};
    std::vector<std::jthread> threads;
    threads.reserve(num_threads);

    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i]() {
            pinWorker(i);

            ready.count_down();
            go.wait();
            fn(i, ops_per_thread);
        });
    }

    ready.wait();
    const auto before = io_count::snapshot();
    auto t0 = Clock::now();
    go.count_down();
    for (auto& t : threads) t.join();
    auto elapsed = Clock::now() - t0;
    last_parallel_work = io_count::perOp(
        before, io_count::snapshot(),
        static_cast<double>(num_threads) * ops_per_thread);
    return elapsed;
}

inline std::string formatThroughput(
        const std::string& label, int threads, int ops_per_thread,
        std::chrono::steady_clock::duration elapsed) {
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
    auto total_ops = threads * ops_per_thread;
    auto ops_per_sec = (us > 0) ? total_ops * 1'000'000.0 / us : 0.0;
    auto avg_us = (total_ops > 0) ? static_cast<double>(us) / total_ops : 0.0;
    csv(label, "ops_s", ops_per_sec);
    csv(label, "avg_us", avg_us);
    csvWork(label, std::exchange(last_parallel_work, {}));

    auto bar = std::string(50, '-');
    std::ostringstream out;
    out << "\n"
        << "  " << bar << "\n"
        << "  " << label << "\n"
        << "  " << bar << "\n"
        << "  threads:      " << threads << "\n"
        << "  ops/thread:   " << ops_per_thread << "\n"
        << "  total ops:    " << total_ops << "\n"
        << "  wall time:    " << fmtDuration(static_cast<double>(us)) << "\n"
        << "  throughput:   " << fmtOps(ops_per_sec) << "\n"
        << "  avg latency:  " << fmtDuration(avg_us) << "\n"
        << "  " << bar;
    return out.str();
}

struct DurationResult {
    Clock::duration elapsed;
    int64_t total_ops;
    io_count::PerOp work{};
};

inline int benchDurationSeconds() {
    static int n = [] {
        if (auto* env = std::getenv("BENCH_DURATION_S"))
            if (int v = std::atoi(env); v > 0) return v;
        return 5;
    }();
    return n;
}

template<typename Fn>
inline DurationResult measureDuration(int num_threads, Fn&& fn) {
    std::latch ready{num_threads};
    std::latch go{1};
    std::atomic<bool> running{true};
    std::vector<std::atomic<int64_t>> ops_counts(num_threads);
    std::vector<std::jthread> threads;
    threads.reserve(num_threads);

    for (int i = 0; i < num_threads; ++i) {
        ops_counts[i].store(0);
        threads.emplace_back([&, i]() {
            pinWorker(i);

            ready.count_down();
            go.wait();
            ops_counts[i].store(fn(i, running), std::memory_order_relaxed);
        });
    }

    ready.wait();
    const auto before = io_count::snapshot();
    auto t0 = Clock::now();
    go.count_down();
    std::this_thread::sleep_for(std::chrono::seconds(benchDurationSeconds()));
    running.store(false, std::memory_order_relaxed);
    for (auto& t : threads) t.join();
    auto elapsed = Clock::now() - t0;
    const auto after = io_count::snapshot();

    int64_t total = 0;
    for (auto& c : ops_counts) total += c.load(std::memory_order_relaxed);
    return {elapsed, total, io_count::perOp(before, after, static_cast<double>(total))};
}

inline std::string formatDurationThroughput(
        const std::string& label, int threads,
        const DurationResult& result) {
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(result.elapsed).count();
    auto ops_per_sec = (us > 0) ? result.total_ops * 1'000'000.0 / us : 0.0;
    // Per-thread avg latency: wall_time / ops_per_thread
    auto ops_per_thread = result.total_ops / std::max(threads, 1);
    auto avg_us = (ops_per_thread > 0) ? static_cast<double>(us) / ops_per_thread : 0.0;
    csv(label, "ops_s", ops_per_sec);
    csv(label, "avg_us", avg_us);
    csvWork(label, result.work);

    auto bar = std::string(50, '-');
    std::ostringstream out;
    out << "\n"
        << "  " << bar << "\n"
        << "  " << label << "\n"
        << "  " << bar << "\n"
        << "  threads:      " << threads << "\n"
        << "  duration:     " << std::fixed << std::setprecision(2)
                              << static_cast<double>(us) / 1'000'000 << " s\n"
        << "  total ops:    " << result.total_ops << "\n"
        << "  throughput:   " << fmtOps(ops_per_sec) << "\n"
        << "  avg latency:  " << fmtDuration(avg_us) << "\n"
        << "  " << bar;
    return out.str();
}

inline std::string formatMixedThroughput(
        const std::string& label, int threads,
        const DurationResult& result,
        int64_t total_reads, int64_t total_writes,
        double read_only_ops_per_sec = 0.0) {
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(result.elapsed).count();
    auto read_ops_s = (us > 0) ? total_reads * 1'000'000.0 / us : 0.0;
    auto write_ops_s = (us > 0) ? total_writes * 1'000'000.0 / us : 0.0;
    auto total_ops_s = (us > 0) ? result.total_ops * 1'000'000.0 / us : 0.0;

    // Per-thread avg operation time (blended reads + writes)
    auto ops_per_thread = result.total_ops / std::max(threads, 1);
    auto avg_op_us = (ops_per_thread > 0) ? static_cast<double>(us) / ops_per_thread : 0.0;
    csv(label + " | read", "ops_s", read_ops_s);
    csv(label + " | write", "ops_s", write_ops_s);
    csv(label, "ops_s", total_ops_s);
    csv(label, "avg_us", avg_op_us);
    csvWork(label, result.work);

    // Estimate per-write cost: if read cost = avg_op from read-only benchmark,
    // then 0.75 * read_cost + 0.25 * write_cost = avg_op
    // => write_cost = (avg_op - 0.75 * read_cost) / 0.25
    double read_ratio = (result.total_ops > 0)
        ? static_cast<double>(total_reads) / result.total_ops : 0.75;
    double write_ratio = 1.0 - read_ratio;

    auto bar = std::string(50, '-');
    std::ostringstream out;
    out << "\n"
        << "  " << bar << "\n"
        << "  " << label << "\n"
        << "  " << bar << "\n"
        << "  threads:         " << threads << "\n"
        << "  duration:        " << std::fixed << std::setprecision(2)
                                 << static_cast<double>(us) / 1'000'000 << " s\n"
        << "  read  throughput:" << std::setw(15) << fmtOps(read_ops_s) << "\n"
        << "  write throughput:" << std::setw(15) << fmtOps(write_ops_s) << "\n"
        << "  total throughput:" << std::setw(15) << fmtOps(total_ops_s) << "\n"
        << "  avg op latency:  " << fmtDuration(avg_op_us) << " /thread\n";

    if (read_only_ops_per_sec > 0.0) {
        double read_only_lat = 1'000'000.0 / (read_only_ops_per_sec / threads);
        double est_write_lat = (avg_op_us - read_ratio * read_only_lat)
                             / std::max(write_ratio, 0.01);
        out << "  est. read cost:  " << fmtDuration(read_only_lat) << "\n"
            << "  est. write cost: " << fmtDuration(est_write_lat) << "\n";
    }

    out << "  " << bar;
    return out.str();
}

// =============================================================================
// Multi-event-loop throughput engine (shared-nothing)
//
// Each worker thread runs its own EpollIoContext with its own pool and
// `concurrency_per_thread` detached coroutines. No state is shared between
// threads beyond the stop flag and the aggregated op counter. This is the
// model the relais runtime is meant to scale with — one event loop per core.
//
// Defaults to `hardware_concurrency()/2` threads so PostgreSQL on the same
// host can use the remaining cores. Override with `BENCH_THREADS=N`.
// =============================================================================

inline int benchThreads() {
    static int n = [] {
        if (auto* env = std::getenv("BENCH_THREADS"))
            if (int v = std::atoi(env); v > 0) return v;
        unsigned hw = std::thread::hardware_concurrency();
        if (hw < 2) return 1;
        return static_cast<int>(hw / 2);
    }();
    return n;
}

struct ThroughputResult {
    int threads;
    int concurrency_per_thread;
    int64_t total_ops;
    double duration_s;
    double throughput;          // ops/s, aggregated
    double speedup;             // vs first result
    io_count::PerOp work{};
};

/// Spawns `num_threads` worker threads and orchestrates the timed run.
///
/// `thread_fn` runs on each worker thread and must:
///   1. set up its own EpollIoContext + pool (synchronous bootstrap)
///   2. `ready.count_down()` once setup is done
///   3. `go.wait()` to start measurement together with peers
///   4. spawn `concurrency` DetachedTask workers that loop while `running` is
///      true, incrementing `thread_ops` on each completed op
///   5. `io.runUntil([&]{ return !running.load(relaxed); })` then drain
///
/// Bootstrap (connections, prepares, etc.) happens before `ready.count_down`
/// so connection setup latency does not pollute the throughput window.
template<typename ThreadFn>
inline ThroughputResult measureMultiLoopThroughput(
        int num_threads, int concurrency_per_thread,
        double baseline_throughput,
        ThreadFn&& thread_fn)
{
    std::atomic<bool> running{true};
    std::atomic<int64_t> total_ops{0};
    std::latch ready{num_threads};
    std::latch go{1};

    std::vector<std::jthread> threads;
    threads.reserve(num_threads);

    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i] {
            std::atomic<int64_t> thread_ops{0};
            thread_fn(i, concurrency_per_thread, ready, go, running, thread_ops);
            total_ops.fetch_add(thread_ops.load(std::memory_order_relaxed),
                                std::memory_order_relaxed);
        });
    }

    // Wait for all threads to finish setup before starting the clock.
    ready.wait();
    const auto before = io_count::snapshot();
    auto start = Clock::now();
    go.count_down();

    int duration_s = benchDurationSeconds();
    std::this_thread::sleep_for(std::chrono::seconds(duration_s));
    running.store(false, std::memory_order_relaxed);

    for (auto& t : threads) t.join();
    auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
        Clock::now() - start).count();
    const auto after = io_count::snapshot();

    int64_t ops_total = total_ops.load(std::memory_order_relaxed);
    double throughput = (elapsed_us > 0)
        ? ops_total * 1'000'000.0 / elapsed_us : 0.0;
    double speedup = (baseline_throughput > 0)
        ? throughput / baseline_throughput : 1.0;

    return {num_threads, concurrency_per_thread,
            ops_total,
            static_cast<double>(elapsed_us) / 1'000'000.0,
            throughput, speedup,
            io_count::perOp(before, after, static_cast<double>(ops_total))};
}

inline std::string formatThroughputTable(
        const std::string& title, int num_threads,
        const std::vector<ThroughputResult>& results)
{
    int duration_s = benchDurationSeconds();
    std::ostringstream out;
    auto bar = std::string(64, '=');
    out << "\n  " << bar << "\n"
        << "  " << title << "\n"
        << "  " << bar << "\n"
        << "  threads:        " << num_threads
        << "  (BENCH_THREADS to override; default = hw_conc/2)\n"
        << "  duration:       " << duration_s << ".0s\n"
        << "\n"
        << "  " << std::left << std::setw(22) << "workers (T x N)"
        << std::setw(16) << "throughput"
        << "speedup\n"
        << "  " << std::string(22, '-') << std::string(16, '-')
        << std::string(10, '-') << "\n";

    for (const auto& r : results) {
        std::ostringstream conc;
        conc << r.threads << " x " << r.concurrency_per_thread
             << " = " << (r.threads * r.concurrency_per_thread);
        csv(title + " | " + conc.str(), "ops_s", r.throughput);
        csvWork(title + " | " + conc.str(), r.work);
        out << "  " << std::left << std::setw(22) << conc.str()
            << std::setw(16) << fmtOps(r.throughput)
            << std::fixed << std::setprecision(2) << r.speedup << "x\n";
    }

    out << "  " << bar;
    return out.str();
}

#if RELAIS_ENABLE_METRICS
inline std::string formatSweepMetrics() {
    auto& sc = jcailloux::relais::cache::GDSFPolicy::instance().sweepCounters();
    auto count = sc.count.load(std::memory_order_relaxed);
    if (count == 0) return "\n  sweeps:          0";
    auto total_ns = sc.total_ns.load(std::memory_order_relaxed);
    double avg_us = static_cast<double>(total_ns) / static_cast<double>(count) / 1000.0;
    auto max_ns = sc.max_ns.load(std::memory_order_relaxed);
    double max_us = static_cast<double>(max_ns) / 1000.0;
    std::ostringstream out;
    out << "\n  sweeps:          " << count
        << " (avg " << fmtDuration(avg_us)
        << ", max " << fmtDuration(max_us) << ")";
    return out.str();
}
#endif

} // namespace relais_bench

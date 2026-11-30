#ifndef JCX_RELAIS_IO_PG_STATEMENT_COST_H
#define JCX_RELAIS_IO_PG_STATEMENT_COST_H

#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "jcailloux/relais/io/pg/PgResult.h"

namespace jcailloux::relais::io::detail {

// =============================================================================
// StatementCost — the server's execution time of one statement shape
// =============================================================================
//
// A shape is a statement text with its parameters left out: the read of a row
// by key (and its `= ANY` form, which reads many keys at once), or the read of
// a list page with given filters, sort and pagination. The L1 weighs what a
// miss costs the database by the time PostgreSQL spends executing the shape.
//
// The time comes from the server itself, on the execution that reads the rows:
// a timed form of the statement returns, as one more column after the others,
// `clock_timestamp() - statement_timestamp()`. PostgreSQL computes it as it
// produces each row, after any sort and limit; on the last row it is the time
// the execution took, short of the executor's shutdown. It is the time
// `pg_stat_statements` reports, without the extension, any privilege or any
// execution of more: neither network, nor queueing, nor the pipeline enter it.
//
// The column costs the server a fixed amount per execution (up to 15 % of the
// lightest read by key, nothing on a heavy page): the first execution of a
// shape is timed, then one in kSampleEvery, drawn at random on each thread.
// The others run the plain statement.
//
// A read by key fused with others into one `= ANY` reports the time of all of
// its keys: the time per key is what it records, weighed by the keys.

/// The column a timed statement adds, last: the server's execution time, an
/// interval, as it produces the row.
inline constexpr std::string_view kTimeColumn = "clock_timestamp() - statement_timestamp()";

/// The timed form of a statement that names its columns, then reads `FROM`:
/// the time as one more column, after the others. Empty when `sql` is not
/// such a statement.
inline std::string timedSelect(std::string_view sql) {
    constexpr std::string_view kSelect = "SELECT ";
    constexpr std::string_view kFrom = " FROM ";
    if (!sql.starts_with(kSelect)) return {};
    const size_t from = sql.find(kFrom);
    if (from == std::string_view::npos) return {};
    std::string out;
    out.reserve(sql.size() + kTimeColumn.size() + 2);
    out.append(sql.substr(0, from));
    out.append(", ");
    out.append(kTimeColumn);
    out.append(sql.substr(from));
    return out;
}

/// The timed form of a list page's statement: the page read as a lateral
/// subquery, which PostgreSQL plans and runs as the page alone. An empty page
/// returns a row all the same, its columns NULL but the time, which
/// StatementCost::take() drops.
inline std::string timedPage(std::string_view sql) {
    constexpr std::string_view kHead = "SELECT relais_page.*, ";
    constexpr std::string_view kJoin = " FROM (SELECT 1) AS relais_one LEFT JOIN LATERAL (";
    constexpr std::string_view kTail = ") AS relais_page ON true";
    std::string out;
    out.reserve(kHead.size() + kTimeColumn.size() + kJoin.size() + sql.size() + kTail.size());
    out.append(kHead);
    out.append(kTimeColumn);
    out.append(kJoin);
    out.append(sql);
    out.append(kTail);
    return out;
}

/// An interval as the server writes it, in microseconds, whatever the
/// session's IntervalStyle: `00:00:00.000123` (postgres), `0:00:00.000123`
/// (sql_standard), `PT0.000123S` (iso_8601), `@ 0.000123 secs`
/// (postgres_verbose), with days, hours and minutes if any. nullopt for a text
/// that is not a duration in those units (months and years are not).
inline std::optional<double> intervalMicros(std::string_view s) {
    auto number = [](std::string_view& t, double& out) {
        const char* first = t.data();
        if (!t.empty() && t[0] == '+') ++first;
        auto [end, ec] = std::from_chars(first, t.data() + t.size(), out);
        if (ec != std::errc{}) return false;
        t.remove_prefix(static_cast<size_t>(end - t.data()));
        return true;
    };
    auto skipSpaces = [](std::string_view& t) {
        while (!t.empty() && t[0] == ' ') t.remove_prefix(1);
    };

    double seconds = 0;
    if (s.starts_with('P')) {
        s.remove_prefix(1);
        bool in_time = false;
        while (!s.empty()) {
            if (s[0] == 'T') { in_time = true; s.remove_prefix(1); continue; }
            double v;
            if (!number(s, v) || s.empty()) return std::nullopt;
            const char unit = s[0];
            s.remove_prefix(1);
            if (!in_time && unit == 'D') seconds += v * 86400;
            else if (in_time && unit == 'H') seconds += v * 3600;
            else if (in_time && unit == 'M') seconds += v * 60;
            else if (in_time && unit == 'S') seconds += v;
            else return std::nullopt;
        }
        return seconds * 1e6;
    }

    const bool verbose = s.starts_with('@');
    if (verbose) s.remove_prefix(1);
    bool ago = false;
    bool any = false;
    for (skipSpaces(s); !s.empty(); skipSpaces(s)) {
        const std::string_view token = s.substr(0, s.find(' '));
        if (token == "ago") { ago = true; s.remove_prefix(token.size()); continue; }
        if (token.find(':') != std::string_view::npos) {
            // [-]H:MM:SS[.ffffff], its sign on the whole.
            std::string_view t = token;
            const bool negative = t.starts_with('-');
            if (negative || t.starts_with('+')) t.remove_prefix(1);
            double h, m, sec;
            if (!number(t, h) || !t.starts_with(':')) return std::nullopt;
            t.remove_prefix(1);
            if (!number(t, m) || !t.starts_with(':')) return std::nullopt;
            t.remove_prefix(1);
            if (!number(t, sec) || !t.empty()) return std::nullopt;
            const double v = h * 3600 + m * 60 + sec;
            seconds += negative ? -v : v;
            s.remove_prefix(token.size());
            any = true;
            continue;
        }
        double v;
        if (!number(s, v)) return std::nullopt;
        skipSpaces(s);
        size_t letters = 0;
        while (letters < s.size() && s[letters] >= 'a' && s[letters] <= 'z') ++letters;
        const std::string_view unit = s.substr(0, letters);
        s.remove_prefix(letters);
        if (unit.empty()) {
            // A bare count: days before a time (sql_standard), else seconds
            // (the zero of postgres_verbose, `@ 0`).
            skipSpaces(s);
            seconds += s.empty() ? v : v * 86400;
        } else if (unit.starts_with("day")) {
            seconds += v * 86400;
        } else if (unit.starts_with("hour")) {
            seconds += v * 3600;
        } else if (unit.starts_with("min")) {
            seconds += v * 60;
        } else if (unit.starts_with("sec")) {
            seconds += v;
        } else {
            return std::nullopt;
        }
        any = true;
    }
    if (!any) return std::nullopt;
    return (ago ? -seconds : seconds) * 1e6;
}

class StatementCost {
public:
    /// One execution in kSampleEvery is timed, past the first.
    static constexpr uint32_t kSampleEvery = 100;
    /// The weight of history in the smoothing, in keys: a time read over w
    /// keys moves the cost by w / (w + kHistoryWeight) of the way to it.
    static constexpr double kHistoryWeight = 32.0;

    StatementCost() = default;
    StatementCost(uint32_t index, std::string timed_single, std::string timed_batch)
        : index_(index)
        , timed_single_(std::move(timed_single))
        , timed_batch_(std::move(timed_batch)) {}

    StatementCost(const StatementCost&) = delete;
    StatementCost& operator=(const StatementCost&) = delete;

    /// The shape's index in its table of costs (what a list page keeps).
    [[nodiscard]] uint32_t index() const noexcept { return index_; }

    /// The timed form of the statement that reads one key, or a page; null
    /// when the statement has none.
    [[nodiscard]] const char* timedSingle() const noexcept {
        return timed_single_.empty() ? nullptr : timed_single_.c_str();
    }

    /// The timed form of the `= ANY` read of many keys; null for a page, or
    /// when the statement has none.
    [[nodiscard]] const char* timedBatch() const noexcept {
        return timed_batch_.empty() ? nullptr : timed_batch_.c_str();
    }

    /// Set the timed forms of a shape created without them, once, before
    /// any execution reads them.
    void define(std::string timed_single, std::string timed_batch) {
        timed_single_ = std::move(timed_single);
        timed_batch_ = std::move(timed_batch);
    }

    /// The heap blocks the timed forms hold (counted by the owner's ledger).
    [[nodiscard]] const std::string& timedSingleText() const noexcept { return timed_single_; }
    [[nodiscard]] const std::string& timedBatchText() const noexcept { return timed_batch_; }

    /// Whether the execution about to be sent is timed: every one until a
    /// time is read, then one in kSampleEvery, at random.
    [[nodiscard]] bool timesNext() const noexcept {
        if (!timed_.load(std::memory_order_relaxed)) return true;
        return oneIn(kSampleEvery);
    }

    /// The server's execution time per key (per page), in µs, smoothed over
    /// the times read; 0 until the first.
    [[nodiscard]] float micros() const noexcept {
        return micros_.load(std::memory_order_relaxed);
    }

    /// Whether a time has been read.
    [[nodiscard]] bool timed() const noexcept {
        return timed_.load(std::memory_order_relaxed);
    }

    /// Read the time off the result of a timed execution, over `n_keys`
    /// keys, and leave the result as the plain statement returns it but for
    /// its last column: the row an empty page returns (every column NULL but
    /// the time) is dropped. A result without rows reports nothing.
    void take(PgResult& result, int n_keys) {
        const int rows = result.rows();
        const int cols = result.cols();
        if (rows == 0 || cols < 2 || !result.ok()) return;
        const auto last = result[rows - 1];
        if (auto us = intervalMicros(last.rawValue(cols - 1)))
            record(*us > 0 ? *us / n_keys : 0.0, n_keys);
        if (rows == 1) {
            for (int c = 0; c < cols - 1; ++c)
                if (!last.isNull(c)) return;
            result = PgResult::sliceRows(result, {});
        }
    }

    /// Blend a time per key read over `weight` keys into the cost; the first
    /// one sets it.
    void record(double us, double weight) {
        if (!timed_.load(std::memory_order_relaxed)
            && !timed_.exchange(true, std::memory_order_relaxed))
        {
            micros_.store(static_cast<float>(us), std::memory_order_relaxed);
            return;
        }
        const double a = weight / (weight + kHistoryWeight);
        float seen = micros_.load(std::memory_order_relaxed);
        while (!micros_.compare_exchange_weak(
                   seen, static_cast<float>(seen + a * (us - seen)),
                   std::memory_order_relaxed)) {}
    }

#ifdef RELAIS_BUILDING_TESTS
    /// Forget the time read: the next execution is timed, and sets the cost.
    void forget() noexcept {
        timed_.store(false, std::memory_order_relaxed);
        micros_.store(0.0f, std::memory_order_relaxed);
    }
    /// Set the cost, as if read.
    void seed(float us) noexcept {
        micros_.store(us, std::memory_order_relaxed);
        timed_.store(true, std::memory_order_relaxed);
    }
#endif

    /// True once in `n` calls on average, from a generator of the calling
    /// thread: no line is shared between threads.
    static bool oneIn(uint32_t n) noexcept {
        thread_local uint64_t s = [] {
            uint64_t x = static_cast<uint64_t>(
                std::chrono::steady_clock::now().time_since_epoch().count());
            x ^= reinterpret_cast<uintptr_t>(&s) * 0x9E3779B97F4A7C15ull;
            return x ? x : 0x9E3779B97F4A7C15ull;
        }();
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        return s % n == 0;
    }

private:
    std::atomic<float> micros_{0.0f};
    std::atomic<bool> timed_{false};
    uint32_t index_ = 0;
    std::string timed_single_;
    std::string timed_batch_;
};

}  // namespace jcailloux::relais::io::detail

#endif  // JCX_RELAIS_IO_PG_STATEMENT_COST_H

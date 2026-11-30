#ifndef JCX_RELAIS_IO_BATCH_SCHEDULER_H
#define JCX_RELAIS_IO_BATCH_SCHEDULER_H

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "jcailloux/relais/io/Task.h"
#include "jcailloux/relais/io/IoContext.h"
#include "jcailloux/relais/io/pg/PgPool.h"
#include "jcailloux/relais/io/pg/PgResult.h"
#include "jcailloux/relais/io/pg/PgParams.h"
#include "jcailloux/relais/io/pg/SettleQueue.h"
#include "jcailloux/relais/io/pg/StatementCost.h"
#include "jcailloux/relais/io/batch/TimingEstimator.h"
#include "jcailloux/relais/io/batch/WriteAffinity.h"

#ifdef RELAIS_BUILDING_TESTS
namespace relais_bench { struct BatchBenchAccessor; }
#endif

namespace jcailloux::relais::io::batch {

// BatchScheduler — single-threaded adaptive batching for PostgreSQL.
//
// This scheduler is mono-thread: one instance per event loop worker.
// No internal mutexes — the PgProvider thread_local dispatch guarantees
// that all calls come from the same event loop.
//
// Batching strategy:
// - Reads: SELECT ... WHERE id = ANY($1) for entities of same repo,
//   pipelining for different repos/lists, with sync between segments.
// - Writes: pipelined with sync after each, preserving sequence order.
// - Coalescing: identical queries share the same result, in a batch or with
//   the direct read in flight.
// - Server time: a read submitted with its shape's cost (StatementCost: the
//   L1 weighs its entries by it) is sent in the shape's timed form when the
//   shape asks for it (the first execution, then one in 100); the time is
//   read off the result, per key of the statement (an `= ANY` read of many
//   keys reports them all), before the result reaches any waiter.
//
// Budget: one ConcurrencyGate caps the PG sends in flight, reads and writes
// together.

/// Result of a pipelined PG write, with coalescing indicator.
/// Non-templated (independent of Io) so it can be named in the type-erased
/// PgProvider provider signatures (pg_write_) — enables return-direct binding
/// with zero added coroutine frame.
struct PgWriteResult {
    PgResult result;
    bool coalesced = false;
};

/// Whether a PG write may be coalesced with an identical write (same SQL +
/// same params) already pending in the batch.
/// - Idempotent: applying the write once or N times yields the same final
///   state and the same result (absolute `col=$n` SET, DELETE by key), so N-1
///   identical writes can be dropped and their callers handed the leader's
///   result.
/// - Exclusive: the write must run once per caller — relative SET
///   (`col=col+$n`), guarded write whose second execution would affect 0 rows,
///   row claim, `now()`-dependent value. Still batched and pipelined in `seq`
///   order; only the fusion is disabled.
enum class WriteMode : uint8_t { Idempotent, Exclusive };

namespace detail {

template<IoContext Io>
class BatchScheduler : public std::enable_shared_from_this<BatchScheduler<Io>> {
    using Clock = std::chrono::steady_clock;

public:
    BatchScheduler(Io& io,
                   std::shared_ptr<PgPool<Io>> pg_pool,
                   int max_concurrent = 8)
        : io_(io)
        , pg_pool_(std::move(pg_pool))
        , pg_gate_{max_concurrent}
        , pg_write_fanout_{writeFanout(max_concurrent)}
        , settle_queue_{io_, pg_pool_}
    {}

#ifdef RELAIS_BUILDING_TESTS
    /// Connections a write batch may span, for schedulers built afterwards;
    /// 0 derives it from max_concurrent. 1 keeps every batch on one connection.
    static inline size_t write_fanout_override = 0;
#endif

    ~BatchScheduler() = default;

    BatchScheduler(const BatchScheduler&) = delete;
    BatchScheduler& operator=(const BatchScheduler&) = delete;

    // =========================================================================
    // Public API — submit queries for batching
    // =========================================================================

    /// Submit an entity read (will be batched via ANY array if batch_sql != nullptr).
    /// batch_sql: SELECT ... WHERE pk = ANY($1) — null means use single_sql.
    /// single_sql: SELECT ... WHERE pk = $1 (fallback / prepare).
    /// key_params: parameters for the primary key.
    /// cost: the shape's cost, which some executions time (null: none).
    Task<PgResult> submitEntityRead(const char* batch_sql, const char* single_sql,
                                     PgParams key_params,
                                     io::detail::StatementCost* cost = nullptr) {
        if (!batch_sql) {
            // No batch SQL available — submit as a regular query read
            co_return co_await submitQueryRead(single_sql, std::move(key_params), cost);
        }

        PgReadEntry entry;
        entry.batch_sql = batch_sql;
        entry.single_sql = single_sql;
        entry.params = std::move(key_params);
        entry.is_entity = true;
        entry.cost = cost;

        co_return co_await submitPgRead(std::move(entry));
    }

    /// Submit a multi-key entity read (findMany): ONE entry carrying N keys.
    /// When it lands in a batch, its keys join the same deduplicated ANY array
    /// as concurrent single finds of the same table — K segments collapse to one
    /// `pk = ANY($1)`. As the Nagle leader it sends its own ANY direct (the shape
    /// findManyRaw used before fusion). The returned PgResult holds the rows for
    /// this entry's keys, unordered; the caller re-aligns by primary key.
    /// `keys` must be non-empty (callers short-circuit the empty case).
    Task<PgResult> submitEntityReadMany(const char* batch_sql, const char* single_sql,
                                        std::vector<PgParams> keys,
                                        io::detail::StatementCost* cost = nullptr) {
        PgReadEntry entry;
        entry.batch_sql = batch_sql;
        entry.single_sql = single_sql;
        entry.is_entity = true;
        entry.batch_keys = std::move(keys);
        entry.cost = cost;

        co_return co_await submitPgRead(std::move(entry));
    }

    /// Submit a list/custom query read (pipelined, not batched via ANY).
    /// cost: the shape's cost, which some executions time (null: none).
    Task<PgResult> submitQueryRead(const char* sql, PgParams params,
                                   io::detail::StatementCost* cost = nullptr) {
        PgReadEntry entry;
        entry.batch_sql = nullptr;
        entry.single_sql = sql;
        entry.params = std::move(params);
        entry.is_entity = false;
        entry.cost = cost;

        co_return co_await submitPgRead(std::move(entry));
    }

    /// Result of a pipelined PG write, with coalescing indicator (alias of the
    /// namespace-scope PgWriteResult — see above for why it lives outside).
    using WriteResult = PgWriteResult;

    /// Submit a PG write (INSERT/UPDATE/DELETE RETURNING).
    /// Returns {PgResult, coalesced}. coalesced=true means an identical
    /// write (same SQL + same params) was already in the batch and this
    /// caller received the leader's result without a DB round-trip. Only
    /// WriteMode::Idempotent writes coalesce, and only onto an Idempotent leader.
    ///
    /// Ordering: each write takes a monotonic `seq` here, at submit time. A
    /// batch may commit on several connections (groupByRow), but writes on one
    /// row stay on one connection in `seq` order. So two writes submitted in a
    /// flow — e.g. INSERT then UPDATE of the same PK — execute in submission
    /// order even when they land in the same batch. Writes on different rows
    /// have no order unless the caller carries one by `co_await`
    /// (read-your-writes intra-flow). The scheduler does NOT track write
    /// dependencies across concurrent coroutines. See docs/runtime.md.
    ///
    /// `affinity` names the row the write targets (see WriteAffinity); the
    /// default, kOrdered, assumes nothing about it and keeps the whole batch
    /// it lands in on one connection.
    Task<WriteResult> submitPgWrite(const char* sql, PgParams params,
                                    WriteMode mode = WriteMode::Idempotent,
                                    WriteAffinity affinity = kOrdered) {
        PgWriteEntry entry;
        entry.sql = sql;
        entry.params = std::move(params);
        entry.seq = next_write_seq_++;
        entry.affinity = affinity;
        entry.coalescable = mode == WriteMode::Idempotent;

        co_return co_await submitPgWriteEntry(std::move(entry));
    }

    /// Direct query bypass — for BEGIN/COMMIT/ROLLBACK/SET.
    /// Acquires a connection and executes directly, no batching.
    /// Counted as writes: a read submitted afterwards never shares the result of
    /// a read sent before (see pg_writes_done_).
    Task<PgResult> directQuery(const char* sql) {
        WriteDone done{pg_writes_done_};
        auto guard = co_await pg_pool_->acquire();
        co_return co_await guard.conn().query(sql);
    }

    Task<PgResult> directQueryParams(const char* sql, const PgParams& params) {
        WriteDone done{pg_writes_done_};
        auto guard = co_await pg_pool_->acquire();
        co_return co_await guard.conn().queryParams(sql, params);
    }

    Task<int> directExecute(const char* sql, const PgParams& params) {
        WriteDone done{pg_writes_done_};
        auto guard = co_await pg_pool_->acquire();
        co_return co_await guard.conn().execute(sql, params);
    }

    /// Access the timing estimator (for testing/diagnostics).
    [[nodiscard]] const TimingEstimator& estimator() const noexcept { return estimator_; }

    /// PG read statements sent so far, one per distinct read once coalesced
    /// (for testing/diagnostics).
    [[nodiscard]] uint64_t pgReadsSent() const noexcept {
        return pg_reads_sent_;
    }

    // =========================================================================
    // Ordered teardown
    // =========================================================================

    /// True when nothing relais started on this loop is still running: no
    /// coroutine relais detached on this thread (batch fires, background reads
    /// and drains), no batch still accumulating (its departure timer would
    /// otherwise leave entries unfired), and no connection of the pool lent,
    /// connecting or awaited (a request in flight holds one, whoever awaits it).
    /// Ordered teardown pumps the loop until this holds (or a grace deadline
    /// elapses). Nothing is cancelled: each request is bounded by the
    /// per-operation query/acquire timeouts (a hung one times out, unwinds in
    /// error, and its frame ends). Loop-thread only — no synchronization, since
    /// every mutation runs on the one loop.
    [[nodiscard]] bool quiescentForTeardown() const noexcept {
        return io::detail::TrackedTask::inFlight() == 0
            && pg_read_batch_.entries.empty()
            && pg_write_batch_.entries.empty()
            && (!pg_pool_ || pg_pool_->quiescent());
    }

    /// Diagnostic: this scheduler's batch fires in flight (loop-thread only).
    [[nodiscard]] size_t inflightDetached() const noexcept { return detached_inflight_; }

    /// The queue settling this loop's uncertain writes (for testing/diagnostics).
    /// Its pending tickets do not hold teardown back: destroying the scheduler
    /// abandons them, and the process exits with the caches they protect.
    [[nodiscard]] const io::detail::SettleQueue<Io>& settleQueue() const noexcept { return settle_queue_; }
#ifdef RELAIS_BUILDING_TESTS
    [[nodiscard]] io::detail::SettleQueue<Io>& settleQueue() noexcept { return settle_queue_; }
#endif

    /// Run `cb` on a later turn of this scheduler's loop.
    void post(std::function<void()> cb) { io_.post(std::move(cb)); }

private:
    // =========================================================================
    // Internal data structures
    // =========================================================================

    // -----------------------------------------------------------------------
    // Entry lifetime
    // -----------------------------------------------------------------------
    // Entries are heap-allocated (unique_ptr) by their awaiter, transferred
    // to the batch on await_suspend, and deleted *after* their continuation
    // resumes (the awaiter's destructor cleans up via reclaim).
    //
    // cancelled  : set by awaiter's destructor when the caller coroutine is
    //              destroyed before await_resume runs. The fire-functions
    //              skip resume and delete the entry instead.
    // error      : set by fire-functions when the pipeline as a whole fails
    //              (or a per-segment exception was caught). Rethrown by
    //              await_resume so callers see a proper exception, not a
    //              silently-empty PgResult.
    // followers  : peer entries coalesced onto this one (identical SQL +
    //              params). They share leader's result/error on completion.

    struct PgReadEntry {
        const char* batch_sql = nullptr;   // ANY batch SQL (null if not entity)
        const char* single_sql = nullptr;  // Single-row / list SQL
        PgParams params;
        bool is_entity = false;
        // The shape's cost, whose timed form some executions send (null: none).
        io::detail::StatementCost* cost = nullptr;

        // Set by submitPgRead when the entry is added to a batch
        std::coroutine_handle<> continuation{};
        PgResult result;
        int64_t processing_time_us = 0;

        // Key values for ANY-batch result matching (populated before ANY send)
        std::vector<std::string> key_values;

        // Multi-key entity entry (findMany): N keys carried by ONE entry. When
        // non-empty, this entry stands in for all these keys in the shared ANY
        // array, and its result is the SUBSET of rows matching any of them.
        // `params`/`key_values` (the single-key fields above) are unused then.
        std::vector<PgParams> batch_keys;
        // Per-key match values, populated at fire time (mirror of key_values).
        std::vector<std::vector<std::string>> batch_key_values;

        // Lifecycle / error / coalescing
        bool cancelled = false;
        std::exception_ptr error;
        std::vector<PgReadEntry*> followers;  // coalesced peers
    };

    struct PgWriteEntry {
        const char* sql = nullptr;
        PgParams params;
        uint64_t seq = 0;

        std::coroutine_handle<> continuation{};
        PgResult result;
        int64_t processing_time_us = 0;
        // Packed in one word: the row targeted, and the flags.
        WriteAffinity affinity = kOrdered;
        bool coalescable = true;   // WriteMode::Idempotent
        bool coalesced = false;
        bool cancelled = false;    // lifecycle
        std::vector<PgWriteEntry*> followers;

        // Error
        std::exception_ptr error;
    };

    struct PgReadBatch {
        std::vector<PgReadEntry*> entries;
        double cost_ns = 0;
    };

    struct PgWriteBatch {
        std::vector<PgWriteEntry*> entries;
    };

    // =========================================================================
    // ConcurrencyGate — coroutine semaphore for the in-flight PG budget
    // =========================================================================

    struct ConcurrencyGate {
        int max_concurrent;
        int inflight = 0;
        std::deque<std::coroutine_handle<>> waiters;

        // RAII permit — releases the slot on any scope exit (normal return,
        // exception, or coroutine-frame destruction on cancellation). Mirrors
        // PgPool::ConnectionGuard so the in-flight budget is never leaked by a
        // throw between acquire and the (former) manual release.
        struct [[nodiscard]] Permit {
            ConcurrencyGate* gate = nullptr;
            Permit() = default;
            explicit Permit(ConcurrencyGate* g) noexcept : gate(g) {}
            Permit(Permit&& o) noexcept : gate(std::exchange(o.gate, nullptr)) {}
            Permit& operator=(Permit&&) = delete;
            Permit(const Permit&) = delete;
            Permit& operator=(const Permit&) = delete;
            ~Permit() { if (gate) gate->release(); }

            // Release at a deterministic point (batch drain-or-chain ordering
            // requires the slot freed before the next batch is fired); the
            // destructor then no-ops.
            void release() { if (gate) { std::exchange(gate, nullptr)->release(); } }
        };

        struct Awaiter {
            ConcurrencyGate* gate;

            bool await_ready() const noexcept {
                return gate->inflight < gate->max_concurrent;
            }

            void await_suspend(std::coroutine_handle<> h) {
                gate->waiters.push_back(h);
            }

            Permit await_resume() noexcept {
                ++gate->inflight;
                return Permit{gate};
            }
        };

        Awaiter acquire() { return {this}; }

        void release() {
            --inflight;
            if (!waiters.empty()) {
                auto next = waiters.front();
                waiters.pop_front();
                next.resume(); // await_resume() does ++inflight
            }
        }
    };

    // =========================================================================
    // Submit helpers — add entry to batch, schedule departure
    // =========================================================================

    // -----------------------------------------------------------------------
    // Awaiters
    //
    // Each awaiter owns its Entry on the heap (unique_ptr) until await_suspend
    // transfers ownership to the batch. On normal completion (await_resume
    // runs), we reclaim ownership via unique_ptr and delete after extracting
    // the result. On cancellation (caller coroutine destroyed before
    // await_resume), the destructor flags `cancelled` so the fire-function
    // detects and deletes the entry instead of resuming a dead continuation.
    // -----------------------------------------------------------------------

    struct PgReadAwaiter {
        BatchScheduler* self;
        std::unique_ptr<PgReadEntry> entry_owner;
        PgReadEntry* entry_ptr;
        // Followers of the direct read in flight; null joins the batch.
        std::vector<PgReadEntry*>* lead_followers;
        bool resumed = false;

        PgReadAwaiter(BatchScheduler* s, PgReadEntry e,
                      std::vector<PgReadEntry*>* lead = nullptr)
            : self(s)
            , entry_owner(std::make_unique<PgReadEntry>(std::move(e)))
            , entry_ptr(entry_owner.get())
            , lead_followers(lead) {}

        PgReadAwaiter(const PgReadAwaiter&) = delete;
        PgReadAwaiter(PgReadAwaiter&&) = delete;

        bool await_ready() const noexcept { return false; }

        void await_suspend(std::coroutine_handle<> h) {
            entry_ptr->continuation = h;
            if (lead_followers) lead_followers->push_back(entry_owner.release());
            else self->addToPgReadBatch(entry_owner.release());
        }

        PgResult await_resume() {
            resumed = true;
            std::unique_ptr<PgReadEntry> entry(entry_ptr);
            if (entry->error) std::rethrow_exception(entry->error);
            return std::move(entry->result);
        }

        ~PgReadAwaiter() {
            // Three exit paths:
            //   1. never suspended → entry_owner still holds → unique_ptr cleans up
            //   2. resumed normally → entry_owner already released, await_resume deleted
            //   3. cancelled mid-await → entry still owned by batch → mark cancelled
            if (entry_owner)   return;            // (1)
            if (resumed)       return;            // (2)
            entry_ptr->cancelled = true;          // (3)
        }
    };

    // The direct read in flight, offered to identical reads submitted during
    // its round-trip. Registered only when no other direct read is: the latch
    // can clear while one is still in flight, letting a second one go direct.
    struct ReadLead {
        BatchScheduler* self;
        PgReadEntry* entry = nullptr;  // null once settled, or never registered

        ReadLead(BatchScheduler* s, PgReadEntry* e) : self(s) {
            if (s->pg_read_lead_) return;
            s->pg_read_lead_ = e;
            s->pg_read_lead_writes_ = s->pg_writes_done_;
            entry = e;
        }

        ReadLead(const ReadLead&) = delete;
        ReadLead& operator=(const ReadLead&) = delete;

        // Hands the leader's result or error to its followers and resumes
        // them. Touches nothing of the scheduler after the first resume.
        void settle(const PgResult& result, const std::exception_ptr& error) {
            if (!entry) return;
            self->pg_read_lead_ = nullptr;
            auto followers = std::move(entry->followers);
            entry = nullptr;
            std::vector<std::coroutine_handle<>> to_resume;
            to_resume.reserve(followers.size());
            for (auto* f : followers) {
                if (f->cancelled) { delete f; continue; }
                if (error) f->error = error;
                else f->result = result;  // shared_ptr copy
                to_resume.push_back(f->continuation);
            }
            for (auto h : to_resume) h.resume();
        }

        // The leader's frame was destroyed in flight: its result will never
        // come, so its followers send their read in the next batch.
        ~ReadLead() {
            if (!entry) return;
            self->pg_read_lead_ = nullptr;
            for (auto* f : entry->followers) {
                if (f->cancelled) delete f;
                else self->addToPgReadBatch(f);
            }
        }
    };

    Task<PgResult> submitPgRead(PgReadEntry entry) {
        if (estimator_.isPgBootstrapping() || estimator_.isPgStale()) {
            co_return co_await sendSinglePgRead(entry);
        }

        // A read identical to the direct one in flight takes its result, unless
        // a write completed since that one was sent: this caller may have
        // awaited the write, which the statement in flight may not see.
        if (pg_read_lead_ && pg_writes_done_ == pg_read_lead_writes_
            && sameRead(*pg_read_lead_, entry))
        {
            PgReadAwaiter awaiter{this, std::move(entry), &pg_read_lead_->followers};
            co_return co_await awaiter;
        }

        // Nagle: first query goes direct, subsequent accumulate during its RTT.
        // This branch is the leader's set + clear half of the pg_read_inflight_
        // latch invariant (proven at its declaration).
        if (!pg_read_inflight_) {
            pg_read_inflight_ = true;
            ReadLead lead{this, &entry};
            PgResult result;
            try {
                result = co_await sendSinglePgRead(entry);
            } catch (...) {
                pg_read_inflight_ = false;
                firePgReadBatchNow();
                lead.settle({}, std::current_exception());
                throw;
            }
            pg_read_inflight_ = false;
            firePgReadBatchNow(); // flush accumulated during RTT
            lead.settle(result, nullptr);
            co_return result;
        }

        PgReadAwaiter awaiter{this, std::move(entry)};
        co_return co_await awaiter;
    }

    struct PgWriteAwaiter {
        BatchScheduler* self;
        std::unique_ptr<PgWriteEntry> entry_owner;
        PgWriteEntry* entry_ptr;
        bool resumed = false;

        PgWriteAwaiter(BatchScheduler* s, PgWriteEntry e)
            : self(s)
            , entry_owner(std::make_unique<PgWriteEntry>(std::move(e)))
            , entry_ptr(entry_owner.get()) {}

        PgWriteAwaiter(const PgWriteAwaiter&) = delete;
        PgWriteAwaiter(PgWriteAwaiter&&) = delete;

        bool await_ready() const noexcept { return false; }

        void await_suspend(std::coroutine_handle<> h) {
            entry_ptr->continuation = h;
            self->addToPgWriteBatch(entry_owner.release());
        }

        WriteResult await_resume() {
            resumed = true;
            std::unique_ptr<PgWriteEntry> entry(entry_ptr);
            if (entry->error) std::rethrow_exception(entry->error);
            return {std::move(entry->result), entry->coalesced};
        }

        ~PgWriteAwaiter() {
            if (entry_owner)   return;
            if (resumed)       return;
            entry_ptr->cancelled = true;
        }
    };

    Task<WriteResult> submitPgWriteEntry(PgWriteEntry entry) {
        if (estimator_.isPgBootstrapping() || estimator_.isPgStale()) {
            auto result = co_await sendSinglePgWrite(std::move(entry));
            co_return WriteResult{std::move(result), false};
        }

        // Nagle: a write with no wave in flight goes direct; the others
        // accumulate until the wave ends.
        if (pg_write_units_ == 0) {
            pg_write_units_ = 1;
            PgResult result;
            try {
                result = co_await sendSinglePgWrite(std::move(entry));
            } catch (...) {
                endPgWriteUnit();
                throw;
            }
            endPgWriteUnit();
            co_return WriteResult{std::move(result), false};
        }

        PgWriteAwaiter awaiter{this, std::move(entry)};
        co_return co_await awaiter;
    }

    // =========================================================================
    // Batch management
    // =========================================================================

    void addToPgReadBatch(PgReadEntry* entry) {
        // Coalescing: identical reads share the leader's result. Two reads
        // coalesce iff same SQL (both batch_sql and single_sql pointers) and
        // identical params. Applies to query reads and entity reads with the
        // same PK — saves a duplicate row fetch when N coroutines request
        // the same key concurrently.
        for (auto* existing : pg_read_batch_.entries) {
            if (sameRead(*existing, *entry)) {
                existing->followers.push_back(entry);
                return;
            }
        }

        double entry_cost = estimator_.getRequestTime(
            entry->batch_sql ? entry->batch_sql : entry->single_sql);

        if (pg_read_batch_.entries.empty()) {
            // First entry — schedule departure timer
            pg_read_batch_.cost_ns = entry_cost;
            pg_read_batch_.entries.push_back(entry);
            schedulePgReadDeparture();
        } else {
            pg_read_batch_.cost_ns += entry_cost;
            pg_read_batch_.entries.push_back(entry);
            checkPgReadBatchReady();
        }
    }

    // Same SQL (both pointers) and same parameters. batch_keys is empty for
    // single finds and list reads (compares equal, params decides); for
    // findMany it keeps two different key sets apart.
    static bool sameRead(const PgReadEntry& a, const PgReadEntry& b) noexcept {
        return a.batch_sql == b.batch_sql && a.single_sql == b.single_sql
            && a.params == b.params && a.batch_keys == b.batch_keys;
    }

    // A statement on the read path may write (eraseWhere's DELETE, a caller's
    // own statement through queryParams): its command tag tells.
    static bool wroteRows(const PgResult& r) noexcept {
        return r.raw() && std::strncmp(PQcmdStatus(r.raw()), "SELECT", 6) != 0;
    }

    void addToPgWriteBatch(PgWriteEntry* entry) {
        // Write coalescing: if an identical write (same SQL + same params)
        // is already in the batch, attach as follower instead of adding
        // a new entry. The follower will receive the leader's result.
        //
        // Coalescing is sound ONLY for idempotent writes: dropping N-1
        // identical writes is equivalent to keeping one iff the write yields
        // the same final state and the same result applied once or N times.
        // The submitter declares it per write (WriteMode): a non-coalescable
        // entry neither joins a leader nor serves as one, so an Exclusive
        // write always executes exactly once for its own caller.
        if (entry->coalescable) {
            for (auto* existing : pg_write_batch_.entries) {
                if (existing->coalescable && existing->sql == entry->sql
                    && existing->params == entry->params)
                {
                    entry->coalesced = true;
                    existing->followers.push_back(entry);
                    return;
                }
            }
        }

        // The batch departs when the wave in flight ends, never during it.
        pg_write_batch_.entries.push_back(entry);
        if (pg_write_units_ == 0) firePgWriteBatchNow();
    }

    // =========================================================================
    // Batch readiness checks
    // =========================================================================

    static constexpr int kMaxBatchEntries = 512;

    void checkPgReadBatchReady() {
        if (pg_read_batch_.cost_ns >= estimator_.pg_network_time_ns ||
            static_cast<int>(pg_read_batch_.entries.size()) >= kMaxBatchEntries)
        {
            firePgReadBatchNow();
        }
    }

    // =========================================================================
    // Timer scheduling
    // =========================================================================

    // The departure timer is never cancelled: a batch that leaves before it
    // (size, cost, or the leader's answer) lets it fire for nothing. Its stamp
    // keeps it off the batches formed after, and it holds the scheduler weakly,
    // since it may outlive it.
    void schedulePgReadDeparture() {
        auto delay_ns = static_cast<int64_t>(estimator_.pg_network_time_ns);
        if (delay_ns <= 0) delay_ns = 100'000; // 100us minimum
        auto delay = std::chrono::nanoseconds(delay_ns);

        const auto departure = ++pg_read_departures_;
        io_.postDelayed(delay, [self = this->weak_from_this(), departure] {
            if (auto s = self.lock(); s && s->pg_read_departures_ == departure)
                s->firePgReadBatchNow();
        });
    }

    // =========================================================================
    // Batch firing
    // =========================================================================

    void firePgReadBatchNow() {
        if (pg_read_batch_.entries.empty()) return;

        // Move batch out and reset
        auto entries = std::move(pg_read_batch_.entries);
        pg_read_batch_ = {};

        // Launch fire coroutine as detached task
        firePgReadBatch(std::move(entries));
    }

    // A write unit (direct write or batch group) ended: the last one of the
    // wave sends the writes accumulated meanwhile as the next wave.
    void endPgWriteUnit() {
        if (--pg_write_units_ == 0) firePgWriteBatchNow();
    }

    // Starts a wave: only with no unit in flight.
    void firePgWriteBatchNow() {
        if (pg_write_batch_.entries.empty()) return;

        auto entries = std::move(pg_write_batch_.entries);
        pg_write_batch_ = {};

        // Sort by submission sequence: restores submission order regardless of
        // how entries were accumulated/coalesced, so each group below sends its
        // writes, and those on one row, in the order the caller submitted them
        // (write-ordering contract, docs/runtime.md).
        std::sort(entries.begin(), entries.end(),
            [](const auto* a, const auto* b) { return a->seq < b->seq; });
        // A wave sends at most kMaxBatchEntries writes; the later ones wait for
        // the next wave, still after every earlier write.
        if (entries.size() > size_t{kMaxBatchEntries}) {
            pg_write_batch_.entries.assign(entries.begin() + kMaxBatchEntries, entries.end());
            entries.resize(kMaxBatchEntries);
        }

        // Each group commits on its own connection: N writes cost about one
        // fsync wait per group instead of one per write, as PostgreSQL commits
        // concurrent transactions together. Groups 1.. take a copy; group 0
        // keeps the batch's vector.
        std::array<uint16_t, kMaxWriteFanout + 1> bounds;
        const size_t groups = groupByRow(entries, pg_write_fanout_, bounds);
        // Counted before any group runs: one failing synchronously must not
        // end the wave while the others are still to be fired.
        pg_write_units_ = groups;
        // A group failing synchronously (pool closed) resumes its callers
        // before the next group is fired; one of them may drop the last owner.
        std::shared_ptr<BatchScheduler> self;
        if (groups > 1) self = this->shared_from_this();
        for (size_t g = 1; g < groups; ++g)
            firePgWriteBatch(std::vector<PgWriteEntry*>(
                entries.begin() + bounds[g], entries.begin() + bounds[g + 1]));
        entries.resize(bounds[1]);
        firePgWriteBatch(std::move(entries));
    }

    static constexpr size_t kMaxWriteFanout = 16;

    // Split a seq-sorted write batch into at most `fanout` groups that may
    // commit on different connections. Writes on one row share a group, in seq
    // order; rows and kFree writes are dealt round-robin, which balances small
    // batches better than a hash modulo. A write whose row is unknown (kOrdered,
    // or a key position beyond its parameters) keeps the whole batch in one
    // group. Reorders `entries` by group, stably: group g is
    // [bounds[g], bounds[g + 1]). Returns the number of groups, 1 untouched.
    // Not a coroutine: its tables live on the thread's stack (~14 KiB).
    static size_t groupByRow(std::vector<PgWriteEntry*>& entries, size_t fanout,
                             std::array<uint16_t, kMaxWriteFanout + 1>& bounds) noexcept {
        const size_t n = entries.size();
        bounds[0] = 0;
        bounds[1] = static_cast<uint16_t>(n);
        if (fanout < 2 || n < 2 || n > size_t{kMaxBatchEntries}) return 1;
        const size_t k = std::min(n, fanout);

        // Open addressing over row hashes (never 0), load factor <= 1/2.
        size_t cap = 4;
        while (cap < 2 * n) cap <<= 1;
        uint64_t rows[2 * kMaxBatchEntries];
        uint8_t row_group[2 * kMaxBatchEntries];
        uint8_t group[kMaxBatchEntries];
        std::fill_n(rows, cap, uint64_t{0});

        size_t dealt = 0;   // rows and kFree writes dealt so far
        size_t next = 0;    // dealt % k
        auto deal = [&]() noexcept {
            const auto g = static_cast<uint8_t>(next);
            next = next + 1 == k ? 0 : next + 1;
            ++dealt;
            return g;
        };
        for (size_t i = 0; i < n; ++i) {
            const PgWriteEntry& e = *entries[i];
            if (e.affinity.free()) {
                group[i] = deal();
                continue;
            }
            const uint64_t h = rowHash(e.affinity, e.params);
            if (h == 0) return 1;
            size_t s = h & (cap - 1);
            while (rows[s] != 0 && rows[s] != h) s = (s + 1) & (cap - 1);
            if (rows[s] == 0) {
                rows[s] = h;
                row_group[s] = deal();
            }
            group[i] = row_group[s];
        }
        const size_t used = std::min(dealt, k);
        if (used < 2) return 1;

        // Stable counting sort by group.
        std::array<uint16_t, kMaxWriteFanout + 1> at{};
        for (size_t i = 0; i < n; ++i) ++at[group[i] + 1];
        for (size_t g = 1; g <= used; ++g) at[g] = static_cast<uint16_t>(at[g] + at[g - 1]);
        std::copy_n(at.begin(), used + 1, bounds.begin());
        PgWriteEntry* sorted[kMaxBatchEntries];
        for (size_t i = 0; i < n; ++i) sorted[at[group[i]]++] = entries[i];
        std::copy_n(sorted, n, entries.begin());
        return used;
    }

    // RAII counter for this scheduler's fires in flight. One is constructed at
    // the top of each fire*Batch, right after its self-anchor — so it is destroyed
    // *before* the anchor releases the scheduler, keeping detached_inflight_ (a
    // scheduler member) valid through the decrement. The dtor runs on every
    // exit, including frame destruction, so the count never sticks.
    struct InflightGuard {
        size_t& counter;
        explicit InflightGuard(size_t& c) noexcept : counter(c) { ++counter; }
        ~InflightGuard() { --counter; }
        InflightGuard(const InflightGuard&) = delete;
        InflightGuard& operator=(const InflightGuard&) = delete;
    };

    // Counts a completed write when its scope ends, on every exit (result,
    // throw, frame destruction): an uncertain write may have committed.
    struct WriteDone {
        uint64_t& counter;
        ~WriteDone() { ++counter; }
    };

    // =========================================================================
    // PG Read batch execution
    // =========================================================================

    io::detail::TrackedTask firePgReadBatch(std::vector<PgReadEntry*> entries) {
        // Anchor the scheduler for the whole fire. The resume loop below runs
        // continuations that can unwind to the last external owner of this
        // scheduler (a provider/test teardown), and the drain-or-chain after it
        // dereferences `this` (pg_read_batch_). Holding a self-reference keeps the
        // object alive until this detached coroutine returns; it is released at
        // frame end, after the final `this` access, so a chained fire (which takes
        // its own anchor) carries the lifetime forward.
        auto self = this->shared_from_this();
        // Count this fire among the scheduler's for the life of the frame
        // (declared after `self` → destroyed first → the decrement lands while
        // `self` still holds the scheduler alive).
        InflightGuard inflight{detached_inflight_};
        // Both acquisitions run *inside* the try. pg_pool_->acquire()
        // throws PgPoolTimeout on acquire_timeout; this coroutine is a
        // TrackedTask whose unhandled_exception() has an empty body, so an
        // escaped throw is silently swallowed and would strand every batched
        // waiter + coalesced follower forever. The catch stamps the exception on
        // all of them; the resume loop below then completes them with that error
        // in both the success and the failure path.
        std::optional<typename ConcurrencyGate::Permit> permit;
        std::optional<typename PgPool<Io>::ConnectionGuard> guard;
        try {
            permit.emplace(co_await pg_gate_.acquire());
            guard.emplace(co_await pg_pool_->acquire());
            auto& conn = guard->conn();

            conn.enterPipelineMode();

            // Group entity reads by batch_sql, send list/query reads as individual segments
            struct Segment {
                const char* sql;       // SQL for this segment
                PgParams params;       // Combined params (for entity: ANY array; for list: original)
                std::vector<PgReadEntry*> waiters;  // Entries waiting for this segment's result
                bool is_any = false;   // True if this is an ANY-batch segment
                int n_keys = 0;        // Distinct keys folded into an ANY segment
                const char* plain_sql = nullptr;  // `sql` untimed, for the estimator
                io::detail::StatementCost* timed = nullptr;  // sent timed: its shape
            };
            std::vector<Segment> segments;

            // Group entity reads by batch_sql pointer. An entry carries one key
            // (find) or N keys (findMany); both feed the same ANY fusion.
            std::unordered_map<const char*, std::vector<PgReadEntry*>> entity_groups;
            for (auto* e : entries) {
                if (e->is_entity && e->batch_sql) {
                    entity_groups[e->batch_sql].push_back(e);
                } else {
                    // List/query: individual segment
                    Segment seg;
                    seg.sql = e->single_sql;
                    seg.params = std::move(e->params);
                    seg.waiters.push_back(e);
                    seg.is_any = false;
                    seg.plain_sql = seg.sql;
                    seg.timed = timeIfAsked(e->cost, seg.sql, false);
                    segments.push_back(std::move(seg));
                }
            }

            // One segment per entity group. Gather every key across all finds and
            // findManys in the group, DEDUPLICATE, and emit a single ANY array;
            // distributeAnyResults later fans each row out to every waiter that
            // asked for that key. A group reducing to a single distinct key skips
            // ANY entirely (single_sql). Same batch_sql ⇒ same repo ⇒ same
            // single_sql across the group (constexpr pointers), so group[0] picks it.
            for (auto& [sql, group] : entity_groups) {
                std::vector<PgParams> unique_keys;
                std::vector<std::vector<std::string>> unique_vals;  // parallel match values
                auto addKey = [&](std::vector<std::string> vals, const PgParams& p) {
                    for (const auto& uv : unique_vals)
                        if (uv == vals) return;  // already in the ANY array
                    unique_keys.push_back(p);
                    unique_vals.push_back(std::move(vals));
                };
                for (auto* e : group) {
                    if (!e->batch_keys.empty()) {
                        // findMany: precompute per-key match values once, dedup each.
                        e->batch_key_values.clear();
                        e->batch_key_values.reserve(e->batch_keys.size());
                        for (auto& kp : e->batch_keys) {
                            auto vals = kp.keyValues();
                            addKey(vals, kp);
                            e->batch_key_values.push_back(std::move(vals));
                        }
                    } else {
                        e->key_values = e->params.keyValues();
                        addKey(e->key_values, e->params);
                    }
                }

                Segment seg;
                seg.waiters = group;
                seg.n_keys = static_cast<int>(unique_keys.size());
                if (unique_keys.size() == 1) {
                    // Single distinct key: no ANY, fan the lone row to all waiters.
                    seg.sql = group[0]->single_sql;
                    seg.params = std::move(unique_keys[0]);
                    seg.is_any = false;
                } else {
                    seg.sql = sql;  // batch_sql: SELECT ... WHERE pk = ANY($1)
                    seg.params = PgParams::buildArrayLiteral(unique_keys);
                    seg.is_any = true;
                }
                // The group reads one table: any of its entries names the
                // shape (a repository without an L1 names none).
                io::detail::StatementCost* cost = nullptr;
                for (auto* e : group) if ((cost = e->cost)) break;
                seg.plain_sql = seg.sql;
                seg.timed = timeIfAsked(cost, seg.sql, seg.is_any);
                segments.push_back(std::move(seg));
            }

            // Pipeline all segments with sync between each
            pg_reads_sent_ += segments.size();
            for (auto& seg : segments) {
                if (conn.ensurePreparedPipelined(seg.sql, seg.params.count()))
                    conn.pipelineSync();
                conn.sendPreparedPipelined(seg.sql, seg.params);
                conn.pipelineSync();
            }

            co_await conn.flushPipeline();

            // Prepare results are consumed in send order by readPipelineResults
            std::vector<typename PgPool<Io>::ConnectionType::PipelineResult> results;
            co_await conn.readPipelineResults(static_cast<int>(segments.size()), results);

            conn.exitPipelineMode();

            // Distribute results to waiters (+ propagate to coalesced followers)
            for (size_t i = 0; i < segments.size(); ++i) {
                auto& seg = segments[i];
                auto& pr = results[i];
                if (wroteRows(pr.result)) ++pg_writes_done_;
                if (seg.timed) seg.timed->take(pr.result, std::max(seg.n_keys, 1));

                if (!seg.is_any) {
                    // Non-ANY segment: typically one waiter, plus its followers.
                    for (auto* waiter : seg.waiters) {
                        waiter->result = pr.result;  // shared_ptr copy — keep pr.result usable for followers
                        waiter->processing_time_us = pr.processing_time_us;
                        for (auto* f : waiter->followers) {
                            f->result = pr.result;
                            f->processing_time_us = pr.processing_time_us;
                        }
                    }
                } else {
                    // ANY segment: match result rows to waiters by PK values.
                    distributeAnyResults(seg.waiters, pr.result,
                                         pr.processing_time_us);
                    // Propagate each waiter's matched slice to its followers.
                    for (auto* waiter : seg.waiters) {
                        for (auto* f : waiter->followers) {
                            f->result = waiter->result;
                            f->processing_time_us = waiter->processing_time_us;
                        }
                    }

                    // Update timing estimator for per-key cost. seg.n_keys is the
                    // distinct-key count (not the waiter count): findMany folds
                    // many keys into one waiter, so waiters.size() would undercount.
                    if (seg.n_keys > 0) {
                        estimator_.updateSqlTimingPerKey(
                            seg.plain_sql, seg.n_keys,
                            static_cast<double>(pr.processing_time_us) * 1000.0);
                    }
                }
            }

            // Update network time if single-entry batch
            if (entries.size() == 1 && !results.empty()) {
                estimator_.updatePgNetworkTime(
                    static_cast<double>(results[0].processing_time_us) * 1000.0,
                    estimator_.getRequestTime(entries[0]->single_sql));
            }

        } catch (...) {
            // On any failure — an acquire timeout (no conn acquired yet) or a
            // pipeline-wide error — propagate the exception to ALL waiters
            // (leaders + coalesced followers) so callers see a real error instead
            // of a silently-empty PgResult, and never hang. exitPipelineMode is
            // guarded: there is no connection on the acquire-timeout path.
            auto eptr = std::current_exception();
            if (guard) { try { guard->conn().exitPipelineMode(); } catch (...) {} }
            for (auto* e : entries) {
                e->error = eptr;
                for (auto* f : e->followers) f->error = eptr;
            }
            ++pg_writes_done_;  // a statement of the batch may have written
        }

        if (permit) permit->release();

        // Collect handles BEFORE resuming any — resuming a leader can destroy
        // its coroutine frame (symmetric transfer), invalidating followers
        // pointers on the leader's entry. Cancelled entries are deleted here
        // since their continuation will never run.
        std::vector<std::coroutine_handle<>> to_resume;
        std::vector<PgReadEntry*> to_delete;
        to_resume.reserve(entries.size() * 2);
        for (auto* e : entries) {
            if (e->cancelled) {
                to_delete.push_back(e);
            } else if (e->continuation) {
                to_resume.push_back(e->continuation);
            }
            for (auto* f : e->followers) {
                if (f->cancelled) {
                    to_delete.push_back(f);
                } else if (f->continuation) {
                    to_resume.push_back(f->continuation);
                }
            }
        }
        for (auto h : to_resume) h.resume();
        for (auto* e : to_delete) delete e;

        // Drain-or-chain — the clear-or-keep half of the pg_read_inflight_
        // latch invariant (proven at its declaration). More accumulated → fire
        // the next batch and KEEP the latch set; otherwise clear it. This runs
        // on the loop thread, so this read-modify-write of the latch cannot
        // race the leader's own clear in submitPgRead.
        if (!pg_read_batch_.entries.empty()) {
            firePgReadBatchNow();
        } else {
            pg_read_inflight_ = false;
        }
    }

    // =========================================================================
    // PG Write batch execution
    // =========================================================================

    io::detail::TrackedTask firePgWriteBatch(std::vector<PgWriteEntry*> entries) {
        // Keep the scheduler alive across the resume loop + drain-or-chain (see
        // firePgReadBatch): a resumed continuation may drop the last external
        // owner, and the chain below still touches `this`.
        auto self = this->shared_from_this();
        // Counted among the scheduler's fires (see firePgReadBatch).
        InflightGuard inflight{detached_inflight_};
        // `entries` is one group of a batch (firePgWriteBatchNow), in seq order.

        // Acquire inside the try (see firePgReadBatch). An escaped
        // PgPoolTimeout from pg_pool_->acquire() would be swallowed by the
        // TrackedTask and strand every batched waiter + follower forever.
        std::optional<typename ConcurrencyGate::Permit> permit;
        std::optional<typename PgPool<Io>::ConnectionGuard> guard;
        // Filled as the pipeline is read: a failure leaves the writes whose
        // end was read with their own result, known.
        std::vector<typename PgPool<Io>::ConnectionType::PipelineResult> results;
        auto deliver = [&] {
            for (size_t i = 0; i < results.size(); ++i) {
                entries[i]->result = std::move(results[i].result);
                entries[i]->processing_time_us = results[i].processing_time_us;
                for (auto* f : entries[i]->followers) {
                    f->result = entries[i]->result; // shared_ptr copy
                }
            }
        };
        try {
            permit.emplace(co_await pg_gate_.acquire());
            guard.emplace(co_await pg_pool_->acquire());
            auto& conn = guard->conn();

            conn.enterPipelineMode();

            for (auto* e : entries) {
                if (conn.ensurePreparedPipelined(e->sql, e->params.count()))
                    conn.pipelineSync();
                conn.sendPreparedPipelined(e->sql, e->params);
                conn.pipelineSync();
            }

            co_await conn.flushPipeline();

            // Prepare results are consumed in send order by readPipelineResults
            co_await conn.readPipelineResults(static_cast<int>(entries.size()), results);

            conn.exitPipelineMode();

            deliver();

        } catch (...) {
            // Propagate exception to the unresolved waiters instead of silent
            // PgResult{}: every one on the acquire timeout (no conn yet), those
            // whose end was not read on a pipeline error. The ticket goes on
            // before the exception_ptr is taken: every waiter and follower then
            // shares it.
            const auto unresolved = static_cast<uint32_t>(entries.size() - results.size());
            if (guard && unresolved > 0) settleUncertain(guard->conn(), unresolved);
            auto eptr = std::current_exception();
            if (guard) { try { guard->conn().exitPipelineMode(); } catch (...) {} }
            for (size_t i = results.size(); i < entries.size(); ++i) {
                entries[i]->error = eptr;
                for (auto* f : entries[i]->followers) f->error = eptr;
            }
            deliver();
        }
        ++pg_writes_done_;

        if (permit) permit->release();

        // Collect all continuation handles BEFORE resuming any.
        // Resuming a leader can destroy its coroutine frame (symmetric
        // transfer chain), which would make e->followers a dangling pointer.
        // Cancelled entries are deleted here since their continuation will
        // never run.
        std::vector<std::coroutine_handle<>> to_resume;
        std::vector<PgWriteEntry*> to_delete;
        to_resume.reserve(entries.size() * 2);
        for (auto* e : entries) {
            if (e->cancelled) {
                to_delete.push_back(e);
            } else if (e->continuation) {
                to_resume.push_back(e->continuation);
            }
            for (auto* f : e->followers) {
                if (f->cancelled) {
                    to_delete.push_back(f);
                } else if (f->continuation) {
                    to_resume.push_back(f->continuation);
                }
            }
        }
        for (auto h : to_resume) h.resume();
        for (auto* e : to_delete) delete e;

        // Writes submitted by the continuations above joined the batch: the
        // wave's last group sends it.
        endPgWriteUnit();
    }

    // =========================================================================
    // Single query execution (bootstrap / staleness / fallback)
    // =========================================================================

    // `entry` lives in the caller's frame (submitPgRead) until this completes.
    Task<PgResult> sendSinglePgRead(const PgReadEntry& entry) {
        // RAII permit: frees the in-flight slot on every exit — including a
        // throw from the estimator updates below, which are intentionally
        // outside the connection scope.
        auto permit = co_await pg_gate_.acquire();
        ++pg_reads_sent_;

        PgResult result;
        auto start = Clock::now();
        const char* timed_sql = entry.single_sql;
        int n_keys = 1;
        io::detail::StatementCost* timed = nullptr;

        try {
            // Inner scope: connection returned to the pool here, before the
            // estimator runs — preserves the pool turnover timing.
            auto guard = co_await pg_pool_->acquire();
            if (!entry.batch_keys.empty() && entry.batch_keys.size() > 1) {
                // Multi-key entry sent direct (Nagle leader or estimator
                // bootstrap): one ANY query carrying all its keys — exactly the
                // shape findManyRaw issued before fusion. `arr` is a local that
                // outlives the co_await below.
                timed_sql = entry.batch_sql;
                n_keys = static_cast<int>(entry.batch_keys.size());
                const char* sql = entry.batch_sql;
                timed = timeIfAsked(entry.cost, sql, true);
                auto arr = PgParams::buildArrayLiteral(entry.batch_keys);
                result = co_await guard.conn().queryParams(sql, arr);
            } else {
                // A lone key of a multi-key entry skips the array and uses
                // single_sql.
                const char* sql = entry.single_sql;
                timed = timeIfAsked(entry.cost, sql, false);
                result = co_await guard.conn().queryParams(
                    sql, entry.batch_keys.empty() ? entry.params : entry.batch_keys[0]);
            }
        } catch (...) {
            ++pg_writes_done_;  // the statement may have written
            throw;
        }
        if (wroteRows(result)) ++pg_writes_done_;
        if (timed) timed->take(result, n_keys);

        auto elapsed_ns = static_cast<double>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                Clock::now() - start).count());

        // Update timing estimator
        estimator_.updatePgNetworkTime(
            elapsed_ns, estimator_.getRequestTime(timed_sql));
        if (n_keys > 1)
            estimator_.updateSqlTimingPerKey(timed_sql, n_keys, elapsed_ns);
        else
            estimator_.updateSqlTiming(timed_sql, 1, 1, elapsed_ns);

        co_return result;  // ~permit releases the slot here (or on any throw above)
    }

    Task<PgResult> sendSinglePgWrite(PgWriteEntry entry) {
        auto permit = co_await pg_gate_.acquire();
        WriteDone done{pg_writes_done_};

        PgResult result;
        auto start = Clock::now();

        {
            auto guard = co_await pg_pool_->acquire();
            try {
                result = co_await guard.conn().queryParams(entry.sql, entry.params);
            } catch (...) {
                settleUncertain(guard.conn());
                throw;
            }
        }

        auto elapsed_ns = static_cast<double>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                Clock::now() - start).count());

        // Update timing estimator
        estimator_.updatePgNetworkTime(
            elapsed_ns, estimator_.getRequestTime(entry.sql));
        estimator_.updateSqlTiming(entry.sql, 1, 1, elapsed_ns);

        co_return result;  // ~permit releases the slot here (or on any throw above)
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    /// The shape `cost` when the statement about to be sent is to be timed,
    /// `sql` then switched to its timed form (the `= ANY` one for `batch`);
    /// null, `sql` unchanged, otherwise.
    static io::detail::StatementCost* timeIfAsked(io::detail::StatementCost* cost,
                                                  const char*& sql, bool batch) {
        if (!cost) return nullptr;
        const char* timed = batch ? cost->timedBatch() : cost->timedSingle();
        if (!timed || !cost->timesNext()) return nullptr;
        sql = timed;
        return cost;
    }

    /// Called from a handler on the write path: an uncertain failure gets the
    /// settle ticket of the connection that sent the write, and the ticket is
    /// queued. Reads never call it: they change nothing, there is nothing to settle.
    void settleUncertain(const typename PgPool<Io>::ConnectionType& conn,
                         uint32_t unresolved = 1) {
        try {
            throw;
        } catch (const PgUncertainError& e) {
            auto ticket = conn.settleTicket();
            if (ticket) ticket->unresolved = unresolved;
            e.attachSettleTicket(ticket);
            settle_queue_.enqueue(std::move(ticket));
        } catch (...) {}
    }

    /// Distribute an ANY-batch PgResult to individual waiters by matching PK
    /// column values. A single-key waiter (find) gets a zero-copy single-row
    /// sliceRow of its matching row (empty PgResult if absent). A multi-key
    /// waiter (findMany) gets a sliceRows view over EVERY row matching one of its
    /// keys. Matching is per-waiter, so a shared key's row fans out to each waiter
    /// that asked for it — and no waiter ever sees another caller's rows.
    void distributeAnyResults(std::vector<PgReadEntry*>& waiters,
                               PgResult& batch_result,
                               int64_t processing_time_us) {
        int n_rows = batch_result.valid()
            ? PQntuples(batch_result.raw()) : 0;

        // INVARIANT: the first vals.size() result columns are the PK columns in
        // key order — select_by_pk_batch must SELECT them first, matching the
        // column order keyValues()/buildArrayLiteral fold the keys in. The
        // single-key path relied on this already; multi-key fan-out now does too.
        // True iff row r equals the PK tuple `vals` (column-wise text compare).
        auto rowMatches = [&](int r, const std::vector<std::string>& vals) {
            for (size_t c = 0; c < vals.size(); ++c) {
                if (batch_result[r].rawValue(static_cast<int>(c))
                        != std::string_view(vals[c])) {
                    return false;
                }
            }
            return true;
        };

        // O(rows * keys * pk_cols) per waiter — typically small (< 100 total).
        for (auto* waiter : waiters) {
            waiter->processing_time_us = processing_time_us;

            if (!waiter->batch_key_values.empty()) {
                // findMany: collect every row matching any of its keys.
                std::vector<int> idx;
                for (int r = 0; r < n_rows; ++r) {
                    for (const auto& vals : waiter->batch_key_values) {
                        if (rowMatches(r, vals)) { idx.push_back(r); break; }
                    }
                }
                waiter->result = PgResult::sliceRows(batch_result, std::move(idx));
            } else {
                // find: first matching row, or empty.
                bool matched = false;
                for (int r = 0; r < n_rows && !matched; ++r) {
                    if (rowMatches(r, waiter->key_values)) {
                        waiter->result = PgResult::sliceRow(batch_result, r);
                        matched = true;
                    }
                }
                if (!matched) waiter->result = PgResult{};  // not found
            }
        }
    }

    // =========================================================================
    // State
    // =========================================================================

    Io& io_;
    std::shared_ptr<PgPool<Io>> pg_pool_;
    // In-flight PG budget. Reads and writes share it; a write batch takes at
    // most pg_write_fanout_ of it, leaving the rest to reads.
    ConcurrencyGate pg_gate_;
    TimingEstimator estimator_;

    // Connections a write batch may span: half the PG budget, so reads keep
    // the other half while writes wait on their commits.
    static size_t writeFanout(int max_concurrent) noexcept {
#ifdef RELAIS_BUILDING_TESTS
        if (write_fanout_override > 0) return std::min(write_fanout_override, kMaxWriteFanout);
#endif
        return std::clamp<size_t>(static_cast<size_t>(std::max(1, max_concurrent / 2)),
                                  1, kMaxWriteFanout);
    }
    size_t pg_write_fanout_;

    // Current accumulating batches (one of each at a time)
    PgReadBatch pg_read_batch_;
    PgWriteBatch pg_write_batch_;
    // Read batches formed so far: stamps each one's departure timer.
    uint64_t pg_read_departures_ = 0;

    // Nagle inflight latches — true while a direct send is in-flight, so
    // subsequent queries accumulate into the batch instead of each paying its
    // own round-trip.
    //
    // Invariant (pg_read_inflight_, mono-thread): a plain bool, never atomic.
    // Every read and write of it runs on the one loop thread, only at points
    // where no other coroutine can interleave — coroutines hand off
    // cooperatively at co_await, they never preempt — so there is no data race
    // and no memory ordering to enforce. Lifecycle:
    //   - Set true by the *leader*: the read that finds it false. The leader
    //     sends one query direct (bypassing the batch) and suspends on its RTT.
    //   - Reads arriving during that RTT find it true and accumulate into
    //     pg_read_batch_ (departure timer / size check fires the batch).
    //   - Cleared on the leader's resume (submitPgRead, success or throw) and,
    //     independently, at firePgReadBatch's tail once accumulation drains; a
    //     non-empty tail chains the next batch WITHOUT clearing, keeping the
    //     latch set across back-to-back batches.
    // The latch only ever *under*-gates: clearing it while work is still
    // pending costs at most one extra direct send on another pooled connection,
    // and reads are independent + idempotent, so that is correctness-neutral.
    // It can never stick true (no clear-site is skippable) nor deadlock.
    bool pg_read_inflight_ = false;
    // Writes go in waves, one at a time: a direct write (one unit) or the
    // groups of one batch (one unit each). Writes submitted during a wave
    // accumulate and depart together when its last unit ends, so the writes
    // in flight never hold more than pg_write_fanout_ PG slots and never touch
    // one row from two connections. Loop-thread only, like the latches.
    size_t pg_write_units_ = 0;

    // This scheduler's fires in flight (firePgReadBatch, firePgWriteBatch), a
    // diagnostic. Plain size_t: it is mutated only on the loop thread (an eager
    // fire start ++ via InflightGuard, its frame end --) and read on that
    // same thread — no synchronization needed.
    size_t detached_inflight_ = 0;

    // PG read statements sent (one per direct read, one per batch segment).
    // Loop-thread only, like the latches above.
    uint64_t pg_reads_sent_ = 0;

    // Write sequence counter
    uint64_t next_write_seq_ = 0;

    // Writes completed on this loop (result or error), including statements of
    // the read path that wrote. A read joins the direct read in flight
    // (pg_read_lead_) only while this still equals pg_read_lead_writes_, its
    // value when that read was sent: a write the caller awaited may postdate it.
    uint64_t pg_writes_done_ = 0;
    PgReadEntry* pg_read_lead_ = nullptr;
    uint64_t pg_read_lead_writes_ = 0;

    // Declared last: destroyed first, while the pool it reads is still held.
    io::detail::SettleQueue<Io> settle_queue_;

#ifdef RELAIS_BUILDING_TESTS
    friend struct ::relais_bench::BatchBenchAccessor;
#endif
};

}  // namespace detail

} // namespace jcailloux::relais::io::batch

#endif // JCX_RELAIS_IO_BATCH_SCHEDULER_H

# Changelog

## [Unreleased]

### Added

- **relais runs on your application's event loop.** Handlers call repositories
  on their own thread, without a hop between threads. One header per library,
  in `integration/`, which needs only that library:
  - **Drogon**: `attachDrogon(conninfo)`, before `drogon::app().run()`,
    attaches relais to every IO loop;
  - **trantor**: `attach(io, conninfo)` with an `io::TrantorIoContext`;
  - **asio and Boost.Asio**: `attach(io_context, conninfo)`, for an
    `io_context` that one thread runs;
  - **libuv**: `attach(io, conninfo)` with an `io::LibuvIoContext`.

  Tested with Drogon 1.9.13, trantor 1.5.28, asio 1.38.2, Boost 1.83 and
  libuv 1.53.0. On these loops, a query costs what it costs on relais's own,
  plus one system call on asio. See `docs/foreign-event-loops.md`.
- **`attach(io, conninfo, cfg)` and `attachHere(io, conninfo, cfg, on_ready)`**
  (`runtime/Attach.h`) attach relais to the loop of any `io::IoContext`: they
  check that the loop does what relais needs, open its pool and bind its
  thread. `attach` blocks, from another thread, until the pool has its first
  connections; `attachHere`, on the loop's own thread, returns at once and
  reports through `on_ready`. Destroying the returned `Attachment` detaches
  relais once the queries in flight have ended. Binding by hand
  (`PgPool<Io>::create`, then `PgProvider::init` on the loop thread) still
  works.
- **`relais::async(call, token)`** (`integration/asio.h`, `boost_asio.h`)
  awaits a relais call from asio, on the thread of an `io_context` relais is
  attached to, through any completion token:
  `co_await relais::async(UserRepo::find(id), asio::use_awaitable)`. Its
  signature is `(std::exception_ptr, T)`, as `co_spawn`'s. Cancelling it
  (`terminal` or `partial`) completes it at once with `operation_aborted` and
  leaves relais's cache valid. Needs asio 1.27 or Boost 1.82, or later.
- **Any other loop drives relais through one descriptor** (`integration/fd.h`,
  Linux): `attachHere(conninfo)` returns an `FdAttachment`, whose `fd()` the
  loop watches for reading, calling `poll()` when it is readable. GLib, Qt,
  libevent or `poll(2)` take a few lines each, and one more system call per
  query than an adapter. `io::EpollIoContext` gains the `fd()` and `poll()`
  this is built on.
- **`Repo::sweepAll()`** asks relais's maintenance thread for a pass of the L1
  sweep over the whole repository, entity and list caches, and returns at once.
  The pass removes what a sweep removes: expired entries, pages a write has
  invalidated, and, in a GDSF build, entries scored below the eviction
  threshold. It does not empty the cache. Without L1, it does nothing.
- **`HeapBytes<T>` weighs a type relais has no rule for** (GDSF builds). Its
  specialization, visible wherever the type is cached, returns what a value
  holds on the heap beyond `sizeof`, each block weighed by the `BlockWeigher`
  it receives: `block(p, n)` reads the room of the block at `p`, `unread<N>()`
  bounds a block of `N` bytes, up to 16 KiB, whose address is out of reach, and
  `w(member)` weighs a member by relais's rules. relais consults it before
  weighing a struct member by member, generated entities included, and
  refuses it for a type it weighs itself. See `docs/caching.md`.

### Changed

- **A query makes half the system calls.** On relais's own loop (`IoPool`), a
  query sent alone makes 4 system calls instead of 8, and 11 allocations
  instead of 17. Each PostgreSQL connection now holds two file descriptors:
  relais watches a duplicate of libpq's socket.
- **The `IoContext` contract changes for adapters.** relais no longer cancels
  a timer or arms one per query, and adds or removes watches only from tasks
  it posts: `TimerToken` and `cancelTimer` are no longer required, and what
  `postDelayed` returns is ignored. An adapter written for 4.0 still compiles,
  but must:
  - report a watched fd each time it is ready, until `removeWatch`: relais
    keeps one watch per connection for its whole life, so an adapter over
    one-shot waits (asio's `async_wait`) waits again after each call;
  - stop a watch by the time `removeWatch` returns: the deferred teardown that
    the 4.0 contract advised can disturb a new watch of the same fd number;
  - run a callback posted from a watch callback after that callback returns.

  Run `testing::IoContextConformance::runAll` again: it checks these rules.
  `checkCancelTimer`, `checkTimerArmCancelAtScale` and
  `checkRemoveWatchReentrant` are deprecated, and `runAll` no longer runs
  them. The optional members `pinThread` and `detached` let an adapter check
  the thread relais runs on, and drop relais's pending timers once it has
  left.
- **Requests no longer make system calls to free the L1's memory.** A value a
  request replaces, evicts or serves uncached is freed once no reader can
  still see it. To find out, the requests themselves scanned the threads,
  every few dozen such values, with a `membarrier` system call, which
  interrupts every core running a thread of the process: up to hundreds of
  thousands per second under a heavy load of writes. A background thread of
  relais's, `relais-clock`, now does it, at most once per millisecond while
  such values wait to be freed, and not at all at rest; a long sweep no
  longer holds back the release of what the other threads replace.
- **L1 reads no longer slow down while some threads hold several views at
  once**, as coroutines do that keep a view across a round trip to the
  database: each view those threads opened delayed the reads of all the
  others.
- **The L1 memory budget is now a cap** (`RELAIS_L1_MAX_MEMORY`, GDSF builds):
  the bytes the L1 holds, its cache and what it let go of but has not freed
  yet, stay under it. Bursts of writes took the L1 past it, and so did what
  writes replaced while a reader held a view for long. At the cap, a value
  read from the database is returned without being cached, and a write's row
  is not kept in L1, its previous copy evicted. The sweeps keep the cache a
  margin under the budget: `GDSFConfig::headroom`, 3 % by default, and more
  while values come in fast, as much as comes in before a sweep evicts as
  much, and as the L1 let go of but has not freed yet: **for the same budget,
  the cache holds a little less**, and less still under a heavy load of reads
  that miss or of writes. Above that level, a write
  keeps its row only if its score would keep it through the next sweep, as a
  value read from the database. The values served without being cached, until
  they are freed, are not bounded by it; the L1's tables keep within an eighth
  of it.
- **L1 ghosts weigh more, and sweep faster** (GDSF builds). A ghost, the
  count of reads the L1 keeps of a key it does not hold for its admission,
  takes 8 more bytes under jemalloc and mimalloc, 32 more under glibc,
  counted in the memory budget: under a budget of a few tens of megabytes,
  where ghosts can outnumber entries, the cache holds a little less. A sweep
  through many ghosts runs up to twice as fast.
- **An L1 table grows on relais's maintenance thread** (an L1 with GDSF or
  `l1_ttl`). The insertion that finds its bucket full no longer allocates the
  larger table: its key goes on in the bucket's overflow list, and the
  maintenance thread allocates the table, then copies into it the buckets no
  write copies first. At 4 million buckets, that allocation held the request
  6 ms under glibc and jemalloc, 85 ms under mimalloc. A table's growth now
  also ends when no write comes.
- **The L1's tables keep within an eighth of the memory budget** (GDSF
  builds). Past it, a table no longer grows: the keys of a full bucket go on
  in its overflow list, freed as they leave. A table never shrinks: grown for
  many small keys, it could take the whole budget and leave the cache empty.
- **The L1 weighs an entry by the time PostgreSQL takes to execute the
  statement that reads it** (GDSF builds): an entity by the read of a row by
  key, a list page by its own filters, sort and pagination. It weighed every
  entry of a repository by the wall time of its last misses, which under load
  measured the wait in the batch, up to 80 times the execution, and gave
  every page of a list the same cost. PostgreSQL reports the time in one more
  column, on the first execution of each statement and on one in 100 after
  it, which costs the server about 0.1 % more on the lightest reads; no
  extension or privilege is needed. `avgConstructionTime()` returns that time
  for a read by key.

### Deprecated

- **`purge()`**: use `sweepAll()`. It runs the same pass on the calling thread,
  which it blocks for the whole pass. Despite its name and the 4.0
  documentation, it never emptied the cache. It keeps its signature until 5.0,
  which removes it. `sweepAll()` returns nothing: neither the count of entries
  removed, nor a way to wait for the pass.
- **`Mapping::dynamicSize`**, a hand-written mapping's count of its entity's
  heap: specialize `HeapBytes<T>` for the entity's struct. relais still adds
  it to `memoryUsage()`, and warns of it at compile time; 5.0 removes it.

### Fixed

- **A connection waited until `acquire_timeout`, then failed, when libpq
  replaced its socket during the handshake.** Under `sslmode=prefer`, libpq's
  default, a failed TLS attempt is retried without TLS on a new socket: for
  instance when the process cannot read `~/.postgresql` (systemd's
  `ProtectHome`). relais now follows the new socket.
- **An idle connection the server had closed was still handed out**, and the
  query on it failed: after a server restart, an `idle_session_timeout`, or a
  proxy closing idle connections. relais now drops it as soon as the server
  closes it.
- **A large pipelined batch could stall until `query_timeout`**, then fail,
  when the server's results filled the receive buffer while relais was still
  sending.
- **A query whose coroutine was destroyed while it waited on PostgreSQL** left
  its connection in the pool with a callback into the freed frame. The
  connection is now closed.
- **`IoPool::stop()`, and its destructor, abandoned the work in flight**: a
  query, or work relais runs on its own, leaked with the worker's pool and
  connections. They now wait for it, each query bounded by its timeouts.
  `stop()` could also hang, when a worker went back to sleep before it saw the
  stop request.
- **A request could wait for a sweep of the L1 cache.** One database read in a
  few hundred swept an eighth of the L1 on the thread that made it, and every
  request of that loop waited for it: up to hundreds of milliseconds on a cache
  of millions of entries. The sweep now runs on a background thread of
  relais's, `relais-sweep`, which starts with the first repository that has
  something to sweep (an `l1_ttl`, or GDSF).
- **A sweep of the L1 cache could read freed memory, and crash**, when the L1
  table grew meanwhile (GDSF builds).
- **Under glibc, relais stalled the allocator every 100 ms** once a repository
  had an L1 cache, GDSF or not: it read the heap's statistics (`mallinfo2`),
  which holds up every thread that allocates meanwhile, for 6 to 25 ms at
  340 MB of heap and over 200 ms at 1.4 GB. relais no longer queries the
  allocator.
- **The L1 memory budget (`RELAIS_L1_MAX_MEMORY`, GDSF builds) did not measure
  the cache.** It read the process's heap: under mimalloc, or any allocator but
  glibc and jemalloc, it read nothing and never evicted; elsewhere, memory
  outside the cache counted against it, and could make the sweep evict the
  whole cache. It now counts the bytes the L1 holds, under any allocator: each
  block at the room the allocator reports for it. An allocator that reports
  only the bytes each block requests, not its size class (musl's malloc,
  mimalloc built in secure mode), leaves each block counted below the room it
  takes: relais then logs a warning as a budget is set. **Review its value**: a
  budget sized for the process now goes to the cache alone. `docs/caching.md`
  says what it counts and how to size it.
- **A memory budget without GDSF, or GDSF without a budget, went unnoticed.**
  The budget did nothing in a build without GDSF; a GDSF build without one
  evicted no entry by its score. relais now logs a warning as the first
  repository with an L1 is used.
- **GDSF weighed some entities as lighter than they are.** Their size, which
  `Entity::memoryUsage()` reports, left out `json_field` members and the
  strings of a `text[]`, so a heavy entity was kept before lighter ones. Every
  member now counts, at the room its blocks take (outside libstdc++, a tree or
  list node at the most room its block may take). A member whose room relais
  can neither read nor bound no longer compiles in a GDSF build; specialize
  `HeapBytes<T>` for its type, or for the type that holds it. Such a member
  is:
  - a type relais has no rule for (`std::shared_ptr`, another library's
    container…);
  - a struct whose members glaze's reflection does not see: one with a member,
    after the first, that has no default constructor (list its members in a
    `glz::meta`);
  - a container whose allocator is not `std::allocator` (`std::pmr`, a pool);
  - a `std::string` under libstdc++'s old ABI (`_GLIBCXX_USE_CXX11_ABI=0`);
  - a `std::unordered_map` or `std::unordered_set` (and multi) whose hasher or
    key equality holds state;
  - under libstdc++'s debug mode (`_GLIBCXX_DEBUG`), a `std::map`, `std::set`,
    `std::unordered_map` or `std::unordered_set` (and multi), a `std::list`,
    `std::forward_list`, `std::deque` or `std::vector<bool>`;
  - under a standard library other than libstdc++, a `std::unordered_map`,
    `std::unordered_set` (and multi), `std::deque` or `std::vector<bool>`, or a
    `std::map`, `std::set` (and multi), `std::list` or `std::forward_list` whose
    node is over 16 KiB or whose value is aligned beyond `operator new`'s
    default.
- **`purge()` could race with a concurrent sweep**, and a list page then served
  a stale result until its `l1_ttl`. It now waits for the sweep in progress.
- **A list page, or an entity's copy after an uncertain write, could be served
  stale until it expired or left the cache**, when the L1 table grew during a
  sweep.
- **Removing an entry from L1 could read freed memory**, and crash, when it
  raced a growth of the L1 table, in a repository keyed by an integer.
- **An L1 entry rewritten while the L1 table grew could lose the entries
  sharing its slot**, and a later growth could crash the process. Those
  entries read as absent until stored again, and the memory they held was
  never freed. A write could hit it in any build; in GDSF builds, the sweep
  as well.
- **`findMany()` and list pages stored what they read past the L1 memory
  budget** (GDSF builds). They now pass the same admission as `find()`: over
  the budget, or below the eviction threshold, a row or a page is returned
  without being cached, and its next reads count toward its admission.
- **A load that only wrote kept growing the L1 cache**: past its memory budget
  (GDSF builds), and with its expired entries, since only reads from the
  database brought on a sweep. Every write that stores its row in L1 now counts
  toward the next sweep, as a read does.
- **An L1 over its memory budget stayed over it until something was stored**
  (GDSF builds): only stores brought on a sweep, so a load of hits alone evicted
  nothing. relais's maintenance thread now reads what the L1 caches every
  100 ms, more often near the budget or while bytes come in fast, and sweeps
  until it is back under it.
- **The next sweeps evicted again what a sweep had evicted** while a reader
  still held a view of it (GDSF builds): an evicted entry is freed only once no
  reader holds it, and it counted against the memory budget until then. With
  views held across a database round trip, the L1 fell well under its budget.
  The budget now counts what the L1 caches: an entry leaves the count as it is
  evicted, and a value served without being cached does not count.
- **An L1 a little over its memory budget could stay over it** (GDSF builds):
  the eviction threshold missed the entries whose score lay in the upper third
  of the score range it picked, so a small overshoot evicted nothing until it
  grew past that range. The threshold now evicts every entry of the range it
  picks, and only those.
- **What the L1 let go of could stay allocated long after a sweep**: the
  entries writes replaced or removed, and the values served without being
  cached. Each sweep that removed entries, expired or evicted, held their
  release back further: after a busy spell, for thousands of writes and reads
  to come. Sweeps no longer delay it.
- **A value written often lost its rank in the L1 cache, however often it was
  read** (GDSF builds): each write took 5 % of the reads its copy had counted.
  A write now takes a sixteenth of one read: at equal reads, the value written
  more often is evicted first, and a value read more often keeps its rank. A
  write to a key the L1 counts reads of without caching it starts from those
  reads, not from one.
- **A view of the L1 could, rarely, have its value freed while it was held**,
  when threads opened and closed views at the same time: two views could share
  the one mark that kept what they read from being freed, and the first to
  close let it go. Each view now keeps what it reads until it closes.
- **A process aborted once 4096 threads that had read the L1 had ended**
  (`epoch: out of tickets`), as with a thread started per task: each thread
  kept one of the 4096 marks views take, for its next view, and its end did
  not give it back. A thread's end now gives it back.
- **A process aborted when it held 4096 views of the L1 at once**
  (`epoch: out of tickets`), as when as many coroutines each hold one across
  a round trip to the database. Views no longer have a fixed limit: the marks
  they take are added as needed and kept, 64 bytes each: 4096, or at most
  twice as many as views were ever held at once.
- **A process with more than 1024 threads alive at once that used the L1 read
  and wrote out of bounds, then aborted** (`number of threads: …, greater than
  max_num_threads: 1024`). The tables relais keeps per thread, for what
  the L1 lets go of, now grow as more threads are alive at once, and are kept.
- **ThreadSanitizer could report a data race in relais** as threads ended
  while others started: a thread that took the number another one gave back,
  the one the L1 tells its threads apart by, read what that thread wrote with
  it without the ordering the C++ memory model requires.
- **A pass over the L1 cache could crash, rarely** (GDSF builds): a sweep,
  `sweepAll()`, or the cleanup that follows an uncertain write, when a value
  read from the database counted a read on a key's ghost as the ghost left
  the cache.

## [4.0.0] - 2026-10-22

### Added

- **Every number type is accepted** as a query argument, unsigned integers
  included, and read by `get<T>`/`getOpt<T>` (`float`, `int16_t`, `uint64_t`…).
- **`findMany` on every preset.** `Uncached` repos gain it, same signature;
  without L1 the returned view owns its entities.
- **`Op::IS_NULL` list filter** (`filterable:<param>:is_null`): `true` selects
  rows where the column is NULL, `false` rows where it is not. The field must be
  a `std::optional`.
- **`countWhere(pred)`** returns the number of rows matching a `FilterSet`
  predicate, on every preset. It is not cached: each call queries PostgreSQL.
- **Uncertain writes are settled** (see Fixed). `uncertain_settle`
  (`PgPoolConfig`, `IoPoolConfig`) chooses how: `Terminate` (default), `Await`,
  `Delay` with `settle_delay`, or `Off`. See `docs/runtime.md › Settling an
  uncertain write`.
- **`client_check_interval`** (`PgPoolConfig`, `IoPoolConfig`; default 1 s) is
  sent as the session's `client_connection_check_interval`: the server aborts a
  statement whose client relais abandoned on a timeout. `0` sends nothing.
- **Now documented, hence covered by semantic versioning:** the log callback
  (`log::setCallback`), `io::whenAll`, `cache::GDSFPolicy::configure` and
  `maxMemory`, the `MetricsSnapshot` fields, `spec::sortBy`/`sortAsc`/`sortDesc`,
  `spec::parseSortField`, `spec::kMaxInListElements` (formerly in `detail`) and
  the `Version.h` macros.

### Changed (Breaking)

- **The public API is what `docs/api-reference.md` documents**; semantic
  versioning covers it and nothing else (`docs/api-reference.md › Stability`).
  Implementation types move to `detail` namespaces: `cache::detail::CacheTier`
  and `ChunkMap`, `io::detail::PgConnection` and `PgParam`,
  `io::batch::detail::BatchScheduler`, `list::detail::ListCache`,
  `ModificationTracker` and `Cursor`, `detail::PgRepo`, `LocalRepo`,
  `ListMixin` and `InvalidationMixin`, `runtime::detail::CachedClock`, among
  others. `PgProvider::bindBatcher` and `entityQueryParams`,
  `PgResult::sliceRow`/`sliceRows`/`pipelineAborted`, `TypedCursor::raw` and
  `Repo::ListTraits` are no longer documented.
- **The `FILTER(filters, name)` macro is removed**: write
  `filters.get<"name">()`, or `filters.template get<"name">()` in a template.
- **The repository API no longer depends on the preset.** Every method has the
  same signature, return type included, on `Uncached` and `Local`: changing
  `cache_level` never breaks compilation. `find`, `findJson` and `findBinary`
  now return `io::Immediate<…>` on `Uncached` too; code that names
  `io::Task<…>` for them switches to `io::Immediate<…>` or `auto`.
- **`sweep(chunk_id)` is no longer public API.** The library sweeps L1 itself;
  `purge()` clears the caches.
- **Query arguments form a closed set**, checked by `io::PgArg` (`queryArgs`,
  `PgParams::make`); see `docs/api-reference.md › Arguments`. An enum, alone or
  in an `optional`/`vector`, no longer compiles: pass `std::to_underlying(e)` or
  its database text.
- **Numeric columns are read strictly.** The whole value must parse as `T`:
  `get<int64_t>` on `12.5` (e.g. `avg()`) throws `PgError` instead of returning
  `12`. Read a `double` or cast in SQL.
- **`ListWrapper::total_count` and `count()` are removed**, and the
  `total_count` key leaves the JSON and BEVE output: `query()` left it at `0`,
  `fromRows` set it to the page size. Use `size()` for the page and
  `countWhere` for a total.
- **Generated entity headers must be regenerated**: they name helpers moved to
  `detail`, and the repositories use new SQL constants (`update_returning`,
  `update_returning_changes`, `delete_by_pk_returning`,
  `delete_with_partition_returning`). The generator now also rejects a filter
  parameter declared twice in one entity.
- **The entity generator rejects every annotation it does not recognize**: an
  unknown tag, a tag at the wrong level or a malformed one is an error, where it
  was ignored or read as something else. Tags run to the end of the comment:
  move a note on a member before `@relais`
  (`// assigned by the caller — @relais primary_key`).
- **`@relais table=` is required**: the table is no longer derived from the
  class name. `model=` and `raw_json` are removed; a `glz::raw_json` member is
  stored verbatim because of its type.
- **Writes in one batch keep their submission order only on the same row.**
  Concurrent writes now commit on several connections at once: two writes on
  different rows issued without a `co_await` between them (a parent row and its
  child in a `whenAll`) may commit in either order. Order dependent writes with
  `co_await`; see `docs/runtime.md › Write ordering`.
- **PostgreSQL 14 or later is required.**
- **`QueryValidationError::Type` gains `InvalidCursor`**, returned by
  `parseListQueryStrict` for a malformed `after` token (see Fixed). An
  exhaustive `switch` on it must handle the new value.
- **Keyset tokens are standard padded base64**: the encoder wrote `A` where
  padding belonged, so a token decoded to extra bytes. Tokens issued before 4.0
  may be rejected (always, for a single-column key): a client paginating across
  the upgrade restarts at page 1 with the tolerant parser, or gets
  `InvalidCursor` with the strict one.
- **Behind a transaction pooler, set `uncertain_settle = Delay`** and a
  `statement_timeout` on the role or database: the default `Terminate` ends the
  server backend that ran an uncertain write, which the pooler may have handed
  to another client since.

### Changed

- **A read identical to one already sent to PostgreSQL shares its result**
  instead of sending a second query. It is not merged if a write has completed
  since that read was sent.
- **Concurrent writes commit on several connections.** Writes submitted while
  others are in flight depart together, split by row over up to half of
  `max_concurrent` (4 connections by default), and PostgreSQL flushes their
  commits together instead of one after another. Writes never hold more than
  that half, so reads keep the rest during a write burst. Below
  `max_concurrent = 6` the split gains nothing and concurrent writes are slower
  than in 3.2.1, where they could take the whole budget: raise it for
  write-heavy loads.
- **A failed entity generation writes nothing.** It reports every error as
  `path:line:col: error: …`, then exits with status 1; the output directory
  stays as it was. See `docs/entities.md › When generation fails`.

### Removed

- **Redis and the L2 cache tier.** relais caches in process (L1) in front of
  PostgreSQL. Gone: the `Redis` and `Both` presets, `CacheLevel::L2` and
  `L1_L2`, `L2Format`, the `l2_*` fields and their `with_l2_*` modifiers, the
  L2 counters of `MetricsSnapshot`, `IoPoolConfig::redis` and
  `RedisWorkerConfig`, `PgProvider::redis`, `redisDynamic` and `hasRedis`,
  `invalidateListGroupByKey`, and the `io::Redis*` client and error types.
  Migrate `config::Both` and `config::Redis` to `config::Local`,
  `PgProvider::init(io, pool, nullptr, n)` to `init(io, pool, n)`, and
  `bindBatcher(batcher, with_redis)` to `bindBatcher(batcher)`. Instances that
  share rows see each other's writes after at most `l1_ttl`; see
  `docs/caching.md › Several instances`.

### Fixed

- **`InvalidateListVia` left L1 list pages stale when its resolver returned
  `std::nullopt`** (every group affected): only Redis pages were dropped. Every
  L1 page of the target list repo is now invalidated.
- **Floating-point values sent to PostgreSQL were rounded to 6 decimals**
  (`1e-7` became `0`), silently, while L1 kept the exact value; under a non-C
  `LC_NUMERIC` they were written with a decimal comma. Entity writes, filters
  and `queryArgs` now send the shortest text that reads back the same value.
  Values already stored are not repaired.
- **`size`, `purge` and `warmup` did not compile without L1**: absent on
  `Uncached`, a hard error on a list repo. They now return `0` or do nothing.
- **A list page could stay stale after a write of a row with NULL in a
  filtered column**: a `nin` filter with an empty set did not see the row, which
  SQL includes. `ne` and range filters no longer invalidate pages for such rows,
  which SQL excludes.
- **An uncertain write could leave L1 stale until `l1_ttl`**: the statement
  could still commit after the precautionary eviction, behind a read that
  cached the prior value. relais now waits until the write can no longer commit,
  then evicts again, one extra connection per event loop while it waits.
- **An uncertain `eraseWhere`, `patchWhere` or `claim` left the rows it changed
  in L1**, and an uncertain write could leave list pages and cross-invalidation
  targets stale, notably when the database rewrote the row (trigger, generated
  column). They are now invalidated, from the row as the database stored it.
- **A write in a concurrent batch could be reported committed while its commit
  failed** (deferred constraint, serialization failure), and its row cached; the
  next write of the batch received the error instead.
- **A batched write that committed threw `PgUncertainError`** when a later write
  of the same batch timed out. Only writes whose outcome is unknown throw.
- **When a connection died, calls waiting for one waited until
  `acquire_timeout`** and failed, though the pool could reconnect. A replacement
  is now opened for them.
- **Without GDSF (the default), L1 was never swept**: the list cache kept a copy
  of every written row, so memory grew and list reads slowed with every write,
  and expired entries never read again stayed in memory.
- **List and cross-invalidation after `update` and `erase` could miss the
  affected pages**: the row's old value came from its cached copy, stale if the
  row had changed elsewhere, and `update` took its new value from the caller's
  entity rather than the committed row (triggers, defaults). Both now come from
  the write itself, which also removes the read that preceded it.
- **`update` with `PopulateImmediately` cached the caller's entity**, not the
  row the database committed (triggers, rounding, `db_managed` columns), until
  `l1_ttl`. It now caches the committed row.
- **Two event loops writing the same row could leave L1 with the older row**,
  or with a deleted one, until `l1_ttl`, after `patch`, `upsert`, `insert` with a
  caller-assigned key or `update` with `PopulateImmediately`. L1 now keeps the
  last committed row, or nothing. An `insert` with a database-assigned key no
  longer caches its row: the first read fetches it.
- **A truncated or extended keyset token was served as page 1**, under a cache
  key naming another page, and `parseListQueryStrict` dropped an unreadable
  token. `Repo::Cursor::decode` now rejects a token whose decoded width is not
  the format's (`8 × (1 + N)` bytes, N the primary-key columns); the strict
  parser reports it as `InvalidCursor`, the tolerant parser serves page 1 under
  its own key.
- **List reads prepared a new statement per `limit`/`offset`** on every
  connection, without bound, and identical list reads in flight were never
  merged.
- **The entity generator misread ordinary C++ without an error.** A brace in a
  comment or a string literal, a brace-initialized member (`int64_t id{0};`), a
  `{` on its own line or a comment between the annotation and the struct could
  drop members, merge two structs or misname the entity; members of nested types
  were read as fields. Members are now read from the struct body only.
- **Two entities with the same class name overwrote each other's generated
  header.** This is now a generation error naming both.
- **`parseListQueryStrict` kept only 256 elements of a larger IN/NOT IN
  set**, silently: a truncated NOT IN returned rows the caller excluded. It now
  rejects a set above 256 distinct elements with `InvalidValue`;
  `parseListQuery` still keeps the first 256.
- **`log::setCallback` raced with the threads that log.** It can now be called
  from any thread at any time.

## [3.2.1] - 2026-09-27

### Changed

- **Low-level pipeline: `PgConnection::readPipelineResults(n)` reads `n`
  executions.** The result of a statement prepared by `ensurePreparedPipelined`
  is consumed with the execution it precedes; code that read it itself must
  stop.

### Fixed

- **Concurrent queries could receive another query's result, or an empty one,
  without error** (every version since 0.5.0-alpha.1). It took distinct queries
  run concurrently on a connection that had not prepared them yet, typically
  after startup or a reconnect, such as a `whenAll` of reads on different
  repositories or list pages. The wrong result could be cached in L1 and L2,
  and a write's `RETURNING` row or affected-row count could reach another
  caller. After upgrading, such entries remain in Redis until `l2_ttl` or their
  next invalidation; flush the repositories' keys to clear them at once.

## [3.2.0] - 2026-09-27

### Added

- **Every list operator on mapped enums.** A `@relais enum` field supports every
  filter operator (`in`/`nin` included) and `sortable`. Over HTTP the value is the
  database string; the strict parser rejects an unknown one.
- **`Via<Codec>` converter** for hand-written `Filter<>` and `Sort<>` on a mapped
  enum, with the generated `{Class}Mapping::{Field}Codec`.
- **`QueryValidationError::Type::InvalidValue`.** `parseListQueryStrict` rejects
  any filter value that does not parse; the tolerant parser still ignores it.

### Changed

- **Enums order by their underlying value everywhere.** Range filters, sorts,
  guards and `orderBy` on a mapped enum compare the underlying value, no longer
  the database string. Range filters and sorts on a mapped enum use an index
  built on the rank expression (see `docs/lists.md › Enum fields`).
- **List cache keys of enum filters change.** Existing Redis list entries filtered
  on an enum are no longer read and expire with their TTL.
- **A list L1 hit allocates nothing**, in `query()`, `queryJson()` and
  `queryBinary()`.
- **`ListQuery::groupKey()`/`cacheKey()` return a `std::string`** encoded on each
  call, no longer a `const std::string&`. The key format is unchanged.

### Fixed

- **Enum list filters shared one cache entry.** Two queries that differed only by
  an enum filter value were served the same page, in L1 and L2.
- **Mapped enum list filters returned no rows**, silently, and sorting on a
  mapped enum failed in PostgreSQL.
- **Redis list invalidation misread 2-byte and negative 8-byte values**, in
  filters and sort bounds, and misordered unsigned and negative floating-point
  ones; a stale page could be kept.

## [3.1.0] - 2026-09-24

### Added

- **Conditional writes: `patchIf`, `claim`, `patchWhere`.** A typed guard
  (`when(…)`) is checked by the database in the same statement as the write: on
  one row by key, on the first n matching rows (`Exact`/`UpTo`,
  `SkipLocked`/`Wait`, `orderBy`), or on every matching row. `nullopt` is a DB
  error, an empty result a refusal.
- **Relative updates: `increment`, `decrement`, `nowPlus`.** The value is computed
  in the database (`nowPlus` on its clock), in `patch` and in the conditional
  writes. Relative and conditional writes are never coalesced with an identical
  concurrent write.
- **Mapped enums in `set<F>`.** A `@relais enum=` field accepts its C++ enum value,
  as in guards; the DB string stays accepted.
- **`WriteMode` on `PgProvider::queryWrite`.** `Exclusive` runs a raw write once
  per caller; the default, `Idempotent`, may share the result of an identical
  concurrent write.

### Changed

- **`patch` no longer reads the row before writing.** With lists or
  cross-invalidation, the write statement itself returns the prior row.

### Fixed

- **Stale cache entries after concurrent writes across loops.** A read-fill racing
  a write on another loop, a `patch` racing a read, or a list page fetched during
  a write could leave the pre-write value cached until its TTL.

## [3.0.0] - 2026-07-11

### Changed (Breaking)

- **`IoPoolConfig` Redis settings grouped into `std::optional<RedisWorkerConfig>
  redis`.** `std::nullopt` selects L1-only — no `RedisPool` is built, no boot
  connect is attempted, `hasRedis()` reports `false`, and the L2 tier is bypassed
  (not stubbed to throw). The default stays an enabled localhost pool. Migration:
  `cfg.redis_host = h; cfg.redis_port = p` → `cfg.redis = {.host = h, .port = p}`;
  for L1-only, `cfg.redis = std::nullopt`.

### Fixed

- **`IoPool` L1-only now reports `hasRedis()==false`.** It previously always built
  a Redis pool and reported `hasRedis()==true`, forcing an L1-only deployment to
  reach a live Redis and misrouting the L2 tier when none was configured.

## [2.1.0] - 2026-07-11

### Added

- **Native `upsert(entity)`.** Atomic `INSERT … ON CONFLICT (pk) DO UPDATE …
  RETURNING` — insert when the primary key is absent, update every non-PK column
  when present, returning the committed row. Cache coherence and automatic
  list/cross-invalidation are identical to `update`. **Assigned-PK entities only**:
  a serial/`db_managed` PK has nothing to conflict on, so `upsert` is absent from
  the repository type.

## [2.0.0] - 2026-06-30

### Added

- **Client-side liveness timeouts (`query_timeout`, `acquire_timeout`).** Every I/O
  wait (PostgreSQL *and* Redis) and every connection acquire is now bounded by a
  client-side timer — `IoPoolConfig`/`PgPoolConfig`/`RedisPoolConfig` fields, defaults
  30 s / 5 s. A liveness backstop, not an SLA: it bounds a silently blackholed socket
  (dead network with no RST, frozen VM, firewall drop) that no server-side timeout
  catches. `0` disables it (discouraged). Prefer the `conninfo`
  `connect_timeout`/`keepalives`/`statement_timeout` for the normal cases; the client
  timer is the independent floor underneath them.

- **Automatic connection recovery.** A wait that trips its timer — or a connection
  that takes an RST — poisons that connection, and it is rebuilt. PG rebuilds
  *eagerly*: the next `acquire()` reconnects. Redis rebuilds *lazily*, off the cache
  self-heal pass a failed L2 eviction schedules (it reconnects the dead client before
  replaying); a read-only workload that never evicts keeps degrading its L2 reads to
  L3 until a write triggers the heal. Self-heal needs a reconnect factory: `IoPool`
  and `RedisPool::create` wire it; `RedisPool::fromClients` only if you pass one, else
  a dead client stays down.

- **Uncertain-write error category (`io::PgUncertainError`).** Base of
  `io::PgQueryTimeout` and `io::PgConnectionLost` (the connection dropped after the
  request was flushed). It marks a write whose database effect is *unknown* — it may
  have committed. The write path evicts the affected cache entries (L2 before L1) and
  rethrows, so no stale value survives an uncertain write. `io::RedisQueryTimeout` and
  `io::PgPoolTimeout` round out the typed error set.

### Changed (Breaking)

- **A failed read now throws instead of reporting "absent".** An entity or list read
  that hits a DB error (timeout, connection lost) propagates the exception; only a
  *successful* empty result means "not found" / an empty page. Previously a DB error
  was swallowed into `nullopt` / an empty page — a false 404. A Redis L2 read timeout
  is the sole degradation: it falls through to L3, not an error.

- **An uncertain write throws `io::PgUncertainError` instead of reporting failure as a
  value.** `update`/`patch`/`erase` reserve `nullopt` (and `insert` an empty view) for
  a *deterministic* failure (DB provably unchanged, retry-safe); a timeout or mid-write
  connection loss throws, with the affected caches already evicted. Migration: a caller
  that read `nullopt` as "the write failed, nothing changed" must now also catch
  `PgUncertainError` — under it, the write *may* have landed, so do not blindly retry a
  non-idempotent write.

- **`PgPool::create` takes a `PgPoolConfig` instead of `(min, max)`.** Only affects a
  bring-your-own-loop bootstrap (`IoPool` users are unaffected): pass
  `PgPool::create(io, conninfo, PgPoolConfig{.min_connections = …, .max_connections =
  …})`. This config is the seam where a foreign adapter wires its
  `acquire_timeout`/`query_timeout` — without it the adapter has no liveness backstop.
  `RedisPool::create` and `RedisPool::fromClients` gained an optional trailing
  `RedisPoolConfig` / reconnect factory (additive — existing calls still compile; pass
  the factory to enable Redis self-heal).

## [1.0.0] - 2026-06-24

### Added

- **Descriptor-tagged keyset cursor (`Repo::Cursor`).** `Repo::Cursor` is
  `list::spec::TypedCursor<Descriptor>`, obtained only through
  `Repo::Cursor::decode(token)` (the raw constructor is private). `.after()` and
  `ListQueryParams::cursor` take it, so handing one list's cursor to another
  list's query/builder is a compile error, not a runtime mis-decode. The base64
  wire token is unchanged (`view->cursor()` is still a `std::string`); the tag
  lives on the construction side only. Limit: `decode` does not verify a token's
  provenance — a well-formed token from another list still decodes (its keyset
  bytes are then meaningless), as the token is opaque and arrives off the wire.

- **Typed self-sealing list query builder.** `Repo::queryBuilder()` is the
  primary C++ construction path for a list query: `.filter<"name">(v)`,
  `.sortBy<"name", Dir>()` (and `.sortAsc`/`.sortDesc`), `.limit(n)`,
  `.after(cursor)`/`.offset(n)`, terminated by `.build()`. Filters and sort are
  set **by name, checked at compile time** (an unknown name is a `static_assert`,
  not a runtime miss); a `Sort<>` reorder can no longer silently bind the wrong
  column. `.limit()` is the trusted path — exact page size, no grid
  normalization. `.build()` is the single sealing point.

- **Cross-instance L2 coherence (`CacheConfig::l2_shared_across_instances`).**
  Topology flag, default `false`. Set it `true` when more than one process
  targets the same Redis: a Redis-side per-slot generation (versioned CAS)
  rejects any cache fill that straddles an invalidation on *any* instance,
  guaranteeing zero stale writes to L2 cross-process. The L2 hit stays a plain
  `GET` — the generation is consulted only at a miss-fill. `false`
  (single-instance) is the safe, zero-extra-Redis-cost default: coherence is
  process-local. Multi-instance with the flag off leaves a `l2_ttl`-bounded
  stale window on the rare straddling race.

- **`CacheConfig::recheck_slots_log2`** (default 12 → 4096 slots, 32 KB/repo) —
  sizes the process-local read-fill recheck table. It scales with write
  concurrency, not key count; a slot collision yields a pessimistic cache miss,
  never a stale read. Raise it for write-heavy repos where write concurrency
  approaches the slot count.

- **`l2_refresh_on_get` now covers multi-key reads.** When set, `findMany`
  refreshes the L2 TTL of every hit key in a single round-trip, mirroring the
  single-`get` behavior. Default `false` leaves `MGET` untouched.

### Changed (Breaking)

- **`update`/`updateJson`/`updateBinary` return `Task<std::optional<size_t>>`**
  (was `Task<bool>`) — rows affected (`0` = not found), `nullopt` = DB error,
  parity with the `erase` family. Migration: a former truthy `if (update(...))`
  must guard on `*r > 0` — an `optional` is truthy even at `0`.

### Changed

- **List queries are now sealed and immutable.** The construction type split in
  two: `Repo::ListQueryParams` (mutable — `filters`, `sort`, `limit`, `cursor`,
  `offset`; no key fields) and `Repo::ListQuery` (immutable, constructible only
  via `seal()`, const getters `.filters()`/`.sort()`/`.limit()`/`.cursor()`/
  `.offset()`/`.groupKey()`/`.cacheKey()`). `seal<Descriptor>(params)` — or
  `.build()` — computes both cache keys **once** from the final params. The
  manual `q.group_key = …` / `q.cache_key = …` assignment is removed: a query
  that reaches `query()` always carries keys consistent with its contents, by
  construction. `query()`/`queryJson()`/`queryBinary()` and
  `parseListQuery`/`parseListQueryStrict` now operate on `ListQuery` (sealed).
  `sortBy<"name", Dir>` is `consteval` (sort resolved by name at compile time).

- **Batch and predicate erase / invalidate.** Four set-oriented methods beside
  the per-id pair. `eraseMany(span<const Key>)` / `invalidateMany(span<const Key>)`
  take an enumerated, deduped key set; `eraseWhere(pred)` / `invalidateWhere(pred)`
  take a generated `FilterSet<E>` predicate (designated initializers) that resolves
  its own set server-side. `erase*` deletes from L3 and returns `optional<size_t>`
  rows deleted (`nullopt` = DB error, parité mono); `invalidate*` only evicts caches
  (rows persist) and returns `void`. The cascade collapses to one round-trip per
  tier — `eraseMany` is one `DELETE … WHERE pk = ANY RETURNING` + one batched
  `UNLINK`; cross-invalidation is deduplicated across the whole set. `eraseWhere`'s
  own-list invalidation is predicate-driven (one `RangeModification` L1 + one `EVAL`
  L2, O(1)/O(groups), filter-aware, never-miss — never `purgeAll`), not the resolved
  id set. `eraseMany`/`invalidateMany` need an L1-bearing repo and a `Key`;
  `eraseWhere`/`invalidateWhere` need `HasFilterSet<E>`; `erase*` needs `!read_only`.

- **Batch erase/invalidate detach their deferred cleanup.** `eraseMany`/
  `eraseWhere`/`invalidateMany`/`invalidateWhere` await only the critical pass —
  the entity-tier L2 `UNLINK`, L1 evict, and L1 list-tracker bump — then fire the
  cross-target invalidation and selective L2 list `EVAL`s fire-and-forget.
  Caller-visible `erase*` latency is one `DELETE` + one entity round-trip; the
  deferred L2 work no longer blocks the return. L1 list reads stay guarded (the
  `ModificationTracker` bump is in the critical pass); detached L2 list staleness
  is `l2_ttl`-bounded, unchanged.

- **Fewer round-trips on concurrent reads and batch invalidation.** Concurrent
  point reads (`find` + `findMany`) on the same table coalesce into one
  `WHERE pk = ANY` server round-trip with per-caller fan-out. Batch invalidation
  gathers its cross-target `UNLINK`s (M mono-key → one multi-key) and its L2 list
  `EVAL`s into a single flush instead of one round-trip each. PostgreSQL and Redis
  no longer share one concurrency budget — PG keeps its full connection pool under
  mixed load. No API change; identical results.

- **`nin` list filter operator (set anti-membership).** `filterable:nin` (alias `not_in`) is the logical inverse of `in`: it matches a column against *none* of a comma-separated value set, reusing the `in` parsing, canonicalization, binary format, and cache key. Element types, the 256 bound, and the compile-time `enum`/converter rejection are shared with `in`. SQL uses `!= ALL($n)` mirroring `= ANY($n)`. NULL column values match neither `in` nor `nin` (three-valued logic — `nin` is the negation of `in` only on non-NULL rows); the empty set is the universe (`nin {}` matches everything, opposite of `in {}`).

### Removed

- **Positional filter accessor `Filters::get<N>()` / `FilterTags::get<N>()`.**
  Filters are reachable only by name (`get<"field">()`, `.filter<"name">()`).
  The index was a footgun: slots follow alphabetical param-name order, never
  declaration order, so a numeric index silently bound the wrong filter on any
  reorder or addition. Generic iteration uses `std::get<I>(obj.values)` directly.

### Fixed

- **Read-fill race re-cached deleted entities.** A read whose L3 fetch straddled
  a concurrent `erase`/`invalidate` (mono or batch) wrote the just-deleted row
  back into L1 and L2 *after* eviction had cleared them, leaving a
  `l2_ttl`-bounded phantom until expiry. A process-local read-fill recheck
  (generation snapshot at the miss, recompare before the cache store) now skips
  the store on a straddling mutation — zero cost on cache hits, no per-entry
  metadata. Cross-instance L2 is closed under `l2_shared_across_instances` (see
  Added).

- **Static-destruction-order use-after-free in the epoch entity/list pools.** The
  per-repo `memory_pool` was constructed before its `ThreadIdPool` dependency
  (lazily created on the first retire), so at process exit the pool's destructor
  read a freed `ThreadIdPool`. The pool accessors now force the epoch and thread
  pool to construct first, guaranteeing reverse-order teardown.

### Documentation

- **Read-on-error contract.** `find`/`findJson`/`findBinary`/`findMany` collapse
  a DB error into the empty result, indistinguishable from a genuine miss; reads
  never throw. Distinguish the two via the raw `PgProvider` path, which rethrows
  `PgError`. Error visibility is a write-side guarantee (`erase*` → `nullopt`),
  not a read-side one.

## [0.5.0-alpha.8] - 2026-06-18

### Added

- **`findMany(ids)` batched multi-id read** on L1-bearing repos (`Local`, `Both`). Returns a guarded `MultiView<E>` where `view[i]` maps positionally to `ids[i]` (`nullptr` = absent in every tier, duplicate ids collapse to one entry). L1 misses are batched into one `MGET` (L2) and one `WHERE pk = ANY($1)` (L3) — one round-trip per tier, not N. L1 hits are zero-copy slot pointers pinned by a single batch `EpochGuard` and must not outlive the view; L2 warm-fills of L3 hits are detached (fire-and-forget).

## [0.5.0-alpha.7] - 2026-06-16

### Added

- **Per-model list page-size grids (`@relais_list limits=…`).** The grid is honored end-to-end at arbitrary length: the generator sorts and deduplicates it and emits `allowedLimits`/`defaultLimit`/`maxLimit` on the `ListDescriptor`, driving limit normalization (tolerant: round up, cap at `maxLimit`; strict: exact membership → `InvalidLimit`) and the canonical cache key. Omitting `limits=` yields `{10,25,50}`.

### Changed

- **Default list page size is now the descriptor's `defaultLimit`** (grid front) when a request omits the `limit` param, instead of the fixed `20`. Default-page cache entries keyed on the previous size become orphaned and expire at TTL.

## [0.5.0-alpha.6] - 2026-06-16

### Changed

- **glaze dependency bumped to v7.8.1** (from v7.0.2). `FIND_PACKAGE_ARGS` now requires a system glaze ≥ 7.8.

### Fixed

- **`EpollIoContext` use-after-free on watch self-removal.** A watch callback that calls `removeWatch(fd)` on its own handle — which relais does on connection EOF/error — erased the map node holding the `std::function` being invoked, freeing its captured state mid-call. The dispatcher now copies the callback onto the stack before invoking, keeping the target alive across self-removal.

### Added

- **`in` list filter operator (set membership).** `filterable:in` matches a column against a comma-separated value set (`?authors=1,2,3`), canonicalized (deduplicated, sorted) before use. Element types are `int64`, `int32`, `std::string`, and `bool`; `enum` and field converters are rejected at compile time. The set is bounded at 256 elements; an empty or all-invalid set leaves the filter inactive. SQL uses `= ANY($n)` with a single array param, kept consistent with the L1 and L2 membership paths.

- **Boolean parsing for HTTP list filters.** Boolean filter values — for `in` and scalar `eq` — accept the standard HTTP / HTML-form conventions case-insensitively (`true/1/t/yes/y/on`, `false/0/f/no/n/off`). Any other token leaves the filter inactive instead of defaulting to `false`; previously a `filterable` bool could never activate via HTTP.

- **`IoContext` conformance check C10 (`checkRemoveWatchReentrant`).** `removeWatch` must be safe to call from inside its own watch callback. Adapters that tear down loop-owned watch state synchronously fail `runAll` under ASan instead of corrupting memory; the rule is documented on the concept and in `docs/io-context-adapters.md`.

## [0.5.0-alpha.5] - 2026-06-11

### Added

- **Array column mapping (`T[]` ↔ `std::vector<T>`).** PostgreSQL array columns map to `std::vector<T>` for scalar `T` (`int*`, `double`, `bool`, `std::string`), read and write, with `text[]` quoting handled both ways. Unquoted `NULL` elements are rejected; arrays of structs stay on the `json_field` path. Unblocks `array_agg` read-only views as point-lookup entities.

- **Composite-key list pagination.** The keyset cursor spans every primary-key column, so an entity with a composite key (e.g. an all-PK junction) can carry a `@relais_list`. Key components must be integers; scalar-key cursors are unchanged.

## [0.5.0-alpha.4] - 2026-06-11

### Fixed

- **Entities with no updatable column failed to compile** (`no type named 'Field'`). A pure all-primary-key junction (e.g. `MemberRole(user_id, role_id)`) and a `@relais read_only` view have no fields to update, so the generator skipped the `Field` enum entirely — but `Entity<>` aliases `TraitsType::Field` unconditionally, so the entity could not be instantiated. The generator now always emits the enum, empty when nothing is updatable. Regression coverage: `tests/relais/test_repo_compile.cpp` (`[junction]`/`[readonly]`) with `TestAllPkJunction`/`TestReadOnlyView` fixtures
- **Malformed `SQL::update` for all-PK junctions.** With every column in the primary key, the `SET` clause was empty (`UPDATE t SET  WHERE …`) — a valid string literal that only fails when sent to PostgreSQL. `SQL::update`/`toUpdateParams` are now emitted only when a non-PK, non-`db_managed` column exists

### Changed

- **Full-update methods are gated on a new `HasFullUpdate` concept.** `update`, `updateOutcome`, `updateWithContext`, `updateJson`, and `updateBinary` are now absent (across every mixin layer) for entities with no updatable column, rather than failing to instantiate at the call site. `insert()`/`erase()` are unaffected; entities with updatable columns are unchanged

## [0.5.0-alpha.3] - 2026-06-10

### Fixed

- **Silent corruption on `update()` of a simple, caller-assigned primary key.** `updateOutcome` built UPDATE params from `toInsertParams` for non-tuple keys, which leads with the PK column, shifting every `SET` value by one slot against the generated `SET <non-pk>=$2.. WHERE <pk>=$1` layout. The first row written looked correct; later updates either failed silently or wrote the PK value into the adjacent column. Simple keys now use `toUpdateParams` unconditionally (same path as composite keys). `db_managed` PKs (e.g. `BIGSERIAL` ids) were unaffected — their PK is excluded from insert params too, so the two param sets coincided, which is why the suite never caught it. Regression coverage added via a non-`db_managed` single-key fixture (`tests/relais/test_simple_assigned_key.cpp`)
- **Generator dropped a field whose declaration carried a `(` in its trailing comment.** `_parse_members` excluded methods by testing the whole line for `(`; a field like `int64_t x = 0; // ... (idle)` was silently removed from the mapping (absent from INSERT, `fromRow`, …). The method/parenthesis test now runs on the code portion only (line truncated before `//` and `/*`); `@relais` tags are still read from the full line

## [0.5.0-alpha.2] - 2026-06-09

**Alpha release — API may change. Not recommended for production.**

### Added

- **Shared-nothing N-loop scaling** — run one event loop per core, each with its own pools; a request stays on its loop end to end. Throughput scales ~linearly with cores at unchanged per-request latency (single-loop is N=1). See `docs/runtime-and-threading.md`
- **`spawnOn`** (`runtime/Spawn.h`) — drive a lazy `Task` to completion on an event-loop thread from another thread (`Outcome<T>` result). Used to bootstrap pools from a startup thread
- **Run relais on a foreign event loop** — `IoContext` conformance harness (`testing/IoContextConformance.h`) + authoring guide (`docs/io-context-adapters.md`) to write and verify an adapter (e.g. Drogon/trantor), so relais co-locates on your framework's loops
- **Runtime & threading guide** (`docs/runtime-and-threading.md`), a Quick Start runtime section, and runnable `examples/` (CI-compiled: `event_loop_basics`, `iopool_nloop`)

### Changed (Breaking)

- **`PgProvider::init` must be called on the event-loop thread it serves** (providers are now `thread_local`, was process-global). Single-loop: call it on the loop thread; N-loop: once per loop. Debug builds assert this for adapters exposing `isInLoopThread()`
- **Custom `IoContext` implementations must add `postDelayed`/`cancelTimer`/`TimerToken`** — the concept now requires timer support (used by `BatchScheduler` for adaptive batch flushing). The bundled `EpollIoContext` already satisfies it

### Fixed

- **`IoPool` is now functional.** Announced in 0.5.0-alpha.1, it never compiled (missing `<condition_variable>`/`<mutex>` includes) and had a startup lost-wakeup; both fixed, and `BatchScheduler` no longer relied on an unsound `static_cast<EpollIoContext&>` (undefined behavior on any non-Epoll loop). Covered by `test_io_pool_integration`
- `PgProvider::init`: passing an explicit `nullptr` Redis argument no longer breaks template deduction

### Documentation

- README is now a concise hub pointing to topical guides under `docs/`; the generator/caching/invalidation/list manuals moved out of the monolithic README
- Clarified the generator's `entity::generated` namespace, the FetchContent `CMAKE_MODULE_PATH` step, the `glz::meta` ODR rule, and the relative-include path constraint
- Documented L1 bounds: `l1_ttl` is a staleness ceiling, GDSF only evicts when `RELAIS_L1_MAX_MEMORY` is set — `with_l1_ttl(0s)` without a budget is unbounded
- Corrected stale references (`DbProvider`→`PgProvider`, `list/decl`→`list/spec`, `--scan`/`--files`→`--sources`) and dropped the non-functional `@relais output=` annotation from docs

## [0.5.0-alpha.1] - 2026-05-19

**Alpha release — API may change. Not recommended for production.**

### Added

- **Lock-free L1 cache** — ParlayHash-backed `ChunkMap` with epoch-based reclamation; `find`/`insert`/`patch` return lightweight `EntityView` instead of `shared_ptr`
- **GDSF eviction** — size-aware L1 eviction via `RELAIS_GDSF_ENABLED` CMake option + runtime `RELAIS_L1_MAX_MEMORY` env var; score = access_count × avg_cost / memoryUsage; histogram-based threshold with three-zone eviction curve; inline decay during cleanup; access count persistence across upserts; ghost admission control under memory pressure (≥ 50%); cross-repo sweep coordination; zero overhead when disabled
- **Zero-copy RowView serialization** — `findJson()`/`findBinary()`/`queryJson()`/`queryBinary()` serialize directly from PgResult rows, skipping entity construction
- **Configurable L2 format** — `CacheConfig::l2_format`: `Binary` (BEVE, default) or `Json` for non-C++ interop
- **Composite primary keys** — `std::tuple`-based keys from multiple `@relais primary_key` fields with full CRUD and caching support
- **L2 declarative list caching** — Redis-backed list pages with selective Lua-based invalidation
- **Offset pagination** — `ListDescriptorQuery::offset`, mutually exclusive with cursor
- **Deterministic keyset cursor** — null-safe COALESCE sort with PK tiebreaker
- **Adaptive I/O batching** — `BatchScheduler` with Nagle-like strategy: first query immediate, subsequent batched during RTT
- **PostgreSQL pipeline mode** — batched reads via `ANY()` arrays, pipelined writes with sync-point error isolation
- **Redis command pipelining** — `RedisClient::pipelineExec()` queues N commands, single flush/read cycle
- **Write coalescing** — identical concurrent writes share a single DB round-trip; `WriteOutcome::coalesced` flag
- **Multi-worker I/O pool** — `IoPool` with per-worker event loop, connection pools, and batch scheduler; optional core pinning
- **`RedisPool`** — fixed-size connection pool with atomic round-robin dispatch
- **`EpollIoContext`** — production epoll event loop with timers and thread-safe `post()`
- **`TimingEstimator`** — adaptive RTT profiling for batch readiness heuristics (EMA, bootstrap, staleness detection)
- `ConcurrencyGate` coroutine semaphore for shared PG+Redis I/O budget
- `DetachedTask` coroutine type for fire-and-forget async work
- `Task::fromValue(T)` / `Task<void>::ready()` for pre-resolved coroutines
- `Immediate<T>` coroutine type — zero-allocation synchronous fast path for L1 cache hits; thread-local coroutine frame pool for the async path

### Fixed

- Use-after-free in async I/O callbacks: coroutine handle saved before `removeCurrentWatch()` destroys the enclosing lambda (PgConnection, RedisConnection)
- Inaccurate L1 memory accounting: ParlayHash internal allocations now charged to GDSF budget

### Changed (Breaking)

- **Return types**: `find`/`insert`/`patch` return `EntityView<Entity>` instead of `shared_ptr<const Entity>`
- **Serialization accessors**: `json()` returns `const std::string*`, `binary()` returns `const std::vector<uint8_t>*`; lazy init via atomic CAS
- **L1 backend**: ShardMap → lock-free ChunkMap; `l1_shard_count_log2` → `l1_chunk_count_log2`
- **Insert/update signatures**: take `const Entity&` instead of `shared_ptr<const Entity>`
- **`DbProvider::execute()`** returns `std::pair<int, bool>` (row count + coalesced flag)
- **`DbProvider::init()`** now requires an `io` context parameter
- **Composite keys**: `key()` returns `std::tuple`, SQL uses multi-column WHERE clauses
- **Partition key concept**: `HasPartitionKey` → `HasPartitionHint`
- **GDSF config**: `RELAIS_L1_MAX_MEMORY` CMake option → `RELAIS_GDSF_ENABLED` (compile-time toggle) + `GDSFConfig::max_memory` / `RELAIS_L1_MAX_MEMORY` env var (runtime budget); `GDSFPolicy::kMaxMemory` → `GDSFPolicy::enabled` + `GDSFPolicy::maxMemory()`
- **GDSF internals**: `GDSFScoreData` stores `atomic<uint32_t> access_count` (4 B) instead of `atomic<float> score` + `atomic<uint32_t> last_generation` (8 B); `GDSFConfig::correction_alpha` → `histogram_alpha`; `RepoRegistryEntry::repo_score_fn` removed
- **List cache keys**: canonical binary buffers replace XXH3 hashes (`query_hash` → `cache_key`)
- `InvalidationData`: `optional<shared_ptr<const T>>` → `shared_ptr<const T>`
- `Keyed`/`CreatableEntity` concepts no longer default `Key` to `int64_t`

### Removed

- `QueryCacheKey.h`, `QueryParser.h`
- `EntityWrapper::releaseCaches()`
- `CacheConfig::l1_cleanup_every_n_gets` / `l1_cleanup_min_interval`
- `shardmap` dependency (replaced by vendored ParlayHash)
- `GDSFPolicy::decay()`, `decayFactor()`, `generation()`, `tick()`, `correction()`, `updateCorrection()`, `pressureFactor()`
- `CachedRepo::repoScore()`, `CachedRepo::postCleanup()`
- `ListCacheConfig::cleanup_every_n_gets`

## [0.4.0] - 2026-02-17

### Added

- `column=` annotation in entity generator: maps C++ field names to different PostgreSQL column names (e.g. `// @relais column=product_name`), falls back to the C++ name when omitted

### Fixed

- `init_test_db.sh` migration directory path resolution

## [0.3.1] - 2026-02-17

### Fixed
- `patch` now uses explicit `RETURNING` column list instead of `RETURNING *`, ensuring consistent column ordering with `fromRow` index-based mapping

## [0.3.0] - 2026-02-17

### Added

- `sweep()` on CachedRepo and ListCache — single-shard cleanup that waits for the lock
- Symmetric sweep API on ListMixin:
    - Unified: `trySweep()`, `sweep()`, `purge()`
    - Entity only: `trySweepEntities()`, `sweepEntities()`, `purgeEntities()`
    - List only: `trySweepLists()`, `sweepLists()`, `purgeLists()`
- Compile-time test suites: `test_relais_base_compile`, `test_relais_repo_compile`
- `findBinary(id)` on RedisRepo and CachedRepo — returns raw BEVE bytes directly from Redis without deserialization

### Changed (Breaking)

All public API names have been shortened and aligned with SQL/STL/cache conventions.

**Class & file renames:**
- `Repository` → `Repo`, `BaseRepository` → `BaseRepo`, `RedisRepository` → `RedisRepo`
- `CachedRepository` → `CachedRepo`, `ListCacheRepository` → `ListCacheRepo`
- `repository_config.h` → `repo_config.h`

**CRUD methods:**
- `findById` → `find`
- `create` → `insert`
- `updateBy` → `patch` (partial update)
- `remove` → `erase`
- `updateFromJson` → `updateJson`, `updateFromBinary` → `updateBinary`
- `findByIdAsJson` → `findJson`

**Serialization accessors (EntityWrapper, ListWrapper, ListQuery):**
- `toJson()` → `json()`, `toBinary()` → `binary()`
- `getPrimaryKey()` → `key()`

**ListWrapper accessors:**
- `firstItem` → `front`, `lastItem` → `back`
- `totalCount` → `count`, `nextCursor` → `cursor`

**Cache management:**
- `invalidateL1` → `evict`, `invalidateRedis` → `evictRedis`
- `triggerCleanup` → `trySweep`, `fullCleanup` → `purge`
- `cacheSize` → `size`, `listCacheSize` → `listSize`

**Context variants (ListMixin, InvalidationMixin):**
- `removeWithContext` → `eraseWithContext`
- `updateByWithContext` → `patchWithContext`

### Removed

- `PartialKeyValidator` class (obsolete)

### Fixed

- `findJson` on RedisRepo was reading binary data as a JSON string when Redis stores BEVE

## [0.2.0] - 2026-02-16

### Added

- CMake `install()` rules with `find_package(jcailloux-relais)` support
- Package config with `find_dependency` for transitive dependencies
- `FIND_PACKAGE_ARGS` with minimum versions for shardmap (1.0) and glaze (7.0)

## [0.1.0] - 2025-02-16

Initial release.

### Features

- Header-only C++23 repository pattern with compile-time mixin composition
- Multi-tier caching: L1 (RAM via [shardmap](https://github.com/jcailloux/shardmap)), L2 (Redis), L3 (PostgreSQL)
- Cache presets: Uncached, Local, Redis, Both
- Cross-invalidation mechanisms
- List caching with declarative filters and sorts
- Async I/O layer (PostgreSQL + Redis)
- Entity generator: `relais_generate_wrappers()` CMake function
- Partition key support for PostgreSQL partitioned tables

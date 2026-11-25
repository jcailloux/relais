# API Reference

The public API of relais in one file: every repository method, every `CacheConfig` field and preset, the invalidation descriptors, the list/query types, the entity surface and concept hierarchy, the runtime/I/O layer, and the `@relais` annotation index. Each entry is terse and uniform — signature, return, constraints (`requires` + config gating), one-line semantics, and which presets/tiers expose it — and links back to the guide that explains the *why*.

> **This file is the single source of truth for signatures.** The guides teach and give examples; they link here rather than restate a signature. Annotations are the one exception: their canonical home is [entities.md](entities.md), and the [Annotations](#annotations) section here is only an index.
>
> Reads return a borrowed, epoch-guarded view (`cache::CacheView<E>`, or `MultiView<E>` for `findMany`) — never a `shared_ptr` or owning handle. See [Reads](#repository-api).
>
> **Semantic versioning covers what this file documents.** The rest of the headers is implementation and may change in any release: see [Stability](#stability).

New to relais? Read [concepts.md](concepts.md) first for the mental model, then use this file as a lookup. Section anchors are stable (`#repository-api`, `#cacheconfig`, `#invalidation-descriptors`, `#list-and-query-api`, `#entity-and-concepts`, `#runtime-and-io`, `#annotations`, `#stability`) — guides link at the section level plus the method name.

## Contents

1. [Repository API](#repository-api) — every method on the final `Repo` (reads, writes, conditional writes, deletes/invalidation, list, maintenance, metrics) and its type aliases.
2. [CacheConfig](#cacheconfig) — cache level, TTL, sizing, update strategy: all fields, presets, `consteval with_*()` modifiers, the L1 memory budget, and `HeapBytes<T>`, which weighs a type relais has no rule for.
3. [Invalidation descriptors](#invalidation-descriptors) — the four `Invalidate*` templates, resolver contracts, `InvalidationData`, `ListInvalidationTarget`, and wiring.
4. [List and query API](#list-and-query-api) — `ListDescriptor`, filter operators, sort directions, the fluent builder, `ListQuery`/`ListQueryParams`/`TypedCursor`, HTTP parsers, and `FilterSet`.
5. [Entity and concepts](#entity-and-concepts) — the `Entity<Struct, Mapping>` surface, partial-update factories, guards and ordering, and the full concept hierarchy (what each requires, what each enables).
6. [Runtime and I/O](#runtime-and-io) — `attach`/`attachHere` and the `Attachment`, the integrations (Drogon, trantor, asio, libuv, one descriptor) and `relais::async`, `IoPool`/`IoPoolConfig`, the `Task`/`Immediate`/`DetachedTask` family and `whenAll`, `Outcome`, `spawnOn`, the `IoContext` concept and its conformance harness, `PgProvider` with its result/error types, and the log callback.
7. [Annotations](#annotations) — index of `@relais` annotations (canonical home: [entities.md](entities.md)).
8. [Stability](#stability) — what semantic versioning covers, what it does not, and the version macros.

---

## Repository API

The `Repo<E, Name, Cfg, Invalidations...>` class is the single user-facing type. It assembles a compile-time mixin tower (`PgRepo` → `LocalRepo` → `ListMixin` → `InvalidationMixin`) selected by `Cfg.cache_level` and entity traits; every method below is reached through name-hiding on this final class.

Three contracts hold across the whole surface:

- every method is **`static`**;
- **the API does not depend on the preset**: every method below has the same signature, return type included, on `Uncached` and `Local`, so changing `Cfg.cache_level` never breaks the caller's compilation. Only the entity (`HasListDescriptor`, `HasFieldUpdate`, …) and `Cfg.read_only` gate a method;
- reads return **`io::Immediate<...>`** (resolved without a coroutine frame when L1 holds the value), writes return **`io::Task<...>`**; `co_await` consumes both.

### Type aliases

`Repo` re-exports these from the active base layer.

| Alias | Definition | Notes |
|---|---|---|
| `EntityType` | `E` | The entity wrapper type. |
| `KeyType` | `decltype(declval<const E>().key())` | Auto-deduced primary (or composite) key. |
| `WrapperType` | `E` | Same as `EntityType`. |
| `FindResultType` | `cache::CacheView<E>` | The guarded view `find` resolves to. |

> List configs additionally expose `ListQuery`, `ListQueryParams`, `QueryBuilder`, `Cursor`, `ListResult`, `ListDescriptorType`; all but `ListResult` are distinct per repo (see [Repo re-exports](#repo-re-exports-list-enabled-config)).

### Reads

Single-key reads resolve to an **epoch-guarded `cache::CacheView<E>`** (defined in `cache/CacheView.h`) — a borrowed view over a cache slot, never a `shared_ptr`/`EntityPtr`. An `EpochGuard` inside it defers reclamation of that slot's *epoch* (a reclamation generation) for the view's lifetime: safe to hold across `co_await`, but a long-lived view delays memory reclaim, so scope it to the request. `if (!view)` means not-found; `operator*`/`operator->` dereference the entity. `findMany` returns a **`cache::MultiView<E>`** — the batch analogue: one epoch guard over N slots, indexed `view[i]` (`nullptr` = absent). `findJson`/`findBinary` return serialized bytes **by value**.

| Method | Returns | Constraints | Notes |
|---|---|---|---|
| `find(const Key& id)` | `Immediate<CacheView<E>>` | — | L1 hit resolves synchronously (no coroutine frame); miss reads the database and fills L1. |
| `findJson(const Key& id)` | `Immediate<std::string>` | — | Empty string if absent. Serializes the entity on each call; the bytes are not cached. |
| `findBinary(const Key& id)` | `Immediate<std::vector<uint8_t>>` | `HasBinarySerialization<E>` | Empty vector if absent. Serializes the entity on each call, like `findJson`. |
| `findMany(std::span<const Key> ids)` | `Immediate<cache::MultiView<E>>` | — | `view[i] ↔ ids[i]` (`nullptr` = absent). Dedups input; L1 hits are zero-copy (all-hit is frameless), the rest fold into one `WHERE pk = ANY($1)`. Without L1, the view owns its entities. |

`countWhere` counts the rows matching a [`FilterSet<E>`](#filterset--predicate-aggregate-for-the-where-variants) predicate, e.g. `repo.countWhere({.author_id = 42})`:

```cpp
template<typename Pred = FilterSet<E>>
static Task<size_t> countWhere(Pred pred);
```
- **requires**: `HasFilterSet<E> && std::same_as<Pred, FilterSet<E>>`; available on `read_only` repos and on every preset.
- **semantics**: one `SELECT count(*) … WHERE pred`, never cached (empty predicate: the whole table). Identical counts batched together share one query.

> `co_await Repo::find(id)` completes synchronously on an L1 hit and suspends on a database read. See [caching.md](caching.md) for the epoch/eviction model.

> **Reads throw on a DB error; a write reports a *deterministic* one as a value.**
> `find`/`findJson`/`findBinary`/`findMany`/`countWhere` **propagate** a database error (timeout,
> connection lost) — only a *successful* empty result means "not found" (empty
> `CacheView`/`MultiView`, empty string/vector), so a read never disguises a failure
> as a miss (no false 404). On the write side,
> `nullopt` (and `insert`'s empty view) means a **deterministic** failure — the DB
> provably rolled back, safe to retry; an **uncertain** write (a timeout, or a
> connection dropped mid-request) instead **throws `io::PgUncertainError`** after
> evicting the affected caches, because it may have committed. So every `nullopt`
> below is the deterministic-failure sentinel, never the maybe-committed one. See
> [runtime.md › Liveness & failure semantics](runtime.md#liveness--failure-semantics).

### Writes

Available only when `!Cfg.read_only`. Each write flows down the full chain: database commit → L1 store/evict → list invalidation → cross-invalidation. Write coalescing (identical SQL+params) propagates a `coalesced` flag so upper layers skip redundant cache ops; relative and conditional writes are never coalesced.

| Method | Returns | Constraints | Notes |
|---|---|---|---|
| `insert(const E& e)` | `Task<CacheView<E>>` | `MutableEntity<E> && !Cfg.read_only` | Empty view on error. Populates L1 when the caller assigns the key; with a database-assigned key the row is returned uncached and the first read fetches it. Notifies lists. |
| `update(const Key&, const E&)` | `Task<std::optional<size_t>>` | `MutableEntity<E> && HasFullUpdate<E> && !Cfg.read_only` | Rows affected (`0` = not found), `nullopt` = DB error. Strategy via `Cfg.update_strategy`: `InvalidateAndLazyReload` (evict) vs optimistic write-through. With lists or cross-invalidation the statement also returns the prior and committed rows, so both versions are invalidated without a pre-read. |
| `updateJson(const Key&, std::string_view)` | `Task<std::optional<size_t>>` | `MutableEntity<E> && HasFullUpdate<E> && !Cfg.read_only` | Parses JSON → `update`. `nullopt` on parse failure or DB error. |
| `updateBinary(const Key&, std::span<const uint8_t>)` | `Task<std::optional<size_t>>` | `… && HasBinarySerialization<E> && !Cfg.read_only` | Parses BEVE → `update`. `nullopt` on parse failure or DB error. |
| `patch(const Key&, Updates&&...)` | `Task<CacheView<E>>` | `HasFieldUpdate<E> && !Cfg.read_only` | Variadic field updates ([factories](#partial-updates)), ≥1 required, in one statement. Empty view if absent or on DB error. Stores the committed row through L1; with lists or cross-invalidation the statement also returns the prior row, so both versions are invalidated without a pre-read. |
| `upsert(const E& e)` | `Task<CacheView<E>>` | `UpsertableEntity<E,Key> && HasUpsertSql<E> && !Cfg.read_only` | Insert-or-update on the PK (`ON CONFLICT DO UPDATE … RETURNING`). **Assigned-PK entities only** (absent for serial PK). Store-through of the committed row; coherence & list/cross-invalidation identical to `update`. |

> `HasFullUpdate<E>` = generator emitted `toUpdateParams` (false for all-PK junction tables, so `update`/`updateJson`/`updateBinary` are cleanly *absent* there — `patch` still works via `HasFieldUpdate`).
> `upsert` additionally needs a **caller-assigned** PK: a serial/`db_managed` PK isn't in the INSERT column list, so `HasUpsertSql` is unsatisfied and `upsert` is cleanly *absent*. Guide: [caching.md › Insert-or-update](caching.md#insert-or-update-with-upsert).

### Conditional writes

The database checks a guard and writes in one statement, under the row lock; the
result distinguishes a refusal (empty) from a DB error (`nullopt`). All require
`HasFieldUpdate<E> && !Cfg.read_only`, run as `WriteMode::Exclusive` (never
coalesced), and propagate `io::PgUncertainError`. `Guards` and `OrderBy` are built
by the factories of [Guards and ordering](#guards-and-ordering) (namespace
`jcailloux::relais::entity`); options and results live in
`repository/ConditionalWrite.h` (namespace `jcailloux::relais`).

```cpp
template<typename... Gs, typename... Us>
static Task<std::optional<CacheView<E>>> patchIf(const Key& id, const Guards<Gs...>& guard, Us&&... updates);

template<WhereOptions O = {}, typename... Gs, typename... Us>
static Task<ResultFor<E, O.returns>> patchWhere(const Guards<Gs...>& pred, Us&&... updates);

template<ClaimOptions O = {}, typename... Gs, typename... Us>
static Task<ResultFor<E, O.returns>> claim(const Guards<Gs...>& pred, size_t n, Us&&... updates);

template<ClaimOptions O = {}, typename... Gs, typename... Ks, typename... Us>
static Task<ResultFor<E, O.returns>> claim(const Guards<Gs...>& pred, const OrderBy<Ks...>& order,
                                           size_t n, Us&&... updates);
```

| Method | `nullopt` | Empty / `0` | Value |
|---|---|---|---|
| `patchIf` | DB error | empty view: guard false or row absent (not distinguished) | the committed row (view) |
| `patchWhere` | DB error | no row matched | per `O.returns` (default `Count`) |
| `claim` `Exact` | DB error | fewer than `n` candidates: nothing written | exactly `n` rows, in order |
| `claim` `UpTo` | DB error | no candidate | 1 to `n` rows, in order |

| Type | Definition |
|---|---|
| `Returns` | `Count` (row count) · `After` (each committed row) · `Changes` (each row before and after) |
| `ClaimMode` | `Exact` (n rows or none) · `UpTo` (at most n) |
| `Lock` | `SkipLocked` (pass over a locked candidate) · `Wait` (wait, re-check, pass over if no longer matching) |
| `WhereOptions` | `{ Returns returns = Count; }` |
| `ClaimOptions` | `{ ClaimMode mode = Exact; Lock lock = SkipLocked; Returns returns = After; }` |
| `Change<E>` | `{ E before; E after; }` |
| `ResultFor<E, R>` | `optional<size_t>` (`Count`) · `optional<vector<E>>` (`After`) · `optional<vector<Change<E>>>` (`Changes`) |

- **options**: NTTPs with designated initializers, e.g. `claim<{.mode = ClaimMode::UpTo, .lock = Lock::Wait}>(…)`.
- **ordering**: `claim` without `order` takes rows in primary-key order; `order` is always closed by the primary key, and results come back in the order.
- **`n == 0`**: `claim` returns empty without a query.
- **rows**: `patchWhere`/`claim` return entities by value, not views.
- **cache**: `patchIf` settles like `patch`; a refusal or DB error leaves the cache untouched. `patchWhere`/`claim` evict the entities and list pages before returning, cross-targets detached. Uncertain: every cached row the write may have changed is evicted, then again once the write is settled ([runtime.md › Settling](runtime.md#settling-an-uncertain-write)).

Guide: [conditional-writes.md](conditional-writes.md).

### Deletes & invalidation

`erase`/`eraseMany`/`eraseWhere` remove rows from the database **and** evict L1. `invalidate`/`invalidateMany`/`invalidateWhere` evict L1 **without** touching the database (a later read repopulates). Deletes require `!Cfg.read_only`; invalidations do not. The batch/predicate paths await the L1 entity and list eviction, and fire the cross-invalidation detached.

| Method | Returns | Constraints | Notes |
|---|---|---|---|
| `erase(const Key& id)` | `Task<std::optional<size_t>>` | `!Cfg.read_only` | Rows deleted (`0` = not found), `nullopt` = DB error. Uses the L1 partition hint when available. With lists or cross-invalidation the statement also returns the deleted row, so its pages and targets are invalidated without a pre-read. |
| `eraseMany(std::span<const Key> ids)` | `Task<std::optional<size_t>>` | `!Cfg.read_only` | Count deleted; `nullopt` = DB error, `0` = no match. Dedups input; `DELETE … RETURNING` drives eviction (no extra read). Lists invalidated. |
| `invalidate(const Key& id)` | `Task<void>` | — | Evicts L1 (+ cross-inval at top). Lists left intact. |
| `invalidateMany(std::span<const Key> ids)` | `Task<void>` | — | Best-effort. Materializes each via the read path, then evicts entity tier (rows still exist). Missing id → no-op. |

`eraseWhere`/`invalidateWhere` take the generated named `FilterSet<E>` aggregate via designated initializers, e.g. `repo.eraseWhere({.author_id = 42})`.

```cpp
template<typename Pred = FilterSet<E>>
static Task<std::optional<size_t>> eraseWhere(Pred pred);

template<typename Pred = FilterSet<E>>
static Task<void> invalidateWhere(Pred pred);
```
- **returns**: `eraseWhere` → count deleted across all `K_pg`-bounded `DELETE` chunks, `nullopt` on DB error; `invalidateWhere` → `void` (best-effort).
- **requires**: `HasFilterSet<E> && std::same_as<Pred, FilterSet<E>>`; `eraseWhere` additionally `!Cfg.read_only`.
- **semantics**: `eraseWhere` deletes matching rows then evicts the entities + one filter-aware predicate list invalidation (O(1)). `invalidateWhere` resolves the set via `SELECT … WHERE pred` and evicts the entities only (oracle `invalidateWhere(P) ≡ invalidateMany(ids)`).
- **availability**: any `Cfg`; the list-invalidation portion is active only when the entity has a `ListDescriptor` and the preset is `Local`.

> **Never a cache-wide clear on invalidation.** Batch and predicate paths point-evict the exact affected keys; unrelated hot entries are untouched.

### List

Present only when the entity declares a `ListDescriptor` (the `ListMixin` layer). Brief — see [lists.md](lists.md) for query construction, cursors, and bounds.

| Method | Returns | Notes |
|---|---|---|
| `query(const ListQuery& q)` | `Immediate<ListResult>` (`ListResult = CacheView<ListWrapper<E>>`) | Paginated, L1-cached; L1 hit zero-overhead. Also `queryJson` → `Immediate<std::string>` and `queryBinary` → `Immediate<std::vector<uint8_t>>` (the latter `requires HasBinarySerialization<E>`), serving serialized pages. |
| `queryBuilder()` | `QueryBuilder` (noexcept) | Fluent, name-checked builder: `.filter<"...">().sortDesc<"...">().limit(n).after(cursor).build()` seals a `ListQuery`. |
| `listSize()` | `size_t` (noexcept) | L1 list-cache entry count (`0` when no L1). |

> CRUD methods (`insert`/`update`/`erase`/`patch`) and the conditional writes (`patchIf`/`patchWhere`/`claim`) are intercepted here to invalidate list caches automatically (`ModificationTracker` bump — the list cache's monotonic generation counter).

### Maintenance & metrics

| Method | Returns | Notes |
|---|---|---|
| `name()` | `const char*` (constexpr) | The compile-time repo name. |
| `config` | `static constexpr CacheConfig` | The `Cfg` NTTP (data member, not a call). |
| `size()` | `size_t` | L1 entity-cache entry count; `0` without L1. |
| `sweepAll()` | `void` | Asks relais's maintenance thread for a pass of the L1 sweep over every chunk of the entity (and list) caches, and returns at once. The pass removes what a sweep removes: expired entries and pages, pages a write has invalidated, and, in a GDSF build, entries scored below the eviction threshold. It does not empty the cache. A call made while the repository's pass waits to start adds nothing to it. No-op without L1. |
| `purge()` | `size_t` | **Deprecated**, removed in 5.0: use `sweepAll()`. Runs the same pass on the calling thread, which it blocks for the whole pass; returns the entries removed, `0` without L1. It does not empty the cache. |
| `warmup()` | `void` | Prime the L1 entity (and list) caches at startup; no-op without L1. |

```cpp
#if RELAIS_ENABLE_METRICS
static cache::MetricsSnapshot metrics();   // aggregated L1/list/sweep counters
static void                  resetMetrics();
#endif
```
- **availability**: `metrics`/`resetMetrics` exist **only** when the CMake option `RELAIS_ENABLE_METRICS` is `ON` (default `OFF`). The snapshot fields populate per active cache (L1 entities, L1 lists) plus the global sweep counters; without L1 they stay zero.

`cache::MetricsSnapshot` (`cache/Metrics.h`), all counters `uint64_t`:

| Member | Meaning |
|---|---|
| `l1_hits` / `l1_misses` | Entity lookups served by L1 / sent to the database. |
| `list_l1_hits` / `list_l1_misses` | The same for list pages. |
| `sweep_count`, `sweep_total_ns`, `sweep_last_ns`, `sweep_max_ns` | L1 maintenance sweeps of the process: count, then total, last and longest duration. |
| `l1HitRatio()` / `listL1HitRatio()` | `double`, `0` before any lookup. |
| `sweepAvgUs()` | `double`, mean sweep duration in µs, `0` before any sweep. |

<details><summary>Public-but-internal members (not part of the supported surface)</summary>

The mixin layers also expose a few `public` methods that exist for cross-invalidation wiring or debugging, not for application use: `invalidateAllListGroups()` (every list page, the full-pattern target of `InvalidateListVia`), `notifyCreated`/`notifyUpdated`/`notifyDeleted` (list-cache notifications behind `InvalidateList`), `sweep(chunk_id)` (one L1 chunk, called by `GDSFPolicy`), and `avgConstructionTime()` (L1 timing, testing/debug). They are reachable on `Repo` by name-hiding but are not contract surface — prefer the documented methods above.
</details>

→ Guides: [caching.md](caching.md), [lists.md](lists.md), [invalidation.md](invalidation.md)

---

## CacheConfig

`CacheConfig` is the structural NTTP aggregate that configures a repository at compile time: whether L1 is active, its TTL and sizing, and the update/coherence policy. It is passed as the third template parameter of `Repo<E, Name, Cfg, Invalidations...>`. Because it is a structural type, every field and preset is usable directly as a template argument, and all customization happens through `consteval` fluent modifiers that return a new value.

```cpp
template<typename E, config::FixedString Name,
         config::CacheConfig Cfg = config::Local, typename... Invalidations>
class Repo;   // Key is deduced from E::key(), not a template parameter
```

<details><summary>Why <code>Duration</code> and <code>FixedString</code> exist (NTTP structural types)</summary>

Neither `std::chrono::duration` (private members) nor a raw string literal is a *structural type*, so neither can appear inside an aggregate used as an NTTP. `config::Duration` (an `int64_t ns` with implicit construction from any `std::chrono::duration` and explicit conversion back) and `config::FixedString<N>` (a `char[N]` literal wrapper) are the structural stand-ins that make `.l1_ttl = 30min` and `Repo<E, "Name">` legal as template parameters.
</details>

### Enums

**`CacheLevel`** — selects whether the mixin chain assembles L1.

| Value | Meaning |
|---|---|
| `None` | DB only (`PgRepo`), no caching |
| `L1` | RAM → DB (`LocalRepo` over `PgRepo`) |

**`UpdateStrategy`** — how a write reconciles the cache.

| Value | Meaning |
|---|---|
| `InvalidateAndLazyReload` | Safe (default): the write invalidates the cached entry; the next read repopulates it. |
| `PopulateImmediately` | Optimistic write-through: `update` also stores the row as the database committed it (returned by the write itself) into the cache, so a subsequent read hits without a DB round-trip. |

### Fields

| Field | Type | Default | Meaning |
|---|---|---|---|
| `cache_level` | `CacheLevel` | `None` | L1 or none (see above). |
| `read_only` | `bool` | `false` | Disables mutating repository methods at compile time. |
| `update_strategy` | `UpdateStrategy` | `InvalidateAndLazyReload` | Cache reconciliation on write (see above). |
| `l1_ttl` | `Duration` | `1h` | L1 entry time-to-live. `Duration{0}` = no TTL (entries never expire by time; eviction is GDSF/budget-driven only). |
| `l1_chunk_count_log2` | `uint8_t` | `3` | L1 `ChunkMap` shard count as a power of two (`2^3 = 8` chunks). |
| `recheck_slots_log2` | `uint8_t` | `12` | Read-fill recheck guard: sharded generation-counter table size, power of two (`2^12 = 4096` slots ≈ 32 KB/repo). See below. |

<details>
<summary><code>recheck_slots_log2</code> — the read-fill recheck guard</summary>

The read-fill recheck closes the race where a read misses, fetches from the DB, and is about to store a value that an interleaving write has already invalidated. A sharded generation counter is snapshotted at miss and re-compared at fill; if the generation moved, the fill is rejected (pessimistic miss, **never stale**). A write that stores its committed row (`patch`, `upsert`, `insert` with a caller-assigned key, `update` with `PopulateImmediately`) is gated the same way: if the generation moved since the write was sent, the key is evicted instead of stored. Writes in flight together on one key therefore leave it evicted, and the next read fetches it. The table is sized in slots rather than per-key, so memory is bounded by accepting hash collisions (a collision only costs an extra pessimistic miss). It scales with **write concurrency** (`write_rate × round-trip`), **not** with the number of keys — raise `recheck_slots_log2` for write-heavy repositories; the default `12` (4096 slots, ~32 KB/repo) suits typical workloads.
</details>

### Fluent modifiers

All modifiers are `consteval`, non-mutating (each returns a new `CacheConfig`), and chainable. `with_read_only` defaults its argument to `true`.

```cpp
consteval CacheConfig with_cache_level(CacheLevel v) const;
consteval CacheConfig with_read_only(bool v = true) const;
consteval CacheConfig with_update_strategy(UpdateStrategy v) const;
consteval CacheConfig with_l1_ttl(Duration v) const;
consteval CacheConfig with_l1_chunk_count_log2(uint8_t v) const;
consteval CacheConfig with_recheck_slots_log2(uint8_t v) const;
```

```cpp
// Customize a preset at compile time:
using MyRepo = Repo<MyEntity, "MyEntity",
    config::Local.with_l1_ttl(30min).with_read_only()>;
```

### Presets

Each preset is an `inline constexpr CacheConfig`. Fields not listed take the struct defaults.

| Preset | `cache_level` | `l1_ttl` | All other fields |
|---|---|---|---|
| `Uncached` | `None` | `1h` (unused) | defaults |
| `Local` | `L1` | `1h` | defaults |

`Uncached` is the default-constructed value (DB only). `Local` is RAM in front of the database; L1 is per process, so with several instances writing the same rows `l1_ttl` bounds how long one serves a value another has changed — see [caching.md › Several instances](caching.md#several-instances).

### Environment: `RELAIS_L1_MAX_MEMORY`

The L1 memory budget (in **bytes**) is read **once**, at first construction of the process-wide `GDSFPolicy`, from the `RELAIS_L1_MAX_MEMORY` environment variable. A positive integer sets the budget; unset or non-positive means **no limit** (`maxMemory() == 0`). It bounds the bytes the L1 holds, as relais counts them, each block at the room the allocator in use gives it: entries and list pages at the room their blocks take, until they are freed, the hash table with the nodes of its keys, and what the cache keeps beside its entries. It bounds nothing else in the process. A miss read by `find()` that would take the L1 over the budget is not cached, and while the L1 holds more, the maintenance sweeps evict the lowest-scored entries. What it counts and how to size it: [caching.md › What the budget counts](caching.md#what-the-budget-counts).

The budget acts only when GDSF eviction is compiled in: CMake option `RELAIS_GDSF_ENABLED` (default `OFF`), set before relais is added to the build. As the first repository with an L1 is used, relais logs a warning when a budget is set without GDSF, or GDSF has no budget. `cache::GDSFPolicy` (`cache/GDSFPolicy.h`) exposes it:

| Member | Semantics |
|---|---|
| `static constexpr bool enabled` | Whether GDSF eviction is compiled in. |
| `static GDSFPolicy& instance()` | The process-wide policy. |
| `void configure(const GDSFConfig& cfg)` | Call once at startup, before any repository access. A positive `cfg.max_memory` (bytes) replaces the budget read from the environment. `GDSFConfig`'s other fields tune the eviction algorithm and are not covered. |
| `size_t maxMemory() const` | The budget in force; `0` = no limit. |

> **Gotcha — `l1_ttl = 0`.** With `l1_ttl = Duration{0}` (no time expiry), L1 entries are reclaimed *only* by GDSF eviction, which needs both `RELAIS_GDSF_ENABLED` and a budget in `RELAIS_L1_MAX_MEMORY`. Without both, an untimed L1 cache grows without bound.

### `HeapBytes<T>` — weighing a type relais has no rule for

`HeapBytes.h`, namespace `jcailloux::relais`. In a GDSF build, the L1 weighs each entry by the heap blocks its members own; a member of a type relais has no rule for does not compile until a specialization weighs it. Guide, with the types refused and an example: [caching.md › Weighing a type relais does not know](caching.md#weighing-a-type-relais-does-not-know).

```cpp
template<typename T> struct HeapBytes;   // the primary template: no rule

template<>
struct HeapBytes<T> {
    size_t operator()(const T& value, BlockWeigher& w) const;
};
```
- **returns**: the room `value`'s heap blocks take beyond `sizeof(T)`, each block weighed by `w`.
- **requires**: a `const` call operator of this signature; the result depends only on `value`, and the call allocates nothing; the specialization is visible wherever `T` is weighed.
- **semantics**: consulted before relais's own count of a struct (the generated mapping's, or glaze's reflection). A specialization for a type relais weighs itself (a string, a container or a wrapper it has a rule for, a type that frees nothing) is a `static_assert` error.

`BlockWeigher` weighs the blocks a value owns, each at the room the allocator in use gives it:

| Member | Semantics |
|---|---|
| `size_t block(const void* p, size_t requested) const noexcept` | The block at `p`, allocated by `malloc` or `operator new` for `requested` bytes, read on itself. `0` for `nullptr`. |
| `template<size_t N> size_t unread() const noexcept` | A block of `N` bytes whose address is out of reach: the most room it may take. `N` over 16 KiB is a `static_assert` error. |
| `template<typename U> size_t operator()(const U& x) const` | What `x` owns, by relais's rules and the `HeapBytes` specializations. |

→ Guide: [caching.md](caching.md)

---

## Invalidation descriptors

A repository declares its cross-cache dependencies as a variadic pack of *invalidation descriptors*; on every successful mutation `InvalidationMixin` folds the pack and propagates eviction to the dependent entity caches and list caches, deduplicated, with old/new entity context.

| Descriptor | Direction | Resolver? | Granularity | Use case |
|---|---|---|---|---|
| `Invalidate<Cache, KeyExtractor>` | entity → entity | no | per-key | Source change evicts a target entity by FK (`&Source::fk` or callable). |
| `InvalidateList<ListRepo>` | entity → list | no | tracker-driven | Source change notifies a list cache (create/update/delete hooks). |
| `InvalidateVia<TargetCache, KeyExtractor, Resolver>` | entity → entity | yes | per-key | Indirect FK: an async resolver maps the source key to N target keys. |
| `InvalidateListVia<ListRepo, KeyExtractor, Resolver>` | entity → list | yes | per-page / per-group / full | Indirect, selective list-page invalidation via enriched resolver. |

```cpp
template<typename Cache, auto KeyExtractor>            struct Invalidate;
template<typename ListCache>                            struct InvalidateList;
template<typename TargetCache, auto SourceKeyExtractor, auto Resolver> struct InvalidateVia;
template<typename ListRepo,    auto SourceKeyExtractor, auto Resolver> struct InvalidateListVia;
```

`KeyExtractor` / `SourceKeyExtractor` is either a pointer-to-member (`&Source::fk`) or a callable (`extractKey(entity)`); the descriptor selects the form with `if constexpr (requires { KeyExtractor(entity); })` then falls back to `entity.*KeyExtractor`.

### 1. `Invalidate<Cache, KeyExtractor>`

Direct entity→entity. On a source mutation, evicts the target entity keyed by the extracted FK. On update it evicts both old and new keys (the new one only if it differs). No resolver.

### 2. `InvalidateList<ListRepo>`

Direct entity→list. Forwards the entity (or its old/new pair) to whichever list-cache hook is present, probed by `if constexpr`. The context-free path (`invalidate(const E&)`) probes `onEntityModified` → `onEntityCreated` → synchronous `notifyCreated`. The data-aware path (`invalidateWithData`) probes the richer set with old/new context: `onEntityModified(data)` → `onEntityUpdated`+`onEntityCreated`/`onEntityDeleted` → `notifyUpdated`+`notifyCreated`/`notifyDeleted`. No scalar key, so batch delete is a per-entity loop (the foreign list cache batches its own tracker internally).

### 3. `InvalidateVia<TargetCache, KeyExtractor, Resolver>`

Indirect entity→entity. The async `Resolver` maps a source key to a set of target keys, each then evicted from `TargetCache`. Use when the FK is not directly on the source row (e.g. join-table lookups).

Resolver contract — two overloads, the batch one opt-in:

```cpp
// Mono (required): resolve one source key -> target keys
io::Task<std::vector<TargetKey>> resolve(const SourceKey& src);

// Batch (optional, opt-in): resolve a deduplicated span in one round-trip
io::Task<std::vector<TargetKey>> resolve(std::span<const SourceKey> srcs);
```

The descriptor detects the span overload with `if constexpr (requires { Resolver(std::span<const KeyT>(sources)); })`; absent it, it loops the mono resolver once per *distinct* source. Source keys and target keys are both `dedupSorted` — a distinct key is never dropped, duplicates collapse idempotently.

### 4. `InvalidateListVia<ListRepo, KeyExtractor, Resolver>`

Indirect entity→list with **selective** page invalidation. The resolver returns typed `ListInvalidationTarget<GroupKey>` values (`GroupKey = ListRepo::GroupKey`, the canonical filter-key encoding — see [List and query API](#list-and-query-api)); each invalidates one list group via `ListRepo::invalidateByTarget(target.filters, target.sort_value)` — a contract the target `ListRepo` **must define itself** (`GroupKey` + `invalidateByTarget`). `invalidateByTarget` decides which pages a target drops; the shipped `ListMixin` provides `invalidateAllListGroups` (every page of the repo, O(1)), which a resolver returning `std::nullopt` triggers (see [invalidation.md](invalidation.md#selective-list-invalidation-via-invalidatelistvia)).

Resolver contract — three granularities, two overloads:

```cpp
using Target = ListInvalidationTarget<typename ListRepo::GroupKey>;

// Per-group / per-page: a concrete set of targets
io::Task<std::vector<Target>> resolve(const SourceKey& src);

// Full invalidation: optional result, nullopt => invalidate ALL groups
io::Task<std::optional<std::vector<Target>>> resolve(const SourceKey& src);

// Batch (opt-in): one round-trip over the deduplicated source span
io::Task<std::vector<Target>>                resolve(std::span<const SourceKey>);
io::Task<std::optional<std::vector<Target>>> resolve(std::span<const SourceKey>);
```

```cpp
template<typename GroupKey>
struct ListInvalidationTarget {
    GroupKey               filters;      // group identity (the filter key)
    std::optional<int64_t> sort_value;   // page within the group; nullopt => whole group
};
```

- **Per-page** — `filters` set + `sort_value` present: invalidate one page.
- **Per-group** — `filters` set + `sort_value == nullopt`: invalidate the whole group.
- **Full** — resolver returns `std::nullopt`: `ListRepo::invalidateAllListGroups()`.

> The resolver result type is detected at compile time: returning `std::optional<std::vector<Target>>` (vs a bare `std::vector<Target>`) is what unlocks the `nullopt` = invalidate-all path. A bare vector can never trigger full invalidation.

### `InvalidationData<E>` — old/new entity context

Every descriptor's `invalidateWithData` receives the before/after snapshot, letting update evict both the stale and the fresh key.

```cpp
template<typename E>
struct InvalidationData {
    const E* old_entity = nullptr;  // null on create
    const E* new_entity = nullptr;  // null on delete

    static InvalidationData forCreate(const E& e);              // {nullptr, &e}
    static InvalidationData forUpdate(const E* old, const E& n);// {old, &n}
    static InvalidationData forDelete(const E& e);              // {&e, nullptr}

    bool isCreate() const;  // !old && new
    bool isUpdate() const;  //  old && new
    bool isDelete() const;  //  old && !new
};
```

> The pointers alias data owned by the caller's coroutine frame (the `const E&` argument or a local `optional<E>`). They are valid only because the fold `(co_await Dep::invalidateWithData(data), ...)` runs sequentially within that frame — never store an `InvalidationData` past the call. The batch deferred path materializes its target keys *by value* before any invalidation for exactly this reason.

### `InvalidateOn<...>` — the aggregator, and `HasInvalidates`

`InvalidateOn<Dependencies...>` folds the pack over the three propagation entry points; the empty specialization `InvalidateOn<>` is a no-op (`co_return`).

```cpp
template<typename... Dependencies>
struct InvalidateOn {
    template<typename E> static io::Task<void> propagate(const E&);                       // context-free fold over each Dep::invalidate(e)
    template<typename E> static io::Task<void> propagateWithData(const InvalidationData<E>&);
    template<typename E> static io::Task<void> propagateDeleteMany(std::span<const E>);    // batch delete
};

template<typename T>
concept HasInvalidates = requires { typename T::Invalidates; };
```

`HasInvalidates` lets other layers detect a configured invalidation set without depending on the concrete descriptor list.

### Wiring — the `Invalidations...` pack

`InvalidationMixin<Base, Invalidations...>` aliases the pack as `InvList = InvalidateOn<Invalidations...>` and re-exports it as `using Invalidates = InvList;` (this is what `HasInvalidates` keys on). It sits at the top of the chain (`InvalidationMixin → [ListMixin] → [LocalRepo] → PgRepo`) and hides `insert`/`update`/`erase`/`patch`/`invalidate`: each calls `Base::method()` down the chain, and on success awaits the matching free helper — `propagateCreate<E, InvList>` / `propagateUpdate<E, InvList>` / `propagateDelete<E, InvList>` (internal free function templates, not mixin members), which forward to `InvList::propagateWithData` / `propagateDeleteMany`. The layer is only assembled when the pack is non-empty.

<details>
<summary>Writes read nothing first; batch split critical vs deferred</summary>

`update`, `erase` and `patch` read nothing first: the statement returns the row it replaced or deleted (`update` and `patch` also the committed one), and those rows feed both the list tier and `propagateUpdate`/`propagateDelete`. On an uncertain write nothing comes back: the cascades are keyed on the copy L1 held of the row, when it held one, and `update` keys the new version on its input. `upsert` keeps a best-effort pre-read: an absent row cannot be locked, so the statement cannot tell create from update.

Batch delete is split into two protected passes:
- `invalidateManyCritical<WithLists>` — own L1 entities + list tracker, awaited before the facade returns.
- `invalidateManyDeferred` — deduplicated cross-target invalidation, fired fire-and-forget (cross-target invalidate-stale is tolerated). Without an `Invalidations...` pack nothing is fired.

Per descriptor, batch delete folds N source events into M ≤ N distinct target keys: `Invalidate` collapses to a single `invalidateMany(span)` when the target exposes that facade, else a per-key loop. `dedupSorted` is the unit-testable, I/O-free core; `dedupStable` handles composite/partition keys that model only equality.
</details>

→ Guide: [invalidation.md](invalidation.md)

---

## List and query API

The list subsystem turns a declarative `ListDescriptor` (filters + sorts + page-size grid, emitted by the generator from `@relais` annotations) into a paginated, L1-cached query API on the `ListMixin` layer. A query is built by name — `Repo::queryBuilder().filter<"...">(v).sortDesc<"...">().limit(n).after(cursor).build()` — and **sealed** into an immutable `ListQuery` whose canonical params determine its cache keys. HTTP query strings parse into the same type via `parseListQuery` (tolerant) or `parseListQueryStrict` (validating). Everything below lives in `jcailloux::relais::list` / `jcailloux::relais::list::spec` and is re-exported by a list-enabled `Repo`.

### ListDescriptor — what the entity declares

A `ListDescriptor` is a struct embedded in the entity's `Mapping` (`Mapping::ListDescriptor`). `ListMixin` augments it with an `Entity` alias before use. It is validated by two concepts (`ListDescriptor.h`):

- `ValidFilterSet<D>` — `HasEntity<D> && HasFilters<D> && Readable<D::Entity>`. The predicate-only substrate (`Entity` + a `filters` tuple); satisfied by an entity that declares filters **without** a cached list. This is what `eraseWhere`/`invalidateWhere` operate on.
- `ValidListDescriptor<D>` — `ValidFilterSet<D> && HasSorts<D>` (≥1 sort). Adds the sort dimension required for keyset pagination + caching. Every list descriptor is a filter set.

| Member | Form | Meaning |
|---|---|---|
| `Entity` | type alias | The entity type the descriptor targets (injected by `ListMixin`). |
| `filters` | `static constexpr std::tuple<Filter<...>...>` | The declared filterable fields (see `Filter<>`), inherited from the embedded `FilterSet`. Order is the generator's (alphabetical); it is the canonical key order. May be empty. |
| `sorts` | `static constexpr std::tuple<Sort<...>...>` | The declared sortable fields (≥1). `sorts[0]` with its `default_direction` is the default sort. |
| `allowedLimits` | `static constexpr std::array<uint16_t, N>` *(optional)* | The page-size grid, ascending. Drives limit normalization + cache-key bucketing. Absent → `kDefaultLimits = {10, 25, 50, 100}`. |
| `defaultLimit` | `static constexpr uint16_t` *(optional)* | Page size when a request omits `limit`. Absent → `20` (the `ListQuery` struct default). |
| `maxLimit` | `static constexpr uint16_t` *(optional)* | `allowedLimits.back()` — the largest grid value. |

The generator emits the embedded `FilterSet` (predicate spec: `filters` + the named-optionals `Values` struct) and an embedded `ListDescriptor : FilterSet` (adding `sorts` + the limit grid):

```cpp
struct FilterSet {                                           // satisfies HasFilterSet / ValidFilterSet
    static constexpr auto filters = std::tuple{
        Filter<"author_id", &TestArticle::author_id, "author_id">{},
        Filter<"category",  &TestArticle::category,  "category">{}
    };
    struct Values {                                          // → Repo::FilterSet<E>, designated init
        std::optional<int64_t>     author_id{};
        std::optional<std::string> category{};
        auto toFilterTuple() const { return std::tuple{author_id, category}; }
    };
};
struct ListDescriptor : FilterSet {                          // auto-detected by ListMixin
    static constexpr auto sorts = std::tuple{
        Sort<"id",         &TestArticle::id,         "id",         SortDirection::Desc>{},
        Sort<"view_count", &TestArticle::view_count, "view_count", SortDirection::Desc>{}
    };
    static constexpr std::array<uint16_t, 3> allowedLimits = {10, 25, 50};
    static constexpr uint16_t defaultLimit = 10;
    static constexpr uint16_t maxLimit    = 50;
};
```

> **Group key vs cache key.** There is no separately *declared* group key. The **group key** is the canonical encoding of `filters + sort` (same group regardless of pagination); the **cache key** is `group_key + limit + cursor + offset` (identifies one page). Both are encoded from the sealed params (`CanonicalEncoding.h`), never hashed.

Helpers over a descriptor (`ListDescriptor.h`): `filter_count<D>`, `sort_count<D>`, `filter_at<D, I>`, `sort_at<D, I>`.

### Filter operators

`Op` (`FilterDescriptor.h`, `enum class Op : uint8_t`) selects the comparison a `Filter<>` field performs, both in the SQL `WHERE` clause and in the in-memory `matchesFilters` invalidation check.

| `Op` | HTTP/SQL semantics | Active value type | Invalidation (default) |
|---|---|---|---|
| `EQ` | equal (`= $n`) | `optional<element>` | `PreComputed` |
| `NE` | not equal (`!= $n`) | `optional<element>` | `PreComputed` |
| `GT` | greater than (`> $n`) | `optional<element>` | `Lazy` |
| `GE` | greater-or-equal (`>= $n`) | `optional<element>` | `Lazy` |
| `LT` | less than (`< $n`) | `optional<element>` | `Lazy` |
| `LE` | less-or-equal (`<= $n`) | `optional<element>` | `Lazy` |
| `IN` | membership, entity value ∈ set (`= ANY($n)`) | `optional<vector<element>>` | `PreComputed` |
| `NIN` | anti-membership, entity value ∉ set (`!= ALL($n)`) | `optional<vector<element>>` | `PreComputed` |
| `IS_NULL` | nullity: `true` → `IS NULL`, `false` → `IS NOT NULL`; binds no value | `optional<bool>` | `PreComputed` |

A filter is declared as:

```cpp
Filter<"author_id", &Article::author_id, "author_id">                  // Op::EQ (default)
Filter<"severity", &Article::severity, "severity", Op::EQ, AsString>   // enum → toString() (ADL)
Filter<"state", &Ticket::state, "state", Op::GE, Via<TicketMapping::StateCodec>>  // mapped enum
Filter<"created_at", &Article::created_at, "created_at", Op::GE>       // range bound
Filter<"category", &Article::category, "category", Op::IN>             // set membership
Filter<"published_null", &Article::published_at, "published_at", Op::IS_NULL>  // nullity
```

Template: `Filter<FixedString Name, auto EntityMemberPtr, FixedString ColumnName, Op = EQ, typename Converter = NoConvert, InvalidationStrategy = defaultInvalidationStrategy(Op)>`. `Name` is the HTTP query-param key; `EntityMemberPtr` may be a data member **or** a const member function. Converters: `NoConvert` (default), `AsString` (enum via ADL `toString`) and `Via<Codec>` (a mapped enum through its generated codec: `EQ`/`NE`/`IN`/`NIN` bind the database string, ordering operators compare the codec's rank with the underlying value, HTTP values parse with `Codec::fromDb`). `Codec::enum_type` must be the field's enum type (`static_assert`). The generator emits `Via<>` on every filter of a `@relais enum` field; a hand-written descriptor declares it too, so that the enum binds as its database string. See [lists.md › Enum fields](lists.md#enum-fields).

> **IN/NIN guard-rails (compile-time).** A set-op filter takes `NoConvert`, or `Via<Codec>` for an enum element: every element then binds as the column stores it and compares in memory as it does in SQL. `is_set_op` is the single `(op == IN || op == NIN)` switch every consumer keys off.
>
> **IS_NULL guard-rail (compile-time).** The member must be a `std::optional` (`static_assert`). The converter is ignored: the column is tested bare, and the HTTP value parses as a boolean.

<details><summary>InvalidationStrategy — when a filter triggers list invalidation</summary>

`InvalidationStrategy` (`PreComputed` / `Lazy` / `Disabled`) governs how the filter participates in cross-cache list invalidation; `defaultInvalidationStrategy(Op)` maps `EQ/NE/IN/NIN/IS_NULL → PreComputed` (hash matched on modification) and `GT/GE/LT/LE → Lazy` (checked on cache access, via `ModificationTracker` range bumps). `Disabled` never invalidates (pagination-only fields). Per-filter exposed as `Filter::is_precomputed` / `is_lazy`. Range ops feed `predicateSortRange` for the `eraseWhere` fast path.
</details>

### Sort directions

`SortDirection` (`list/SortDirection.h`, `enum class : uint8_t { Asc, Desc }`). A sortable field is declared with `Sort<FixedString Name, auto EntityMemberPtr, FixedString ColumnName, SortDirection DefaultDir = Asc, typename Converter = NoConvert>`:

```cpp
Sort<"created_at", &Article::created_at_us, "created_at", SortDirection::Desc>
Sort<"id", &Article::id, "id">   // default Asc
Sort<"state", &Ticket::state, "state", SortDirection::Asc, Via<TicketMapping::StateCodec>>
```

`Converter` is `NoConvert` or `Via<Codec>`. With `Via<>`, SQL orders a mapped enum by the codec's rank, so the order is the underlying value, as in L1 and in the cursor. A sort on a mapped enum requires it.

> **Sort fields must be cursor-encodable.** `CursorEncodable<T>` requires an integral or enum type (optionally `optional<>`-wrapped) — string sorts are a **compile error**, because keyset cursors encode each sort value as `int64_t`. Use an integer timestamp (microseconds since epoch) instead of a string date.

At query time a sort is referenced by **name** (compile-checked) or, in HTTP, by the `sort=field:dir` param. Its value is a `list::SortSpec<size_t>{ field, direction }`, where `field` is the index of the sort in the descriptor's `sorts` tuple; `sortBy<D, Name, Dir>()` builds one by name (see [ListQueryParams](#listquery--listqueryparams--the-type-state-seal)). A name known only at runtime resolves through `parseSortField<D>(std::string_view name)` (`GeneratedTraits.h`), which returns the index, or `std::nullopt` for an unknown name.

### QueryBuilder

`ListQueryBuilder<Descriptor>` (`ListQueryBuilder.h`) is the primary, name-checked construction path; `Repo::queryBuilder()` returns one. Filters and sort are set by name — an unknown name is a `static_assert` (`find_filter_index` / `find_sort_index`), not a runtime miss. Every setter returns `*this`; `build()` seals.

| Method | Returns | Semantics |
|---|---|---|
| `filter<Name>(V&& value)` | `ListQueryBuilder&` | Set filter `Name`; slot type resolved via `Filters::get<Name>()` (scalar `optional<element>` or set `optional<vector<element>>`). |
| `sortBy<Name, Dir = Asc>()` | `ListQueryBuilder&` | Set sort by name; index resolved + checked at compile time. |
| `sortAsc<Name>()` / `sortDesc<Name>()` | `ListQueryBuilder&` | Sugar for `sortBy<Name, Asc/Desc>()`. |
| `sort(DescriptorSortSpec spec)` | `ListQueryBuilder&` | Set a `list::SortSpec<size_t>` built beforehand, e.g. by `sortBy<D, Name, Dir>()`. |
| `limit(uint16_t n)` | `ListQueryBuilder&` | **Exact** page size — no grid normalization (trusted path; caller owns cache-key cardinality). |
| `after(TypedCursor<D> cursor)` | `ListQueryBuilder&` | Keyset cursor for the next page. Mutually exclusive with `offset` — cursor wins in the cache key. |
| `offset(uint32_t n)` | `ListQueryBuilder&` | Offset+limit pagination. Ignored once a cursor is set. |
| `build()` | `ListQuery<D>` (`[[nodiscard]]`) | **Seals** the accumulated params into the immutable query — the single sealing point of the fluent path. |
| `params()` | `const ListQueryParams<D>&` | Inspect the accumulated mutable params without sealing. |

```cpp
auto q = Repo::queryBuilder()
            .filter<"gallery_id">(gid)
            .sortDesc<"created_at">()
            .limit(24)
            .after(cursor)        // TypedCursor<Descriptor>, from Repo::Cursor::decode(token)
            .build();
co_await Repo::query(q);
```

> `limit(n)` does not snap to `allowedLimits` (the HTTP parsers do; the builder is the trusted path). Each distinct `n` is a distinct cache key — prefer grid values on hot endpoints to bound cache cardinality.

### ListQuery / ListQueryParams — the type-state seal

Two types enforce one invariant: *a query reaching `query()` always carries validated, canonical params* (`ListDescriptorQuery.h`).

- **`ListQueryParams<Descriptor>`** — the mutable form. Public fields: `Filters<D> filters`, `optional<SortSpec<size_t>> sort`, `uint16_t limit{20}`, `TypedCursor<D> cursor`, `uint32_t offset{0}`. Holds **no** keys. This is what you fill (by hand or via the builder). `sortBy<D, Name, Dir = Asc>()`, `sortAsc<D, Name>()` and `sortDesc<D, Name>()` (`GeneratedTraits.h`, `consteval`) build the `sort` value by name; an unknown name is a compile error.
- **`ListQuery<Descriptor>`** — the sealed, immutable form. `ListQuery() = delete`; constructible **only** via `seal()` (friend) or `Builder::build()`. Read-only accessors: `filters()`, `sort()`, `limit()`, `cursor()`, `offset()`, `params()`, plus the two canonical keys `groupKey()` and `cacheKey()`, each encoded on every call and returned as a `std::string`. It is the **sole** type `query()` / `queryJson()` / `queryBinary()` accept.

```cpp
template<typename Descriptor>
    requires ValidListDescriptor<Descriptor>
ListQuery<Descriptor> seal(ListQueryParams<Descriptor> params);   // CanonicalEncoding.h
```

`seal()` sorts and deduplicates every IN/NIN set in place — `filters()` returns them in that canonical form — then the type is immutable. The sealed query stores no key: `groupKey` (from `filters + sort`) and `cacheKey` (from `groupKey + limit + cursor + offset`) are encoded from its params where they are needed, so they always reflect its contents. An L1 lookup encodes the page key into a reused per-thread buffer: a hit allocates nothing.

### TypedCursor — phantom-typed keyset cursor

`TypedCursor<Descriptor>` (`TypedCursor.h`, aliased as `Repo::Cursor`) is the keyset cursor of one list, tagged with its owning descriptor, so a cursor minted for one list **cannot** be passed to another list's `query()`/builder — a compile error, not a runtime mis-decode against the wrong sort/key shape.

| Member | Returns | Semantics |
|---|---|---|
| `TypedCursor()` | — | Empty cursor = first page. |
| `static decode(string_view token)` | `optional<TypedCursor>` | Decode a server-minted base64 token. `nullopt` on a malformed token (trust boundary): a character outside the base64 alphabet, or a decoded width other than `8 × (1 + N)` bytes. Empty token → empty (first-page) cursor. The **sole** runtime entry point — the type tag is conferred here. |
| `encode()` | `std::string` | Standard base64 wire token, `=`-padded. |
| `empty()` / `size()` | `bool` / `size_t` | Emptiness / byte length. |

The wire token is standard base64 over exactly `8 × (1 + N)` bytes: `int64(sort_value)` followed by the `N` int64 primary-key components (one for a scalar key, N for a composite key) — the full keyset tiebreaker for the `ORDER BY` row-value comparison. The width is normative: `decode` rejects any other.

> **Primary keys must be integral.** Keyset pagination seeks from a fixed-width, totally-ordered tiebreaker, so every key component is encoded as `int64_t` here — inherent to cursor pagination, not a relais-specific limit. A non-integral primary key is therefore a **compile error** (`"list keyset pagination requires an integer primary key"`): an entity with a string PK (`uuid`, `slug`) cannot carry a `@relais_list` — use a `bigserial` surrogate key. This mirrors the integral-or-enum constraint on sort fields (see [Sort directions](#sort-directions)).

<details><summary>Pagination cycle — mint and hand-back</summary>

`query()` mints the next page's token into `ListResult`'s `next_cursor` when a full page is returned; the controller hands it back via `.after(Repo::Cursor::decode(token).value())`.
</details>

> **Intra-descriptor coherence stays a runtime concern by design.** The type tag guards cross-descriptor confusion only; whether a cursor matches the *current request's* sort cannot be a compile-time type (the sort varies per request, the token arrives off the wire).

### HTTP parsers

Both take a parameter map (default `std::unordered_map<std::string, std::string>`, e.g. Drogon's `req->getParameters()`) and return a **sealed** `ListQuery<Descriptor>`. Recognized non-filter keys: `sort` (`field:dir`), `limit`, `after` (the cursor), `offset`, and `cursor` (reserved/ignored — the cursor is read only from `after`). Filter keys match `Filter::name`; IN/NIN values are comma-separated, sorted and deduplicated; a set holds at most `kMaxInListElements` (`HttpQueryParser.h`, `256`) distinct elements.

```cpp
template<typename Descriptor, typename Map = std::unordered_map<std::string, std::string>>
    requires ValidListDescriptor<Descriptor>
ListQuery<Descriptor> parseListQuery(const Map& params);                       // tolerant

template<typename Descriptor, typename Map = std::unordered_map<std::string, std::string>>
    requires ValidListDescriptor<Descriptor>
std::expected<ListQuery<Descriptor>, QueryValidationError>
    parseListQueryStrict(const Map& params);                                   // validating
```

| | `parseListQuery` | `parseListQueryStrict` |
|---|---|---|
| Returns | `ListQuery<D>` (always succeeds) | `std::expected<ListQuery<D>, QueryValidationError>` |
| Unknown filter param | **ignored** | rejected → `InvalidFilter` |
| Invalid sort field | dropped (default sort applies) | rejected → `InvalidSort` |
| `limit` handling | grid-normalized via `normalizeLimit<D>` (rounds up to next `allowedLimits` step) | must be a member of the grid (`isLimitAllowed<D>`), else `InvalidLimit` |
| missing `limit` | `defaultLimit<D>()` | `defaultLimit<D>()` |
| cursor + offset | offset ignored if cursor present | rejected → `ConflictingPagination` |
| Unparsable filter value | filter inactive (set: element dropped) | rejected → `InvalidValue` |
| Set above `kMaxInListElements` distinct elements | first 256 kept, in sorted order | rejected → `InvalidValue` |
| Malformed cursor (alphabet or width) | dropped (first page) | rejected → `InvalidCursor` |

`QueryValidationError` (`GeneratedTraits.h`): `{ Type type; std::string field; uint16_t limit; }` with `Type ∈ { InvalidFilter, InvalidSort, InvalidLimit, ConflictingPagination, InvalidValue, InvalidCursor }` and a `message()` formatter.

Descriptor-side limit helpers (`GeneratedTraits.h`): `normalizeLimit<D>(requested)` (round up to grid), `defaultLimit<D>()` (declared default or `20`), `isLimitAllowed<D>(limit)` (exact grid membership), `kDefaultLimits = {10, 25, 50, 100}` fallback.

> **The strict parser checks the cursor's format, not its provenance.** It rejects a token `decode` rejects (`InvalidCursor`, reported before `ConflictingPagination`); a well-formed token that targets the wrong sort is a runtime concern, consistent with `TypedCursor`'s design.

### FilterSet — predicate aggregate for the where-variants

`FilterSet<E>` (`EntityConcepts.h`) is the user-facing predicate aggregate for `eraseWhere`/`invalidateWhere`/`countWhere`: a generated **struct of named optionals** (one per filter), built with designated initializers.

```cpp
template<typename E>
    requires HasFilterSet<E>
using FilterSet = typename E::MappingType::FilterSet::Values;   // struct of named optionals

repo.eraseWhere({.author_id = 42, .category = "tech"});
repo.invalidateWhere({.gallery_id = gid});
```

`HasFilterSet<E>` requires `E::MappingType::FilterSet` and `::FilterSet::Values`. The aggregate is named by HTTP param (robust to filter reordering, unlike a positional tuple) and converts to the internal `Filters<D>` tuple via `.toFilterTuple()` inside the repo. The `eraseWhere`/`invalidateWhere`/`countWhere` methods themselves are documented in the Repository API — this is only the value type they accept.

> An entity may declare a `FilterSet` (satisfying `HasFilterSet` / `ValidFilterSet`) **without** a cached `ListDescriptor`. The where-variants then work with no list tier present.

### Repo re-exports (list-enabled config)

When the entity has a `ListDescriptor`, `Repo` exposes these aliases and types (from `ListMixin`). `Descriptor` is tagged with the repo, so every type below except `ListResult` differs between two repos, even of the same entity: a query or cursor built for one is rejected by the other at compile time. Name them through the repo (`Repo::ListQuery`) or `auto`; they then follow a preset change.

| Alias | Definition |
|---|---|
| `ListDescriptorType` | the augmented `Descriptor` (pass to `parseListQuery*<Repo::ListDescriptorType>(...)`). |
| `ListQuery` | `list::spec::ListQuery<Descriptor>` (sealed, immutable). |
| `ListQueryParams` | `list::spec::ListQueryParams<Descriptor>` (mutable; `seal()` it). |
| `QueryBuilder` | `list::spec::ListQueryBuilder<Descriptor>`. |
| `Cursor` | `list::spec::TypedCursor<Descriptor>`. |
| `ListResult` | `cache::CacheView<list::ListWrapper<E>>` (epoch-guarded, zero-copy). |

`ListResult` wraps a `ListWrapper<E>`: `items` (`vector<E>`), `next_cursor` (base64 string), with on-demand `json()` / `binary()` (BEVE) and accessors `front()`/`back()` (`const Item*`, `nullptr` when empty), `size()` (`size_t`), `empty()` (`bool`), `cursor()` (`string_view`). `query()` returns `Immediate<ListResult>` (L1 hit is frameless); `queryJson`/`queryBinary` return serialized pages by value. See the Repository API for the query method signatures and constraints.

→ Guide: [lists.md](lists.md)

---

## Entity and concepts

`Entity<Struct, Mapping>` is the single ORM type a user touches: it inherits the framework-agnostic data `Struct` and bolts on key access, SQL row mapping, on-demand serialization, and memory accounting — all delegated to the generated `Mapping`. The concepts in this module are pure compile-time capability checks; each one gates a specific repository method, so an unsupported operation is *absent* from the API rather than a failed instantiation.

### `Entity<Struct, Mapping>`

```cpp
template<typename Struct, typename Mapping>
class Entity : public Struct;
```

The public surface (namespace `jcailloux::relais`):

| Member | Signature | Notes |
| --- | --- | --- |
| `key()` | `auto key() const noexcept` | Delegates to `Mapping::key(*this)`. Return type deduces the repo's `Key`. |
| `fromRow()` | `static std::optional<Entity> fromRow(const io::PgResult::Row&)` | DB → entity. `nullopt` on mapping failure. Satisfies `Readable`. |
| `toInsertParams()` | `static io::PgParams toInsertParams(const Entity&)` | Entity → INSERT params. Satisfies `Writable`. |
| `toUpdateParams()` | `static io::PgParams toUpdateParams(const Entity&)` *(gated)* | `requires { Mapping::toUpdateParams<Entity>(e); }` — present only when the generator emitted an UPDATE (at least one updatable column). Drives `HasFullUpdate`. |
| `json()` | `std::string json() const` | On-demand Glaze JSON. Returns `"{}"` on write error. |
| `fromJson()` | `static std::optional<Entity> fromJson(std::string_view)` | `nullopt` on empty/parse error. |
| `binary()` | `std::vector<uint8_t> binary() const` | On-demand Glaze BEVE. Empty vector on write error. |
| `fromBinary()` | `static std::optional<Entity> fromBinary(std::span<const uint8_t>)` | `nullopt` on empty/parse error. |
| `memoryUsage()` | `size_t memoryUsage() const` | `sizeof(*this)` plus the room its members' heap blocks take at the allocator, `json_field` members included: what the L1 weighs the entity at, in a GDSF build ([what it counts](caching.md#what-the-budget-counts)). A [`HeapBytes<Struct>`](#heapbytest--weighing-a-type-relais-has-no-rule-for) specialization takes the place of the member-by-member count. A hand-written mapping's `dynamicSize(s)`, as in 4.0, is still added in its place: **deprecated**, removed in 5.0. |
| `Field` | `using Field = TraitsType::Field` | The field enum used as the NTTP `F` in partial updates. |
| `MappingType` | `using MappingType = Mapping` | Exposed for concept detection (`HasListDescriptor`, `HasFilterSet`, `HasPartitionHint`). |
| `TraitsType` | `using TraitsType = Mapping::TraitsType` | Field metadata (`FieldInfo<F>`). |
| `Format` | `using Format = StructFormat` | Tag type satisfying `HasFormat`. |
| `read_only` | `static constexpr bool read_only` | Mirror of `Mapping::read_only`. |

> No serialization caching: every `json()` / `binary()` call allocates and reserializes. `Repo::findJson()` / `Repo::findBinary()` serve the same bytes from the cached entity: L1 holds the entity, not its serialization.

> Copies and moves are `Struct`-only (no per-entity serialization state), so they are trivial.

<details><summary>Glaze field-naming contract</summary>

`glz::meta<Entity<Struct, Mapping>>` prefers a user-supplied `glz::meta<Struct>` specialization (e.g. custom JSON field names) when one exists, otherwise falls back to `Mapping::glaze_value<Entity>` (C++ member names as keys). This keeps the API surface (via `Entity`) and raw-struct BEVE consumers on the same field-naming contract.
</details>

### Partial updates

Factories in `jcailloux::relais::entity` build typed field-update descriptors for the patch path. `F` is a `TraitsType::Field` enum value (NTTP).

```cpp
namespace jcailloux::relais::entity {
    template<auto F, typename V> struct FieldUpdate { V value; };
    template<auto F>             struct FieldSetNull {};

    template<auto F> auto set(auto&& val);   // → FieldUpdate<F, decay_t<V>>
    template<auto F> auto setNull();         // → FieldSetNull<F>
}
```

Relative updates compute the new value in the database (`entity/FieldUpdate.h`):

```cpp
namespace jcailloux::relais::entity {
    template<auto F> auto increment(auto&& n);   // col = col + n
    template<auto F> auto decrement(auto&& n);   // col = col - n
    template<auto F, typename Rep, typename Period>
    auto nowPlus(std::chrono::duration<Rep, Period> d);   // col = now() + d (µs resolution)
}
```

```cpp
repo.patch(id, set<Field::title>("hi"), setNull<Field::deleted_at>());
repo.patch(id, increment<Field::views>(1), nowPlus<Field::seen_at>(0s));
```

> `setNull<F>()` is `static_assert`-rejected at SQL-binding time unless `FieldInfo<F>::is_nullable`. `increment`/`decrement` require a numeric, non-`bool`, `NOT NULL` field; `nowPlus` a timestamp field. Timestamp fields bind their value as `std::string` (no conversion); a mapped-enum field (`@relais enum=`) binds either its C++ enum value (converted by the generated mapping) or a DB string; other fields are `static_cast` to `FieldInfo<F>::value_type`.

> A write containing a relative update is `WriteMode::Exclusive`: never coalesced with an identical concurrent write.

#### Guards and ordering

Guards (`entity/FieldGuard.h`) build the predicate of the [conditional writes](#conditional-writes), evaluated by the database. Namespace `jcailloux::relais::entity`.

| Factory | SQL | Constraint |
|---|---|---|
| `eq<F>(v)` · `ne` · `gt` · `ge` · `lt` · `le` | `col = $n`, `!=`, `>`, `>=`, `<`, `<=` | `v` not `nullopt`/`nullptr` (use `isNull`) |
| `eq<F>(dbNow)` (any comparison) | `col = now()` | timestamp field |
| `in<F>(values)` · `notIn<F>(values)` | `col = ANY($n)` · `col != ALL($n)` | input range or `{…}`; empty set → false / true |
| `isNull<F>()` · `isNotNull<F>()` | `col IS [NOT] NULL` | nullable field |
| `allOf(g…)` | `(a AND b …)` | children: leaves |
| `anyOf(g…)` | `(a OR b …)` | children: leaves or `allOf` |
| `when(g…)` → `Guards<…>` | `a AND b …` | children: leaves or `anyOf`; ≥1 |

| Factory | SQL | Notes |
|---|---|---|
| `asc<F, Nulls N = Default>()` · `desc<F, N>()` | `col ASC\|DESC [NULLS FIRST\|LAST]` | `Nulls::{Default, First, Last}`; `Default` follows PostgreSQL |
| `first(guard)` | `CASE WHEN guard THEN 0 ELSE 1 END` | rows satisfying `guard` first; NULL counts as not satisfied |
| `orderBy(k…)` → `OrderBy<…>` | `ORDER BY k…, pk` | `claim` only; the primary key always closes the order |

> `F` ranges over `TraitsType::Field`: the primary key, `db_managed` and JSON fields are neither guardable nor writable. Structure violations (`allOf` inside `allOf`, `anyOf` directly inside `anyOf`, empty `when`) are `static_assert` errors. Comparisons follow SQL NULL semantics.

### Concept hierarchy

The building blocks live in `EntityConcepts.h` / `SerializationTraits.h`; the update-gating concepts live in `repository/PgRepo.h`.

| Concept | Requires | Enables / Used by |
| --- | --- | --- |
| `HasJsonSerialization<E>` | `e.json() → string`, `E::fromJson(string_view) → optional<E>` | One arm of `Serializable`; `Repo::findJson()`. |
| `HasBinarySerialization<E>` | `e.binary() → vector<uint8_t>`, `E::fromBinary(span) → optional<E>` | One arm of `Serializable`; `Repo::findBinary()`. |
| `Readable<E>` | `E::fromRow(Row) → optional<E>` | Building block of every composite. |
| `Serializable<E>` | `HasJsonSerialization<E> \|\| HasBinarySerialization<E>` | Building block of `CacheableEntity`. |
| `Writable<E>` | `E::toInsertParams(e) → io::PgParams` | Building block of `MutableEntity`. |
| `Keyed<E, Key>` | `e.key() → convertible_to<Key>` | Building block of `CreatableEntity`. |
| `ReadableEntity<E>` | `Readable<E>` | **PgRepo** (DB-only read). |
| `CacheableEntity<E>` | `ReadableEntity<E> && Serializable<E>` | **LocalRepo** (read + cache store). |
| `MutableEntity<E>` | `ReadableEntity<E> && Writable<E>` | `insert()` / `update()` (read + DB write). |
| `CreatableEntity<E, Key>` | `MutableEntity<E> && Keyed<E, Key>` | `insert()` (write + key). |
| `HasFullUpdate<E>` | `E::toUpdateParams(e)` well-formed | Gates every full-row `update()` path; absent for all-PK junctions where no column is updatable. |
| `UpsertableEntity<E, Key>` | `CreatableEntity<E, Key> && HasFullUpdate<E>` | One arm of the `upsert()` gate: creatable **and** full-row-updatable. |
| `HasUpsertSql<E>` | `E::MappingType::SQL::upsert → const char*` | The other arm: the generator emitted `ON CONFLICT` SQL — true only for an **assigned-PK** entity with ≥1 non-PK column. Together they gate `upsert()`. |
| `HasFieldUpdate<E>` | `E::TraitsType` and `E::TraitsType::Field` exist | Gates `patch()` and the conditional writes `patchIf()` / `patchWhere()` / `claim()` (field updates and guards). |
| `HasListDescriptor<E>` | `E::MappingType::ListDescriptor` exists | Inserts **ListMixin** into the chain (declarative list caching). |
| `HasFilterSet<E>` | `E::MappingType::FilterSet` and `::FilterSet::Values` exist | Gates the where-variants `eraseWhere()` / `invalidateWhere()`; exposes the `FilterSet<E>` named-optionals aggregate. Decoupled from `HasListDescriptor`. |
| `HasPartitionHint<E>` | `MappingType::SQL::delete_with_partition → const char*` and `MappingType::makePartitionHintParams(e) → io::PgParams` | Enables single-partition pruned DELETE when the entity is cached; falls back to PK-only scan otherwise. |

> `HasPartitionKey` is not a concept in the code; partition support is detected through `HasPartitionHint`. The cache key alone identifies the row — the partition column is an *opportunistic hint* used only for single-partition pruning when L1 holds the row.

> `HasFilterSet` is intentionally decorrelated from `HasListDescriptor`: an entity may declare filters with no cached list (and still satisfy `HasFilterSet`); conversely a list entity's `ListDescriptor` carries its `FilterSet`, so list entities satisfy both. The `FilterSet<E>` value type and its usage are detailed under [List and query API → FilterSet](#list-and-query-api).

→ Guide: [entities.md](entities.md)

---

## Runtime and I/O

Repository calls don't reach PostgreSQL directly — they route through `PgProvider` (a `thread_local` service locator) to a per-loop `BatchScheduler` and connection pool running on an event loop. This section is the exhaustive reference for that runtime: attaching relais to a loop and the shipped integrations, the `IoPool` runtime, the awaitable `Task`/`Immediate`/`DetachedTask` family, the `spawnOn` cross-thread bridge, the `IoContext` extension point and its conformance harness, and `PgProvider` with its result/error types. Everything lives in `namespace jcailloux::relais::io` unless noted; the attach family, `Outcome`, `spawnOn`, `relais::async` and `PgProvider` are in root `jcailloux::relais`. Guide: [foreign-event-loops.md](foreign-event-loops.md).

### Attaching relais to a loop

`runtime/Attach.h`, root namespace. Binds relais to the loop an `IoContext` runs: checks the loop, creates its pool and batch scheduler on it, and binds the loop thread's providers to them. The integrations and `IoPool` are built on it.

```cpp
template<io::IoContext Io>
[[nodiscard]] Attachment<Io> attach(Io& io, std::string conninfo, AttachConfig cfg = {});

template<io::IoContext Io>
[[nodiscard]] Attachment<Io> attachHere(Io& io, std::string conninfo, AttachConfig cfg = {},
                                        std::function<void(std::exception_ptr)> on_ready = {});
```
- **`attach`**: from another thread than the loop's, while the loop runs. Blocks until the loop has passed its check (a few milliseconds) and the pool has `min_connections`.
  - **throws** `AttachError` if the loop fails the check (the message says what it did not do), if called on the loop's own thread (detected when `Io` has `isInLoopThread()`), or if relais is attached to that loop already; the pool's connection error otherwise (`io::PgConnectionError`, or `io::PgPoolTimeout` after `acquire_timeout`).
- **`attachHere`**: on the loop's own thread, from one of its callbacks or before the loop starts there. Binds this thread and returns at once: a repository call made from then on waits for the pool's first connection.
  - **on the loop's first turn**: relais checks the thread (another one ends the process), checks the loop as `attach` does, within `acquire_timeout` (1 s at least), then connects the pool.
  - **`on_ready`**: runs once, on the loop thread, from a turn of its own: with a null pointer once the pool has `min_connections`, else with what failed (an `AttachError` naming what the loop did not do, or the connection's error). It must not throw, and never runs once `detach()` has begun.
  - **on failure**: the error is logged, and every PostgreSQL call on this thread throws it, the calls waiting and the later ones, until `detach()`.
  - **throws** `AttachError` if relais is attached to this thread already.
- **lifetime**: `io` must outlive the returned `Attachment`.

`AttachConfig`:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `pool` | `io::PgPoolConfig` | `{}` | The loop's pool (below). |
| `max_concurrent` | `int` | `8` | Sends in flight on the loop, as `IoPoolConfig::max_concurrent_per_worker`. |

`PgPoolConfig` (`io/pg/PgPool.h`) — one loop's pool:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `min_connections` | `size_t` | `2` | Connections opened before relais is ready. |
| `max_connections` | `size_t` | `16` | Pool ceiling. |
| `acquire_timeout` | `std::chrono::milliseconds` | `5000` | Bounds each connection acquire, including the connects at startup. |
| `query_timeout` | `std::chrono::milliseconds` | `30000` | Bounds each per-connection I/O wait. A liveness backstop, not an SLA; `0` disables it (discouraged). See [runtime.md › Liveness & failure semantics](runtime.md#liveness--failure-semantics). |
| `uncertain_settle` | `io::UncertainSettle` | `Terminate` | What settling an uncertain write waits for: `Terminate` (relais ends the backend that ran it), `Await` (that backend exits), `Delay` (`settle_delay`; behind a transaction pooler), `Off` (no settling). See [runtime.md › Settling](runtime.md#settling-an-uncertain-write). |
| `settle_delay` | `std::chrono::milliseconds` | `0` | `Delay` only: must exceed the server's `statement_timeout`; `0` takes that timeout + 1 s, and settles nothing without one. |
| `client_check_interval` | `std::chrono::milliseconds` | `1000` | Sent as the session's `client_connection_check_interval`: the server aborts a statement whose client is gone. Not sent under `Delay`; `0` sends nothing. |

`AttachError` (`std::runtime_error`) — relais cannot be bound to a loop, as listed above; `on_ready` receives it for a loop that fails the check.

`Attachment<Io>` — move-only. Destroying it, or move-assigning over it, detaches.

| Member | Semantics |
|---|---|
| `bool ready() const` | The pool has its first connections: always once `attach` has returned; `false` once detached. Thread-safe. |
| `std::exception_ptr error() const` | What `attachHere` could not start with; null otherwise, and once detached. Thread-safe. |
| `std::shared_ptr<io::PgPool<Io>> pool() const` | The loop's pool; null once detached. |
| `void detach() noexcept` | Takes relais off the loop, which must still be running: waits there for the requests in flight (each bounded by its timeouts), unbinds the loop thread, and closes the pool. From another thread, returns once done, and the loop may then stop at once; a loop that does not start the teardown within 1 s (stopped) keeps the pool open, with a warning logged. On the loop's thread, starts the teardown and returns at once: the loop must go on running until it ends. Idempotent. |

### Integrations

One header each in `integration/`. Including one needs the library it integrates; relais itself never depends on it. Guide: [foreign-event-loops.md](foreign-event-loops.md).

| Header | Declares | Needs (tested with) |
|---|---|---|
| `integration/drogon.h` | `attachDrogon` | Drogon (1.9.13) |
| `integration/trantor.h` | `io::TrantorIoContext` | trantor (1.5.28) |
| `integration/asio.h` | `io::AsioIoContext`, `attach`/`attachHere` over `asio::io_context`, `async` | standalone asio (1.38.2); `async`: 1.27 or later |
| `integration/boost_asio.h` | `io::BoostAsioIoContext`, the same over `boost::asio::io_context` | Boost (1.83); `async`: 1.82 or later |
| `integration/libuv.h` | `io::LibuvIoContext` | libuv (1.53.0) |
| `integration/fd.h` | `attachHere(conninfo, …)`, `FdAttachment` | Linux |

**`attachDrogon`**

```cpp
void attachDrogon(std::string conninfo, AttachConfig cfg = {});   // root ns
```
- **semantics**: binds every IO loop of `drogon::app()` as `attach` does, each with its own pool, once Drogon has started them and before it serves a request. When Drogon quits, relais leaves each loop before it stops, once its requests in flight have ended. Drogon's main loop is not bound.
- **constraints**: call it once, before `drogon::app().run()`: `AttachError` otherwise.
- **errors**: a loop that cannot be bound makes Drogon quit without serving; `drogon::app().run()` then throws that error.

**`io::TrantorIoContext`** — `explicit TrantorIoContext(trantor::EventLoop* loop)`: the `IoContext` of a trantor loop, which must outlive it; for `attach` and `attachHere`.

**asio and Boost.Asio**

```cpp
[[nodiscard]] Attachment<io::AsioIoContext>
attach(asio::io_context& ctx, std::string conninfo, AttachConfig cfg = {});

[[nodiscard]] Attachment<io::AsioIoContext>
attachHere(asio::io_context& ctx, std::string conninfo, AttachConfig cfg = {},
           std::function<void(std::exception_ptr)> on_ready = {});
```
- **semantics**: as `attach(io, …)` and `attachHere(io, …)`, with the adapter kept in `ctx` (an asio service): nothing to build. `attach` runs while `ctx` runs (a work guard keeps `run()` from returning first), and also throws `AttachError` for an `io_context` that several threads run. relais's callbacks then run on the one thread that runs `ctx`: another thread that runs one ends the process.
- **lifetime**: `ctx` must outlive the `Attachment`. After `detach()`, `run()` returns once nothing else is pending.
- **Boost.Asio**: the same over `boost::asio::io_context`, returning `Attachment<io::BoostAsioIoContext>`.

**`async`**

```cpp
template<typename T, asio::completion_token_for<Signature> Token = /* the io_context's default */>
auto async(io::Task<T> task, Token&& token = Token());

template<typename T, asio::completion_token_for<Signature> Token = /* the io_context's default */>
auto async(io::Immediate<T> call, Token&& token = Token());
```
- **semantics**: runs a relais call as an asio asynchronous operation, through any completion token (`use_awaitable`, `deferred`, `as_tuple`, a callback, `use_future`). `Signature` is `void(std::exception_ptr, T)`, or `void(std::exception_ptr)` for `T = void`, as `co_spawn`'s; on an exception, the value is `T{}`. The default token is the `io_context` executor's (`deferred` from asio 1.29).
- **constraints**: on the thread of an `io_context` relais is attached to: `std::logic_error` otherwise. The call starts at once.
- **completion**: the handler runs on its associated executor, by default the `io_context`. A call ready at once (a cache hit) completes through the handler's immediate executor, by default a post to the `io_context`.
- **lifetime**: what the call refers to (a key, a query's SQL text and parameters) must outlive the operation, as an asio buffer does.
- **cancellation**: `terminal` or `partial` completes the operation at once with `operation_aborted`; the request runs on, its result is dropped, and relais's cache stays valid. `total` is not honoured: the request may still have its effects.
- **versions**: asio 1.27 or later (Boost 1.82 or later). With both `asio.h` and `boost_asio.h` in one translation unit, every call to it is ambiguous.

**`io::LibuvIoContext`** — `explicit LibuvIoContext(uv_loop_t* loop)`: the `IoContext` of a libuv loop, for `attach` and `attachHere`. Built and destroyed on the loop's thread, or while no thread runs the loop; destroyed after `detach()` and before the application closes the loop's handles (`uv_walk`); the loop then runs once more before `uv_loop_close`, freeing the adapter's handles. **throws** `std::system_error` if libuv cannot create its async handle.

**`attachHere` and `FdAttachment`** (`integration/fd.h`, Linux)

```cpp
[[nodiscard]] FdAttachment attachHere(std::string conninfo, AttachConfig cfg = {},
                                      std::function<void(std::exception_ptr)> on_ready = {});
```
- **semantics**: binds the calling thread, which runs another loop, to a loop of relais's own (an `io::EpollIoContext`) that the application's loop drives through one descriptor. As `attachHere(io, …)`, without the check of the loop; `on_ready` runs from `poll()`.
- **throws** `AttachError` if relais is attached to this thread already.

`FdAttachment` — move-only. Everything but `ready()` and `error()` runs on the thread that called `attachHere`.

| Member | Semantics |
|---|---|
| `int fd() const noexcept` | The descriptor to watch for reading, level-triggered: readable while relais has work. `-1` once detached. |
| `void poll()` | Runs what is ready, without waiting, and leaves `fd()` readable while work remains. **throws** `std::logic_error` on another thread. Does nothing once detached. |
| `bool ready() const` / `std::exception_ptr error() const` | As on `Attachment`. Thread-safe. |
| `std::shared_ptr<io::PgPool<io::EpollIoContext>> pool() const` | The pool; null once detached. |
| `void detach()` | Runs relais's loop until the requests in flight end (each bounded by its timeouts), unbinds the thread, and closes the pool and `fd()`. Blocks until done; idempotent. Stop watching `fd()` first. **throws** `std::logic_error` on another thread, or inside `poll()`. |
| destructor, move assignment | Detach as `detach()`; end the process on another thread, or inside `poll()`. |

### IoPool & IoPoolConfig

`io::IoPool` (`io/IoPool.h`) runs N `EpollIoContext` loops, each on its own thread pinned to a core, and attaches relais to each as `attach` does: every worker owns its own `PgPool` and `BatchScheduler`.

```cpp
static std::unique_ptr<IoPool> create(const IoPoolConfig& config);   // io/IoPool.h
```
- **returns**: `std::unique_ptr<IoPool>`, **synchronously** — `create` blocks the calling thread until every worker has connected and bound its providers. It is **not** a coroutine/`Task`. Call it from outside any event loop (e.g. `main`).
- **throws**: `io::IoPoolStartupError` if a worker fails to report ready within `startup_timeout` (a dependency blackholed at boot); a worker whose own startup throws rethrows that verbatim (e.g. an unreachable DB surfaces `PgPoolTimeout`). Either way `create()` fails fast instead of hanging.
- **other members**: `void stop()` (relais leaves every worker, each once its requests in flight have ended, then the loops stop; idempotent; also runs in `~IoPool`), `int numWorkers() const noexcept`, `Io& workerIo(int idx) noexcept` (the worker's `EpollIoContext`, for posting work / testing). `using Io = EpollIoContext`.
- **semantics**: a coroutine running on a worker routes to that worker's resources with no cross-thread hop.

`IoPoolConfig` — all fields, defaults from the header:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `num_workers` | `int` | `1` | Number of event loops / worker threads (one per core). |
| `pg_conninfo` | `std::string` | `""` | libpq conninfo; empty → libpq `PG*` env vars. |
| `pg_min_conns_per_worker` | `size_t` | `2` | PG pool floor per worker. |
| `pg_max_conns_per_worker` | `size_t` | `8` | PG pool ceiling per worker. Total PG conns = `num_workers × this` — keep under the DB's `max_connections`. |
| `max_concurrent_per_worker` | `int` | `8` | Sends in flight per worker. Concurrent writes take at most half of the PG budget (up to 16 connections), leaving the rest to reads; PostgreSQL commits them together from 3 connections on, so a write-heavy worker gains from `6` or more. |
| `pin_to_cores` | `bool` | `true` | Pin each worker thread to a CPU core. |
| `first_core` | `int` | `1` | First core index for pinning (worker `i` → `first_core + i`); `1` avoids core 0 (OS/IRQ). |
| `acquire_timeout` | `std::chrono::milliseconds` | `5000` | As `PgPoolConfig::acquire_timeout`: an unreachable DB fails `create()` instead of hanging. |
| `query_timeout` | `std::chrono::milliseconds` | `30000` | As `PgPoolConfig::query_timeout`. |
| `startup_timeout` | `std::chrono::milliseconds` | `30000` | Bounds `create()`'s wait for all workers to report ready — a worker that hangs at boot (e.g. an unreachable dependency) makes `create()` throw `io::IoPoolStartupError` rather than block forever. |
| `uncertain_settle` | `io::UncertainSettle` | `Terminate` | As `PgPoolConfig::uncertain_settle`. |
| `settle_delay` | `std::chrono::milliseconds` | `0` | As `PgPoolConfig::settle_delay`. |
| `client_check_interval` | `std::chrono::milliseconds` | `1000` | As `PgPoolConfig::client_check_interval`. |

### Task / Immediate / DetachedTask

The awaitable family in `io/Task.h`. All repository reads/writes resolve to one of these; `co_await` is the only way to consume them.

| Type | Form | Semantics |
|---|---|---|
| `Task<T>` (`T` defaults to `void`) | Lazy, move-only coroutine; symmetric transfer (resumes its continuation on completion). Frames come from a thread-local `FramePool` (~3-5 ns alloc; frames >1 KB fall back to global `new`). | Two creation paths: a coroutine body (`co_return`/`co_await` → heap frame) or `Task<T>::fromValue(T)` (pre-resolved, **zero allocation**, `await_ready()==true`). `await_resume` rethrows a captured exception. |
| `Task<void>` | Specialization. `Task<void>::ready()` is the pre-resolved (frameless) success. | `await_resume()` rethrows the stored exception if any, else returns. |
| `Immediate<T>` | Zero-overhead awaitable wrapping `variant<T, Task<T>>` (no extra discriminant). | Sync/async branch on the hot path: `Immediate(T)` is a ready value (no `Task` allocated); `Immediate(Task<T>)` delegates. Ready case: `await_ready()==true`, single move out of the variant, no coroutine frame. `take_task()` extracts the inner `Task` (valid only when `!await_ready()`). |
| `DetachedTask` | Eager, fire-and-forget coroutine (`initial_suspend`/`final_suspend` = `suspend_never`); self-destructs on completion. | Starts immediately on call. **Exceptions are swallowed** (reported to the [log callback](#logging)). For async work nobody awaits. |

> **`co_await` unifies `Task` and `Immediate`.** Both expose `await_ready`/`await_suspend`/`await_resume`, and a pre-resolved `Task` (`fromValue`/`ready`) or a ready `Immediate` short-circuits with `await_ready()==true` — no suspend, no frame. Repository reads return `Immediate<...>` and writes `Task<...>`, whatever the preset.

`whenAll` (`io/WhenAll.h`) awaits several tasks started together:

| Overload | `co_await` yields |
|---|---|
| `whenAll(Task<Ts>... tasks)` | `std::tuple<Ts...>`, a `void` task as `std::monostate`; `void` when every task is `void`. |
| `whenAll(std::span<Task<T>> tasks)` / `whenAll(std::vector<Task<T>> tasks)` | `std::vector<T>`, in input order; `void` for `T = void`. |

- **semantics**: starts every task before awaiting any, on the calling loop thread, so their queries enter the same batch instead of one round trip each; completes when all have finished. It runs nothing in parallel: the tasks interleave on one thread.
- **ownership**: `whenAll` takes the tasks over; the span overload leaves the span's tasks moved-from, never to be awaited.
- **errors**: when tasks throw, the exception of the lowest-index one is rethrown and the results are discarded.
- **lifetime**: returns the awaitable itself; `co_await` it in the same expression.

### Outcome

```cpp
template<typename T>
using Outcome = std::expected<T, std::exception_ptr>;   // runtime/Spawn.h, root ns
```
- **semantics**: the completed result of a `Task<T>`: the value, or the `std::exception_ptr` it threw. `if (r)` / `*r` access the value; `r.error()` the exception pointer. For `T = void`, presence of a value (`r.has_value()`) means success. Construct an error with `std::unexpect`.

### spawnOn

```cpp
template<io::IoContext Io, typename T, typename OnDone>
void spawnOn(Io& io, io::Task<T> task, OnDone on_done);   // runtime/Spawn.h, root ns
```
- **returns**: `void`. Does **not** block the caller.
- **semantics**: drives a lazy `Task<T>` to completion **on `io`'s loop thread**, callable from any thread; `on_done(Outcome<T>)` is invoked exactly once, also on the loop thread.

<details><summary>Mechanism — how the driver reaches the loop allocation-free</summary>

A suspended driver coroutine is created holding `task` + `on_done`; `io.post()` hands its 8-byte `coroutine_handle` to the loop (fits `std::function`'s SBO — no queue allocation); the loop resumes it, it `co_await`s the `task`, and on completion calls `on_done`.
</details>
- **constraints**: `task` and `on_done` are *moved into* the driver frame, so `on_done` need **not** be copyable (move-only callbacks are fine). Cost: exactly one coroutine-frame allocation (the driver).
- **on_done**: receives `Outcome<T>` (or `Outcome<void>`). If it throws, the exception is **swallowed** (fire-and-forget contract). The driver frame self-destructs after `on_done` returns.

> Use it to hand relais work to a loop from a thread outside it — from `main` to an `IoPool` worker, say. On the loop itself, `co_await` inline instead: no `spawnOn`, no hop.

> **Teardown caveat:** if the posted resume never runs (the `IoContext` is destroyed with a non-empty queue), the suspended driver frame leaks — same fire-and-forget semantics as a dropped `post()`.

### The `IoContext` concept

The event-loop extension point (`io/IoContext.h`): the loop relais runs its I/O on. `PgPool<Io>`, the batch scheduler, the awaiter machinery, `attach` and `spawnOn` are generic over it. Each integration is an adapter that satisfies it; [foreign-event-loops.md › Writing an adapter](foreign-event-loops.md#writing-an-adapter) covers writing one.

Required member type: `T::WatchHandle`. Required expressions:

| Expression | Result |
|---|---|
| `ctx.addWatch(int fd, IoEvent events, std::function<void(IoEvent)> io_cb)` | `T::WatchHandle` |
| `ctx.removeWatch(T::WatchHandle handle)` | `void` |
| `ctx.updateWatch(T::WatchHandle handle, IoEvent events)` | `void` |
| `ctx.post(std::function<void()> cb)` | `void` |
| `ctx.postDelayed(std::chrono::nanoseconds delay, std::function<void()> cb)` | any (ignored) |

`IoEvent` is a `uint8_t`-backed flag enum (`None`/`Read`/`Write`/`Error`) with `operator|`/`operator&`/`operator|=` and `hasEvent(set, flag)`.

The concept fixes the signatures; the contract fixes their meaning, and the conformance harness checks it.

**What relais guarantees the adapter:**

- every call but `post()` comes from the loop thread: the one that runs the loop, or, after `attachHere` before the loop starts, the one that will (`postDelayed` alone, until the loop's first turn);
- `addWatch` and `removeWatch` are never called inside an event dispatch (a watch or timer callback);
- a watched fd stays open, on the same file, until its `removeWatch`;
- `postDelayed` is rare: once per batch of reads at most, never per request;
- no timer is ever cancelled.

**What the adapter must do:**

| Method | Contract |
|---|---|
| `addWatch` | Call `cb` on the loop thread, with the `IoEvent` bits of what is ready among `mask`, for as long as the watch lasts: an adapter over one-shot waits (asio's `async_wait`) waits again after each call. May throw if the fd cannot be watched. One event split into several calls, and calls for nothing, are tolerated. A failed fd may be reported as `Error`, which relais takes as `Read`. |
| `updateWatch` | Watch for `mask` from then on. relais may call it from a watch callback, that watch's own included. |
| `removeWatch` | No call for that handle once it returns; the watch, its callback included, may be freed at once. A later `addWatch` of the same fd number is a new watch, which the old one must not affect. |
| `post` | Run `cb` once on the loop thread, in posting order, never before the callback that posted it has returned; callable from any thread, and wakes the loop if it is waiting. |
| `postDelayed` | Run `cb` once on the loop thread, `delay` from now or later. |

**Optional members**, used when present:

| Member | Effect |
|---|---|
| `bool isInLoopThread()` | True on the loop thread: `attach` then refuses that thread, which it would wait on forever, and `PgProvider::init` asserts it in debug builds. |
| `void pinThread(std::thread::id)` | Called by `attachHere` on the loop's first turn, with the loop thread: relais's callbacks run there from then on, which the adapter may check. |
| `void detached()` | Called on the loop thread once relais has left the loop and nothing of it still runs there: the `postDelayed` callbacks still pending would do nothing, and the adapter may drop them, for a loop that runs until it has no work left. |

<details>
<summary>EpollIoContext: methods beyond the concept</summary>

`EpollIoContext` (`io/EpollIoContext.h`, Linux; `using WatchHandle = int`) is relais's own loop, the one `IoPool` runs and `integration/fd.h` exposes. It satisfies `IoContext` and adds:

| Method | Notes |
|---|---|
| `void run()` | Run until `stop()`. |
| `template<typename Pred> void runUntil(Pred&& pred)` | Run iterations until `pred()` is true. |
| `void runOnce(int timeout_ms = 0)` | One loop iteration (drain posts, fire timers, `epoll_wait`). |
| `void stop()` | Stop the loop; thread-safe (writes the wakeup pipe). |
| `bool isInLoopThread() const noexcept` | True on the thread currently driving the loop. |
| `TimerToken postDelayed(…)`, `void cancelTimer(TimerToken)` | `postDelayed` returns a token (`using TimerToken = uint64_t`); `cancelTimer` cancels a pending timer, a no-op once fired or unknown. |
| `int fd() const noexcept` | The epoll descriptor, readable while the loop has work: a callback posted, a timer due, a watched descriptor ready. |
| `void poll()` | Runs what `fd()` reports, without waiting, and leaves `fd()` readable while work remains. Always from the same thread, which is then the loop thread. |

</details>

### IoContextConformance

```cpp
template<io::IoContext Io, typename Drive>
static void runAll(Io& io, Drive drive);   // testing/IoContextConformance.h
```
- **role**: the *executable contract* of `IoContext` — runnable checks for what the concept can only describe. An adapter author runs `runAll` against their type before attaching relais to it; relais's CI runs it against every shipped adapter.
- **`drive`**: the one author-supplied primitive — `drive(io, pred)` runs the loop **on the calling thread** until `pred()` returns true, re-checking `pred` between turns; the loop's wait must be bounded (10 ms suits). Each check calls it from the thread that called the check. For `EpollIoContext`: `[](auto& c, auto pred){ c.runUntil(pred); }`; for asio: `while (!pred()) ctx.run_one_for(10ms);`.
- **checks**: a posted callback runs once (C1), in order (C2); one posted from a callback runs on a later turn (C3), and one posted from a watch callback after that callback returns (C14); a watch reports a readable fd with `Read` (C4) and keeps reporting it each time it turns readable again (C15); `updateWatch` changes the mask of the same handle (C5); `removeWatch` stops delivery (C6), and a new watch on a reused fd number, from a posted task, receives that file's events (C12); a `post` from another thread runs on the loop thread and wakes it (C7); `postDelayed` fires once (C8). `runAll` runs them in that order.
- **retired checks**: C9, C10, C11 and C13 test what relais no longer needs (cancelling timers, removing a watch from its own callback). They are `[[deprecated]]`, and `runAll` does not run them.
- **framework-agnostic**: Catch-free — throws `ConformanceError` (a `std::runtime_error`) naming the broken rule, so it drops into any test framework.

> Run `runAll` again when you upgrade relais or the loop's library: the harness is what tells an adapter still holds.

### PgProvider & PgResult / Row & errors

`PgProvider` (`PgProvider.h`, root ns) is the type-erased service locator: `thread_local std::function`s bound to the loop's pool, so repositories don't name the concrete `IoContext`. **All query entry points are static methods of `PgProvider`** (not of `PgResult`/`Row`).

| Method | Returns | Notes |
|---|---|---|
| `query(const char* sql)` | `Task<PgResult>` | Parameterless query. `sql` must outlive the `co_await`. |
| `queryParams(const char* sql, const io::PgParams& params)` | `Task<PgResult>` | Parameterized; `sql` + `params` must outlive the `co_await`. Build `params` with `io::PgParams::make(args...)`, which takes the same arguments as `queryArgs`. |
| `template<io::PgArg... Args> queryArgs(const char* sql, Args&&...)` | `Task<PgResult>` | Binds each argument as listed under **Arguments** below into a `PgParams` kept in the coroutine frame; forwards to `queryParams`. |
| `queryWrite(const char* sql, const PgParams&, batch::WriteMode mode = Idempotent)` | `Task<batch::PgWriteResult>` | Sole write entry point (write batch, ordering in [runtime.md › Write ordering](runtime.md#write-ordering)). Result carries RETURNING rows + `affectedRows()`; `coalesced=true` ⇒ an identical `Idempotent` write was already batched, no DB round-trip. `WriteMode::Exclusive` (relative SET, guarded write, claim, `now()`-dependent value) is never coalesced: it runs once per caller, still batched. |
| `initialized()` | `bool` (noexcept) | Whether providers are bound on this thread. |
| `reset()` | `void` (noexcept) | Clear this thread's providers (testing). |

**Arguments** — `queryArgs` and `PgParams::make` accept a closed set of types, enforced by the `io::PgArg` concept. Nothing converts implicitly: what is sent is exactly what is written.

| Argument | Sent as |
|---|---|
| Number: any arithmetic type except `bool` and the character types (`int8_t`/`uint8_t` are numbers) | Exact decimal text |
| `bool` | `t` / `f` |
| `std::string`, `std::string_view`, `const char*` | Text |
| `std::nullptr_t` | `NULL` |
| `std::optional<T>`, `T` a number, `bool` or text | `NULL` or `T` |
| `std::vector<T>`, `T` a number, `bool`, text, or an `optional` of one | Array literal (`{1,2,3}`; text quoted when needed, `NULL` for an empty `optional`) |
| Enum, or any other type (including classes convertible to the above) | Compile error |

- **Floating point** is sent as the shortest text that reads back to the same value (`0.1` → `0.1`, `1e-7` → `1e-07`), independent of the C locale. NaN is sent as `NaN`, ±∞ as `Infinity`/`-Infinity`. Being text, the same value binds to a `real`, `double precision` or `numeric` column alike.
- **An enum must say what it stands for**: its integer (`std::to_underlying(e)`) or its database text (a `std::string`). Binding it implicitly as an integer would hide a mismatch with a text or PostgreSQL `ENUM` column.

On a thread relais is not attached to, every query entry point throws `std::logic_error`.

**Binding by hand** — `attach` binds the providers, after checking the loop, and takes them down in order; prefer it.

```cpp
template<typename Io>
static void init(
    Io& io,
    std::shared_ptr<io::PgPool<Io>> pool,
    int max_concurrent = 8);
```
- `pool` comes from `io::PgPool<Io>::create(io, conninfo, cfg)`, a `Task` that connects on the loop. `max_concurrent` (default `8`) is the loop's send budget, as `IoPoolConfig::max_concurrent_per_worker`.
- Call it on the loop thread whose pool it binds: providers are `thread_local`, so `init` on thread A binds nothing for thread B. Debug builds assert `io.isInLoopThread()` for adapters that expose it.

**`PgResult`** (`io/pg/PgResult.h`) — RAII wrapper over `PGresult`:

| Member | Returns | Notes |
|---|---|---|
| `rows()` | `int` | Row count. |
| `cols()` | `int` | Column count. |
| `valid()` / `empty()` / `ok()` | `bool` | Has a result / zero rows / status is OK (TUPLES/COMMAND/SINGLE_TUPLE). |
| `affectedRows()` | `int` | INSERT/UPDATE/DELETE count. |
| `operator[](int row)` | `Row` | Row proxy (no ownership). |

**`PgResult::Row`** — lightweight, non-owning proxy:

| Member | Returns | Notes |
|---|---|---|
| `get<T>(int col)` | `T` | Typed column (types below). A value that does not parse as `T` throws `PgError`. |
| `getOpt<T>(int col)` | `std::optional<T>` | `nullopt` when the column is NULL. |
| `isNull(int col)` | `bool` (noexcept) | NULL check. |
| `rawValue(int col)` | `std::string_view` (noexcept) | Raw bytes (borrows the `PGresult`). |
| `index()` | `int` (noexcept) | This row's index. |

`get<T>` / `getOpt<T>` accept:

| `T` | Reads |
|---|---|
| Number: any arithmetic type except `bool` and the character types | The whole value must be a `T` in range |
| `bool` | `true` when the text starts with `t`, `T` or `1` (PostgreSQL sends `t`/`f`) |
| `std::string` | A copy of the text |
| `std::string_view` | The text, valid while the `PgResult` lives |
| `std::vector<T>`, `T` a number, `bool` or `std::string` | A PostgreSQL array (`{1,2,3}`); a `NULL` element throws `PgError` |

Any other `T` is a compile error.

> **Numbers are parsed strictly.** `get<int64_t>` on `12.5` (e.g. `avg()`, which returns `numeric`) throws rather than truncating, and so does `get<int16_t>` on a value out of range. Read such a column as `double`, or cast it in SQL (`avg(x)::bigint`) to choose the rounding. The `PgError` message names the column, the value and the type: `column 2: '12.5' is not a valid int64`.

**Errors** — no error enums; the I/O layer throws exception types (caught by the awaiter and rethrown from `await_resume`):

| Type | Base | Meaning |
|---|---|---|
| `io::PgError` | `std::runtime_error` | Any PostgreSQL-layer error. |
| `io::PgNoRows` | `PgError` | Query returned no rows. |
| `io::PgConnectionError` | `PgError` | Connection-level PG failure (deterministic — DB untouched). |
| `io::PgPoolTimeout` | `PgError` | `acquire_timeout` exceeded (queue wait or connect handshake). Deterministic — DB never touched, retry-safe. |
| `io::PgUncertainError` | `PgError` | **Category** — the request was in flight when the wait failed, so the DB *may* have committed. The write path evicts the affected caches before rethrowing, and again once the write is settled. |
| `io::PgQueryTimeout` | `PgUncertainError` | A per-connection I/O wait exceeded `query_timeout`. |
| `io::PgConnectionLost` | `PgUncertainError` | The connection dropped (RST/EOF) after the request was flushed or while its result was read. |

> Catch `PgError` to handle the whole layer; catch `PgNoRows` etc. for the specific case. There is no `error_code`-style enum — branch on type. The one category that carries semantics is `PgUncertainError`: a write that throws it *may* have committed (relais has already evicted the affected caches); a write that throws a plain `PgError` provably did not. See [runtime.md › Liveness & failure semantics](runtime.md#liveness--failure-semantics).

### Logging

relais writes nothing until the application installs a callback (`Log.h`, namespace `jcailloux::relais::log`). Install it at startup; it can be replaced or removed later, from any thread. Errors a repository absorbs (a failed write returning `nullopt`, a dropped detached task) are reported only there.

```cpp
enum class Level : uint8_t { Debug, Warn, Error };
using Callback = void (*)(Level level, const char* msg, std::size_t len);

void     setCallback(Callback cb) noexcept;   // nullptr: silence
Callback getCallback() noexcept;
```
- **semantics**: the callback runs on the thread that logs, usually a loop thread, so it must be thread-safe. A thread that read the previous callback may still be running it after `setCallback` returns. `msg` holds `len` bytes and is valid only during the call.

→ Guides: [runtime.md](runtime.md), [foreign-event-loops.md](foreign-event-loops.md)

---

## Annotations

`@relais` annotations are markers placed in C++ comments that the generator (`scripts/generate_entities.py`) scans to emit the Mapping. Struct-level annotations sit on comment lines immediately above the `struct`; field-level annotations go in a trailing `// @relais ...` comment on the member line; list pagination uses `@relais_list`. This table is an **index** — the full semantics, examples, and constraints live in [entities.md](entities.md).

| Annotation | Role (one line) | Details |
|---|---|---|
| `@relais table=name` | PostgreSQL table name (required). | [entities.md](entities.md#struct-level) |
| `@relais read_only` (or `read_only=true`) | Read-only entity: no insert/update/patch, empty `Field` enum. | [entities.md](entities.md#struct-level) |
| `@relais_list limits=10,25,50` | List pagination limits (first = default, last = max). | [entities.md](entities.md#struct-level) |
| `@relais_list entity=Fqn` | Override the fully-qualified entity name for the list Descriptor. | [entities.md](entities.md#struct-level) |
| `primary_key` | Marks a primary-key field (repeat for a composite key). | [entities.md](entities.md#field-level) |
| `partition_key` | Partition column — enables single-partition DELETE pruning. | [entities.md](entities.md#field-level) |
| `db_managed` | Excluded from `INSERT` (DB-generated, e.g. serial id). | [entities.md](entities.md#field-level) |
| `timestamp` | Stored as `std::string` (ISO 8601). | [entities.md](entities.md#field-level) |
| `column=db_name` | Override the DB column name (defaults to field name). | [entities.md](entities.md#field-level) |
| `json_field` | Struct (or `vector<Struct>`) serialized to/from a JSON column. | [entities.md](entities.md#field-level) |
| `enum` | Auto-resolve the DB↔enum mapping from `glz::meta<EnumType>`. | [entities.md](entities.md#field-level) |
| `enum=db1:V1,db2:V2` | Explicit DB↔enum mapping (overrides `glz::meta`). | [entities.md](entities.md#field-level) |
| `filterable[...]` | List filter — `filterable[:param][:op]`. Ops: `eq`/`ne`/`gt`/`ge`/`lt`/`le`/`in`/`nin`/`is_null` (aliases `gte`→`ge`, `lte`→`le`, `not_in`→`nin`); default `eq`. `is_null` requires a `std::optional` field; a parameter declared twice is an error. | [lists.md](lists.md) |
| `sortable[...]` | List sort — `sortable[:param][:asc\|\|desc]`; default direction `desc`. | [lists.md](lists.md) |

> **`nullable` is not a `@relais` annotation.** Field optionality (and thus `setNull` support in `patch`) derives from the C++ type being `std::optional<T>` — `FieldInfo<F>::is_nullable` mirrors the type, not a marker.

> Full reference, examples, and constraints: **[entities.md](entities.md)**.

→ Guide: [entities.md](entities.md)

---

## Stability

relais follows [semantic versioning](https://semver.org): a release that breaks what this section covers raises the major version, one that only adds to it raises the minor version, and one that only fixes it raises the patch version. The [CHANGELOG](../CHANGELOG.md) records every change to it.

**Covered:**

- every name, signature and behaviour this file documents, and the header paths it gives for them;
- the wire format of the keyset cursor token ([TypedCursor](#typedcursor--phantom-typed-keyset-cursor)): a token minted by one release decodes in every release of the same major version;
- the `@relais` annotations, the generator's command line, `relais_generate_wrappers()`, and the generated names [entities.md](entities.md) documents (`{Class}Entity`, `{Class}Mapping`, `TraitsType::Field`, `FieldInfo<F>`);
- the CMake options `RELAIS_GDSF_ENABLED` and `RELAIS_ENABLE_METRICS`, the environment variable `RELAIS_L1_MAX_MEMORY`, and the version macros below.

**Not covered** — these may change in any release:

- every namespace named `detail` (`cache::detail::CacheTier`, `io::detail::PgConnection`, `detail::LocalRepo`, …), although public headers declare them and this file names some of them to explain a behaviour;
- a member of a documented type that this file does not list, or lists as internal;
- the rest of a generated file: regenerate it with the generator of the release you build against;
- the mechanisms the guides describe to explain a behaviour; [internals.md](internals.md) is written for contributors.

**Version macros** (`Version.h`):

```cpp
#include <jcailloux/relais/Version.h>

RELAIS_VERSION_MAJOR
RELAIS_VERSION_MINOR
RELAIS_VERSION_PATCH
RELAIS_VERSION   // MAJOR * 10000 + MINOR * 100 + PATCH: #if RELAIS_VERSION >= 40000
```

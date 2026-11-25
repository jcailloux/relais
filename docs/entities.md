# Entities & the code generator

An **entity** in relais is two decoupled pieces:

1. A **pure C++ struct** — framework-agnostic data, shareable across projects.
2. A generated **Mapping** — ORM glue (SQL strings, `fromRow`, `toInsertParams`,
   `key`, `TraitsType`, list descriptor) derived from `@relais` annotations.

At the API layer `Entity<Struct, Mapping>` fuses the two and adds on-demand
BEVE/JSON serialization. Repositories only ever speak `Entity`.

This page covers writing the struct, the annotation language, what the generator
emits (and **where** — the namespace matters), and how to wire it into CMake.

> The `Entity<Struct, Mapping>` public surface (`key()`, `json()`/`binary()`),
> the `set<F>`/`setNull<F>` patch factories (free functions in
> `jcailloux::relais::entity`), and the concept hierarchy that gates repository
> methods live in
> [api-reference.md › Entity and concepts](api-reference.md#entity-and-concepts).

## 1. Define the struct

```cpp
// entities/User.h — pure data, no relais dependency
struct User {
    int64_t id = 0;            // @relais primary_key db_managed
    std::string username;
    std::string email;
    int32_t balance = 0;
    std::string created_at;    // @relais timestamp
};
```

Struct-level annotations go on comment lines **immediately above** the
`struct`; field-level annotations go in a trailing `// @relais ...` comment on
the member line.

```cpp
// @relais table=users
struct User { ... };
```

Tags are separated by spaces and run to the end of the comment. On a member, a
note goes **before** `@relais`:

```cpp
int64_t id = 0;   // assigned by the caller — @relais primary_key
```

Above the struct, the comment must begin with `@relais`:
`// users — @relais table=users` is not an annotation. A note goes on its own
comment line, above the `// @relais` lines.

> **A GDSF build weighs every member.** relais knows the blocks of the
> standard strings and containers, `std::optional`, `std::unique_ptr` and
> nested structs; a member of a type it has no rule for (`std::shared_ptr`,
> another library's container) does not compile there until a `HeapBytes`
> specialization weighs it. See
> [caching.md › Weighing a type relais does not know](caching.md#weighing-a-type-relais-does-not-know).

## 2. Run the generator

```bash
python scripts/generate_entities.py --sources entities/ --output-dir entities/generated/
```

- `--sources` accepts a mix of directories (scanned recursively for `*.h`,
  skipping anything under a `generated/` path or named `*Wrapper*`) and explicit
  files.
- `--output-dir` is the **only** thing that controls where files land. Each
  entity is written to `{ClassName}Entity.h` in that directory — e.g.
  `User` → `entities/generated/UserEntity.h`.

### Generated-file include path is **relative**

The generated header re-includes its source struct with a path computed
*relative to the output directory*:

```cpp
// entities/generated/UserEntity.h
#include "../User.h"        // os.path.relpath(source, output_dir)
```

**Keep `SOURCES` and `OUTPUT_DIR` in a stable directory relationship.**
Generating into an unrelated tree (e.g. `/tmp`) yields a broken walk like
`../../../home/you/entities/User.h`. The safe pattern is a `generated/`
subfolder next to the sources:

```
entities/
├── User.h
└── generated/
    └── UserEntity.h     →  #include "../User.h"
```

### When generation fails

The generator never guesses: an annotation it cannot read is an error, reported
in the compiler format at the faulty tag. With `tabel=users` above `User` and
`colum=mail` on `email`:

```
entities/User.h:1:12: error: unknown struct tag 'tabel=users'; did you mean 'table='?
entities/User.h:5:43: error: unknown field tag 'colum=mail'; did you mean 'column='?
2 errors, no file written
```

A run reports the errors of every header, then exits with status 1 **without
writing any file**: the output directory stays as it was. It rejects:

- an unknown tag, or a tag at the wrong level (`table=` on a member, `sortable`
  above the struct);
- an entity without `table=`;
- a `key=` tag without a value (`column=`);
- a malformed `filterable` or `sortable` (more than three segments, a parameter
  that is not an identifier, an unknown operator or direction), `enum=` pair or
  `limits=` value;
- an `is_null` filter on a member that is not a `std::optional`, or a filter
  parameter declared twice;
- an `@relais enum` field whose enum has no `glz::meta` with `glz::enumerate` in
  the source header;
- an annotated struct whose body never closes, or that is only declared
  (`struct User;`);
- two entities that would write the same `{ClassName}Entity.h`;
- a `--sources` path that does not exist or cannot be read.

## 3. Use the generated type — mind the namespace

Everything the generator emits lives in **`namespace entity::generated`** —
both the Mapping *and* the `Entity` alias:

```cpp
// entities/generated/UserEntity.h (generated)
namespace entity::generated {

struct UserMapping { /* SQL, fromRow, TraitsType, ... */ };

using UserEntity = jcailloux::relais::Entity<::User, UserMapping>;

}  // namespace entity::generated
```

So the fully-qualified names a consumer references are
`entity::generated::UserEntity` and `entity::generated::UserMapping` — **not**
`generated::UserMapping` relative to your own namespace, and the alias does
**not** land in your namespace. Import it explicitly:

```cpp
#include <jcailloux/relais/repository/Repo.h>
#include "entities/generated/UserEntity.h"

namespace myapp {
using entity::generated::UserEntity;          // bring the alias in

using UserRepo = jcailloux::relais::Repo<UserEntity, "User">;
}
```

The generator also emits, **at global scope** (outside `entity::generated`):

- `glz::meta<::User>` — *only if the source header doesn't already define one*
  (see [Custom JSON field names](#custom-json-field-names)).
- `glz::meta<UserMapping::RowView>` — drives zero-copy row→JSON/BEVE.
- `glz::meta<EnumType>` — for each `@relais enum`/`enum=` field, *only if the
  source header doesn't already specialize it*.

## Annotation reference

### Struct-level

| Annotation | Effect |
|---|---|
| `@relais table=users` | PostgreSQL table name. Required: an entity without it is a generation error. |
| `@relais read_only` | Marks the entity read-only — no `toInsertParams`, no `update`/`patch`. Still emits an (empty) `Field` enum (see [below](#the-traitstypefield-contract)). |
| `@relais_list limits=10,25,50` | Pagination limits for a list entity. Values are sorted and de-duplicated: smallest = `defaultLimit`, largest = `maxLimit`. |
| `@relais_list entity=Fqn` | Override the fully-qualified entity name embedded in the generated list descriptor. |

### Field-level

| Annotation | Effect |
|---|---|
| `primary_key` | Marks the primary key. Repeat across fields for a composite key. |
| `db_managed` | Excluded from `INSERT` (DB-generated, e.g. serial id, default timestamp). |
| `timestamp` | Stored as `std::string` (ISO 8601). |
| `column=db_name` | Override the DB column name (defaults to the field name). |
| `json_field` | Struct (or `vector<Struct>`) serialized to/from a JSON column. For arrays of *scalars*, use a native array column instead — see [Array columns](#array-columns). |
| `enum` | Auto-resolve the DB↔enum mapping from `glz::meta<EnumType>` in the source header. |
| `enum=db1:Variant1,db2:Variant2` | Explicit DB↔enum mapping (overrides `glz::meta`). |
| `partition_key` | Partition column — enables single-partition DELETE pruning (see [caching.md](caching.md#partition-key-repositories)). |
| `filterable[...]` | List filter — see [lists.md](lists.md). |
| `sortable[...]` | List sort — see [lists.md](lists.md). |

> **Nullability is not an annotation.** A field is nullable iff its C++ type is
> `std::optional<T>` — the generator sets `FieldInfo<F>::is_nullable` from the
> type alone, and that flag is what gates `setNull<F>()` in
> [`patch`](caching.md#partial-updates-with-patch).

> **Raw JSON is not an annotation either.** A field typed `glz::raw_json` holds its
> column's text verbatim: it is read and written without being parsed.

## Array columns

A field typed `std::vector<T>` for scalar `T` (`int32_t`, `int64_t`, `double`,
`bool`, `std::string`) maps to a native SQL array column (`int8[]`, `text[]`, …),
read **and** write — no annotation. `text[]` quoting is handled both ways. Array
elements are never null: a `NULL` element on read is an error, so model the column
`NOT NULL` (or aggregate over a `NOT NULL` source). For arrays of *structs*, use
[`json_field`](#field-level) instead — objects go through a JSON column.

The typical use is an aggregated view exposed as a point-lookup entity:

```cpp
// CREATE VIEW member_role_set AS
//   SELECT owner_id, array_agg(role_id) AS role_ids
//   FROM member_roles GROUP BY owner_id;

// @relais table=member_role_set read_only
struct MemberRoleSet {
    int64_t owner_id = 0;            // @relais primary_key
    std::vector<int64_t> role_ids;
};
// MemberRoleSetRepo::find(owner_id) -> { owner_id, role_ids }
```

## Custom JSON field names

By default JSON/BEVE field names equal the C++ member names. To use different
names (e.g. camelCase for a REST API), define a `glz::meta<Struct>`
specialization **in the same header as the struct**:

```cpp
// entities/Product.h
struct Product {
    int64_t id = 0;
    std::string product_name;
    int32_t unit_price = 0;
};

template<>
struct glz::meta<Product> {           // ← in the struct header
    using T = Product;
    static constexpr auto value = glz::object(
        "id", &T::id,
        "productName", &T::product_name,   // camelCase on the wire
        "unitPrice", &T::unit_price);
};
```

### How the generator avoids an ODR clash

The generator **scans the source header for an existing `glz::meta<Struct>`
specialization** (matching the bare class name). If it finds one, it emits
**none** — yours wins. If it finds none, it emits a default mapping using the
member names.

The consequence — and the footgun:

- ✅ **Define `glz::meta<Struct>` in the same header as the struct.** Detected,
  generator stays silent, no duplicate.
- ❌ **Define it in a *separate* header.** The generator can't see it, emits its
  own, and you get **two definitions of `glz::meta<Struct>` → ODR violation**
  (duplicate-symbol / redefinition errors).

Since the struct header is framework-agnostic, every consumer that includes it —
the API and any BEVE client — shares the same naming contract. For BEVE
interop, both sides need matching `glz::meta` keys.

## CMake integration

A reusable module drives generation as a build step. See
[`cmake/RelaisGenerateWrappers.cmake`](../cmake/RelaisGenerateWrappers.cmake).

### FetchContent (most common)

`include(RelaisGenerateWrappers)` only works once the module directory is on
`CMAKE_MODULE_PATH`. With FetchContent that does **not** happen automatically —
add it explicitly:

```cmake
FetchContent_MakeAvailable(relais)

# Required: put relais's cmake/ on the module path so include() can find it
list(APPEND CMAKE_MODULE_PATH "${relais_SOURCE_DIR}/cmake")
include(RelaisGenerateWrappers)

relais_generate_wrappers(
    SOURCES   ${CMAKE_CURRENT_SOURCE_DIR}/src/entities/
    OUTPUT_DIR ${CMAKE_CURRENT_SOURCE_DIR}/src/entities/generated/
)
add_dependencies(my_app relais_generate_wrappers)
```

`relais_SOURCE_DIR` is set by `FetchContent_MakeAvailable(relais)` (lowercase
name). The module resolves the Python script in-tree or post-install
automatically.

### Installed relais

When relais was `install()`-ed, its module directory is already on
`CMAKE_MODULE_PATH` via the package config — `include(RelaisGenerateWrappers)`
works without the extra `list(APPEND ...)`.

## What the Mapping contains

For each entity the generator produces, inside `entity::generated`:

- **`{Class}Mapping`** — `table_name`, `primary_key_column(s)`,
  `insert_assigns_pk` (no PK column is `db_managed`; `SQL::insert` then binds
  the key first, in key order), a `Col` index
  enum, a `SQL` struct (`select_by_pk`, `insert`, `update`, `update_returning`,
  `update_returning_changes`, `delete_by_pk`, `delete_by_pk_returning`,
  `delete_by_pk_batch`, `select_by_pk_batch`, `returning_columns`),
  `fromRow`/`toInsertParams`/`key`, a `RowView` + `rowToJson`/`rowToBeve` for
  zero-copy serialization, `TraitsType` (the `Field` enum + `FieldInfo` for
  `patch`), a `{Field}Codec` per mapped enum field (the DB↔enum mapping,
  used by rows, writes, filters and sorts), and `heapBytes`, the room the
  members' heap blocks take at the allocator, member by member: what a GDSF
  build weighs the entity at, unless a `HeapBytes` specialization of the
  struct takes its place (see
  [caching.md › Weighing a type relais does not know](caching.md#weighing-a-type-relais-does-not-know)).
- **`{Class}Entity`** — the `Entity<Struct, Mapping>` alias (public API type).
- **Assigned-PK entities (PK not `db_managed`, ≥1 non-PK column)** — `SQL::upsert`
  (`INSERT … ON CONFLICT (pk) DO UPDATE SET …=EXCLUDED.… RETURNING …`) and
  `supports_upsert = true`, enabling `Repo::upsert`. A serial-PK entity gets
  `supports_upsert = false` and no `SQL::upsert`. See
  [caching.md › Insert-or-update](caching.md#insert-or-update-with-upsert).
- **Partition-key entities** — `SQL::delete_with_partition` +
  `makePartitionHintParams()`.
- **Filterable entities (≥1 `filterable`)** — an embedded `FilterSet` (with a
  nested `Values`) driving `eraseWhere`/`invalidateWhere`/`countWhere`, independent of any
  `ListDescriptor`.
- **List entities (≥1 `sortable`)** — an embedded `ListDescriptor` (auto-detected
  by ListMixin) and a `{Class}ListWrapper` alias. `@relais_list limits=` *alone*
  (no `sortable`/`filterable`) emits neither the `FilterSet` nor the
  `ListDescriptor` — only the `{Class}ListWrapper` alias over a descriptor-less
  Mapping, so there is no cached `query()`. A real cached list needs ≥1
  `sortable` (see [lists.md](lists.md)).

## The `TraitsType::Field` contract

`Entity<Struct, Mapping>` aliases `TraitsType::Field` unconditionally, so the
generator emits a `Field` enum for every entity. Two cases have no updatable
column and receive an empty `enum class Field : uint8_t {}`:

- a pure all-primary-key junction (e.g. `MemberRole(discord_user_id, role_id)`),
- a `read_only` view.

An entity with no non-key, non-`db_managed` column has no `UPDATE ... SET` to
generate. For such entities the generator omits `SQL::update`,
`SQL::update_returning`, `SQL::update_returning_changes` and `toUpdateParams`,
and the repository gates the full-update path (`update`, `updateOutcome`,
`updateJson`, `updateBinary`) on the `HasFullUpdate`
concept:

- `update()` (and the rest of the full-update family) is absent from the
  repository type — `HasFullUpdate` is not satisfied.
- `patch()` is gated on `HasFieldUpdate` (just requires `TraitsType::Field` to
  exist) and `!read_only`, **not** `HasFullUpdate`. The empty `Field` enum still
  satisfies `HasFieldUpdate`, so `patch()` stays present as a method template —
  it is merely uninstantiable (no `Field` enumerator to pass). It vanishes
  entirely only on a `read_only` repository.
- `insert()` and `erase()` remain available.
</content>
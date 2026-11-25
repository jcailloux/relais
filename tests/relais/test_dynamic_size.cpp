/**
 * test_dynamic_size.cpp
 *
 * Mapping::dynamicSize, deprecated: a hand-written mapping that defines it is
 * weighed by it, as 4.0 weighed it, until 5.0 removes it. Built without the
 * deprecation warning, which compile_fail_heap_bytes_dynamic_size checks.
 */

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include <jcailloux/relais/entity/Entity.h>

namespace {

struct Note {
    int64_t id = 0;
    std::string text;
};

constexpr size_t kCounted = 12'345;

/// Counts a fixed size, whatever the members hold: the mapping's count is
/// the one taken, not the members' blocks.
struct NoteMapping {
    static constexpr bool read_only = true;
    struct TraitsType { enum class Field : uint8_t {}; };
    template<typename T>
    static constexpr auto glaze_value = glz::object("id", &T::id, "text", &T::text);
    static size_t dynamicSize(const Note&) { return kCounted; }
};

/// The same mapping, and a HeapBytes for its struct: the specialization
/// replaces dynamicSize.
struct Memo {
    int64_t id = 0;
    std::string text;
};

struct MemoMapping {
    static constexpr bool read_only = true;
    struct TraitsType { enum class Field : uint8_t {}; };
    template<typename T>
    static constexpr auto glaze_value = glz::object("id", &T::id, "text", &T::text);
    static size_t dynamicSize(const Memo&) { return kCounted; }
};

}  // namespace

template<>
struct jcailloux::relais::HeapBytes<Memo> {
    size_t operator()(const Memo&, BlockWeigher&) const { return 1; }
};

TEST_CASE("Mapping::dynamicSize - a hand-written mapping is weighed by it until 5.0",
          "[gdsf][entry-bytes]")
{
    using NoteEntity = jcailloux::relais::Entity<Note, NoteMapping>;
    using MemoEntity = jcailloux::relais::Entity<Memo, MemoMapping>;

    NoteEntity note;
    note.text = std::string(100, 'x');
    CHECK(note.memoryUsage() == sizeof(NoteEntity) + kCounted);

    MemoEntity memo;
    CHECK(memo.memoryUsage() == sizeof(MemoEntity) + 1);
}

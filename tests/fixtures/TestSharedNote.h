#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include <jcailloux/relais/HeapBytes.h>

namespace relais_test {

// An entity with a member relais has no rule for (std::shared_ptr): the
// HeapBytes specialization of its struct weighs the entity, in place of the
// count the generator emits.
// @relais table=relais_test_shared_notes
struct TestSharedNote {
    int64_t id = 0;                       // @relais primary_key db_managed
    std::string title;
    std::shared_ptr<std::string> body;    // @relais json_field
};

/// The block std::make_shared<std::string> makes, under libstdc++: two
/// reference counts and a vtable pointer, then the string.
inline constexpr size_t kSharedStringBlock = sizeof(std::string) + 16;

}  // namespace relais_test

template<>
struct jcailloux::relais::HeapBytes<relais_test::TestSharedNote> {
    size_t operator()(const relais_test::TestSharedNote& note, BlockWeigher& w) const {
        size_t bytes = w(note.title);
        if (note.body) bytes += w.unread<relais_test::kSharedStringBlock>() + w(*note.body);
        return bytes;
    }
};

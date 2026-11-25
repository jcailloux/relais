// The count the generator emits weighs every member: one that has no rule does
// not compile where that count weighs it, though a HeapBytes specialization of
// the entity's struct takes its place where the entity is weighed.
#include <cstddef>

#include "../fixtures/generated/TestSharedNoteEntity.h"

size_t count(const relais_test::TestSharedNote& note) {
    return entity::generated::TestSharedNoteMapping::heapBytes(note);
}

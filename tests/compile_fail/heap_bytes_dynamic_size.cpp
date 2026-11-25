// A hand-written mapping that defines dynamicSize, as in 4.0, is still
// weighed by it, with a deprecation warning that names what replaces it. The
// test builds this file with that warning as an error.
#include <cstddef>
#include <cstdint>
#include <string>

#include <jcailloux/relais/entity/Entity.h>

struct Note {
    int64_t id = 0;
    std::string text;
};

struct NoteMapping {
    static constexpr bool read_only = true;
    struct TraitsType { enum class Field : uint8_t {}; };
    template<typename T>
    static constexpr auto glaze_value = glz::object("id", &T::id, "text", &T::text);
    static size_t dynamicSize(const Note& n) { return n.text.capacity(); }
};

size_t weigh(const jcailloux::relais::Entity<Note, NoteMapping>& note) {
    return note.memoryUsage();
}

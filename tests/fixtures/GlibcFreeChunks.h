#ifndef JCX_RELAIS_TEST_GLIBC_FREE_CHUNKS_H
#define JCX_RELAIS_TEST_GLIBC_FREE_CHUNKS_H

// A state of glibc's heap in which a block is served 16 bytes larger than its
// class, and a child process to build it in. glibc only.

#include <cstddef>
#include <cstdlib>
#include <optional>
#include <type_traits>
#include <vector>

#include <malloc.h>
#include <sys/wait.h>
#include <unistd.h>

namespace relais_test {

/// While alive, glibc holds no free chunk of Chunk bytes, the class of a
/// request of Chunk - 8 bytes, and free chunks of Chunk + 16 between blocks in
/// use: it then serves a request of that class from a chunk of Chunk + 16,
/// whole, the 16 bytes left being too few for a chunk (32 at least). A first
/// read of the classes may meet that state: the heap at the first tier is the
/// program's.
template<size_t Chunk>
class FreeChunksOfTheNextClass {
    // Both classes on the fast lists (chunks up to 128 bytes), which merge
    // into the others only when told to.
    static_assert(Chunk >= 32 && Chunk % 16 == 0 && Chunk + 16 <= 128);

public:
    FreeChunksOfTheNextClass() {
        held_.reserve(size_t{1} << 18);
        std::vector<void*> planted;
        planted.reserve(kPlanted);
        // The fast lists merged into the others first: there, free chunks
        // never lie side by side.
        malloc_trim(0);
        // The free chunks of both classes taken, so that the ones planted lie
        // between two blocks in use and keep their size once free.
        const bool took = takeAll(kRequest, Chunk) && takeAll(kNextRequest, kNext);
        void* room = std::malloc(kRoom);
        for (size_t i = 0; i < kPlanted; ++i) {
            planted.push_back(std::malloc(kNextRequest));
            held_.push_back(std::malloc(kNextRequest));
        }
        // Freed, the planted chunks wait in the per-thread cache and the fast
        // list of their class, which serve only requests of their own class.
        // The chunks of Chunk bytes that cutting them left are taken next,
        // then cut from `room`: from the top of the heap, glibc would first
        // merge the fast lists into the others, and these chunks would take
        // the planted ones.
        for (void* p : planted) std::free(p);
        std::free(room);
        took_ = took && takeAll(kRequest, Chunk);
        // The fast list merged into the others: a request of Chunk's class
        // reaches the planted chunks there.
        malloc_trim(0);
    }
    ~FreeChunksOfTheNextClass() {
        for (void* p : held_) std::free(p);
    }
    FreeChunksOfTheNextClass(const FreeChunksOfTheNextClass&) = delete;
    FreeChunksOfTheNextClass& operator=(const FreeChunksOfTheNextClass&) = delete;

    /// Whether every free chunk of both classes was taken, before and after
    /// planting.
    [[nodiscard]] bool took() const { return took_; }

private:
    static constexpr size_t kNext = Chunk + 16;
    /// The largest request of each class: the chunk less its size word.
    static constexpr size_t kRequest = Chunk - 8;
    static constexpr size_t kNextRequest = kNext - 8;
    static constexpr size_t kPlanted = 64;
    /// Room for the chunks of Chunk bytes taken after planting, ahead of the
    /// top of the heap: those cutting left, and the 32 in a row of takeAll.
    static constexpr size_t kRoom = 4096;

    /// Allocates blocks of n bytes, in chunks of `chunk`, until 32 in a row
    /// lie one after the other: glibc cuts those from a larger free chunk or
    /// from the top of the heap, which it does only once no free chunk of
    /// their class is left. Free chunks never lie so: glibc merges free
    /// neighbors, and its per-thread cache keeps at most 7 of a class.
    bool takeAll(size_t n, size_t chunk) {
        const char* previous = nullptr;
        size_t in_a_row = 0;
        while (held_.size() < held_.capacity()) {
            auto* p = static_cast<char*>(std::malloc(n));
            held_.push_back(p);
            in_a_row = previous != nullptr && p == previous + chunk ? in_a_row + 1 : 0;
            previous = p;
            if (in_a_row == 32) return true;
        }
        return false;
    }

    std::vector<void*> held_;
    bool took_ = false;
};

/// Runs `report` in a child process, where the calling thread runs alone: no
/// other thread frees into the heap while it builds a state. Returns what it
/// reports, or nothing when the child fails.
template<typename Result, typename Report>
std::optional<Result> inChildProcess(Report report) {
    static_assert(std::is_trivially_copyable_v<Result>);
    int fds[2];
    if (pipe(fds) != 0) return std::nullopt;
    const pid_t child = fork();
    if (child == 0) {
        close(fds[0]);
        const Result r = report();
        const bool written = write(fds[1], &r, sizeof r) == static_cast<ssize_t>(sizeof r);
        _exit(written ? 0 : 1);
    }
    close(fds[1]);
    Result r{};
    const bool got = child > 0 && read(fds[0], &r, sizeof r) == static_cast<ssize_t>(sizeof r);
    close(fds[0]);
    int status = 0;
    if (child > 0) waitpid(child, &status, 0);
    if (!got || !WIFEXITED(status) || WEXITSTATUS(status) != 0) return std::nullopt;
    return r;
}

}  // namespace relais_test

#endif  // JCX_RELAIS_TEST_GLIBC_FREE_CHUNKS_H

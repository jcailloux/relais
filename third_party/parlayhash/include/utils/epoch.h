// Vendored from cmuparlay's parlayhash (MIT, see LICENSE) and changed for
// relais. Among the changes, those that alter when retired blocks are freed:
//   - update_epoch_steps starts a new scan from the current epoch when a full
//     update_epoch advanced it meanwhile (upstream catches up one epoch per
//     scan of the announcements, and advances nothing meanwhile: after K full
//     updates, no thread frees what it retires for K + 1 scans, not one);
//   - an advancer, a thread attached to advance the epoch for every worker
//     (see attach_advancer), relieves Retire of its steps: while one is
//     attached, a worker steps only after it retired fallback_retires blocks
//     into a pool without seeing the epoch move (upstream steps every 10
//     retires); each worker counts its retires, which the advancer reads;
//     an advancer that rests, nothing retired for a while, is woken by the
//     next retire (see rest); a worker reads the epoch it frees on with
//     acquire (see rotate), the advance made by another thread;
//   - a scan of the announcements issues its membarrier once per epoch (see
//     barrier_once): a step that a worker of the first group holds back, or
//     a full update that a reader holds back, checks them again without
//     another (upstream issues one each time a step starts the first group:
//     a worker held back there costs one every 10 retires of every thread
//     that steps). Safe: what the barrier made visible stays visible, and a
//     thread that announces after it reads the epoch it was issued in, or a
//     later one, which holds back no advance from that epoch;
//   - a worker readies both its lists when the epoch moved twice since its
//     current list started (upstream frees the older one only, and the other
//     one an epoch later, at the worker's next retire then);
//   - what is ready is freed a block or two per retire, not a list at once
//     (upstream frees the older list as it turns over): a retire's work stays
//     constant, with lists of thousands of blocks between two advances, and a
//     caller that retires under a guard does not hold the epoch back while a
//     list is freed; the allocator gets a block back for each it hands out. A
//     thread that frees its own lists, not at its next retires, frees them a
//     slice at a time (see release_retired);
//   - readers can announce with tickets (see EpochGuard), one per guard, not
//     per worker, so that a guard can end on another thread; the top of the
//     free tickets carries a count of its changes (see ticket_free_head), so a
//     ticket is lent to one guard at a time: lent to two, the first one's end
//     would let the epoch advance past the second one's reads; the ticket a
//     thread keeps for its next guard goes back to the free tickets at the
//     thread's end (see ticket_pocket): kept, threads that come and go would
//     use them all up; the tickets come in chunks, one added when guards
//     have taken them all (see ticket_chunks): a fixed number would abort the
//     process past as many guards at once;
//   - the tables of one slot per worker, the announcements and each pool's
//     retire lists, come in chunks too, one added when a worker's id falls
//     past them (see worker_slots): upstream's have 1024 slots, which a worker
//     id passes once more than 1024 threads that touch the epoch are alive at
//     once; such a worker read and wrote past the table, then a full update
//     aborted the process;
//   - the epoch every pool shares is never destroyed (see get_epoch_slow): a
//     thread that ends after the statics were destroyed gives its tickets
//     back to it.

// ***************************
// Epoch-based memory reclamation
// Supports:
//     epoch::with_epoch(F f),
// which runs f within an epoch, as well as:
//     epoch::New<T>(args...)
//     epoch::Retire(T* a)   -- delays destruction and free
//     epoch::Delete(T* a)   -- destructs and frees immediately
// Retire delays destruction and free until no operation that was in a
// with_epoch at the time it was run is still within the with_epoch.
//
// All operations take constant time overhead (beyond the cost of the
// system malloc and free).
//
// Designed to work with C++ threads, or compatible threading
// libraries.  In particular it uses thread_local variables, and no two
// concurrent processes can share the same instance of the  variable.
//
// When NDEBUG is not set, the operations check for memory corruption
// of the bytes immediately before and after the object, and check
// for double retires/deletes.  Also:
//     epoch::check_ptr(T* a)
// will check that an object allocated using epoch::New(..) has not
// been corrupted.
//
// New<T>, Retire and Delete use a shared pool for the retired lists,
// which, although not very large, is not cleared until program
// termination.  A private pool can be created with
//     epoch::memory_pool<T> a;
// which then supports a->New(args...), a->Retire(T*) and
// a->Delete(T*).  On destruction of "a", all elements of the retired
// lists will be destructed and freed.
//
// Achieves constant times overhead by incrementally taking steps.
// In particular every Retire takes at most a constant number of
// incremental steps towards updating the epoch and clearing the
// retired lists.
//
// Developed as part of parlay project at CMU, initially for flock then
// used for verlib, and parlayhash.
// Current dependence on parlay is just for parlay::my_thread_id() and
// parlay::num_thread_ids() which are from "parlay/thread_specific.h".
// ***************************

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <new>
#include <ostream>
#include <vector>
#include <type_traits>
#include <utility>
// Needed for parlay::my_thread_id of parlay::num_thread_ids
#include "threads/thread_specific.h"

#ifndef PARLAY_EPOCH_H_
#define PARLAY_EPOCH_H_

#ifndef NDEBUG
// Checks for corruption of bytes before and after allocated structures, as well as double frees.
// Requires some extra memory to pad the front and back of a structure.
#define EpochMemCheck 1
#endif
//#define EpochMemCheck 1

#ifdef __linux__
#include <linux/membarrier.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

// ***************************
// epoch structure
// ***************************

namespace epoch {

  // ***************************
  // Memory accounting
  // ***************************
  //
  // An application that counts the memory it holds gives a pool (and a
  // parlay_hash its table) a ledger. They then report each change of the
  // bytes they hold, as the room each block takes at the allocator. Without
  // a ledger, nothing is reported.

  // Where the bytes go, and the room a block takes.
  struct memory_ledger {
    void (*add)(int64_t bytes);  // + on allocation, - on release
    size_t (*room)(size_t requested, const void* block);
  };

  // What a memory_pool<T> reports to `ledger`:
  //   - each block it allocates, from the value's construction to its
  //     destruction, at the bytes `weigh` gives it (the block's room, and what
  //     the value owns);
  //   - the array of each retire list, which keeps its capacity.
  // And to `transit`, if set, the blocks a worker retires while it weighs its
  // retires (see memory_pool::weigh_retires), at the same weight, from their
  // retire to their destruction: the part of what `ledger` counts that is on
  // its way out.
  template <typename T>
  struct pool_accounting {
    const memory_ledger* ledger;
    size_t (*weigh)(const T& value, const void* block, size_t block_size);
    const memory_ledger* transit = nullptr;
  };

  // What a worker's lists in a pool still hold after it freed some of them
  // (see memory_pool::release_retired).
  struct retired_left {
    bool ready = false;    // blocks no reader can see, left to free
    bool waiting = false;  // blocks the next advances of the epoch ready
  };

  namespace internal {

  inline int worker_id() {return parlay::my_thread_id(); }
  inline int num_workers() {return parlay::num_thread_ids();}

  // A table of one slot per worker id, in chunks never freed while the table
  // lives: chunk 0 holds slots 0 to first_slots - 1, built with the table;
  // chunk k >= 1, as many slots as there are before it, from
  // first_slots << (k - 1) on, built by the first worker whose id falls in it
  // (the tickets grow the same way). A slot keeps its address while the table
  // lives. Worker ids are dense, below num_workers(), and an id goes to the
  // next thread once its thread ends: the chunks cover the most workers ever
  // alive at once, and at most twice as many slots.
  template <typename Slot>
  struct worker_slots {
    static constexpr int first_bits = 10;
    static constexpr size_t first_slots = size_t{1} << first_bits;
    // Every worker id: parlay's are unsigned ints.
    static constexpr int max_chunks = 32 - first_bits + 1;

    static constexpr int chunk_of(size_t id) {
      return id < first_slots ? 0 : std::bit_width(id) - first_bits;
    }
    static constexpr size_t chunk_base(int k) {
      return k == 0 ? 0 : first_slots << (k - 1);
    }
    static constexpr size_t chunk_size(int k) {
      return k == 0 ? first_slots : first_slots << (k - 1);
    }

    worker_slots() : first_(new Slot[first_slots]) {
      chunks_[0].store(first_, std::memory_order_relaxed);
    }
    ~worker_slots() {
      for (auto& chunk : chunks_) delete[] chunk.load(std::memory_order_relaxed);
    }
    worker_slots(const worker_slots&) = delete;
    worker_slots& operator=(const worker_slots&) = delete;

    // The slot of worker `id`, its chunk built first if no worker of it came
    // before: how a worker reaches its own slot. In the first chunk, a
    // compare more than an index into a vector.
    Slot& operator[](size_t id) {
      if (id < first_slots) [[likely]] return first_[id];
      const int k = chunk_of(id);
      Slot* chunk = chunks_[k].load(std::memory_order_acquire);
      if (chunk == nullptr) [[unlikely]] chunk = build(k);
      return chunk[id - chunk_base(k)];
    }

    // Slot `id`, or null when its chunk was never built: no worker of it
    // reached its slot. How a thread reads the slots of others.
    Slot* find(size_t id) {
      if (id < first_slots) return &first_[id];
      const int k = chunk_of(id);
      Slot* chunk = chunks_[k].load(std::memory_order_acquire);
      return chunk == nullptr ? nullptr : &chunk[id - chunk_base(k)];
    }

    // Whether `pred` holds for a slot below `n` among those built, read in
    // order; stops at the first one.
    template <typename Pred>
    bool any(size_t n, Pred pred) {
      for (int k = 0; k < max_chunks && chunk_base(k) < n; k++) {
        Slot* chunk = chunks_[k].load(std::memory_order_acquire);
        if (chunk == nullptr) continue;
        const size_t m = std::min(chunk_size(k), n - chunk_base(k));
        for (size_t i = 0; i < m; i++)
          if (pred(chunk[i])) return true;
      }
      return false;
    }

    // Calls f on each slot below `n` among those built.
    template <typename F>
    void for_each(size_t n, F f) {
      any(n, [&](Slot& s) { f(s); return false; });
    }

   private:
    // One worker builds a chunk; another that waited takes it. Aborts out of
    // memory. Out of line: once per chunk.
    [[gnu::noinline]] Slot* build(int k) {
      std::lock_guard<std::mutex> lock(growth_);
      Slot* chunk = chunks_[k].load(std::memory_order_relaxed);
      if (chunk != nullptr) return chunk;
      chunk = new (std::nothrow) Slot[chunk_size(k)];
      if (chunk == nullptr) { std::cerr << "epoch: out of worker slots" << std::endl; abort(); }
      chunks_[k].store(chunk, std::memory_order_release);
      return chunk;
    }

    Slot* const first_;
    std::atomic<Slot*> chunks_[max_chunks] = {};
    std::mutex growth_;
  };

    inline void epoch_barrier() {
    #ifdef __linux__
          syscall(__NR_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0, 0);
    #else
          std::atomic_thread_fence(std::memory_order_seq_cst);
    #endif
        }

        inline void init_membarrier() {
    #ifdef __linux__
          syscall(__NR_membarrier, MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED, 0, 0);
    #endif
    }

struct alignas(64) epoch_s {

  // functions to run when epoch is incremented
  std::vector<std::function<void()>> before_epoch_hooks;
  std::vector<std::function<void()>> after_epoch_hooks;

  struct alignas(64) announce_slot {
    std::atomic<long> last;
    // The blocks the worker retired, every pool together: written by the
    // worker alone, summed by an advancer (see retires).
    std::atomic<unsigned long> retired;
    announce_slot() : last(-1l), retired(0) {}
  };

  worker_slots<announce_slot> announcements;

  // A reader's mark, one per guard (see EpochGuard): the epoch it announces,
  // -1 when inactive. Its address stays while the epoch lives: the guard
  // holds it.
  struct alignas(64) epoch_ticket {
    std::atomic<long> epoch{-1};
    // Its successor on the free tickets (see ticket_free_head). A pop reads it
    // while the ticket may be taken and given back meanwhile, its successor
    // rewritten: that read is then stale, and the pop's CAS fails.
    std::atomic<int> next{-1};
    int index = 0;  // its number (see ticket_at)
  };

  // The tickets, in chunks never freed while the epoch lives: chunk 0 holds
  // tickets 0 to first_tickets - 1, built with the epoch; chunk k >= 1, added
  // when guards have taken all the tickets before it, as many as there are
  // before it, from first_tickets << (k - 1) on (parlay's ThreadSpecific
  // grows the same way). 64 bytes a ticket: the chunks hold first_tickets, or
  // at most twice as many tickets as were ever out at once (held by guards,
  // or kept in pockets).
  static constexpr int first_ticket_bits = 12;
  static constexpr int first_tickets = 1 << first_ticket_bits;
  // 2^30 tickets in all: a number of tickets fits an int.
  static constexpr int max_ticket_chunks = 19;
  std::atomic<epoch_ticket*> ticket_chunks[max_ticket_chunks] = {};
  int ticket_chunk_count = 0;  // under ticket_growth
  std::mutex ticket_growth;    // one thread adds a chunk at a time

  static constexpr int ticket_chunk(int t) {
    return t < first_tickets
        ? 0 : std::bit_width(static_cast<unsigned>(t)) - first_ticket_bits;
  }
  static constexpr int ticket_chunk_base(int k) {
    return k == 0 ? 0 : first_tickets << (k - 1);
  }
  static constexpr int ticket_chunk_size(int k) {
    return k == 0 ? first_tickets : first_tickets << (k - 1);
  }
  // The ticket numbered t: its chunk was published before t went on the free
  // tickets, and the acquire read of their top that found t carries it.
  epoch_ticket& ticket_at(int t) {
    const int k = ticket_chunk(t);
    return ticket_chunks[k].load(std::memory_order_acquire)[t - ticket_chunk_base(k)];
  }

  // The free tickets: a stack linked by epoch_ticket::next, whose top packs
  // the top ticket's number (low 32 bits, -1 when empty) and a count of the
  // top's changes (high 32 bits). A pop that read a top which was taken, then
  // given back with another ticket under it, fails its CAS on the count: on
  // the ticket alone, it would put the ticket it read under it, now lent,
  // back on top. Starts with ticket 0 on top, unchanged. Alone on its cache
  // line: a guard that takes from the stack or gives back to it writes it,
  // while every guard reads the epoch.
  alignas(64) std::atomic<uint64_t> ticket_free_head{0};
  // The highest number of a ticket ever taken from the free tickets, + 1: the
  // scans of the tickets stop there (see ticket_holds_back).
  alignas(64) std::atomic<int> ticket_high_water{0};

  // A thread's pocket: the ticket its last guard gave back, which its next
  // guard of the same epoch takes without a CAS on the top of the stack.
  // `ticket` holds the address of a ticket of `owner`, or else one of the
  // states below, which no ticket's address is, with `owner` null. One pocket
  // per thread for all epochs: a private epoch_s outlives the threads that
  // gave its tickets back. No destructor: GCC reaches a thread_local that has
  // one through a call that checks its initialization, on each access.
  // ticket_pocket_return gives it back.
  struct ticket_pocket {
    epoch_s* owner;
    uintptr_t ticket;
  };
  static constexpr uintptr_t pocket_empty = 0;
  static constexpr uintptr_t pocket_unarmed = 1;  // empty, its return not armed yet
  static constexpr uintptr_t pocket_closed = 2;   // returned: holds nothing more
  static inline thread_local ticket_pocket tl_pocket{nullptr, pocket_unarmed};

  // At the thread's end, gives the pocket's ticket back to the stack of its
  // epoch, and closes the pocket: a guard that ends after that, in another
  // thread_local's destructor, gives its ticket back to the stack. Armed by
  // its first use on the thread, as the pocket first fills. The global epoch
  // is never destroyed: a thread that ends after the statics gives its
  // ticket back to it too.
  struct ticket_pocket_return {
    ~ticket_pocket_return() {
      ticket_pocket& p = tl_pocket;
      if (p.owner != nullptr)
        p.owner->push_free_ticket(reinterpret_cast<epoch_ticket*>(p.ticket));
      p = {nullptr, pocket_closed};
    }
  };
  static inline thread_local ticket_pocket_return tl_pocket_return;
#ifdef RELAIS_BUILDING_TESTS
  // While set, called by each pop between its read of the top and its CAS.
  static inline std::atomic<void (*)()> ticket_pop_pause{nullptr};
#endif

  static constexpr uint64_t pack_free_head(int ticket, uint32_t changes) {
    return (uint64_t{changes} << 32) | static_cast<uint32_t>(ticket);
  }
  static constexpr int free_head_ticket(uint64_t head) {
    return static_cast<int32_t>(static_cast<uint32_t>(head));
  }
  static constexpr uint32_t free_head_changes(uint64_t head) {
    return static_cast<uint32_t>(head >> 32);
  }

  std::atomic<long> current_epoch;
  // The advancers attached (see attach_advancer), and whether one rests (see
  // rest): read by every Retire beside the epoch.
  std::atomic<int> advancers{0};
  std::atomic<bool> resting{false};
  std::atomic<void (*)()> wake_advancer{nullptr};
  epoch_s() :
    current_epoch(0),
    epoch_state(0) {
    add_ticket_chunk();  // tickets 0 to first_tickets - 1, linked in order
    init_membarrier();
  }

  // A private epoch's end: the guards on it have ended, and the threads that
  // gave its tickets back too (see ticket_pocket).
  ~epoch_s() {
    for (auto& chunk : ticket_chunks) delete[] chunk.load(std::memory_order_relaxed);
  }

  long get_current() {
    return current_epoch.load(std::memory_order_relaxed);
  }

  long get_my_epoch() {
    return announcements[worker_id()].last;
  }

  void set_my_epoch(long e) {
    announcements[worker_id()].last = e;
  }

  int announce() {
    size_t id = worker_id();
    announce_slot& slot = announcements[id];
    while (true) {
      long current_e = get_current();
#ifdef __linux__
      slot.last.store(current_e, std::memory_order_relaxed);
#else
      long tmp = current_e;
      slot.last.exchange(tmp, std::memory_order_seq_cst);
#endif
      if (get_current() == current_e) return id;
    }
  }

  void unannounce(size_t id) {
    announcements[id].last.store(-1l, std::memory_order_release);
  }

  // Ticket-based announce/unannounce (thread-hop safe)
  epoch_ticket* acquire_ticket() {
    ticket_pocket& p = tl_pocket;
    if (p.owner == this) {
      epoch_ticket* t = reinterpret_cast<epoch_ticket*>(p.ticket);
      p = {nullptr, pocket_empty};
      return t;
    }
    if (epoch_ticket* t = pop_free_ticket()) return t;
    return add_tickets();
  }

  // Takes the ticket on top of the free tickets, and raises the high-water
  // mark to it (a ticket from a pocket is under it already: it was taken
  // from the free tickets before). Null when none is free.
  epoch_ticket* pop_free_ticket() {
    // The acquire read of the top orders the read of its successor after the
    // push that put it there; a later push of the same ticket rewrote it, but
    // also changed the count, and the CAS fails.
    uint64_t head = ticket_free_head.load(std::memory_order_acquire);
    int t;
    while ((t = free_head_ticket(head)) >= 0) {
      epoch_ticket& ticket = ticket_at(t);
      const int next = ticket.next.load(std::memory_order_relaxed);
#ifdef RELAIS_BUILDING_TESTS
      if (auto pause = ticket_pop_pause.load(std::memory_order_relaxed)) pause();
#endif
      if (ticket_free_head.compare_exchange_weak(
              head, pack_free_head(next, free_head_changes(head) + 1),
              std::memory_order_acq_rel, std::memory_order_acquire)) {
        raise_high_water(t);
        return &ticket;
      }
    }
    return nullptr;
  }

  // Before the guard publishes its epoch: seq_cst, so that the scanner sees
  // the mark before the epoch store. Safe even if the scanner reads the mark
  // before the epoch is set: the ticket's epoch is -1 (inactive), and the
  // scanner skips it.
  void raise_high_water(int t) {
    int hw = ticket_high_water.load(std::memory_order_relaxed);
    while (t >= hw) {
      if (ticket_high_water.compare_exchange_weak(hw, t + 1,
              std::memory_order_seq_cst, std::memory_order_relaxed))
        break;
    }
  }

  // No ticket free: adds the next chunk, keeps its first ticket and puts the
  // others on top of the free tickets. One thread at a time: one that finds
  // tickets given back or added meanwhile takes one of them instead. Out of
  // line: rare, and long.
  [[gnu::noinline]] epoch_ticket* add_tickets() {
    std::lock_guard<std::mutex> lock(ticket_growth);
    if (epoch_ticket* t = pop_free_ticket()) return t;
    const int size = ticket_chunk_size(ticket_chunk_count);
    epoch_ticket* chunk = add_ticket_chunk();
    push_free_tickets(chunk[1].index, chunk[size - 1]);
    raise_high_water(chunk[0].index);
    return &chunk[0];
  }

  // Builds the next chunk, its tickets linked in order, the last one to none,
  // and publishes it. Aborts past the last chunk, or out of memory.
  epoch_ticket* add_ticket_chunk() {
    const int k = ticket_chunk_count;
    epoch_ticket* chunk = k < max_ticket_chunks
        ? new (std::nothrow) epoch_ticket[ticket_chunk_size(k)] : nullptr;
    if (chunk == nullptr) { std::cerr << "epoch: out of tickets" << std::endl; abort(); }
    const int base = ticket_chunk_base(k), size = ticket_chunk_size(k);
    for (int i = 0; i < size; i++) {
      chunk[i].index = base + i;
      chunk[i].next.store(i + 1 < size ? base + i + 1 : -1, std::memory_order_relaxed);
    }
    ticket_chunks[k].store(chunk, std::memory_order_release);
    ticket_chunk_count = k + 1;
    return chunk;
  }

  void release_ticket(epoch_ticket* t) {
    t->epoch.store(-1l, std::memory_order_release);
    ticket_pocket& p = tl_pocket;
    if (p.ticket == pocket_empty) {
      p = {this, reinterpret_cast<uintptr_t>(t)};
      return;
    }
    release_ticket_slow(t);
  }

  // A pocket not armed yet (the thread's first fill arms its return), full or
  // closed. Out of line: inlined, it made GCC stop inlining the destructor of
  // a guard moved from, which then costs a call that does nothing.
  [[gnu::noinline]] void release_ticket_slow(epoch_ticket* t) {
    ticket_pocket& p = tl_pocket;
    if (p.ticket == pocket_unarmed) {
      static_cast<void>(&tl_pocket_return);  // its first use arms it
      p = {this, reinterpret_cast<uintptr_t>(t)};
      return;
    }
    push_free_ticket(t);
  }

  // Puts t on top of the free tickets.
  void push_free_ticket(epoch_ticket* t) { push_free_tickets(t->index, *t); }

  // Puts the tickets from the one numbered `first` to `last`, linked, on top
  // of the free tickets.
  void push_free_tickets(int first, epoch_ticket& last) {
    uint64_t head = ticket_free_head.load(std::memory_order_relaxed);
    do { last.next.store(free_head_ticket(head), std::memory_order_relaxed); }
    while (!ticket_free_head.compare_exchange_weak(
               head, pack_free_head(first, free_head_changes(head) + 1),
               std::memory_order_release, std::memory_order_relaxed));
  }

  epoch_ticket* announce_ticket() {
    epoch_ticket* t = acquire_ticket();
#ifdef __linux__
    // On Linux, epoch_barrier() (MEMBARRIER_CMD_PRIVATE_EXPEDITED) guarantees
    // that when the scanner reads this ticket, it sees our store. A stale
    // epoch value is safe: it's conservative (prevents the scanner from
    // advancing), and we don't hold pointers to data from before our announce.
    // This eliminates the verification re-read of current_epoch.
    t->epoch.store(get_current(), std::memory_order_relaxed);
    return t;
#else
    while (true) {
      long current_e = get_current();
      long tmp = current_e;
      t->epoch.exchange(tmp, std::memory_order_seq_cst);
      if (get_current() == current_e) return t;
    }
#endif
  }

  void unannounce_ticket(epoch_ticket* t) { release_ticket(t); }

  // Whether a ticket announces an epoch before e: it holds the advance from e
  // back. Reads the tickets up to the high-water mark. The chunks under the
  // mark reach the scan through it: a thread raises it past a chunk's start
  // after it took a ticket of that chunk, published before.
  bool ticket_holds_back(long e) {
    const int hw = ticket_high_water.load(std::memory_order_seq_cst);
    for (int k = 0, base = 0; base < hw; base = ticket_chunk_base(++k)) {
      const epoch_ticket* chunk = ticket_chunks[k].load(std::memory_order_acquire);
      const int n = std::min(ticket_chunk_size(k), hw - base);
      for (int i = 0; i < n; i++) {
        const long te = chunk[i].epoch.load(std::memory_order_acquire);
        if (te != -1l && te < e) return true;
      }
    }
    return false;
  }

  // An advancer is a thread that advances the epoch for every worker, by full
  // update_epoch calls; relais's, at most one per millisecond while blocks
  // retired wait for one (it reads the counts of retires, see retires). While
  // one is attached, Retire pushes, frees a block or two of what is ready,
  // and takes no step: no membarrier, no scan of the announcements on a
  // worker's path. A worker that retired memory_pool::fallback_retires
  // blocks into a pool without seeing the epoch move (no advancer runs, or
  // none advances) steps again until it moves. `wake`, if set, ends an
  // advancer's rest (see rest).
  void attach_advancer(void (*wake)() = nullptr) {
    if (wake != nullptr) wake_advancer.store(wake, std::memory_order_relaxed);
    advancers.fetch_add(1);
  }
  void detach_advancer() { advancers.fetch_sub(1); }
  bool has_advancer() { return advancers.load(std::memory_order_relaxed) > 0; }

  // An advancer that waits long, nothing retired for a while, rests: the next
  // Retire calls the wake it attached with (see wake_if_resting), once. Its
  // flag is read relaxed and no fence orders it against the counts of
  // retires: a retire that misses it, as the advancer starts to rest, wakes
  // nothing, and the advancer sees that retire when its wait ends.
  void rest(bool on) {
    if (resting.load(std::memory_order_relaxed) != on)
      resting.store(on, std::memory_order_relaxed);
  }

  // Called by each Retire: a load, and the exchange and the wake only while
  // an advancer rests.
  void wake_if_resting() {
    if (resting.load(std::memory_order_relaxed)
        && resting.exchange(false, std::memory_order_relaxed))
      if (void (*wake)() = wake_advancer.load(std::memory_order_relaxed)) wake();
  }

  // Counts a block retired by worker `id`, on its own slot.
  void count_retire(size_t id) {
    std::atomic<unsigned long>& r = announcements[id].retired;
    r.store(r.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
  }

  // The blocks every worker retired so far. Never goes back: a slot is never
  // reset, a worker id taken again counts on.
  unsigned long retires() {
    unsigned long sum = 0;
    announcements.for_each(num_workers(), [&](announce_slot& s) {
      sum += s.retired.load(std::memory_order_relaxed);
    });
    return sum;
  }

  // Whether worker slot `s` announces an epoch before e: it holds the advance
  // from e back. A slot whose chunk was never built announces nothing: a
  // worker builds it before it announces, so a scan whose barrier came after
  // the announcement sees both.
  static bool holds_back(announce_slot& s, long e) {
    return s.last != -1l && s.last < e;
  }

  // top 16 bits are used for the process id, and the bottom 48 for
  // the epoch number
  using state = size_t;
  std::atomic<state> epoch_state;

  // The membarriers the scans of the announcements issued so far, and the
  // epoch the last one was issued in (see barrier_once).
  std::atomic<unsigned long> barriers{0};
  std::atomic<long> barrier_epoch{-1};

  // The barrier a scan of the announcements needs before it reads them, to
  // advance the epoch from `e`: once per epoch, whatever the scans that
  // follow, by any thread. What it made visible (an announcement made
  // before it) stays visible; a thread that announces after it reads `e` or
  // a later epoch, which holds back no advance from `e`. A scan that a slot
  // or a ticket holds back reads them again later without another barrier.
  void barrier_once(long e) {
    if (barrier_epoch.load(std::memory_order_acquire) == e) return;
    epoch_barrier();
    barriers.fetch_add(1, std::memory_order_relaxed);
    barrier_epoch.store(e, std::memory_order_release);
  }

  // Attempts to takes num_steps checking the announcement array to
  // see that all slots are up-to-date with the current epoch.  Once
  // they are, the epoch is updated.  Designed to deamortize the cost
  // of sweeping the announcement array--every thread only does
  // constant work.
  state update_epoch_steps(state prev_state, int num_steps) {
    state current_state = epoch_state.load();
    if (prev_state != current_state)
      return current_state;
    size_t i = current_state >> 48;
    size_t current_e = ((1ul << 48) - 1) & current_state;
    // A full update_epoch advances current_epoch, not this state. Catching up
    // one epoch per scan would advance nothing for as many scans as full
    // updates ran, each scan checking again what an update already checked:
    // a new scan starts from the current epoch instead.
    size_t e = (size_t) get_current();
    if (current_e < e) {
      state new_state = e;  // from the first worker on
      if (epoch_state.compare_exchange_strong(current_state, new_state))
        return new_state;
      return current_state;
    }
    if (i == 0) barrier_once((long) current_e);
    size_t workers = num_workers();
    if (i == workers) {
      if (ticket_holds_back((long)current_e)) return current_state;
      for (const auto h : before_epoch_hooks) h();
      long tmp = current_e;
      if (current_epoch.load() == current_e &&
	  current_epoch.compare_exchange_strong(tmp, current_e+1)) {
	for (const auto h : after_epoch_hooks) h();
      }
      state new_state = current_e + 1;
      epoch_state.compare_exchange_strong(current_state, new_state);
      return epoch_state.load();
    }
    size_t j;
    for (j = i ; j < i + num_steps && j < workers; j++) {
      announce_slot* s = announcements.find(j);
      if (s != nullptr && holds_back(*s, (long) current_e))
	return current_state;
    }
    state new_state = (j << 48 | current_e);
    if (epoch_state.compare_exchange_strong(current_state, new_state))
      return new_state;
    return current_state;
  }

  // this version does the full sweep. Returns false when a worker or a ticket
  // still in an earlier epoch held it back; true when it advanced, by this
  // call or another one.
  bool update_epoch() {
    long current_e = get_current();
    barrier_once(current_e);

    // check if everyone is done with earlier epochs
    int workers;
    do {
      workers = num_workers();
      if (announcements.any(workers, [&](announce_slot& s) { return holds_back(s, current_e); }))
	return false;
    } while (num_workers() != workers); // this is unlikely to loop

    if (ticket_holds_back(current_e)) return false;

    // if so then increment current epoch
    for (const auto h : before_epoch_hooks) h();
    if (current_epoch.compare_exchange_strong(current_e, current_e+1)) {
      for (const auto h : after_epoch_hooks) h();
    }
    return true;
  }
};

  // Cached pointer for fast hot-path access (single relaxed load + branch).
  // C++17 inline variable: single instance across all translation units.
  inline std::atomic<epoch_s*> epoch_ptr_{nullptr};

  // Built at its first use, and never destroyed: a thread that ends after the
  // statics were destroyed gives its tickets back to it (see ticket_pocket).
  [[gnu::noinline]] inline epoch_s& get_epoch_slow() {
    static epoch_s* const epoch = new epoch_s;
    epoch_ptr_.store(epoch, std::memory_order_relaxed);
    return *epoch;
  }

  // Juat one epoch structure shared by all
  extern inline epoch_s& get_epoch() {
    auto* p = epoch_ptr_.load(std::memory_order_relaxed);
    if (p) [[likely]] return *p;
    return get_epoch_slow();
  }

// ***************************
// type specific memory pools
// ***************************

template <typename T>
struct alignas(64) memory_pool {
private:

  // wrapper used so can pad for the memory checked version.
  struct wrapper {
#ifdef EpochMemCheck
    long pad;
    std::atomic<long> head;
    T value;
    std::atomic<long> tail;
#else
    T value;
#endif
  };

  // each thread keeps one of these
  struct alignas(256) old_current {
    std::vector<wrapper*> old;      // retired items from previous epoch
    std::vector<wrapper*> current;  // retired items from current epoch
    std::vector<wrapper*> ready;    // no reader can see them: freed a few per retire
    long epoch; // epoch on last retire, updated on a retire
    long retire_count; // number of retires so far, reset on updating the epoch
    long unmoved = 0; // retires since the lists last saw the epoch move
    epoch_s::state e_state;
    // each list's array as last reported: its capacity, and its room
    size_t old_capacity = 0, old_room = 0;
    size_t current_capacity = 0, current_room = 0;
    size_t ready_capacity = 0, ready_room = 0;
    // what each list holds as reported to the transit ledger: the blocks
    // retired while the worker weighed its retires
    int64_t old_transit = 0, current_transit = 0;
    bool weighs = false;  // see weigh_retires
    old_current() : epoch(0), retire_count(0), e_state(0) {}
  };

  worker_slots<old_current> pools;

  // Set once, before the pool's first allocation, to constant data: a
  // relaxed load sees either nothing or the whole of it.
  std::atomic<const pool_accounting<T>*> accounting_{nullptr};

  // Reports the block of `value` to the ledger, if any: +weight once the
  // value is built, -weight before it is destroyed.
  void report_block(const T& value, wrapper* w, int64_t sign) {
    if (const pool_accounting<T>* a = accounting_.load(std::memory_order_relaxed))
      a->ledger->add(sign * (int64_t) a->weigh(value, w, sizeof(wrapper)));
  }

  // The current list moved to a larger array: reports the change of room. A
  // list never shrinks (clear keeps the capacity), so nothing else changes it.
  void report_current_list(old_current& pid) {
    report_list(pid.current, pid.current_capacity, pid.current_room);
  }

  void report_list(std::vector<wrapper*>& list, size_t& capacity, size_t& reported_room) {
    capacity = list.capacity();
    const pool_accounting<T>* a = accounting_.load(std::memory_order_relaxed);
    if (a == nullptr) return;
    size_t room = a->ledger->room(capacity * sizeof(wrapper*), list.data());
    a->ledger->add((int64_t) room - (int64_t) reported_room);
    reported_room = room;
  }

  // A block a weighing worker retires: in transit until it is destroyed.
  void report_transit(old_current& pid, const T& value, wrapper* w) {
    const pool_accounting<T>* a = accounting_.load(std::memory_order_relaxed);
    if (a == nullptr || a->transit == nullptr) return;
    int64_t weight = (int64_t) a->weigh(value, w, sizeof(wrapper));
    a->transit->add(weight);
    pid.current_transit += weight;
  }

  // A list about to be cleared: what it holds in transit leaves it, before
  // its blocks go. A reading in between counts them as cached for an
  // instant: it errs toward more, never less.
  void release_transit(int64_t& list_transit) {
    if (list_transit == 0) return;
    accounting_.load(std::memory_order_relaxed)->transit->add(-list_transit);
    list_transit = 0;
  }

  // values used to check for corruption or double delete
  static constexpr long default_val = 10;
  static constexpr long deleted_val = 55;

  // given a pointer to value in a wrapper, return a pointer to the wrapper.
  wrapper* wrapper_from_value(T* p) {
    size_t offset = ((char*) &((wrapper*) p)->value) - ((char*) p);
    return (wrapper*) (((char*) p) - offset);
  }

  // destructs entries on a list
  void clear_list(std::vector<wrapper*>& lst) {
    for (wrapper* w : lst) {
      report_block(w->value, w, -1);
      w->value.~T();
      free_wrapper(w);
    }
    lst.clear();
  }

  // Moves the blocks of `list` to the ready list, which frees them a few per
  // retire (see free_ready). What they hold in transit has left it.
  void move_to_ready(old_current& pid, std::vector<wrapper*>& list,
                     size_t& capacity, size_t& room) {
    if (list.empty()) return;
    if (pid.ready.empty()) {
      std::swap(pid.ready, list);
      std::swap(pid.ready_capacity, capacity);
      std::swap(pid.ready_room, room);
      return;
    }
    for (wrapper* w : list) pid.ready.push_back(w);
    list.clear();
    if (pid.ready.capacity() != pid.ready_capacity)
      report_list(pid.ready, pid.ready_capacity, pid.ready_room);
  }

  // Frees up to `n` blocks of the ready list.
  void free_ready(old_current& pid, size_t n) {
    for (; n > 0 && !pid.ready.empty(); --n) {
      wrapper* w = pid.ready.back();
      pid.ready.pop_back();
      report_block(w->value, w, -1);
      w->value.~T();
      free_wrapper(w);
    }
  }

  // Once the epoch has moved since the current list started (at pid.epoch),
  // readies the old list, retired before that, and makes the current one
  // old. A block of the current list was retired once no reader could reach
  // it, so every reader that may still see it announced pid.epoch or before:
  // once the epoch moved twice, none is left, and both lists are ready.
  // `at_once`: frees them instead, for a caller that frees all it can.
  // Acquire: the advance read here was made after its thread saw the readers
  // of these blocks leave (their release), however few steps this thread
  // took itself; the frees come after those readers' reads.
  void rotate(old_current& pid, bool at_once = false) {
    long current = get_epoch().current_epoch.load(std::memory_order_acquire);
    if (pid.epoch >= current) return;
    release_transit(pid.old_transit);
    if (at_once) clear_list(pid.old);
    else move_to_ready(pid, pid.old, pid.old_capacity, pid.old_room);
    if (pid.epoch + 1 < current) {
      release_transit(pid.current_transit);
      if (at_once) clear_list(pid.current);
      else move_to_ready(pid, pid.current, pid.current_capacity, pid.current_room);
    } else {
      std::swap(pid.old, pid.current);
      std::swap(pid.old_capacity, pid.current_capacity);
      std::swap(pid.old_room, pid.current_room);
      std::swap(pid.old_transit, pid.current_transit);
    }
    pid.epoch = current;
    pid.unmoved = 0;
  }

  void advance_epoch(int i, old_current& pid) {
    rotate(pid);
    epoch_s& ep = get_epoch();
    ep.count_retire(i);
    ep.wake_if_resting();
    // An advancer moves the epoch: no step, unless these lists waited
    // fallback_retires retires for it to move.
    if (ep.has_advancer() && ++pid.unmoved <= fallback_retires) return;
    // a heuristic
    long update_threshold = 10;
    if (++pid.retire_count == update_threshold) {
      pid.retire_count = 0;
      pid.e_state = ep.update_epoch_steps(pid.e_state, 8);
    }
  }

  void check_wrapper_on_destruct(wrapper* x) {
#ifdef EpochMemCheck
    // check nothing is corrupted or double deleted
    if (x->head != default_val || x->tail != default_val) {
      if (x->head == deleted_val) std::cerr << "double free" << std::endl;
      else if (x->head != default_val)  std::cerr << "corrupted head" << x->head << std::endl;
      if (x->tail != default_val) std::cerr << "corrupted tail: " << x->tail << std::endl;
      abort();
    }
    x->head = deleted_val;
#endif
  }

  void set_wrapper_on_construct(wrapper* x) {
#ifdef EpochMemCheck
    x->pad = x->head = x->tail = default_val;
#endif
  }

  void free_wrapper(wrapper* x) {
    check_wrapper_on_destruct(x);
    std::free(x);
  }

  wrapper* allocate_wrapper() {
    wrapper* w = (wrapper*) std::malloc(sizeof(wrapper));
    set_wrapper_on_construct(w);
    return w;
  }

 public:
  // The retires a worker makes into the pool without seeing the epoch move,
  // an advancer attached, before it steps again (see attach_advancer). An
  // advancer that advances once per millisecond at most lets a worker retire
  // thousands of blocks between two advances, and as many more for each
  // millisecond it runs late. 16384 is about 10 ms of a thread that retires
  // 1.5 M blocks a second.
  static constexpr long fallback_retires = 16384;

  memory_pool() = default;

  memory_pool(const memory_pool&) = delete;
  ~memory_pool() { clear(); }

  // for backwards compatibility
  void acquire(T* p) { }

  // Reports the pool's memory to `a` from now on (see pool_accounting). Set
  // before the pool's first allocation: a block allocated before is never
  // reported, and its release would be.
  void set_accounting(const pool_accounting<T>* a) {
    accounting_.store(a, std::memory_order_relaxed);
  }

  template <typename ... Args>
  T* New(Args&&... args) {
    wrapper* x = allocate_wrapper();
    T* newv = &x->value;
    new (newv) T(std::forward<Args>(args)...);
    report_block(*newv, x, +1);
    return newv;
  }

  // f is a function that initializes a new object before it is shared
  template <typename F, typename ... Args>
  T* New_Init(F f, Args&&... args) {
    T* x = New(std::forward<Args>(args)...);
    f(x);
    return x;
  }

  void Retire(T* p) {
    auto i = worker_id();
    auto &pid = pools[i];
    advance_epoch(i, pid);
    wrapper* w = wrapper_from_value(p);
    pid.current.push_back(w);
    if (pid.current.capacity() != pid.current_capacity) report_current_list(pid);
    if (pid.weighs) report_transit(pid, *p, w);
    // One block freed per block retired, two while more are ready than
    // retired since: the ready list empties before the next turn. A whole
    // list at once would overflow the allocator's per-thread cache, and hold
    // the epoch back while the caller holds a guard.
    free_ready(pid, pid.ready.size() > pid.current.size() ? 2 : 1);
  }

  // From now on, while `on`, what the calling worker retires is reported to
  // the transit ledger until destroyed (see pool_accounting). What it retired
  // meanwhile stays reported until destroyed, whatever the setting. Returns
  // the previous setting.
  bool weigh_retires(bool on) {
    return std::exchange(pools[worker_id()].weighs, on);
  }

  // destructs and frees the object immediately
  void Delete(T* p) {
    report_block(*p, wrapper_from_value(p), -1);
    p->~T();
    free_wrapper(wrapper_from_value(p));
  }

  bool check_ptr(T* ptr, bool silent=false) {
#ifdef EpochMemCheck
    if (ptr == nullptr) return true;
    wrapper* x = wrapper_from_value(ptr);
    if (!silent) {
      if (x->pad != default_val) std::cerr << "memory_pool, check: pad word corrupted" << x->pad << std::endl;
      if (x->head != default_val) std::cerr << "memory_pool, check: head word corrupted" << x->head << std::endl;
      if (x->tail != default_val) std::cerr << "memory_pool, check: tail word corrupted: " << x->tail << std::endl;
    }
    return (x->pad == default_val && x->head == default_val && x->tail == default_val);
#endif
    return true;
  }

  // Clears all the lists, to be used on termination, or could be use
  // at a quiescent point when noone is reading any retired items.
  void clear() {
    get_epoch().update_epoch();
    pools.for_each(num_workers(), [&](old_current& pid) {
      release_transit(pid.old_transit);
      clear_list(pid.old);
      release_transit(pid.current_transit);
      clear_list(pid.current);
      clear_list(pid.ready);
    });
  }

  // Force a GC cycle for this worker's pool.
  // Advances the epoch and reclaims objects that have passed the safety window.
  void collect() {
    get_epoch().update_epoch();
    old_current& pid = pools[worker_id()];
    free_ready(pid, pid.ready.size());
    rotate(pid, true);
  }

  // Immediately reclaim all retired entries that are safe to free.
  // Performs two epoch advancements to complete the full retirement cycle
  // (current→old, then clear old). Entries guarded by active EpochGuards
  // remain in the pool and will be reclaimed on subsequent calls.
  void reclaim() {
    auto& ep = get_epoch();
    auto i = worker_id();
    free_ready(pools[i], pools[i].ready.size());
    for (int round = 0; round < 2; ++round) {
      ep.update_epoch();
      rotate(pools[i], true);
    }
  }

  // Frees up to `n` blocks of what the calling worker retired into the pool
  // and no reader can still see, its lists readied first as its next retire
  // would: for a thread that frees its own lists a slice at a time, under no
  // guard, not at its next retires. Returns what they still hold.
  retired_left release_retired(size_t n) {
    old_current& pid = pools[worker_id()];
    rotate(pid);
    free_ready(pid, n);
    return {!pid.ready.empty(), !pid.old.empty() || !pid.current.empty()};
  }

  void stats() {}
};

} // namespace internal

// ***************************
// The public interface
// ***************************
  
  template <typename T>
  using memory_pool = internal::memory_pool<T>;

  template <typename T>
  extern inline memory_pool<T>& get_default_pool() {
    // Force epoch_s and ThreadIdPool initialization before memory_pool.
    // ~memory_pool() → clear() → get_epoch().update_epoch() → num_workers().
    // Both must outlive memory_pool, so they must be constructed first
    // (statics are destroyed in reverse construction order).
    // Uses static init — runs once, not on every call.
    static const int deps_ [[maybe_unused]] =
        (internal::get_epoch(), parlay::num_thread_ids(), 0);
    static memory_pool<T> pool;
    return pool;
  }

  template <typename T, typename ... Args>
  static T* New(Args... args) {
    return get_default_pool<T>().New(std::forward<Args>(args)...);}

  template <typename T>
  static void Delete(T* p) {get_default_pool<T>().Delete(p);}

  template <typename T>
  void Retire(T* p) {get_default_pool<T>().Retire(p);}
    
  template <typename T>
  static bool check_ptr(T* p, bool silent=false) {
    return get_default_pool<T>().check_ptr(p, silent);}

  template <typename T>
  static void clear() {get_default_pool<T>().clear();}

  //template <typename T>
  //static void stats() {get_default_pool<T>().stats();}

  template <typename Thunk>
  auto with_epoch(Thunk f) {
    int id = internal::get_epoch().announce();
    if constexpr (std::is_void_v<std::invoke_result_t<Thunk>>) {
      f();
      internal::get_epoch().unannounce(id);
    } else {
      auto v = f();
      internal::get_epoch().unannounce(id);
      return v;
    }
  }

  // RAII guard using ticket-based epoch protection (thread-hop safe).
  // Safe to hold across co_await — tickets are thread-agnostic. Holds its
  // ticket's address.
  struct EpochGuard {
    internal::epoch_s::epoch_ticket* ticket_ = nullptr;
    EpochGuard() = default;
    static EpochGuard acquire() {
      EpochGuard g;
      g.ticket_ = internal::get_epoch().announce_ticket();
      return g;
    }
    ~EpochGuard() {
      if (ticket_ != nullptr) internal::get_epoch().unannounce_ticket(ticket_);
    }
    EpochGuard(EpochGuard&& o) noexcept : ticket_(o.ticket_) { o.ticket_ = nullptr; }
    EpochGuard& operator=(EpochGuard&& o) noexcept {
      if (ticket_ != nullptr) internal::get_epoch().unannounce_ticket(ticket_);
      ticket_ = o.ticket_; o.ticket_ = nullptr; return *this;
    }
    EpochGuard(const EpochGuard&) = delete;
    EpochGuard& operator=(const EpochGuard&) = delete;
    bool active() const { return ticket_ != nullptr; }
  };

} // end namespace epoch

#endif //PARLAY_EPOCH_H_

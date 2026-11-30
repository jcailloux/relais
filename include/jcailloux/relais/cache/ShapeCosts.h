#ifndef JCX_RELAIS_CACHE_SHAPECOSTS_H
#define JCX_RELAIS_CACHE_SHAPECOSTS_H

#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <unordered_map>
#include <utility>

#include "jcailloux/relais/HeapBytes.h"
#include "jcailloux/relais/cache/L1Ledger.h"
#include "jcailloux/relais/io/pg/StatementCost.h"

namespace jcailloux::relais::cache::detail {

// =============================================================================
// ShapeCosts — the statement shapes a tier's entries are read by, and their costs
// =============================================================================
//
// Each shape has a StatementCost (io/pg/StatementCost.h): the server's time
// to execute it, read off some of its executions. Shapes are indexed: a list
// page keeps its shape's index in its metadata (4 bytes), and the sweep reads
// the current cost of that shape, as every page of the shape does. Shape 0 is
// the read by key, the shape of every entry whose metadata names none.
//
// A shape is never removed: their number is bounded by the statements the
// tier's queries can form (filters × sorts × pagination for a page), and in
// practice by the few dozen an application sends. Shapes live in segments
// that never move (segment k holds 2^k of them), so the sweep and
// the scheduler read a shape without a lock; adding one takes a mutex, once
// per shape. With GDSF, every block is counted by the L1 ledger, as what the
// L1 keeps beside its entries: the segments, the timed forms of the
// statements, and the index by text.

template<bool CountsBytes>
class ShapeCosts {
public:
    using Cost = io::detail::StatementCost;

    ShapeCosts() {
        std::lock_guard lk(mu_);
        (void)emplaceLocked();  // shape 0: the read by key
    }

    ~ShapeCosts() {
        const uint32_t n = size_.load(std::memory_order_relaxed);
        for (uint32_t i = 0; i < n; ++i) {
            Cost& c = at(i);
            countTexts(c, -1);
            c.~Cost();
        }
        for (int k = 0; k < kSegments; ++k) {
            if (Cost* seg = segments_[k].load(std::memory_order_relaxed))
                Alloc{}.deallocate(seg, segmentSize(k));
        }
        if constexpr (CountsBytes) {
            for (const auto& [text, i] : by_text_) L1Ledger::add(-keyHeap(text));
        }
    }

    ShapeCosts(const ShapeCosts&) = delete;
    ShapeCosts& operator=(const ShapeCosts&) = delete;

    /// The cost of shape `i`, in µs (0 until a time is read).
    [[nodiscard]] float micros(uint32_t i) const noexcept {
        return at(i).micros();
    }

    /// Shape `i`, which exists.
    [[nodiscard]] Cost& at(uint32_t i) const noexcept {
        const uint32_t j = i + 1;
        const int k = std::bit_width(j) - 1;
        return segments_[k].load(std::memory_order_acquire)[j - (1u << k)];
    }

    /// Shape 0, the read by key, its timed forms built from the statement that
    /// reads one key and the one that reads many (`= ANY`), on the first call.
    Cost& keyRead(const char* single_sql, const char* batch_sql) {
        Cost& c = at(0);
        std::lock_guard lk(mu_);
        if (!key_read_defined_) {
            c.define(io::detail::timedSelect(single_sql),
                     batch_sql ? io::detail::timedSelect(batch_sql) : std::string{});
            countTexts(c, +1);
            key_read_defined_ = true;
        }
        return c;
    }

    /// The shape of the page statement `sql`, added with its timed form the
    /// first time it is named.
    Cost& page(const std::string& sql) {
        std::lock_guard lk(mu_);
        if (auto it = by_text_.find(sql); it != by_text_.end()) return at(it->second);
        Cost& c = emplaceLocked(io::detail::timedPage(sql));
        auto [it, inserted] = by_text_.emplace(sql, c.index());
        if constexpr (CountsBytes) L1Ledger::add(keyHeap(it->first));
        return c;
    }

    /// The number of shapes, shape 0 included.
    [[nodiscard]] uint32_t size() const noexcept {
        return size_.load(std::memory_order_acquire);
    }

private:
    using Alloc = LedgerAllocatorIf<CountsBytes, Cost>;
    // Segment k holds shapes 2^k - 1 to 2^(k+1) - 2: a tier of entities, which
    // has shape 0 alone, holds one.
    static constexpr int kSegments = 32;

    static constexpr size_t segmentSize(int k) noexcept { return size_t{1} << k; }

    void countTexts(const Cost& c, int64_t sign) {
        if constexpr (CountsBytes) {
            L1Ledger::add(sign * static_cast<int64_t>(
                relais::detail::heapBytes(c.timedSingleText())
                + relais::detail::heapBytes(c.timedBatchText())));
        }
    }

    Cost& emplaceLocked(std::string timed_single = {}) {
        const uint32_t i = size_.load(std::memory_order_relaxed);
        const uint32_t j = i + 1;
        const int k = std::bit_width(j) - 1;
        Cost* seg = segments_[k].load(std::memory_order_relaxed);
        if (!seg) {
            seg = Alloc{}.allocate(segmentSize(k));
            segments_[k].store(seg, std::memory_order_release);
        }
        Cost* c = ::new (seg + (j - (1u << k))) Cost(i, std::move(timed_single), {});
        countTexts(*c, +1);
        size_.store(i + 1, std::memory_order_release);
        return *c;
    }

    using Index = std::unordered_map<std::string, uint32_t, std::hash<std::string>,
        std::equal_to<std::string>,
        LedgerAllocatorIf<CountsBytes, std::pair<const std::string, uint32_t>>>;

    std::array<std::atomic<Cost*>, kSegments> segments_{};
    std::atomic<uint32_t> size_{0};
    std::mutex mu_;
    Index by_text_;
    bool key_read_defined_ = false;
};

}  // namespace jcailloux::relais::cache::detail

#endif  // JCX_RELAIS_CACHE_SHAPECOSTS_H

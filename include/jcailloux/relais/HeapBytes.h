#ifndef JCX_RELAIS_HEAP_BYTES_H
#define JCX_RELAIS_HEAP_BYTES_H

#include <algorithm>
#include <array>
#include <climits>
#include <cstddef>
#include <cstring>
#include <deque>
#include <forward_list>
#include <iterator>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <glaze/glaze.hpp>

#include "jcailloux/relais/BlockBytes.h"

namespace jcailloux::relais {

namespace detail {
template<typename T>
size_t heapBytes(const T& v);
}  // namespace detail

/// What a type holds on the heap, for the L1's byte count (GDSF builds), when
/// relais has no rule for it. Specialize it next to the type, visible wherever
/// the type is cached (as std::hash), with a const call operator that weighs
/// each block the value owns with the BlockWeigher it receives:
///
///     template<>
///     struct jcailloux::relais::HeapBytes<lib::Buffer> {
///         size_t operator()(const lib::Buffer& b, jcailloux::relais::BlockWeigher& w) const {
///             return w.block(b.data(), b.capacity()) + w(b.label());
///         }
///     };
///
/// It returns the room the value's blocks take, beyond sizeof(T). It depends
/// only on the value, which does not change while it is cached: the value
/// weighs the same from its storing to its release. It allocates nothing.
/// relais consults it before weighing a struct member by member, and refuses
/// it for a type it weighs itself (detail::heap_bytes::weighed_by_relais):
/// two rules for one type could disagree.
///
/// The primary template has no rule, and cannot be made.
template<typename T>
struct HeapBytes {
    HeapBytes() = delete;
};

/// What a HeapBytes<T> specialization weighs its type's blocks with. Each
/// block weighs the room the allocator gives it, its usable size and the
/// header in front of it, as relais weighs its own: a rule written once holds
/// under any allocator.
class BlockWeigher {
public:
    /// The block at `p`, from malloc or operator new, for `requested` bytes:
    /// read on the block itself. 0 for nullptr, no block. Where the platform
    /// cannot report a block's size, it weighs `requested`.
    [[nodiscard]] size_t block(const void* p, size_t requested) const noexcept {
        if (p == nullptr) return 0;
        // malloc(0) and operator new(0) return a block too: it is read.
        return detail::blockBytes(std::max<size_t>(requested, 1), p);
    }

    /// A block of `Requested` bytes whose address is out of reach (inside
    /// another library's type): the most room it may take, its class and
    /// what the allocator may hand out beyond it (BlockSizes::mostBytes). A
    /// block over 16 KiB has no class relais can bound: it does not compile.
    template<size_t Requested>
    [[nodiscard]] size_t unread() const noexcept {
        if constexpr (Requested <= detail::BlockSizes::kTableLimit) {
            return detail::mostBlockBytes<Requested>();
        } else {
            static_assert(Requested <= detail::BlockSizes::kTableLimit,
                "BlockWeigher::unread: relais bounds the room of a block of up to 16 KiB; "
                "weigh a larger one on its address, with block(p, requested)");
            return 0;
        }
    }

    /// What `member` holds on the heap, by relais's rules and the HeapBytes
    /// specializations.
    template<typename U>
    [[nodiscard]] size_t operator()(const U& member) const {
        return detail::heapBytes(member);
    }
};

}  // namespace jcailloux::relais

namespace jcailloux::relais::detail {

// =============================================================================
// heapBytes(v) — the room a value's heap blocks take, beyond sizeof(v)
// =============================================================================
//
// Counted recursively over the blocks the value holds. Each rule states which
// blocks the standard library allocates for it, and of how many bytes; each
// block weighs the room the allocator gives it, read on the block itself
// (BlockBytes.h). The value's blocks never change while it is cached, so it
// weighs the same for its whole life. The node layouts are libstdc++'s, the
// reference toolchain, whose iterators show where each node is. Another
// standard library hides it: a tree or list node then weighs the most room its
// block may take (BlockSizes::mostBytes), at a size no smaller than its own. The
// tests check every rule against the blocks a copy of the value really holds,
// and the bytes each rule requests against a hand count, so a change in any of
// them shows up.
//   - a type with a HeapBytes<T> specialization: what it returns, before any
//     rule below. relais weighs its own types so (entities, list pages,
//     predicates); a type relais weighs itself does not compile with one;
//   - a type with a trivial destructor frees nothing, so it owns nothing: 0
//     (arithmetic types, enums, string_view, chrono types, PODs);
//   - std::string: nothing while the characters fit in the object (short
//     string optimization); on the heap, one block of capacity() characters
//     plus the terminating null. Under libstdc++'s old ABI
//     (_GLIBCXX_USE_CXX11_ABI=0), whose strings share their characters past a
//     header inside the block, a string does not compile;
//   - std::vector<T>: one array of exactly capacity() elements, plus what each
//     element owns; std::vector<bool> packs bits in whole words, and capacity()
//     counts those bits;
//   - std::array, std::pair, std::tuple, std::optional, std::variant: their
//     elements live inside them; only what those elements own is added;
//   - glz::raw_json: its string;
//   - a struct: the sum over its members, through glaze's reflection (an
//     aggregate, or a glz::meta object listing its data members). glaze
//     counts an aggregate's members by initializing it from the front: a
//     member after the first without a default constructor stops the count
//     at 0, and such a struct, which would weigh nothing, does not compile;
//   - std::map, std::set (and multi), std::list, std::forward_list: one node
//     block per element;
//   - std::deque: its map, an array of buffer addresses, and its buffers,
//     each of a fixed count of elements. libstdc++ keeps the buffers from the
//     first element's to the one past the last's, and frees the others: an
//     empty deque still holds its map and one buffer;
//   - std::unordered_map, std::unordered_set (and multi): one node block per
//     element, plus the bucket array, read on its block. Only libstdc++'s hash
//     table shows where the array is, and only when its hasher and key
//     equality hold no state, as the standard ones do: any other does not
//     compile;
//   - std::unique_ptr<T> with its default deleter: the block `new T` made,
//     sizeof(T) at the pointer, plus what T owns. A polymorphic T is refused:
//     the object pointed to may be larger than T.
// A container's blocks are read from malloc, which made them through
// std::allocator and operator new: a container with any other allocator
// (std::pmr, a pool) does not compile, as its blocks may not come from malloc.
// Nor does a container whose blocks libstdc++'s debug mode (_GLIBCXX_DEBUG)
// hides: a node container, a std::deque, or a std::vector<bool>. Nor, under
// another standard library, a block hidden that relais cannot bound: a
// std::vector<bool>'s words, a std::deque's map and buffers, and a tree or list
// node too large or too aligned (hidden_nodes_bounded).
// Any other type does not compile: a member is never silently counted as 0,
// nor a container whose allocator already counts its blocks counted twice.
// A type refused, or one that holds it, is weighed by a HeapBytes<T>
// specialization.

namespace heap_bytes {

template<typename T, template<typename...> class Tmpl>
inline constexpr bool is_spec = false;
template<template<typename...> class Tmpl, typename... Args>
inline constexpr bool is_spec<Tmpl<Args...>, Tmpl> = true;

template<typename T> inline constexpr bool is_std_array = false;
template<typename T, size_t N> inline constexpr bool is_std_array<std::array<T, N>> = true;

template<typename T>
inline constexpr bool is_ordered_node_container =
    is_spec<T, std::map> || is_spec<T, std::multimap>
    || is_spec<T, std::set> || is_spec<T, std::multiset>;

template<typename T>
inline constexpr bool is_list_node_container =
    is_spec<T, std::list> || is_spec<T, std::forward_list>;

/// The containers that hold each element in a node block whose address only
/// their iterators show: trees and lists.
template<typename T>
inline constexpr bool is_linked_node_container =
    is_ordered_node_container<T> || is_list_node_container<T>;

template<typename T>
inline constexpr bool is_hashed_node_container =
    is_spec<T, std::unordered_map> || is_spec<T, std::unordered_multimap>
    || is_spec<T, std::unordered_set> || is_spec<T, std::unordered_multiset>;

template<typename T> inline constexpr bool is_bit_vector = false;
template<typename Alloc> inline constexpr bool is_bit_vector<std::vector<bool, Alloc>> = true;

/// The containers heapBytes has a rule for: their allocator makes their blocks.
template<typename T>
inline constexpr bool is_allocating_container =
    is_spec<T, std::basic_string> || is_spec<T, std::vector> || is_spec<T, std::deque>
    || is_linked_node_container<T> || is_hashed_node_container<T>;

/// A container whose blocks come from malloc, which reports their room:
/// std::allocator takes them from operator new, which takes them from malloc.
/// Another allocator may hand out blocks malloc never made (std::pmr's
/// buffers, a pool's slices), whose room malloc cannot report.
template<typename T>
concept takes_from_malloc = is_spec<typename T::allocator_type, std::allocator>;

/// The containers whose blocks libstdc++'s debug mode (_GLIBCXX_DEBUG) hides:
/// its iterators wrap the ones that hold a node's, a word's or a buffer's
/// address, and its hash table and deque put their own bookkeeping where the
/// bucket array's and the map's addresses were.
template<typename T>
inline constexpr bool hidden_by_debug_mode =
#if defined(_GLIBCXX_DEBUG)
    is_linked_node_container<T> || is_hashed_node_container<T> || is_spec<T, std::deque>
    || is_bit_vector<T>;
#else
    false;
#endif

/// Whether std::string is libstdc++'s old one (_GLIBCXX_USE_CXX11_ABI=0),
/// which shares its characters, copied on write: they lie past a header
/// inside their block, or in a static empty string, never at a block's start.
inline constexpr bool kCopyOnWriteStrings =
#if defined(_GLIBCXX_USE_CXX11_ABI) && _GLIBCXX_USE_CXX11_ABI == 0
    true;
#else
    false;
#endif

template<typename T>
inline constexpr bool owns_nothing = std::is_trivially_destructible_v<T>;

/// A container whose allocator reports each of its blocks as it allocates it
/// (cache::detail::LedgerAllocator).
template<typename T>
concept counts_its_blocks = requires { T::allocator_type::kCountsItsBlocks; };

constexpr size_t roundUp(size_t n, size_t align) {
    return (n + align - 1) / align * align;
}

/// Where the value starts in a node whose base takes `Words` words: at the
/// value's own alignment past them.
template<size_t Words, typename V>
inline constexpr size_t kNodeValueOffset = roundUp(Words * sizeof(void*), alignof(V));

/// A node whose base takes `Words` words, then the value; the node is rounded
/// to the stricter of the two alignments.
template<size_t Words, typename V>
inline constexpr size_t kNodeBytes = roundUp(
    kNodeValueOffset<Words, V> + sizeof(V), std::max(alignof(void*), alignof(V)));

/// Whether the standard library shows where a node's block is, a
/// std::vector<bool>'s words and a std::deque's blocks: libstdc++'s iterators
/// hold their addresses, and its deque keeps its map's at its start.
inline constexpr bool kBlocksAtHand =
#if defined(__GLIBCXX__)
    true;
#else
    false;
#endif

#if defined(__GLIBCXX__)
/// The block of a std::vector<bool>'s words: libstdc++'s iterator holds its
/// address.
template<typename Alloc>
const void* bitWords(const std::vector<bool, Alloc>& v) {
    return v.begin()._M_p;
}

/// The block of the node the iterator `it` of a Container stands on:
/// libstdc++'s tree, list and hash iterators hold the node's address, and the
/// node's links come first in its block. A forward list's iterator keeps it
/// private (from GCC 15): its node starts one link before the value.
template<typename Container, typename It>
const void* nodeBlock(const It& it) {
    if constexpr (is_spec<Container, std::forward_list>) {
        using V = typename Container::value_type;
        return reinterpret_cast<const char*>(std::addressof(*it)) - kNodeValueOffset<1, V>;
    } else if constexpr (requires { it._M_node; }) {
        return it._M_node;
    } else {
        return it._M_cur;
    }
}

/// A std::deque's map: the block of its buffers' addresses, and how many
/// addresses it has room for. libstdc++'s deque keeps both, in that order, at
/// its start when its allocator is empty, as std::allocator is.
struct DequeMap {
    const void* block;
    size_t size;
};

template<typename Deque>
DequeMap dequeMap(const Deque& d) {
    DequeMap map;
    std::memcpy(&map.block, &d, sizeof map.block);
    std::memcpy(&map.size, reinterpret_cast<const char*>(&d) + sizeof map.block, sizeof map.size);
    return map;
}
#endif

/// Whether heapBytes can read a hash container's bucket array on its block:
/// libstdc++'s hash table keeps the array's address as its first member, at
/// the container's start when the hasher, key equality and allocator are
/// empty, as std::allocator is (its debug mode puts its own bookkeeping
/// first).
template<typename T>
inline constexpr bool kBucketArrayAtHand =
#if defined(__GLIBCXX__) && !defined(_GLIBCXX_DEBUG)
    std::is_empty_v<typename T::hasher> && std::is_empty_v<typename T::key_equal>
    && std::is_empty_v<typename T::allocator_type>;
#else
    false;
#endif

/// The block of a hash container's bucket array (kBucketArrayAtHand).
template<typename Container>
const void* bucketArray(const Container& c) {
    const void* buckets;
    std::memcpy(&buckets, &c, sizeof buckets);
    return buckets;
}

/// A red-black tree node (std::_Rb_tree_node): its base holds the color, an
/// int padded to a word, and the parent, left and right links, four words in
/// all. libc++'s and MSVC's nodes hold the same three links and a color
/// (MSVC's, a nil flag too) in less than four words: none is larger.
template<typename V>
inline constexpr size_t kTreeNodeBytes = kNodeBytes<4, V>;

/// A list node (std::_List_node): its base holds the next and previous links.
/// libc++'s and MSVC's hold the same two links, then the value.
template<typename V>
inline constexpr size_t kListNodeBytes = kNodeBytes<2, V>;

/// A forward list node (std::_Fwd_list_node): its base holds the next link.
/// libc++'s and MSVC's hold the same link, then the value.
template<typename V>
inline constexpr size_t kForwardListNodeBytes = kNodeBytes<1, V>;

/// The node of a value V in the linked node container C.
template<typename C, typename V>
inline constexpr size_t kNodeBytesOf =
    is_ordered_node_container<C> ? kTreeNodeBytes<V>
    : is_spec<C, std::list> ? kListNodeBytes<V>
    : kForwardListNodeBytes<V>;

/// Whether the most room a tree or list container's nodes may take is known
/// when the standard library hides their blocks: each node within the table's
/// classes, and taken by the plain operator new. A value aligned beyond what
/// operator new guarantees has its node taken by the aligned operator new,
/// whose blocks the table, read on plain ones, does not bound: mimalloc serves
/// them from a larger class (a block of 320 bytes aligned to 32 takes 384),
/// glibc before 2.38 may keep up to 32 bytes past their class.
template<typename C>
concept hidden_nodes_bounded =
    kNodeBytesOf<C, typename C::value_type> <= BlockSizes::kTableLimit
    && alignof(typename C::value_type) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__;

/// Whether a hash node keeps its key's hash: libstdc++ does when the hash is
/// not marked fast (strings) or may throw (std::__cache_default). Other
/// libraries' hash containers do not compile (kBucketArrayAtHand).
template<typename Key, typename Hash>
inline constexpr bool kCachesHash =
#if defined(__GLIBCXX__)
    std::__cache_default<Key, Hash>::value;
#else
    true;
#endif

/// A hash node (std::__detail::_Hash_node): the link to the next node, the
/// value at its own alignment, then the hash as a size_t when it is kept; the
/// node is rounded to the stricter alignment.
template<typename V, bool CachedHash>
inline constexpr size_t kHashNodeBytes = roundUp(
    CachedHash
        ? roundUp(roundUp(sizeof(void*), alignof(V)) + sizeof(V), alignof(size_t))
              + sizeof(size_t)
        : roundUp(sizeof(void*), alignof(V)) + sizeof(V),
    std::max(alignof(void*), alignof(V)));

template<typename Range>
size_t elementsHeapBytes(const Range& r) {
    using E = std::remove_cvref_t<decltype(*std::begin(r))>;
    if constexpr (owns_nothing<E>) {
        return 0;
    } else {
        size_t n = 0;
        for (const auto& e : r) n += heapBytes(e);
        return n;
    }
}

/// The node blocks of a node container and what its elements own. Each node
/// is read on its block where the iterator shows it; elsewhere, each weighs
/// the most room a block of NodeBytes may take.
template<size_t NodeBytes, typename Container>
size_t nodesHeapBytes(const Container& c) {
#if defined(__GLIBCXX__)
    size_t n = 0;
    for (auto it = c.begin(); it != c.end(); ++it) {
        n += blockBytes(NodeBytes, nodeBlock<Container>(it)) + heapBytes(*it);
    }
    return n;
#else
    // A std::forward_list has no size(): its nodes are counted.
    const auto nodes = static_cast<size_t>(std::ranges::distance(c));
    return nodes * mostBlockBytes<NodeBytes>() + elementsHeapBytes(c);
#endif
}

#if defined(__GLIBCXX__)
/// The blocks of a std::deque and what its elements own: its map, of
/// map.size addresses, and a buffer for each slot from the first element's to
/// the one past the last's, each of the count of elements its iterator puts
/// in a buffer. libstdc++ gives each deque a map, even an empty or moved-from
/// one.
template<typename Deque>
size_t dequeHeapBytes(const Deque& d) {
    using Iterator = typename Deque::const_iterator;
    const DequeMap map = dequeMap(d);
    const size_t buffer = Iterator::_S_buffer_size() * sizeof(typename Deque::value_type);
    size_t n = blockBytes(map.size * sizeof(void*), map.block);
    for (auto slot = d.begin()._M_node; slot <= d.end()._M_node; ++slot) {
        n += blockBytes(buffer, *slot);
    }
    return n + elementsHeapBytes(d);
}
#endif

template<typename T>
inline constexpr bool members_are_fields = [] {
    constexpr auto& values = glz::reflect<T>::values;
    return []<size_t... I>(std::index_sequence<I...>) {
        return (std::is_member_object_pointer_v<
                    std::remove_cvref_t<decltype(glz::get<I>(values))>> && ...);
    }(std::make_index_sequence<glz::reflect<T>::size>{});
}();

template<typename>
inline constexpr bool unsupported = false;

// What heapBytes refuses, each named once: the refusals below and
// weighed_by_relais read the same conditions.

template<typename T>
concept refuses_foreign_allocator = is_allocating_container<T> && !takes_from_malloc<T>;

template<typename T>
concept refuses_copy_on_write = is_spec<T, std::basic_string> && kCopyOnWriteStrings;

template<typename T>
concept refuses_hidden_bit_words = is_bit_vector<T> && !kBlocksAtHand;

template<typename T>
concept refuses_hidden_nodes =
    is_linked_node_container<T> && !kBlocksAtHand && !hidden_nodes_bounded<T>;

template<typename T>
concept refuses_hidden_deque = is_spec<T, std::deque> && !kBlocksAtHand;

template<typename T>
concept refuses_hidden_buckets = is_hashed_node_container<T> && !kBucketArrayAtHand<T>;

template<typename T>
concept refuses_custom_deleter = is_spec<T, std::unique_ptr>
    && !std::is_same_v<typename T::deleter_type, std::default_delete<typename T::element_type>>;

template<typename T>
concept refuses_polymorphic_pointee =
    is_spec<T, std::unique_ptr> && std::is_polymorphic_v<typename T::element_type>;

/// What heapBytes refuses. A container whose allocator counts its blocks is
/// among them as a foreign one: that allocator is not std::allocator.
template<typename T>
concept relais_refuses = refuses_foreign_allocator<T>
    || hidden_by_debug_mode<T> || refuses_copy_on_write<T> || refuses_hidden_bit_words<T>
    || refuses_hidden_nodes<T> || refuses_hidden_deque<T> || refuses_hidden_buckets<T>
    || refuses_custom_deleter<T> || refuses_polymorphic_pointee<T>;

/// The standard types heapBytes has a rule for, refused or not.
template<typename T>
inline constexpr bool has_standard_rule =
    is_allocating_container<T> || is_spec<T, glz::basic_raw_json> || is_std_array<T>
    || is_spec<T, std::optional> || is_spec<T, std::variant> || is_spec<T, std::unique_ptr>
    || is_spec<T, std::pair> || is_spec<T, std::tuple>;

/// The types heapBytes weighs by a rule of its own: a type that frees
/// nothing, and the standard types it does not refuse. A HeapBytes<T>
/// specialization for one of them would be a second rule. A struct is not one
/// of them: a specialization replaces its member by member count.
template<typename T>
concept weighed_by_relais = owns_nothing<T> || (has_standard_rule<T> && !relais_refuses<T>);

/// A struct whose members glaze's reflection does not see, though it has
/// some. glaze counts an aggregate's members by initializing it from the
/// front, with one more value each time: a member after the first without a
/// default constructor makes the first try fail, and the count stops at 0. A
/// wrong count other than 0 does not compile (glaze binds the members to it).
template<typename T>
concept reflection_sees_no_member = glz::reflectable<T> && !std::is_empty_v<T>
    && glz::tuple_size_v<decltype(glz::to_tie(std::declval<T&>()))> == 0;

/// Whether HeapBytes<T> is specialized: the primary template cannot be made.
template<typename T>
concept has_heap_bytes_rule = std::is_default_constructible_v<::jcailloux::relais::HeapBytes<T>>;

}  // namespace heap_bytes

template<typename T>
size_t heapBytes(const T& v) {
    using namespace heap_bytes;
    using U = std::remove_cvref_t<T>;
    using Rule = ::jcailloux::relais::HeapBytes<U>;

    if constexpr (has_heap_bytes_rule<U>) {
        if constexpr (weighed_by_relais<U>) {
            static_assert(unsupported<U>,
                "heapBytes: relais weighs this type itself (a standard container or "
                "wrapper, or a type that frees nothing); a HeapBytes specialization for "
                "it would be a second rule");
            return 0;
        } else if constexpr (!std::is_invocable_r_v<size_t, const Rule&, const U&,
                                                     ::jcailloux::relais::BlockWeigher&>) {
            static_assert(unsupported<U>,
                "heapBytes: a HeapBytes<T> specialization needs a const operator() that "
                "takes (const T&, BlockWeigher&) and returns the bytes as a size_t");
            return 0;
        } else {
            ::jcailloux::relais::BlockWeigher weigher;
            return static_cast<size_t>(Rule{}(v, weigher));
        }
    } else if constexpr (owns_nothing<U>) {
        return 0;
    } else if constexpr (counts_its_blocks<U>) {
        static_assert(unsupported<U>,
            "heapBytes: this container's allocator counts its blocks already");
        return 0;
    } else if constexpr (refuses_foreign_allocator<U>) {
        static_assert(unsupported<U>,
            "heapBytes: this container's allocator is not std::allocator, so malloc may "
            "not have made its blocks and cannot report their room; specialize "
            "jcailloux::relais::HeapBytes for the type that holds it");
        return 0;
    } else if constexpr (hidden_by_debug_mode<U>) {
        static_assert(unsupported<U>,
            "heapBytes: libstdc++'s debug mode (_GLIBCXX_DEBUG) hides where this "
            "container's blocks are; build without it");
        return 0;
    } else if constexpr (refuses_copy_on_write<U>) {
        static_assert(unsupported<U>,
            "heapBytes: under libstdc++'s old ABI (_GLIBCXX_USE_CXX11_ABI=0), a "
            "std::string's characters lie past a header inside its block, or in no block, "
            "where relais cannot read its room; build with the C++11 ABI");
        return 0;
    } else if constexpr (refuses_hidden_bit_words<U>) {
        static_assert(unsupported<U>,
            "heapBytes: outside libstdc++, a std::vector<bool>'s words are out of reach, "
            "and their block may outgrow what relais can bound; hold the bits in a "
            "std::vector<std::uint8_t>, or specialize jcailloux::relais::HeapBytes for the "
            "type that holds them");
        return 0;
    } else if constexpr (refuses_hidden_nodes<U>) {
        static_assert(unsupported<U>,
            "heapBytes: outside libstdc++, this container's nodes are out of reach, and "
            "too large or too aligned for relais to bound their room; specialize "
            "jcailloux::relais::HeapBytes for the type that holds it");
        return 0;
    } else if constexpr (refuses_hidden_deque<U>) {
        static_assert(unsupported<U>,
            "heapBytes: outside libstdc++, a std::deque's map and buffers are out of reach, "
            "and its map keeps the size it grew to, which relais cannot bound; hold the "
            "elements in a std::vector, or specialize jcailloux::relais::HeapBytes for the "
            "type that holds them");
        return 0;
    } else if constexpr (refuses_hidden_buckets<U>) {
        static_assert(unsupported<U>,
            "heapBytes: this hash container's bucket array is out of reach (a standard "
            "library other than libstdc++, or a hasher or key equality that holds "
            "state); specialize jcailloux::relais::HeapBytes for the type that holds it");
        return 0;
    } else if constexpr (refuses_custom_deleter<U>) {
        static_assert(unsupported<U>,
            "heapBytes: a std::unique_ptr counts only the block its default deleter frees; "
            "specialize jcailloux::relais::HeapBytes for this pointer, or for the type that "
            "holds it");
        return 0;
    } else if constexpr (refuses_polymorphic_pointee<U>) {
        static_assert(unsupported<U>,
            "heapBytes: a std::unique_ptr to a polymorphic type may hold a larger object; "
            "specialize jcailloux::relais::HeapBytes for this pointer, or for the type that "
            "holds it");
        return 0;
    } else if constexpr (is_spec<U, std::basic_string>) {
        // The characters are on the heap when they are not inside the object;
        // the block holds capacity() characters and the terminating null.
        const auto* p = reinterpret_cast<const char*>(v.data());
        const auto* obj = reinterpret_cast<const char*>(&v);
        bool on_heap = p < obj || p >= obj + sizeof(U);
        return on_heap ? blockBytes((v.capacity() + 1) * sizeof(typename U::value_type), p) : 0;
    } else if constexpr (is_spec<U, glz::basic_raw_json>) {
        return heapBytes(v.str);
    } else if constexpr (is_spec<U, std::vector>) {
        // No array until the first element: capacity() is then 0.
        if (v.capacity() == 0) return 0;
        if constexpr (std::is_same_v<typename U::value_type, bool>) {
            return blockBytes(v.capacity() / CHAR_BIT, bitWords(v));  // capacity() bits, in whole words
        } else {
            return blockBytes(v.capacity() * sizeof(typename U::value_type), v.data())
                + elementsHeapBytes(v);
        }
    } else if constexpr (is_spec<U, std::deque>) {
        return dequeHeapBytes(v);
    } else if constexpr (is_std_array<U>) {
        return elementsHeapBytes(v);
    } else if constexpr (is_spec<U, std::optional>) {
        return v ? heapBytes(*v) : 0;
    } else if constexpr (is_spec<U, std::variant>) {
        if (v.valueless_by_exception()) return 0;
        return std::visit([](const auto& alt) { return heapBytes(alt); }, v);
    } else if constexpr (is_spec<U, std::unique_ptr>) {
        // One block of sizeof(Pointee), from `new Pointee`: the pointer is its start.
        using Pointee = typename U::element_type;
        return v ? blockBytes(sizeof(Pointee), v.get()) + heapBytes(*v) : 0;
    } else if constexpr (is_spec<U, std::pair>) {
        return heapBytes(v.first) + heapBytes(v.second);
    } else if constexpr (is_spec<U, std::tuple>) {
        return std::apply([](const auto&... e) { return (size_t{0} + ... + heapBytes(e)); }, v);
    } else if constexpr (is_linked_node_container<U>) {
        return nodesHeapBytes<kNodeBytesOf<U, typename U::value_type>>(v);
    } else if constexpr (is_hashed_node_container<U>) {
        constexpr size_t node = kHashNodeBytes<typename U::value_type,
            kCachesHash<typename U::key_type, typename U::hasher>>;
        // The buckets are an array of bucket_count() pointers; a container with
        // a single bucket keeps it inside itself and allocates no array.
        size_t buckets = v.bucket_count() > 1
            ? blockBytes(v.bucket_count() * sizeof(void*), bucketArray(v)) : 0;
        return buckets + nodesHeapBytes<node>(v);
    } else if constexpr (glz::glaze_object_t<U>) {
        static_assert(members_are_fields<U>,
            "heapBytes: a glz::meta object must list data members only");
        constexpr auto& values = glz::reflect<U>::values;
        return [&]<size_t... I>(std::index_sequence<I...>) {
            return (size_t{0} + ... + heapBytes(v.*glz::get<I>(values)));
        }(std::make_index_sequence<glz::reflect<U>::size>{});
    } else if constexpr (reflection_sees_no_member<U>) {
        static_assert(unsupported<U>,
            "heapBytes: glaze's reflection sees no member of this struct (a member after "
            "the first has no default constructor); list its members in a glz::meta, or "
            "specialize jcailloux::relais::HeapBytes for it");
        return 0;
    } else if constexpr (glz::reflectable<U>) {
        auto members = glz::to_tie(v);
        return [&]<size_t... I>(std::index_sequence<I...>) {
            return (size_t{0} + ... + heapBytes(glz::get<I>(members)));
        }(std::make_index_sequence<glz::tuple_size_v<decltype(members)>>{});
    } else {
        static_assert(unsupported<U>,
            "heapBytes: no rule counts the heap this type owns; specialize "
            "jcailloux::relais::HeapBytes for it");
        return 0;
    }
}

}  // namespace jcailloux::relais::detail

#endif  // JCX_RELAIS_HEAP_BYTES_H

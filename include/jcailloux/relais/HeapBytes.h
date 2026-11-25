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
//     aggregate, or a glz::meta object listing its data members);
//   - a type with memoryUsage(), which reports sizeof plus its heap (entities,
//     list pages): memoryUsage() - sizeof;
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
//     compile. A type that holds one reports its room through memoryUsage();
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

template<typename T>
size_t heapBytes(const T& v);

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

}  // namespace heap_bytes

template<typename T>
size_t heapBytes(const T& v) {
    using namespace heap_bytes;
    using U = std::remove_cvref_t<T>;

    if constexpr (owns_nothing<U>) {
        return 0;
    } else if constexpr (counts_its_blocks<U>) {
        static_assert(unsupported<U>,
            "heapBytes: this container's allocator counts its blocks already");
        return 0;
    } else if constexpr (is_allocating_container<U> && !takes_from_malloc<U>) {
        static_assert(unsupported<U>,
            "heapBytes: this container's allocator is not std::allocator, so malloc may "
            "not have made its blocks and cannot report their room; hold it in a type "
            "whose memoryUsage() reports its room");
        return 0;
    } else if constexpr (hidden_by_debug_mode<U>) {
        static_assert(unsupported<U>,
            "heapBytes: libstdc++'s debug mode (_GLIBCXX_DEBUG) hides where this "
            "container's blocks are; build without it");
        return 0;
    } else if constexpr (is_spec<U, std::basic_string> && kCopyOnWriteStrings) {
        static_assert(unsupported<U>,
            "heapBytes: under libstdc++'s old ABI (_GLIBCXX_USE_CXX11_ABI=0), a "
            "std::string's characters lie past a header inside its block, or in no block, "
            "where relais cannot read its room; build with the C++11 ABI");
        return 0;
    } else if constexpr (is_bit_vector<U> && !kBlocksAtHand) {
        static_assert(unsupported<U>,
            "heapBytes: outside libstdc++, a std::vector<bool>'s words are out of reach, "
            "and their block may outgrow what relais can bound; hold the bits in a "
            "std::vector<std::uint8_t>, or in a type whose memoryUsage() reports its room");
        return 0;
    } else if constexpr (is_linked_node_container<U> && !kBlocksAtHand
                         && !hidden_nodes_bounded<U>) {
        static_assert(unsupported<U>,
            "heapBytes: outside libstdc++, this container's nodes are out of reach, and "
            "too large or too aligned for relais to bound their room; hold it in a type "
            "whose memoryUsage() reports its room");
        return 0;
    } else if constexpr (is_spec<U, std::deque> && !kBlocksAtHand) {
        static_assert(unsupported<U>,
            "heapBytes: outside libstdc++, a std::deque's map and buffers are out of reach, "
            "and its map keeps the size it grew to, which relais cannot bound; hold the "
            "elements in a std::vector, or in a type whose memoryUsage() reports its room");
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
        using Pointee = typename U::element_type;
        static_assert(std::is_same_v<typename U::deleter_type, std::default_delete<Pointee>>,
            "heapBytes: a std::unique_ptr counts only the block its default deleter frees");
        static_assert(!std::is_polymorphic_v<Pointee>,
            "heapBytes: a std::unique_ptr to a polymorphic type may hold a larger object");
        // One block of sizeof(Pointee), from `new Pointee`: the pointer is its start.
        return v ? blockBytes(sizeof(Pointee), v.get()) + heapBytes(*v) : 0;
    } else if constexpr (is_spec<U, std::pair>) {
        return heapBytes(v.first) + heapBytes(v.second);
    } else if constexpr (is_spec<U, std::tuple>) {
        return std::apply([](const auto&... e) { return (size_t{0} + ... + heapBytes(e)); }, v);
    } else if constexpr (is_linked_node_container<U>) {
        return nodesHeapBytes<kNodeBytesOf<U, typename U::value_type>>(v);
    } else if constexpr (is_hashed_node_container<U>) {
        static_assert(kBucketArrayAtHand<U>,
            "heapBytes: this hash container's bucket array is out of reach (a standard "
            "library other than libstdc++, or a hasher or key equality that holds "
            "state); hold it in a type whose memoryUsage() reports its room");
        constexpr size_t node = kHashNodeBytes<typename U::value_type,
            kCachesHash<typename U::key_type, typename U::hasher>>;
        // The buckets are an array of bucket_count() pointers; a container with
        // a single bucket keeps it inside itself and allocates no array.
        size_t buckets = v.bucket_count() > 1
            ? blockBytes(v.bucket_count() * sizeof(void*), bucketArray(v)) : 0;
        return buckets + nodesHeapBytes<node>(v);
    } else if constexpr (requires { { v.memoryUsage() } -> std::convertible_to<size_t>; }) {
        return v.memoryUsage() - sizeof(U);
    } else if constexpr (glz::glaze_object_t<U>) {
        static_assert(members_are_fields<U>,
            "heapBytes: a glz::meta object must list data members only");
        constexpr auto& values = glz::reflect<U>::values;
        return [&]<size_t... I>(std::index_sequence<I...>) {
            return (size_t{0} + ... + heapBytes(v.*glz::get<I>(values)));
        }(std::make_index_sequence<glz::reflect<U>::size>{});
    } else if constexpr (glz::reflectable<U>) {
        auto members = glz::to_tie(v);
        return [&]<size_t... I>(std::index_sequence<I...>) {
            return (size_t{0} + ... + heapBytes(glz::get<I>(members)));
        }(std::make_index_sequence<glz::tuple_size_v<decltype(members)>>{});
    } else {
        static_assert(unsupported<U>,
            "heapBytes: no rule counts the heap this type owns");
        return 0;
    }
}

}  // namespace jcailloux::relais::detail

#endif  // JCX_RELAIS_HEAP_BYTES_H

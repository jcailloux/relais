// heapBytes as relais builds it under a standard library other than
// libstdc++ (OtherStandardLibrary.h): a tree or list node, whose block such a
// library does not show, weighs the most room its block may take. Checked
// against the blocks libstdc++'s containers really hold, under each allocator
// the tests run with. An executable of its own: no other translation unit of
// it includes relais.

#include <catch2/catch_test_macros.hpp>

#include "fixtures/AllocationCounter.h"
#include "fixtures/GlibcFreeChunks.h"
#include "fixtures/TestAllocator.h"

#include "fixtures/OtherStandardLibrary.h"

#include <jcailloux/relais/HeapBytes.h>

namespace {

using jcailloux::relais::detail::BlockSizes;
using jcailloux::relais::detail::heapBytes;
namespace hb = jcailloux::relais::detail::heap_bytes;
using relais_test::heapBlockHeader;
using relais_test::TestMalloc;
using relais_test::testMalloc;

// 40 characters: on the heap, in one block of 41 bytes.
const std::string kLong(40, 'x');

/// The most room the process's table weighs a node of the container C at.
template<typename C>
size_t mostNode() {
    return BlockSizes::process().mostBytes(hb::kNodeBytesOf<C, typename C::value_type>);
}

/// What the elements of a node container own, read on their blocks.
template<typename C>
size_t ownedByElements(const C& c) {
    size_t n = 0;
    for (const auto& e : c) n += heapBytes(e);
    return n;
}

/// The room the blocks of the value `make` builds take, read on each (all on
/// the heap: each under 128 KiB, glibc's lowest mmap threshold), and what
/// heapBytes counts for the value.
template<typename Make>
std::pair<size_t, size_t> builtAndCounted(Make make) {
    relais_test::RecordHeldBlocks recorded;
    auto v = make();
    recorded.stop();
    size_t held = 0;
    for (const auto& b : recorded.blocks()) {
        held += malloc_usable_size(b.block) + heapBlockHeader();
    }
    return {held, heapBytes(v)};
}

/// The same for a copy of `v`.
template<typename T>
std::pair<size_t, size_t> heldAndCounted(const T& v) {
    return builtAndCounted([&] { return T(v); });
}

/// A tree node of exactly the table's limit, and one byte past it.
using AtTheLimit = std::array<char, BlockSizes::kTableLimit - 4 * sizeof(void*)>;
using PastTheLimit = std::array<char, BlockSizes::kTableLimit - 4 * sizeof(void*) + 1>;

/// The same for a list node, and a forward list node.
using AtTheListLimit = std::array<char, BlockSizes::kTableLimit - 2 * sizeof(void*)>;
using PastTheListLimit = std::array<char, BlockSizes::kTableLimit - 2 * sizeof(void*) + 1>;
using AtTheForwardListLimit = std::array<char, BlockSizes::kTableLimit - sizeof(void*)>;
using PastTheForwardListLimit = std::array<char, BlockSizes::kTableLimit - sizeof(void*) + 1>;

/// Aligned beyond what operator new guarantees.
struct alignas(2 * __STDCPP_DEFAULT_NEW_ALIGNMENT__) Overaligned {
    char bytes[2 * __STDCPP_DEFAULT_NEW_ALIGNMENT__];
    bool operator<(const Overaligned&) const { return false; }
};

thread_local std::string tl_logged;
void captureLog(jcailloux::relais::log::Level, const char* msg, size_t len) {
    tl_logged.assign(msg, len);
}

}  // namespace

TEST_CASE("Heap bytes, another standard library - a tree or list node weighs the most room its block may take",
          "[entry-bytes][block-bytes]")
{
    STATIC_REQUIRE_FALSE(hb::kBlocksAtHand);

    SECTION("[entry-bytes] the nodes the table bounds: in its classes, plainly aligned") {
        STATIC_REQUIRE(hb::kTreeNodeBytes<AtTheLimit> == BlockSizes::kTableLimit);
        STATIC_REQUIRE(hb::hidden_nodes_bounded<std::set<AtTheLimit>>);
        STATIC_REQUIRE_FALSE(hb::hidden_nodes_bounded<std::set<PastTheLimit>>);
        STATIC_REQUIRE(alignof(long double) == __STDCPP_DEFAULT_NEW_ALIGNMENT__);
        STATIC_REQUIRE(hb::hidden_nodes_bounded<std::set<long double>>);
        STATIC_REQUIRE_FALSE(hb::hidden_nodes_bounded<std::set<Overaligned>>);

        STATIC_REQUIRE(hb::kListNodeBytes<AtTheListLimit> == BlockSizes::kTableLimit);
        STATIC_REQUIRE(hb::hidden_nodes_bounded<std::list<AtTheListLimit>>);
        STATIC_REQUIRE_FALSE(hb::hidden_nodes_bounded<std::list<PastTheListLimit>>);
        STATIC_REQUIRE(hb::kForwardListNodeBytes<AtTheForwardListLimit> == BlockSizes::kTableLimit);
        STATIC_REQUIRE(hb::hidden_nodes_bounded<std::forward_list<AtTheForwardListLimit>>);
        STATIC_REQUIRE_FALSE(hb::hidden_nodes_bounded<std::forward_list<PastTheForwardListLimit>>);
        STATIC_REQUIRE(hb::hidden_nodes_bounded<std::list<long double>>);
        STATIC_REQUIRE_FALSE(hb::hidden_nodes_bounded<std::list<Overaligned>>);
        STATIC_REQUIRE_FALSE(hb::hidden_nodes_bounded<std::forward_list<Overaligned>>);
    }

    SECTION("[entry-bytes] each node at the most room of its class, each element read on its blocks") {
        std::map<int32_t, int32_t> ints{{1, 1}, {2, 2}, {3, 3}};
        CHECK(heapBytes(ints) == 3 * mostNode<decltype(ints)>());

        std::set<char> chars{'a', 'b'};
        CHECK(heapBytes(chars) == 2 * mostNode<decltype(chars)>());

        std::multiset<long double> wide{1.0L, 1.0L};
        CHECK(heapBytes(wide) == 2 * mostNode<decltype(wide)>());

        std::multimap<std::string, std::string> strings{{kLong, kLong}, {kLong, "a"}};
        REQUIRE(ownedByElements(strings) > 0);
        CHECK(heapBytes(strings) == 2 * mostNode<decltype(strings)>() + ownedByElements(strings));

        std::set<AtTheLimit> edge;
        edge.insert(AtTheLimit{});
        CHECK(heapBytes(edge) == mostNode<decltype(edge)>());

        CHECK(heapBytes(std::map<int32_t, int32_t>{}) == 0);

        std::list<int32_t> list{1, 2, 3};
        CHECK(heapBytes(list) == 3 * mostNode<decltype(list)>());

        std::forward_list<std::string> forward{kLong, "a"};
        REQUIRE(ownedByElements(forward) > 0);
        CHECK(heapBytes(forward) == 2 * mostNode<decltype(forward)>() + ownedByElements(forward));

        std::list<AtTheListLimit> listEdge(1);
        CHECK(heapBytes(listEdge) == mostNode<decltype(listEdge)>());

        CHECK(heapBytes(std::list<int32_t>{}) == 0);
        CHECK(heapBytes(std::forward_list<int32_t>{}) == 0);
    }

    SECTION("[block-bytes] never under the blocks a copy holds") {
        // Each node is the class of its size, or 16 bytes over it under glibc
        // (a free block handed out whole): its weight is the larger one.
        auto check = [](const auto& v, size_t nodes) {
            auto [held, counted] = heldAndCounted(v);
            CAPTURE(nodes, held, counted);
            CHECK(counted >= held);
            if (testMalloc() == TestMalloc::Glibc) {
                CHECK(counted - held <= nodes * BlockSizes::kMostOverClass);
            } else {
                CHECK(counted == held);
            }
        };
        check(std::map<int32_t, int32_t>{{1, 1}, {2, 2}, {3, 3}}, 3);
        check(std::set<char>{'a', 'b'}, 2);
        check(std::set<long double>{1.0L, 2.0L}, 2);
        check(std::map<std::string, std::string>{{kLong, kLong}, {"a", "b"}}, 2);
        std::set<AtTheLimit> edge;
        edge.insert(AtTheLimit{});
        check(edge, 1);
        check(std::list<int32_t>{1, 2, 3}, 3);
        check(std::list<long double>{1.0L, 2.0L}, 2);
        check(std::list<std::string>{kLong, "a"}, 2);
        check(std::forward_list<char>{'a', 'b', 'c'}, 3);
        check(std::forward_list<std::string>{kLong, "a"}, 2);
        check(std::list<AtTheListLimit>(1), 1);
    }

    SECTION("[block-bytes] a node glibc serves whole, 16 bytes over its class, weighs no less") {
        if (testMalloc() != TestMalloc::Glibc) {
            SUCCEED("glibc's free lists");
            return;
        }
        using Node = std::pair<const int32_t, int32_t>;
        STATIC_REQUIRE(hb::kTreeNodeBytes<Node> == 40);  // in glibc's chunks of 48
        // Read before the state is built, which its own blocks would undo.
        (void)BlockSizes::process();
        struct Served {
            bool took;
            size_t usable;   // the node's block, as glibc reports it
            size_t counted;
        };
        const auto served = relais_test::inChildProcess<Served>([] {
            relais_test::FreeChunksOfTheNextClass<48> state;
            std::map<int32_t, int32_t> m;
            m.emplace(1, 1);
            return Served{state.took(), malloc_usable_size(m.begin()._M_node), heapBytes(m)};
        });
        REQUIRE(served.has_value());
        REQUIRE(served->took);
        CHECK(served->usable == 56);  // a chunk of 64: the state is the one described
        CHECK(served->counted == served->usable + heapBlockHeader());
    }

    SECTION("[block-bytes] strings, vectors and std::unique_ptr: still read on their blocks") {
        auto check = [](const auto& v) {
            auto [held, counted] = heldAndCounted(v);
            CHECK(counted == held);
        };
        check(kLong);
        check(std::vector<int64_t>(100, 1));
        check(std::vector<std::string>{kLong, "a"});
        auto [held, counted] = builtAndCounted([] { return std::make_unique<std::string>(kLong); });
        CHECK(counted == held);
    }

    SECTION("[entry-bytes] what relais refuses here, a HeapBytes specialization may weigh") {
        STATIC_REQUIRE(hb::weighed_by_relais<std::map<int64_t, std::string>>);
        STATIC_REQUIRE(hb::weighed_by_relais<std::list<std::string>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::list<Overaligned>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::set<PastTheLimit>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::deque<int64_t>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::vector<bool>>);
        STATIC_REQUIRE_FALSE(hb::weighed_by_relais<std::unordered_map<int64_t, int64_t>>);
    }
}

TEST_CASE("Heap bytes, another standard library - the table's read says how a node is weighed",
          "[block-bytes]")
{
    namespace log = jcailloux::relais::log;
    auto previous = log::getCallback();
    log::setCallback(&captureLog);
    tl_logged.clear();
    auto sizes = std::make_unique<BlockSizes>(jcailloux::relais::detail::kMallocProbe);
    log::setCallback(previous);

    CHECK(tl_logged.find("node of a std::map, std::set or std::list") != std::string::npos);
    if (testMalloc() == TestMalloc::Glibc) {
        REQUIRE(sizes->hasSizeWord());
        CHECK(tl_logged.find("its class, plus 16 bytes") != std::string::npos);
    } else {
        REQUIRE_FALSE(sizes->hasSizeWord());
        CHECK(tl_logged.find("its class under this allocator") != std::string::npos);
    }
}

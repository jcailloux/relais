#ifndef JCX_RELAIS_TEST_OTHER_STANDARD_LIBRARY_H
#define JCX_RELAIS_TEST_OTHER_STANDARD_LIBRARY_H

// Builds relais's headers as under a standard library other than libstdc++,
// whose iterators do not show where a node is: the headers relais includes
// come first, then __GLIBCXX__ is undefined, so that relais's own headers,
// included next, take the other library's paths. The containers are still
// libstdc++'s, and their real blocks are what those paths can be checked
// against. Include it before any relais header, in a translation unit that
// shares its executable with no other one including relais: heapBytes has one
// definition per program.

#include <algorithm>
#include <array>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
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

#include <malloc.h>

#include <glaze/glaze.hpp>

#include <jcailloux/relais/Log.h>

#if !defined(__GLIBCXX__)
#error "OtherStandardLibrary.h stands another library in for libstdc++"
#endif
#undef __GLIBCXX__

#endif  // JCX_RELAIS_TEST_OTHER_STANDARD_LIBRARY_H

// A struct whose members glaze's reflection does not see must not compile:
// it would weigh nothing. glaze counts an aggregate's members by initializing
// it from the front, and a member after the first without a default
// constructor stops the count at 0, though each member has a rule here.
#include <cstddef>
#include <string>
#include <utility>

#include <jcailloux/relais/HeapBytes.h>

/// Another library's type, without a default constructor.
class Ticket {
public:
    explicit Ticket(std::string code) : code_(std::move(code)) {}
    [[nodiscard]] const std::string& code() const noexcept { return code_; }

private:
    std::string code_;
};

template<>
struct jcailloux::relais::HeapBytes<Ticket> {
    size_t operator()(const Ticket& t, BlockWeigher& w) const { return w(t.code()); }
};

struct TicketHolder {
    std::string name;
    Ticket ticket;
};

size_t count(const TicketHolder& holder) {
    return jcailloux::relais::detail::heapBytes(holder);
}

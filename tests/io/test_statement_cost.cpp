// The server time of a statement shape (io/pg/StatementCost.h): the timed
// forms of a statement, the interval the server writes in every IntervalStyle,
// which executions are timed, and what reading a timed result leaves of it.
// The timed forms against a live server: test_gdsf, "[shape-cost]".

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_floating_point.hpp>

#include <jcailloux/relais/cache/ShapeCosts.h>
#include <jcailloux/relais/io/pg/StatementCost.h>

#include <libpq-fe.h>

#include <optional>
#include <string>
#include <vector>

using jcailloux::relais::io::PgResult;
using jcailloux::relais::io::detail::StatementCost;
using jcailloux::relais::io::detail::intervalMicros;
using jcailloux::relais::io::detail::timedPage;
using jcailloux::relais::io::detail::timedSelect;
using Catch::Matchers::WithinAbs;

namespace {

using Cell = std::optional<std::string>;

/// A result as the server returns it, in text: `rows` of cells (nullopt is
/// NULL), all of type text.
PgResult makeResult(int cols, const std::vector<std::vector<Cell>>& rows) {
    PGresult* r = PQmakeEmptyPGresult(nullptr, PGRES_TUPLES_OK);
    std::vector<std::string> names;
    for (int c = 0; c < cols; ++c) names.push_back("c" + std::to_string(c));
    std::vector<PGresAttDesc> attrs(static_cast<size_t>(cols));
    for (int c = 0; c < cols; ++c) {
        attrs[c] = PGresAttDesc{};
        attrs[c].name = names[c].data();
        attrs[c].typid = 25;  // text
        attrs[c].typlen = -1;
        attrs[c].atttypmod = -1;
    }
    REQUIRE(PQsetResultAttrs(r, cols, attrs.data()) == 1);
    for (int i = 0; i < static_cast<int>(rows.size()); ++i) {
        for (int c = 0; c < cols; ++c) {
            const Cell& v = rows[i][c];
            if (v) REQUIRE(PQsetvalue(r, i, c, const_cast<char*>(v->data()),
                                      static_cast<int>(v->size())) == 1);
            else REQUIRE(PQsetvalue(r, i, c, nullptr, -1) == 1);
        }
    }
    return PgResult(r);
}

}  // namespace

TEST_CASE("StatementCost - the timed form of a read adds the time as its last column",
          "[statement-cost]")
{
    CHECK(timedSelect("SELECT id, name FROM t WHERE id = $1")
          == "SELECT id, name, clock_timestamp() - statement_timestamp() FROM t WHERE id = $1");
    // The first FROM is the statement's: a subquery after it is left as is.
    CHECK(timedSelect("SELECT a, b FROM t WHERE (a, b) IN (SELECT unnest($1::int8[]), unnest($2::int8[]))")
          == "SELECT a, b, clock_timestamp() - statement_timestamp() FROM t "
             "WHERE (a, b) IN (SELECT unnest($1::int8[]), unnest($2::int8[]))");
    // Not a statement that names its columns then reads FROM: no timed form.
    CHECK(timedSelect("WITH x AS (SELECT 1) SELECT * FROM x").empty());
    CHECK(timedSelect("SELECT 1").empty());
}

TEST_CASE("StatementCost - the timed form of a page reads the page as a lateral subquery",
          "[statement-cost]")
{
    CHECK(timedPage("SELECT * FROM t WHERE c = $1 ORDER BY COALESCE(v, 0) DESC, id DESC LIMIT $2")
          == "SELECT relais_page.*, clock_timestamp() - statement_timestamp() "
             "FROM (SELECT 1) AS relais_one LEFT JOIN LATERAL ("
             "SELECT * FROM t WHERE c = $1 ORDER BY COALESCE(v, 0) DESC, id DESC LIMIT $2"
             ") AS relais_page ON true");
}

TEST_CASE("StatementCost - an interval reads in microseconds in every IntervalStyle",
          "[statement-cost]")
{
    struct Case { const char* text; double us; };
    const Case cases[] = {
        // postgres (the default)
        {"00:00:00.000123", 123},
        {"00:00:01.5", 1'500'000},
        {"00:00:00", 0},
        {"1 day 00:00:00.5", 86'400'500'000},
        {"2 days 01:02:03", (2 * 86400 + 3723) * 1e6},
        {"-00:00:00.000010", -10},
        // sql_standard
        {"0:00:00.000042", 42},
        {"1 2:03:04", (86400 + 7384) * 1e6},
        // iso_8601
        {"PT0.000049S", 49},
        {"PT1M2.5S", 62'500'000},
        {"PT1H", 3'600'000'000},
        {"P1DT0.25S", 86'400'250'000},
        {"PT0S", 0},
        // postgres_verbose
        {"@ 0.000098 secs", 98},
        {"@ 1 min 2.5 secs", 62'500'000},
        {"@ 1 hour", 3'600'000'000},
        {"@ 1 day 2 hours", (86400 + 7200) * 1e6},
        {"@ 0", 0},
        {"@ 0.5 secs ago", -500'000},
    };
    for (const auto& c : cases) {
        INFO(c.text);
        const auto us = intervalMicros(c.text);
        REQUIRE(us.has_value());
        CHECK_THAT(*us, WithinAbs(c.us, 1e-3));
    }
    // Not a duration in days, hours, minutes and seconds.
    for (const char* text : {"1 mon", "1 year 00:00:01", "P1M", "@ 1 mon", "", "abc",
                             "00:00", "1:2:3:4", "PT1X"}) {
        INFO(text);
        CHECK_FALSE(intervalMicros(text).has_value());
    }
}

TEST_CASE("StatementCost - the first execution is timed until a time is read, then one in 100",
          "[statement-cost]")
{
    StatementCost cost;
    // Every execution is timed until one reports a time.
    for (int i = 0; i < 1000; ++i) REQUIRE(cost.timesNext());
    CHECK_FALSE(cost.timed());
    CHECK(cost.micros() == 0.0f);

    cost.record(20.0, 1);
    REQUIRE(cost.timed());

    // Then one in kSampleEvery, at random: 400k draws, 4000 expected
    // (standard deviation 63): within 10 %.
    constexpr int kDraws = 400'000;
    int timed = 0;
    for (int i = 0; i < kDraws; ++i) timed += cost.timesNext() ? 1 : 0;
    const int expected = kDraws / static_cast<int>(StatementCost::kSampleEvery);
    INFO("timed " << timed << " of " << kDraws);
    CHECK(timed > expected * 9 / 10);
    CHECK(timed < expected * 11 / 10);
}

TEST_CASE("StatementCost - a time blends into the cost by the keys it was read over",
          "[statement-cost]")
{
    StatementCost cost;
    // The first time sets the cost, whatever its weight.
    cost.record(100.0, 1);
    CHECK(cost.micros() == 100.0f);
    // A time over as many keys as the history weighs moves it halfway.
    cost.record(200.0, StatementCost::kHistoryWeight);
    CHECK_THAT(cost.micros(), WithinAbs(150.0, 1e-3));
    // A time over one key moves it by 1 / 33.
    cost.record(150.0 + 33.0, 1);
    CHECK_THAT(cost.micros(), WithinAbs(151.0, 1e-3));
}

TEST_CASE("StatementCost - a timed result reports its last row's time, per key",
          "[statement-cost]")
{
    StatementCost cost;
    // Three rows of an `= ANY` read over four keys (one absent): the time on
    // the last row is the execution's.
    auto result = makeResult(3, {
        {"1", "a", "00:00:00.000010"},
        {"2", "b", "00:00:00.000050"},
        {"3", "c", "00:00:00.000120"},
    });
    cost.take(result, 4);
    CHECK(cost.timed());
    CHECK_THAT(cost.micros(), WithinAbs(30.0, 1e-3));
    // The rows stay, with their last column, which nothing reads.
    CHECK(result.rows() == 3);
    CHECK(result[2].rawValue(0) == "3");
}

TEST_CASE("StatementCost - the row an empty page returns is dropped, its time read",
          "[statement-cost]")
{
    StatementCost cost;
    auto empty = makeResult(3, {{std::nullopt, std::nullopt, "00:00:00.000800"}});
    cost.take(empty, 1);
    CHECK_THAT(cost.micros(), WithinAbs(800.0, 1e-3));
    CHECK(empty.rows() == 0);
    CHECK(empty.empty());
    CHECK(empty.valid());

    // A row with a value is a row of the page: kept.
    StatementCost one;
    auto single = makeResult(3, {{std::nullopt, "x", "00:00:00.000300"}});
    one.take(single, 1);
    CHECK_THAT(one.micros(), WithinAbs(300.0, 1e-3));
    CHECK(single.rows() == 1);
}

TEST_CASE("StatementCost - a result without a time it can read reports nothing",
          "[statement-cost]")
{
    StatementCost cost;
    auto none = makeResult(3, {});
    cost.take(none, 1);
    CHECK_FALSE(cost.timed());

    // A form the parser does not know: the cost waits for the next time, the
    // rows are left as they are.
    auto odd = makeResult(2, {{"1", "1 mon"}});
    cost.take(odd, 1);
    CHECK_FALSE(cost.timed());
    CHECK(odd.rows() == 1);
}

TEST_CASE("ShapeCosts - a page's shape is named once, by its text, and never moves",
          "[statement-cost][shape-costs]")
{
    jcailloux::relais::cache::detail::ShapeCosts<false> costs;
    REQUIRE(costs.size() == 1);  // shape 0, the read by key

    auto& a = costs.page("SELECT * FROM t WHERE a = $1 LIMIT $2");
    auto& b = costs.page("SELECT * FROM t WHERE b = $1 LIMIT $2");
    CHECK(a.index() == 1);
    CHECK(b.index() == 2);
    CHECK(&costs.page("SELECT * FROM t WHERE a = $1 LIMIT $2") == &a);
    CHECK(std::string(a.timedSingle()) == timedPage("SELECT * FROM t WHERE a = $1 LIMIT $2"));
    CHECK(a.timedBatch() == nullptr);

    // Shapes added after never move those already named.
    std::vector<StatementCost*> named{&costs.at(0), &a, &b};
    for (int i = 0; i < 1000; ++i) {
        auto& c = costs.page("SELECT * FROM t WHERE c = $1 OFFSET " + std::to_string(i));
        CHECK(c.index() == static_cast<uint32_t>(3 + i));
        named.push_back(&c);
    }
    REQUIRE(costs.size() == 1003);
    for (uint32_t i = 0; i < costs.size(); ++i) REQUIRE(&costs.at(i) == named[i]);

    // The sweep reads a shape's current cost by its index.
    b.record(42.0, 1);
    CHECK(costs.micros(2) == 42.0f);
}

TEST_CASE("ShapeCosts - the read by key is shape 0, its timed forms set once",
          "[statement-cost][shape-costs]")
{
    jcailloux::relais::cache::detail::ShapeCosts<false> costs;
    CHECK(costs.at(0).timedSingle() == nullptr);
    auto& k = costs.keyRead("SELECT id, v FROM t WHERE id = $1",
                            "SELECT id, v FROM t WHERE id = ANY($1)");
    CHECK(&k == &costs.at(0));
    CHECK(std::string(k.timedSingle())
          == "SELECT id, v, clock_timestamp() - statement_timestamp() FROM t WHERE id = $1");
    CHECK(std::string(k.timedBatch())
          == "SELECT id, v, clock_timestamp() - statement_timestamp() FROM t WHERE id = ANY($1)");
    const char* single = k.timedSingle();
    (void)costs.keyRead("SELECT id, v FROM t WHERE id = $1", nullptr);
    CHECK(k.timedSingle() == single);
}

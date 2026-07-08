"""The money identity, checked against exact rational arithmetic.

These tests exist because ADR 0004 overrules the original plan. An ADR that overrules a
plan and is not backed by a failing-without-the-fix test is just an opinion with a
filename.

`test_cost_identity_is_exact` and `test_a_cheap_short_request_is_not_free` both go red the
moment anyone reintroduces division, float, or micro_usd into the money path.
"""

from decimal import Decimal
from fractions import Fraction

import pytest
from hypothesis import given
from hypothesis import strategies as st

from llm_meter.money import (
    MicroUsdPerMillionTokens,
    PicoUsd,
    PriceParseError,
    cost_pico_usd,
    format_usd,
    max_output_tokens,
    price_from_usd_per_1m,
)

# The domain is the function's contract, NOT the inputs a single request happens to have.
#
# This bound was wrong once, and the mistake is worth keeping in the comment. Realistic
# per-request values (tokens <= 2e6, price <= 2e8) put the product below 2**53, where
# float64 is still exact. A float implementation of `cost_pico_usd` therefore PASSED the
# identity test. The test proved nothing until the domain reached the range where the
# ledger's BIGINT can go and float64 cannot: above 2**53 = 9_007_199_254_740_992.
#
# 10**9 * 10**9 = 1e18, comfortably inside BIGINT (9.22e18) and far above 2**53.
BIGINT_MAX = 2**63 - 1
tokens_st = st.integers(min_value=0, max_value=10**9)
prices_st = st.integers(min_value=0, max_value=10**9)
positive_prices_st = st.integers(min_value=1, max_value=200_000_000)


@given(tokens=tokens_st, price=prices_st)
def test_cost_identity_is_exact(tokens: int, price: int) -> None:
    """cost_pico == tokens * price, derived independently through exact rationals.

    The independent derivation goes the long way round, through the definition that a
    human would write on a whiteboard:

        cost_usd = (tokens / 1e6) * (price_micro_per_1m / 1e6)
        cost_pico = cost_usd * 1e12

    `Fraction` never rounds. If `cost_pico_usd` ever divides, truncates, or touches a
    float, the two sides stop matching for some input and hypothesis will find it.
    """
    price_typed = MicroUsdPerMillionTokens(price)

    cost_usd = Fraction(tokens, 10**6) * Fraction(price, 10**6)
    expected_pico = cost_usd * 10**12

    actual = cost_pico_usd(tokens, price_typed)

    assert Fraction(actual) == expected_pico
    assert expected_pico.denominator == 1, "the identity must land on a whole pico_usd"
    assert abs(actual) <= BIGINT_MAX, "the ledger column is BIGINT; the test domain must fit"


@given(tokens=tokens_st, price=prices_st)
def test_cost_is_an_int_and_never_a_float(tokens: int, price: int) -> None:
    """`bool` is an `int` subclass and floats compare equal to ints. Check the type."""
    result = cost_pico_usd(tokens, MicroUsdPerMillionTokens(price))
    assert type(result) is int


def test_float_arithmetic_would_silently_lose_pico_usd() -> None:
    """Why `cost_pico_usd` multiplies ints: spelled out, not assumed.

    Above 2**53 a float64 cannot represent an odd integer at all, so it rounds to an even
    neighbour. Both factors below are odd, so their product is odd, so float loses it.

    The first assertion documents the hazard. The second says we are not subject to it.
    Without the first, a reader has to take the docstring's word for it.
    """
    tokens = 1_000_000_007
    price = MicroUsdPerMillionTokens(999_999_937)
    exact = tokens * price

    assert exact % 2 == 1, "the demonstration needs an odd product"
    assert exact > 2**53, "below 2**53 float64 would have been exact and proved nothing"
    assert int(float(tokens) * float(price)) != exact, "float64 was expected to lose this"

    assert cost_pico_usd(tokens, price) == exact


def test_a_cheap_short_request_is_not_free() -> None:
    """The regression that killed micro_usd, pinned as a test.

    gpt-5.4-nano cached input is $0.02 per 1M tokens, i.e. 0.02 micro_usd per token.
    A 30-token cached prompt costs 0.6 micro_usd. Floor it into a micro_usd ledger and
    the request was free. In pico_usd it costs 600_000, exactly.
    """
    cached_input_price = price_from_usd_per_1m("0.02")
    cost = cost_pico_usd(30, cached_input_price)

    assert cost == 600_000
    assert cost > 0

    # What a micro_usd ledger would have recorded instead, spelled out so nobody has to
    # take it on faith.
    would_have_been_micro_usd = cost // 10**6
    assert would_have_been_micro_usd == 0


def test_the_cheapest_published_token_is_still_representable() -> None:
    """deepseek-v4-flash cache hit: $0.0028 per 1M tokens. One micro_usd buys 357 tokens."""
    price = price_from_usd_per_1m("0.0028")
    assert price == 2_800

    assert cost_pico_usd(1, price) == 2_800
    tokens_per_micro_usd = 10**6 // cost_pico_usd(1, price)
    assert tokens_per_micro_usd == 357


@pytest.mark.parametrize(
    ("published", "expected"),
    [
        ("0.0028", 2_800),
        ("0.003625", 3_625),
        ("0.02", 20_000),
        ("0.075", 75_000),
        ("0.20", 200_000),
        ("2.50", 2_500_000),
        ("5.00", 5_000_000),
        ("30.00", 30_000_000),
        ("180.00", 180_000_000),
        ("0", 0),
    ],
)
def test_every_published_price_is_a_whole_number_of_micro_usd(
    published: str, expected: int
) -> None:
    """The load-bearing empirical claim of ADR 0004, as a table."""
    assert price_from_usd_per_1m(published) == expected


@pytest.mark.parametrize("published", ["0.0000001", "1e-7", "0.1234567"])
def test_price_finer_than_micro_usd_is_refused_not_rounded(published: str) -> None:
    with pytest.raises(PriceParseError, match="whole number of micro_usd"):
        price_from_usd_per_1m(published)


@pytest.mark.parametrize("published", ["", "abc", "NaN", "Infinity", "-1.0"])
def test_nonsense_prices_are_refused(published: str) -> None:
    with pytest.raises(PriceParseError):
        price_from_usd_per_1m(published)


def test_price_accepts_decimal_as_well_as_str() -> None:
    assert price_from_usd_per_1m(Decimal("0.0028")) == 2_800


@given(cap=st.integers(min_value=0, max_value=10**13), price=positive_prices_st)
def test_max_output_tokens_is_the_largest_count_under_the_cap(cap: int, price: int) -> None:
    """The derived ceiling is tight: one more token always breaks the cap."""
    price_typed = MicroUsdPerMillionTokens(price)
    limit = max_output_tokens(PicoUsd(cap), price_typed)

    assert cost_pico_usd(limit, price_typed) <= cap
    assert cost_pico_usd(limit + 1, price_typed) > cap


def test_derived_default_max_tokens_matches_the_adr_table() -> None:
    """ADR 0004 publishes a table. If the code disagrees with it, one of them is a lie."""
    cap = PicoUsd(20_000_000_000)  # $0.02
    ceiling = 1024

    table = {
        "gpt-5.5": ("30.00", 666),
        "gpt-5.4": ("15.00", 1024),
        "gpt-5.4-nano": ("1.25", 1024),
        "deepseek-v4-flash": ("0.28", 1024),
    }
    for model, (published_output_price, expected) in table.items():
        price = price_from_usd_per_1m(published_output_price)
        derived = min(ceiling, max_output_tokens(cap, price))
        assert derived == expected, model


def test_an_unbounded_request_to_the_flagship_costs_real_money() -> None:
    """Why default_max_tokens is not optional: 128K output tokens on gpt-5.5 is $3.84."""
    price = price_from_usd_per_1m("30.00")
    assert format_usd(cost_pico_usd(128_000, price), places=2) == "$3.84"


@pytest.mark.parametrize(
    ("amount", "places", "expected"),
    [
        (0, 6, "$0.000000"),
        (600_000, 6, "$0.000000"),
        (1_000_000, 6, "$0.000001"),
        (20_000_000_000, 2, "$0.02"),
        (9_007_199_254_740_992, 2, "$9007.19"),
        (-1_500_000_000_000, 2, "-$1.50"),
        (1_500_000_000_000, 0, "$1"),
    ],
)
def test_format_usd_truncates_and_never_floats(amount: int, places: int, expected: str) -> None:
    assert format_usd(PicoUsd(amount), places=places) == expected


@given(tokens=st.integers(min_value=-(10**6), max_value=-1), price=positive_prices_st)
def test_negative_token_counts_are_refused(tokens: int, price: int) -> None:
    with pytest.raises(ValueError, match="must not be negative"):
        cost_pico_usd(tokens, MicroUsdPerMillionTokens(price))

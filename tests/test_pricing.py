"""The price book: tier selection, exact summation, and refusing to guess.

The crossover test (`test_gpt_5_5_long_tier_kicks_in_above_threshold`) is the one that would
quietly overcharge or undercharge by up to 2x if the context tier were dropped, which is why
ADR 0004 keeps `context_tier` in the schema.
"""

from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from llm_meter.money import PicoUsd, cost_pico_usd, price_from_usd_per_1m
from llm_meter.pricing import (
    DEFAULT_CATALOG,
    Catalog,
    ContextTier,
    ModelPricing,
    TierPrices,
    UnknownModelError,
    Usage,
)


def test_unknown_model_raises_its_own_error_not_a_bare_keyerror() -> None:
    with pytest.raises(UnknownModelError) as exc:
        DEFAULT_CATALOG.cost_of("gpt-6-does-not-exist", Usage(input_tokens=10, output_tokens=5))
    assert exc.value.model == "gpt-6-does-not-exist"
    # The handler distinguishes this from any other KeyError, so it must BE an UnknownModelError.
    assert isinstance(exc.value, KeyError)


def test_membership_check_is_cheap_and_does_not_raise() -> None:
    assert "gpt-5.4" in DEFAULT_CATALOG
    assert "nonesuch" not in DEFAULT_CATALOG


def test_cost_of_a_plain_request_sums_three_products() -> None:
    """deepseek-v4-flash: input $0.14, cached $0.0028, output $0.28 per 1M."""
    usage = Usage(input_tokens=1000, cached_input_tokens=0, output_tokens=500)
    cost = DEFAULT_CATALOG.cost_of("deepseek-v4-flash", usage)

    expected = cost_pico_usd(1000, price_from_usd_per_1m("0.14")) + cost_pico_usd(
        500, price_from_usd_per_1m("0.28")
    )
    assert cost == expected


def test_cached_tokens_are_carved_out_of_input_not_added() -> None:
    """A cached token is billed at the cached rate INSTEAD of the input rate, not on top."""
    all_full = Usage(input_tokens=1000, cached_input_tokens=0, output_tokens=0)
    half_cached = Usage(input_tokens=1000, cached_input_tokens=400, output_tokens=0)

    input_price = price_from_usd_per_1m("0.20")  # gpt-5.4-nano
    cached_price = price_from_usd_per_1m("0.02")

    assert DEFAULT_CATALOG.cost_of("gpt-5.4-nano", all_full) == cost_pico_usd(1000, input_price)

    expected_half = cost_pico_usd(600, input_price) + cost_pico_usd(400, cached_price)
    assert DEFAULT_CATALOG.cost_of("gpt-5.4-nano", half_cached) == expected_half
    # Caching is a discount: it must never cost more than paying full input rate.
    assert DEFAULT_CATALOG.cost_of("gpt-5.4-nano", half_cached) < DEFAULT_CATALOG.cost_of(
        "gpt-5.4-nano", all_full
    )


def test_gpt_5_5_long_tier_kicks_in_above_threshold() -> None:
    """The crossover ADR 0004 keeps context_tier for.

    272_000 input tokens is still short; one more is long, and long input is exactly 2x.
    """
    pricing = DEFAULT_CATALOG.pricing_for("gpt-5.5")
    assert pricing.tier_for(272_000) is ContextTier.short
    assert pricing.tier_for(272_001) is ContextTier.long

    short_in = price_from_usd_per_1m("5.00")
    long_in = price_from_usd_per_1m("10.00")
    assert long_in == 2 * short_in

    at_threshold = Usage(input_tokens=272_000, output_tokens=0)
    just_over = Usage(input_tokens=272_001, output_tokens=0)

    cost_short = DEFAULT_CATALOG.cost_of("gpt-5.5", at_threshold)
    cost_long = DEFAULT_CATALOG.cost_of("gpt-5.5", just_over)

    assert cost_short == cost_pico_usd(272_000, short_in)
    assert cost_long == cost_pico_usd(272_001, long_in)
    # One extra token more than doubles the bill: that is the whole point of tracking the tier.
    assert cost_long > 2 * cost_short


def test_a_model_without_a_long_tier_is_always_short() -> None:
    pricing = DEFAULT_CATALOG.pricing_for("gpt-5.4")
    assert pricing.tier_for(10) is ContextTier.short
    assert pricing.tier_for(10_000_000) is ContextTier.short
    with pytest.raises(ValueError, match="no long tier"):
        pricing.prices(ContextTier.long)


@given(
    input_tokens=st.integers(min_value=0, max_value=2_000_000),
    output_tokens=st.integers(min_value=0, max_value=200_000),
    cached_frac=st.floats(min_value=0.0, max_value=1.0),
)
def test_cost_is_always_a_nonnegative_int(
    input_tokens: int, output_tokens: int, cached_frac: float
) -> None:
    cached = int(input_tokens * cached_frac)
    usage = Usage(
        input_tokens=input_tokens, cached_input_tokens=cached, output_tokens=output_tokens
    )
    cost = DEFAULT_CATALOG.cost_of("gpt-5.4", usage)
    assert type(cost) is int
    assert cost >= 0


def test_usage_rejects_cached_exceeding_input() -> None:
    with pytest.raises(ValueError, match="cached is a subset"):
        Usage(input_tokens=10, cached_input_tokens=11, output_tokens=0)


def test_usage_rejects_negative_counts() -> None:
    with pytest.raises(ValueError, match="must not be negative"):
        Usage(input_tokens=-1, output_tokens=0)


def test_catalog_cannot_be_built_with_a_fractional_price() -> None:
    """The invariant that makes ADR 0004 true by construction, not by discipline."""
    from llm_meter.money import PriceParseError

    with pytest.raises(PriceParseError, match="whole number of micro_usd"):
        TierPrices(
            input=price_from_usd_per_1m("0.0000001"),  # finer than micro_usd per 1M
            output=price_from_usd_per_1m("0.28"),
        )


def test_long_tier_and_threshold_must_be_set_together() -> None:
    with pytest.raises(ValueError, match="together"):
        ModelPricing(
            model="broken",
            short=TierPrices(
                input=price_from_usd_per_1m("1.00"), output=price_from_usd_per_1m("1.00")
            ),
            long=TierPrices(
                input=price_from_usd_per_1m("2.00"), output=price_from_usd_per_1m("2.00")
            ),
            long_threshold_input_tokens=None,  # threshold missing
            effective_from=date(2026, 1, 1),
            source_url="x",
        )


def test_every_default_model_has_a_source_and_a_date() -> None:
    """Each number in the catalog reproduces from a URL, per the honesty rules."""
    for name in ["gpt-5.5", "gpt-5.4", "gpt-5.4-mini", "gpt-5.4-nano", "deepseek-v4-flash"]:
        pricing = DEFAULT_CATALOG.pricing_for(name)
        assert pricing.source_url.startswith("https://")
        assert pricing.effective_from <= date(2026, 7, 8)


def test_isolated_catalog_does_not_touch_the_default() -> None:
    tiny = Catalog(
        {
            "only": ModelPricing(
                model="only",
                short=TierPrices(
                    input=price_from_usd_per_1m("1.00"), output=price_from_usd_per_1m("2.00")
                ),
                effective_from=date(2026, 1, 1),
                source_url="https://example.test",
            )
        }
    )
    assert "only" in tiny
    assert "gpt-5.4" not in tiny
    assert tiny.cost_of("only", Usage(input_tokens=1_000_000, output_tokens=0)) == PicoUsd(10**12)

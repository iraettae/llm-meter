"""What a request costs, as data rather than as constants scattered through the code.

ADR 0004 requires three things this module enforces:

1. Prices are data. A model is a row, not an `if` branch. Adding gpt-5.6 when its price
   becomes public is a data edit, not a code edit.

2. Price depends on prompt length. gpt-5.5 above 272K input tokens is billed at 2x input
   and 1.5x output for the whole session, so a model carries a short tier and, optionally,
   a long tier with a threshold. Cost is `price[model][tier] * tokens`, not `price[model]`.

3. A model the catalog does not know gets no guessed price. `price_for` raises
   `UnknownModelError`, and the caller turns that into a 400 before reserving budget. A
   money gateway does not invent a number for a model it cannot price.

The catalog cannot physically hold a fractional price: every entry is built through
`price_from_usd_per_1m`, which refuses anything finer than whole micro_usd per 1M tokens.
So the load-bearing claim of ADR 0004 is true by construction, not by discipline.

Prices below are the public sheet on 2026-07-08. Sources are on each row. They will drift;
that is why `effective_from` and `source_url` are stored, not commented.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from enum import StrEnum

from llm_meter.money import (
    MicroUsdPerMillionTokens,
    PicoUsd,
    cost_pico_usd,
    price_from_usd_per_1m,
)

__all__ = [
    "DEFAULT_CATALOG",
    "Catalog",
    "ContextTier",
    "ModelPricing",
    "TierPrices",
    "UnknownModelError",
    "Usage",
]


class ContextTier(StrEnum):
    """Which price column applies, chosen by prompt size."""

    short = "short"
    long = "long"


@dataclass(frozen=True, slots=True)
class TierPrices:
    """Prices for one context tier, in whole micro_usd per 1M tokens.

    `cached_input` is optional: some models publish no cached rate (a dash on the sheet),
    and for those a cached token is billed at the full input rate. Representing that as
    `None` rather than copying the input price keeps "no cached rate published" distinct
    from "cached rate happens to equal input", which a future price change could separate.
    """

    input: MicroUsdPerMillionTokens
    output: MicroUsdPerMillionTokens
    cached_input: MicroUsdPerMillionTokens | None = None

    def cached_or_input(self) -> MicroUsdPerMillionTokens:
        return self.cached_input if self.cached_input is not None else self.input


@dataclass(frozen=True, slots=True)
class Usage:
    """Token counts for one request.

    `cached_input_tokens` is a subset of `input_tokens`, billed at the cached rate; the
    remainder is billed at the full input rate. This mirrors how providers report
    `prompt_tokens_details.cached_tokens`: cached is part of prompt, not additional to it.
    """

    input_tokens: int
    output_tokens: int
    cached_input_tokens: int = 0

    def __post_init__(self) -> None:
        if self.input_tokens < 0 or self.output_tokens < 0 or self.cached_input_tokens < 0:
            raise ValueError("token counts must not be negative")
        if self.cached_input_tokens > self.input_tokens:
            raise ValueError(
                f"cached_input_tokens ({self.cached_input_tokens}) cannot exceed "
                f"input_tokens ({self.input_tokens}): cached is a subset of prompt"
            )


@dataclass(frozen=True, slots=True)
class ModelPricing:
    """Everything needed to price one model, across its context tiers."""

    model: str
    short: TierPrices
    effective_from: date
    source_url: str
    long: TierPrices | None = None
    #: Prompt input tokens strictly above this switch a request to the long tier.
    long_threshold_input_tokens: int | None = None

    def __post_init__(self) -> None:
        has_long = self.long is not None
        has_threshold = self.long_threshold_input_tokens is not None
        if has_long != has_threshold:
            raise ValueError(
                f"{self.model}: a long tier and its threshold must be set together, "
                f"got long={has_long}, threshold={has_threshold}"
            )

    def tier_for(self, prompt_input_tokens: int) -> ContextTier:
        """Which tier a prompt of this size falls into.

        A model with no long tier is always short. Otherwise the threshold decides:
        strictly above it is long, because the published rule reads ">272K", not ">=".
        """
        if self.long is None or self.long_threshold_input_tokens is None:
            return ContextTier.short
        if prompt_input_tokens > self.long_threshold_input_tokens:
            return ContextTier.long
        return ContextTier.short

    def prices(self, tier: ContextTier) -> TierPrices:
        if tier is ContextTier.long:
            if self.long is None:
                raise ValueError(f"{self.model} has no long tier")
            return self.long
        return self.short


class UnknownModelError(KeyError):
    """The catalog has no price for this model.

    Deliberately a distinct type: the request handler catches exactly this to return 400
    (and mark the usage estimate `estimated=unknown`) rather than letting a bare KeyError
    from somewhere else be mistaken for an unpriceable model.
    """

    def __init__(self, model: str) -> None:
        super().__init__(model)
        self.model = model

    def __str__(self) -> str:
        return f"no price for model {self.model!r}"


class Catalog:
    """An immutable price book. Lookups raise `UnknownModelError`, never guess."""

    def __init__(self, models: Mapping[str, ModelPricing]) -> None:
        self._models = dict(models)

    def __contains__(self, model: str) -> bool:
        return model in self._models

    def model_names(self) -> tuple[str, ...]:
        """The priced models. The `model` metric label ranges over exactly these, which is why
        it is a bounded label and safe to expose; see the cardinality note in the README."""
        return tuple(self._models)

    def pricing_for(self, model: str) -> ModelPricing:
        try:
            return self._models[model]
        except KeyError:
            raise UnknownModelError(model) from None

    def cost_of(self, model: str, usage: Usage) -> PicoUsd:
        """Exact pico_usd cost of a completed request.

        The tier is chosen by the prompt size (`input_tokens`), matching how the provider
        bills the whole session at the long rate once the prompt crosses the threshold.

        Cost is a sum of three integer products:
            (input - cached) * input_price + cached * cached_price + output * output_price
        No division anywhere. `cached` is carved out of `input` so a cached token is never
        billed twice.
        """
        pricing = self.pricing_for(model)
        tier = pricing.tier_for(usage.input_tokens)
        prices = pricing.prices(tier)

        full_input_tokens = usage.input_tokens - usage.cached_input_tokens
        return PicoUsd(
            cost_pico_usd(full_input_tokens, prices.input)
            + cost_pico_usd(usage.cached_input_tokens, prices.cached_or_input())
            + cost_pico_usd(usage.output_tokens, prices.output)
        )


def _tier(input_: str, output: str, cached: str | None = None) -> TierPrices:
    return TierPrices(
        input=price_from_usd_per_1m(input_),
        output=price_from_usd_per_1m(output),
        cached_input=price_from_usd_per_1m(cached) if cached is not None else None,
    )


# The public price sheet on 2026-07-08. Every string is parsed through price_from_usd_per_1m,
# so a typo that is not a whole micro_usd per 1M tokens fails at import, not at billing time.
_OPENAI = date(2026, 4, 24)  # gpt-5.5 became available in the API, doubling the flagship rate
_DEEPSEEK = date(2026, 7, 8)
_OPENAI_URL = "https://developers.openai.com/api/docs/pricing"
_DEEPSEEK_URL = "https://api-docs.deepseek.com/quick_start/pricing"

DEFAULT_CATALOG = Catalog(
    {
        "gpt-5.5": ModelPricing(
            model="gpt-5.5",
            short=_tier("5.00", "30.00", cached="0.50"),
            # Above 272K input tokens: 2x input, 1.5x output, for the full session.
            long=_tier("10.00", "45.00", cached="1.00"),
            long_threshold_input_tokens=272_000,
            effective_from=_OPENAI,
            source_url="https://developers.openai.com/api/docs/models/gpt-5.5",
        ),
        "gpt-5.4": ModelPricing(
            model="gpt-5.4",
            short=_tier("2.50", "15.00", cached="0.25"),
            effective_from=_OPENAI,
            source_url=_OPENAI_URL,
        ),
        "gpt-5.4-mini": ModelPricing(
            model="gpt-5.4-mini",
            short=_tier("0.75", "4.50", cached="0.075"),
            effective_from=_OPENAI,
            source_url=_OPENAI_URL,
        ),
        "gpt-5.4-nano": ModelPricing(
            model="gpt-5.4-nano",
            short=_tier("0.20", "1.25", cached="0.02"),
            effective_from=_OPENAI,
            source_url="https://developers.openai.com/api/docs/models/gpt-5.4-nano",
        ),
        "deepseek-v4-flash": ModelPricing(
            model="deepseek-v4-flash",
            short=_tier("0.14", "0.28", cached="0.0028"),
            effective_from=_DEEPSEEK,
            source_url=_DEEPSEEK_URL,
        ),
    }
)

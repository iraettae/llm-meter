"""Typed rejections, each carrying the HTTP status the API layer returns.

These are the ways a request is turned away BEFORE or INSTEAD of calling the provider. They
are exceptions rather than return values because they are early exits: raising one guarantees
no later step runs, which is exactly the property the ordering tests check (a 402 cannot be
followed by a provider call if the 402 is a raise).

A provider that itself fails (429, 503) is NOT one of these: that is a normal outcome the
pipeline returns, having charged zero and released the reservation. See pipeline.py.
"""

__all__ = [
    "BudgetExceededError",
    "CircuitOpenError",
    "GatewayError",
    "MaxTokensTooLargeError",
    "MissingScopeError",
    "ModelNotPricedError",
    "RateLimitError",
    "UnauthorizedError",
]


class GatewayError(Exception):
    """Base class. `status_code` is what the client gets; `error_code` is a stable slug."""

    status_code: int = 500
    error_code: str = "gateway_error"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    def as_body(self) -> dict[str, object]:
        return {"error": {"message": self.message, "code": self.error_code}}


class UnauthorizedError(GatewayError):
    """No valid API key. Deliberately one error for every failure of authentication:
    missing key, malformed key, unknown prefix, wrong secret, or a revoked key all return the
    same 401 with the same body, so a caller cannot use the response to learn which prefixes
    or keys exist.
    """

    status_code = 401
    error_code = "unauthorized"


class MissingScopeError(GatewayError):
    """The API key is valid but lacks the scope this route needs."""

    status_code = 403
    error_code = "scope_missing"


class ModelNotPricedError(GatewayError):
    """No price for the model, so no pre-flight cost, so no honest 402. Rejected before
    reserving budget: a money gateway does not invent a price for a model it cannot price.
    """

    status_code = 400
    error_code = "model_unknown"


class MaxTokensTooLargeError(GatewayError):
    """The client asked for more output than the tenant is allowed. Rejected before
    reserving, so a pessimistic reserve at an outsized limit never happens.
    """

    status_code = 400
    error_code = "max_tokens_too_large"


class RateLimitError(GatewayError):
    status_code = 429
    error_code = "rate_limited"

    def __init__(self, message: str, *, retry_after_ms: int) -> None:
        super().__init__(message)
        self.retry_after_ms = retry_after_ms


class BudgetExceededError(GatewayError):
    """The reservation did not fit. Raised BEFORE the provider is called: the whole point
    of the ledger is that this is a pre-flight 402, not an after-the-fact discovery.
    """

    status_code = 402
    error_code = "budget_exceeded"

    def __init__(self, message: str, *, remaining_pico_usd: int) -> None:
        super().__init__(message)
        self.remaining_pico_usd = remaining_pico_usd


class CircuitOpenError(GatewayError):
    """The provider is already known to be down, so this request is refused without calling it.

    503 and not 502: nothing upstream was contacted, so there is no bad gateway response to
    report. This is us declining to make the call, and `Retry-After` says when it is worth
    asking again.
    """

    status_code = 503
    error_code = "circuit_open"

    def __init__(self, message: str, *, retry_after_seconds: int) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds

"""Auto-instrumentation wiring: the spans we do NOT draw by hand.

The manual money spans live in the pipeline and the worker (see `tracing.py`). This is the
other half: FastAPI, SQLAlchemy, redis-py, httpx and asyncpg each get their spans from an
off-the-shelf instrumentor, so a trace shows the HTTP request, the SQL, the Redis calls and the
provider call underneath the money spans without any of it being written here.

These functions do not run themselves at import: instrumenting a library is a process-global
patch, so it is triggered explicitly, and only from the two process entry points (`app.wiring`
for the api, `worker.__main__` for the worker). Those entry points do call it at their own
module load, which is correct: loading `app.wiring` is exactly what uvicorn does to serve, and
the one test that imports it (`test_wiring`) is verifying that wiring, so triggering the patch
there is expected. The instrumentors are idempotent, so a second import is a no-op.

The frozen `sqlalchemy<2.1` pin exists precisely because
`opentelemetry-instrumentation-sqlalchemy` declares that bound and raises `DependencyConflict`
at instrument() time, not at install time. The startup check here turns that latent runtime
failure into a loud, early one with the offending package named.
"""

from typing import TYPE_CHECKING

from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

from llm_meter.observability.logging import get_logger

if TYPE_CHECKING:
    from fastapi import FastAPI
    from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = ["instrument_api", "instrument_worker"]

_log = get_logger("llm_meter.instrument")


def instrument_api(app: FastAPI, engine: AsyncEngine) -> None:
    """Instrument everything the api process touches. Idempotent: the instrumentors no-op on a
    second call, so this is safe if the entry point is re-imported."""
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor().instrument_app(app)
    _instrument_shared(engine)
    HTTPXClientInstrumentor().instrument()
    _log.info("instrumented_api")


def instrument_worker(engine: AsyncEngine) -> None:
    """The worker talks to Postgres and Redis but serves no HTTP and calls no provider, so it
    instruments only those two. Fewer patches, fewer surprises."""
    _instrument_shared(engine)
    _log.info("instrumented_worker")


def _instrument_shared(engine: AsyncEngine) -> None:
    # SQLAlchemy is instrumented on the concrete sync engine underneath the async one, which is
    # what the instrumentor hooks. This is the call that raises DependencyConflict against a
    # sqlalchemy the instrumentor does not support (>=2.1), which is why the pin is load-bearing.
    SQLAlchemyInstrumentor().instrument(engine=engine.sync_engine)
    RedisInstrumentor().instrument()
    # AsyncPGInstrumentor ships no py.typed marker (the others do), so its constructor is
    # untyped to mypy --strict. The call is correct; the ignore is scoped to this one package.
    AsyncPGInstrumentor().instrument()  # type: ignore[no-untyped-call]

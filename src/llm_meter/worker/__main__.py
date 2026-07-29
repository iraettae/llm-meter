"""The worker process: `python -m llm_meter.worker`.

Three loops in one process, and one process rather than three because they are all cheap,
they all need the same two pools, and splitting them would mean three containers to keep
alive for what is a few hundred milliseconds of work a minute.

Failure isolation between them is the reason each loop swallows its own exceptions rather
than letting the task group cancel its siblings: a reconciler that cannot reach Redis must not
stop the drain, because the drain is what stops the drift from growing in the first place.

Shutdown is SIGTERM to graceful stop, which is what `docker compose down` and a Kubernetes
eviction both send. In flight work finishes; the claim lease covers whatever does not.
"""

import asyncio
import signal

from prometheus_client import CollectorRegistry
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from llm_meter.config import get_settings
from llm_meter.observability import Metrics, configure_logging, configure_tracing, get_logger
from llm_meter.observability.instrument import instrument_worker
from llm_meter.redisops import BudgetGate
from llm_meter.worker.outbox_worker import OutboxWorker
from llm_meter.worker.reconciler import Reconciler
from llm_meter.worker.retention import OutboxRetention

_log = get_logger("llm_meter.worker")


async def _amain() -> None:
    settings = get_settings()
    configure_logging(level=settings.log_level, json_output=settings.log_json)
    configure_tracing("llm-meter-worker")

    engine = create_async_engine(settings.database_url, pool_pre_ping=True)
    sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
    instrument_worker(engine)
    redis: Redis = Redis.from_url(settings.redis_url)
    # Its own registry: this process serves no /metrics endpoint yet, and reusing the global
    # one would silently collide with the API's collectors if the two ever shared an import.
    metrics = Metrics(CollectorRegistry())

    budget = BudgetGate(redis)
    worker = OutboxWorker(sessionmaker, budget, metrics=metrics)
    reconciler = Reconciler(sessionmaker, budget, metrics=metrics)
    retention = OutboxRetention(sessionmaker)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    _log.info("worker_started")
    tasks = [
        asyncio.create_task(worker.run(), name="drain"),
        asyncio.create_task(reconciler.run(), name="reconcile"),
        asyncio.create_task(retention.run(), name="retention"),
    ]
    await stop.wait()
    _log.info("worker_stopping")
    for task in tasks:
        task.cancel()
    # return_exceptions so one loop's shutdown error cannot leave the other two hanging and
    # the pools undisposed.
    await asyncio.gather(*tasks, return_exceptions=True)

    await redis.aclose()
    await engine.dispose()
    _log.info("worker_stopped")


def main() -> None:
    asyncio.run(_amain())


if __name__ == "__main__":
    main()

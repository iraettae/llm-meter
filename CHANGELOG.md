# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Repository skeleton: MIT license, `.gitignore`, `.dockerignore`, `WORKLOG.md`.
- `pyproject.toml` as the single config (ruff, mypy, pytest all live there), `uv.lock`
  with 70 resolved packages, `.env.example`.
- `docs/dependency-audit.md`: every claim carries the command that reproduces it.
- ADR 0001: the outbox is the queue. No broker.
- ADR 0002: readiness probe treats PostgreSQL as hard and Redis as soft.
- ADR 0003: budget enforcement degrades to PostgreSQL when Redis is unavailable.
- ADR 0004: money is `pico_usd` as `BIGINT`; cost is an exact product of two integers.
- ADR 0005: staying on the frozen `httpx`, with the migration trigger written down.

### Changed from the original plan

Three decisions overrule the plan this project was written against. Each is backed by a
reproducible command, not an opinion:

- **ARQ is out.** It is in maintenance-only mode and pins `redis-py < 6`, which makes it
  incompatible with this project's own `testcontainers[redis]`. Without exact pins the resolver
  does not fail: it silently downgrades `testcontainers`. The planned "ARQ vs Celery" ADR was a
  straw man anyway, since Celery has no native asyncio worker.
- **`micro_usd` is out, `pico_usd` is in.** One micro_usd buys 357 cached DeepSeek tokens, so
  per-row rounding made short cheap requests free.
- **Python 3.12 is out, 3.14 is in.** 3.12 no longer gets bugfixes. The whole stack was
  smoke-tested on 3.14.6.

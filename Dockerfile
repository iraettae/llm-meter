# syntax=docker/dockerfile:1

# Multi-stage: the builder resolves and installs the locked environment, the runtime image
# carries only the venv and the source. The uv binary is copied from its standalone image at
# the exact version that produced uv.lock, so the image and the laptop resolve identically;
# astral does not publish a combined uv+python3.14 tag at a pinned uv version, and copying the
# binary is their documented pattern anyway.
FROM python:3.14-slim-bookworm AS builder
COPY --from=ghcr.io/astral-sh/uv:0.11.23 /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Install dependencies first, without the project, so this layer caches across source edits.
# --frozen refuses to re-resolve: a stale lock is a build failure, not a silent drift.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-install-project --no-dev

COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev


FROM python:3.14-slim-bookworm AS runtime

# Non-root: the container has no business running as root, and the ledger's append-only guard
# is undercut if the app can do anything it likes. A dedicated unprivileged user.
RUN groupadd --system app && useradd --system --gid app --home /app app

WORKDIR /app
COPY --from=builder --chown=app:app /app /app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER app

# The entrypoint is the ASGI app assembled in wiring; uvicorn serves it. Overridden per
# service in compose (the worker uses a different command).
EXPOSE 8000
CMD ["uvicorn", "llm_meter.app.wiring:app", "--host", "0.0.0.0", "--port", "8000"]

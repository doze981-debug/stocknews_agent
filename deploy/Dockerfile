# syntax=docker/dockerfile:1
# Single image for all newsagent services (compose selects the module via `command`).

FROM python:3.12-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /uvx /bin/
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /app

# Dependency layer: only manifests, so it is cached until a dependency changes.
COPY pyproject.toml uv.lock ./
COPY libs/contracts/pyproject.toml libs/contracts/pyproject.toml
COPY libs/common/pyproject.toml libs/common/pyproject.toml
COPY libs/plugins/pyproject.toml libs/plugins/pyproject.toml
COPY providers/rss/pyproject.toml providers/rss/pyproject.toml
COPY providers/gdelt/pyproject.toml providers/gdelt/pyproject.toml
COPY providers/finnhub/pyproject.toml providers/finnhub/pyproject.toml
COPY services/scheduler/pyproject.toml services/scheduler/pyproject.toml
COPY services/ingestor/pyproject.toml services/ingestor/pyproject.toml
COPY services/enricher/pyproject.toml services/enricher/pyproject.toml
COPY services/store/pyproject.toml services/store/pyproject.toml
COPY services/api/pyproject.toml services/api/pyproject.toml
COPY services/sink_alert/pyproject.toml services/sink_alert/pyproject.toml
COPY services/sink_digest/pyproject.toml services/sink_digest/pyproject.toml
RUN uv sync --frozen --no-dev --all-packages --no-install-workspace

# Source layer: install the workspace members (non-editable, so /app/src is not needed at runtime).
COPY libs libs
COPY providers providers
COPY services services
RUN uv sync --frozen --no-dev --all-packages --no-editable


FROM python:3.12-slim AS runtime
RUN useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --chown=app:app config config
COPY --chown=app:app migrations migrations
COPY --chown=app:app alembic.ini alembic.ini
# Writable mount point for the `digests` volume (a fresh named volume inherits this ownership).
RUN mkdir -p /data/digests && chown app:app /data/digests
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1
USER app
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD ["python", "-m", "newsagent.common.healthcheck"]
# No CMD: compose sets `command: python -m newsagent.<service>`.

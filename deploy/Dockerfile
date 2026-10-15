# syntax=docker/dockerfile:1
# Single image for all newsagent services (compose selects the module via `command`).

FROM python:3.12-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /uvx /bin/
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /app

# Dependency layer: only manifests, so it is cached until a dependency changes.
# One line per [tool.uv.workspace] member of the root pyproject (tests/deploy checks the list).
COPY pyproject.toml uv.lock ./
COPY libs/common/pyproject.toml libs/common/pyproject.toml
COPY libs/contracts/pyproject.toml libs/contracts/pyproject.toml
COPY libs/plugins/pyproject.toml libs/plugins/pyproject.toml
COPY providers/edgar/pyproject.toml providers/edgar/pyproject.toml
COPY providers/eurlex/pyproject.toml providers/eurlex/pyproject.toml
COPY providers/finnhub/pyproject.toml providers/finnhub/pyproject.toml
COPY providers/gdelt/pyproject.toml providers/gdelt/pyproject.toml
COPY providers/rss/pyproject.toml providers/rss/pyproject.toml
COPY providers/scholar/pyproject.toml providers/scholar/pyproject.toml
COPY providers/scrape/pyproject.toml providers/scrape/pyproject.toml
COPY providers/sitemap/pyproject.toml providers/sitemap/pyproject.toml
COPY services/admin/pyproject.toml services/admin/pyproject.toml
COPY services/api/pyproject.toml services/api/pyproject.toml
COPY services/enricher/pyproject.toml services/enricher/pyproject.toml
COPY services/ingestor/pyproject.toml services/ingestor/pyproject.toml
COPY services/profiler/pyproject.toml services/profiler/pyproject.toml
COPY services/reporter/pyproject.toml services/reporter/pyproject.toml
COPY services/scheduler/pyproject.toml services/scheduler/pyproject.toml
COPY services/sink_alert/pyproject.toml services/sink_alert/pyproject.toml
COPY services/store/pyproject.toml services/store/pyproject.toml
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
# config: prompts (enrich/profile/report), sources_seed.yaml (admin seed-sources), topics.yaml
# (provider limits, phase-1 import). Compose also mounts ../config over it read-only.
COPY --chown=app:app config config
COPY --chown=app:app migrations migrations
COPY --chown=app:app alembic.ini alembic.ini
# Catalog maintenance: `python scripts/verify_sources.py` re-checks the seed sources.
COPY --chown=app:app scripts/verify_sources.py scripts/verify_sources.py
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1
USER app
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD ["python", "-m", "newsagent.common.healthcheck"]
# No CMD: compose sets `command: python -m newsagent.<service>`.

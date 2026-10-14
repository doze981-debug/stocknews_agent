"""Root fixtures for integration tests (real Redis and Postgres)."""

import os
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
import structlog


@pytest.fixture(autouse=True)
def _reset_structlog():
    """Keep structlog configuration and bound context from leaking between tests."""
    yield
    structlog.reset_defaults()
    structlog.contextvars.clear_contextvars()


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    url = os.environ.get("TEST_REDIS_URL")
    if url:
        yield url
        return
    from testcontainers.redis import RedisContainer

    with RedisContainer("redis:7-alpine") as container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest_asyncio.fixture
async def redis(redis_url: str) -> AsyncIterator["Redis"]:  # noqa: F821
    from redis.asyncio import Redis

    client = Redis.from_url(redis_url, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture
async def bus(redis):
    from newsagent.contracts.bus import RedisStreamsBus

    return RedisStreamsBus(redis)


@pytest.fixture(scope="session")
def pg_url() -> Iterator[str]:
    """Async Postgres URL with the schema migrated to head (once per session)."""
    url = os.environ.get("TEST_DATABASE_URL")
    container = None
    if not url:
        from testcontainers.postgres import PostgresContainer

        container = PostgresContainer("postgres:16-alpine", driver="asyncpg")
        container.start()
        url = container.get_connection_url()
    previous = os.environ.get("DATABASE_URL")
    try:
        os.environ["DATABASE_URL"] = url
        _alembic("upgrade", "head")
        yield url
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous
        if container is not None:
            container.stop()


def _alembic(action: str, revision: str) -> None:
    from pathlib import Path

    from alembic import command
    from alembic.config import Config

    cfg = Config(str(Path(__file__).parent / "alembic.ini"))
    cfg.set_main_option("script_location", str(Path(__file__).parent / "migrations"))
    getattr(command, action)(cfg, revision)


@pytest_asyncio.fixture
async def engine(pg_url: str):
    from newsagent.common.db.engine import create_engine

    eng = create_engine(pg_url)
    try:
        yield eng
    finally:
        await eng.dispose()


@pytest_asyncio.fixture
async def conn(engine) -> AsyncIterator["AsyncConnection"]:  # noqa: F821
    """Connection on emptied tables, inside a transaction rolled back at teardown."""
    from sqlalchemy import text

    async with engine.connect() as c:
        await c.execute(
            text(
                "TRUNCATE articles, article_topics, clusters, enrichments, sink_deliveries, "
                "users, api_keys, user_channels, topics, topic_profiles, sources, "
                "topic_sources, source_fetches, topic_runs, reports, report_items, feedback"
            )
        )
        await c.commit()
        try:
            yield c
        finally:
            await c.rollback()

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine


def create_engine(url: str) -> AsyncEngine:
    """Async engine (asyncpg driver). `url` must be postgresql+asyncpg://..."""
    return create_async_engine(url, pool_pre_ping=True)

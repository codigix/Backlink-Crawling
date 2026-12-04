from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings


def make_engine(settings: Settings, **kw) -> AsyncEngine:
    kw.setdefault("pool_size", settings.db_pool_size)
    kw.setdefault("max_overflow", settings.db_max_overflow)
    return create_async_engine(settings.database_url, pool_pre_ping=True, **kw)


def make_api_engine(settings: Settings) -> AsyncEngine:
    """HTTP engine: its own bounded pool, optionally its own role (API_DATABASE_URL) so workers can never take its connections."""
    return create_async_engine(
        settings.api_database_url or settings.database_url, pool_pre_ping=True, pool_size=settings.api_db_pool_size,
        max_overflow=settings.api_db_max_overflow, pool_timeout=settings.api_db_pool_timeout,
        connect_args={"server_settings": {"statement_timeout": str(settings.api_statement_timeout_ms), "application_name": "bf_api"}})


def make_worker_engine(settings: Settings) -> AsyncEngine:
    """Background engine: small bounded pool, own role (WORKER_DATABASE_URL). No statement_timeout: ingestion writes may be long."""
    return create_async_engine(
        settings.worker_database_url or settings.database_url, pool_pre_ping=True, pool_size=settings.worker_db_pool_size,
        max_overflow=settings.worker_db_max_overflow, pool_timeout=settings.worker_db_pool_timeout,
        connect_args={"server_settings": {"application_name": "bf_worker"}})


def make_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def session_scope(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    async with factory() as session:
        yield session

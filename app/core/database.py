from collections.abc import AsyncIterator

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings


def _is_local_test_db(url_str: str) -> bool:
    """True only for explicitly local scratch test databases (name contains 'test')."""
    u = make_url(url_str)
    return (u.host in ("localhost", "127.0.0.1", "::1", None)) and ("test" in (u.database or "").lower())


def resolve_role_database_url(settings: Settings, explicit_url: str | None, *, env_var: str, role_label: str) -> str:
    """Return the role-specific DB URL, refusing silent fallback to BF_DATABASE_URL/postgres outside local test DBs."""
    bf_url = settings.database_url
    url_val = (explicit_url or "").strip()
    if not url_val:
        if settings.bf_strict_roles or not _is_local_test_db(bf_url):
            db_name = make_url(bf_url).database
            raise RuntimeError(
                f"{env_var} is required for {role_label} and must not silently fall back to BF_DATABASE_URL "
                f"(target database {db_name!r}). Configure {env_var} with the dedicated PostgreSQL role."
            )
        return bf_url
    parsed = make_url(url_val)
    if (settings.bf_strict_roles or not _is_local_test_db(url_val)) and (parsed.username or "").lower() == "postgres":
        raise RuntimeError(
            f"{env_var} must not connect as superuser 'postgres'; configure the dedicated {role_label} role."
        )
    if (settings.bf_strict_roles or not _is_local_test_db(url_val)) and parsed.username == make_url(bf_url).username:
        raise RuntimeError(f"{env_var} must not use the migration role from BF_DATABASE_URL; configure the dedicated {role_label} role.")
    return url_val


def make_engine(settings: Settings, **kw) -> AsyncEngine:
    kw.setdefault("pool_size", settings.db_pool_size)
    kw.setdefault("max_overflow", settings.db_max_overflow)
    return create_async_engine(settings.database_url, pool_pre_ping=True, **kw)


def make_api_engine(settings: Settings) -> AsyncEngine:
    """HTTP engine: its own bounded pool and role (API_DATABASE_URL) so workers can never take its connections."""
    url = resolve_role_database_url(settings, settings.api_database_url, env_var="API_DATABASE_URL", role_label="FastAPI (bf_api)")
    return create_async_engine(
        url, pool_pre_ping=True, pool_size=settings.api_db_pool_size,
        max_overflow=settings.api_db_max_overflow, pool_timeout=settings.api_db_pool_timeout,
        connect_args={"server_settings": {"statement_timeout": str(settings.api_statement_timeout_ms), "application_name": "bf_api"}})


def make_worker_engine(settings: Settings) -> AsyncEngine:
    """Background engine: small bounded pool, own role (WORKER_DATABASE_URL). No statement_timeout: ingestion writes may be long."""
    url = resolve_role_database_url(settings, settings.worker_database_url, env_var="WORKER_DATABASE_URL", role_label="worker (bf_worker)")
    return create_async_engine(
        url, pool_pre_ping=True, pool_size=settings.worker_db_pool_size,
        max_overflow=settings.worker_db_max_overflow, pool_timeout=settings.worker_db_pool_timeout,
        connect_args={"server_settings": {"application_name": "bf_worker"}})


def make_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def session_scope(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    async with factory() as session:
        yield session

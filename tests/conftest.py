import asyncio
import os
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import Settings
from app.integrations.base import NormalizedBacklink, ProviderDomain, ProviderResult
from app.main import create_app
from app.models import Base

TEST_URL = os.environ.get("BF_TEST_DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/backlink_finder_test")
_u = make_url(TEST_URL)
# Safety: tests TRUNCATE tables. Never run them against anything but a local scratch DB.
assert _u.host in ("localhost", "127.0.0.1") and _u.port in (None, 5432) and "test" in _u.database, TEST_URL


def link(src="https://blog.example.org/post", dst="https://codigix.co/", anchor="Codigix", rel=None, **kw):
    return NormalizedBacklink(source_url=src, destination_url=dst, anchor_text=anchor, rel=rel, **kw)


class FakeProvider:
    """Scripted provider; each collect() pops the next scripted result (the last one repeats)."""

    def __init__(self, name="fake", script=None, refresh_days=None, delay=0.0):
        self.name, self.refresh_days, self.delay = name, refresh_days, delay
        self.script = list(script or [])
        self.calls = 0

    async def collect(self, domain, max_records):
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        item = self.script[min(self.calls - 1, len(self.script) - 1)] if self.script else ProviderResult()
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, list):
            item = ProviderResult(backlinks=item, received=len(item))
        return item


def settings(**kw) -> Settings:
    kw.setdefault("CRAWLEE_HOST_MIN_INTERVAL", 0)  # tests: no politeness sleeps unless a test asks for them
    kw.setdefault("HISTORY_ENABLED", False)  # no live Wayback calls from tests; tests/test_first_seen.py enables it with a fake client
    kw.setdefault("SCHEDULER_ENABLED", False)  # legacy tests drive the queue directly; tests/test_scheduler.py turns it on
    return Settings(_env_file=None, BF_DATABASE_URL=TEST_URL, http_backoff_base_seconds=0, http_max_attempts=3, **kw)


@pytest.fixture
async def sf():
    engine = create_async_engine(TEST_URL, poolclass=NullPool)
    async with engine.begin() as c:
        await c.execute(text("DROP SCHEMA public CASCADE"))  # rebuild so schema changes are always picked up
        await c.execute(text("CREATE SCHEMA public"))
        await c.run_sync(Base.metadata.create_all)
        # monitoring functions are installed by a superuser script in real databases (not by Alembic): install the real thing here too
        raw = await c.get_raw_connection()
        await raw.driver_connection.execute(open("scripts/db_monitoring.sql", encoding="utf-8").read())
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


@pytest.fixture
def make_client(sf):
    clients = []

    def _make(providers, **kw):
        c = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(settings(**kw), providers, sf)),
                              base_url="http://test")
        clients.append(c)
        return c

    yield _make


async def age_business(sf, domain="codigix.co", days=30):
    """Make the business due for refresh without waiting 18 days."""
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE businesses SET next_refresh_at = :t WHERE normalized_domain = :d"),
                        {"t": datetime.now(UTC) - timedelta(days=days - 18 + 1), "d": domain})


async def scalar(sf, sql, **p):
    async with sf() as s:
        return (await s.execute(text(sql), p)).scalar_one()


@pytest.fixture(autouse=True)
def _no_domain_queries(monkeypatch):
    """Most tests script exact query sequences; domain-seed queries are covered by test_domain_queries_run_first."""
    from app.services import query_service
    monkeypatch.setattr(query_service, "domain_queries", lambda *a, **k: [])


@pytest.fixture(autouse=True)
def _fresh_target_cache():
    """The target-domain cache is per process; every test rebuilds the schema, so it must not survive a test."""
    from app.services import target_domain_resolver
    target_domain_resolver.invalidate()
    yield
    target_domain_resolver.invalidate()

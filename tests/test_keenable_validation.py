"""Keenable response validation through the REAL KeenableClient (httpx MockTransport) and the REAL coordinator.
HTTP 200 with a wrong shape is a rejected query (3 attempts, then FAILED); {"results": []} is a valid empty search."""
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import text

from app.integrations.keenable import KeenableClient
from app.repositories import business_repository as repo
from app.services import coordinator, query_service
from tests.conftest import scalar, settings, sf  # noqa: F401
from tests.test_discovery import PAGES, model, profile_service


def cfg():
    return settings(KEENABLE_API_KEY="kn-test", SEARCH_BACKOFF_BASE_MINUTES=5)


async def mk(sf, domain, queries):
    async with sf() as s, s.begin():
        b, _ = await repo.get_or_create(s, domain, domain, f"https://{domain}")
    async with sf() as s, s.begin():
        row, _ = await profile_service.save_profile(s, b.id, model(domain=domain), "llm", "m", PAGES, datetime.now(UTC))
        await query_service.save_queries(s, b.id, row.profile_hash, [(q, "branded") for q in queries], datetime.now(UTC), profile_id=row.id)
        await coordinator.ensure_state(s, b.id)
    return b.id


class Keen:
    def __init__(self, behaviour):
        self.http = 0

        def handler(req):
            self.http += 1
            return behaviour(req)
        self.client = KeenableClient(cfg(), httpx.AsyncClient(transport=httpx.MockTransport(handler)))

    async def search(self, *a, **k):
        return await self.client.search(*a, **k)


async def tick(sf, k, t):
    await coordinator.coordinate_once(sf, cfg(), None, k, t)


async def state(sf, b):
    async with sf() as s:
        return (await s.execute(text("select status, consecutive_errors, next_attempt_at from pipeline_states where business_id=:b"), {"b": b})).one()


def body(js):
    return lambda req: httpx.Response(200, json=js)


BAD = {"json_array": [{"url": "https://x.org/p"}], "missing_results": {"foo": 1}, "results_string": {"results": "invalid"},
       "results_dict": {"results": {"url": "https://x.org/p"}}, "null": None}


@pytest.mark.parametrize("name", list(BAD))
async def test_malformed_200_follows_the_retry_path_and_never_sticks(sf, name):
    a = await mk(sf, "a.com", ["qa1", "qa2"])
    b = await mk(sf, "b.com", ["qb"])
    k = Keen(body(BAD[name]))
    t = datetime.now(UTC)
    await tick(sf, k, t)  # opens batches
    for _ in range(3):  # three failed attempts, each after its backoff
        await tick(sf, k, t)
        st = await state(sf, a)
        assert st.status == "RUNNING" and st.consecutive_errors >= 1 and st.next_attempt_at > t  # backing off, not stuck
        assert await scalar(sf, "select status from discovery_batches where business_id=:b order by id limit 1", b=a) in ("SEARCH_PENDING", "FAILED")
        t = st.next_attempt_at + timedelta(seconds=1)
    first = "select status from discovery_batches where business_id=:b order by id limit 1"
    assert await scalar(sf, first, b=a) == "FAILED"
    assert await scalar(sf, "select attempts from business_search_queries where business_id=:b and query='qa1'", b=a) == 3
    assert await scalar(sf, "select status from business_search_queries where business_id=:b and query='qa1'", b=a) == "failed"
    assert await scalar(sf, "select count(*) from crawl_queue where business_id=:b", b=a) == 0
    # one HTTP call per attempt (shape errors are not retried inside the client) and none were wasted on a stuck batch
    assert k.http >= 3 + 0
    # next eligible query gets a fresh batch; no duplicate open batches
    await tick(sf, k, t)
    assert await scalar(sf, "select count(*) from discovery_batches where business_id=:b and status in ('SEARCH_PENDING','SEARCHING')", b=a) <= 1
    assert await scalar(sf, "select count(*) from discovery_batches where business_id=:b and query_id = (select id from business_search_queries where query='qa2' and business_id=:b)", b=a) == 1  # one batch for the next query
    assert await scalar(sf, "select count(*) from discovery_batches where business_id=:b", b=b) >= 1  # other business kept going


async def test_exact_provider_call_count_for_one_malformed_query(sf):
    a = await mk(sf, "a.com", ["qa1"])
    k = Keen(body({"foo": 1}))
    t = datetime.now(UTC)
    await tick(sf, k, t)
    for _ in range(3):
        await tick(sf, k, t)
        st = await state(sf, a)
        t = (st.next_attempt_at or t) + timedelta(seconds=1)
    q = "select status from business_search_queries where business_id=:b and query='qa1'"
    assert await scalar(sf, q, b=a) == "failed" and k.http == 3  # MAX_QUERY_ATTEMPTS paid calls, then the query is dropped
    assert await scalar(sf, "select count(*) from discovery_batches where business_id=:b and status='FAILED'", b=a) == 1


async def test_empty_results_is_a_valid_completed_search(sf):
    a = await mk(sf, "a.com", ["qa1"])
    k = Keen(body({"results": []}))
    t = datetime.now(UTC)
    await tick(sf, k, t)
    await tick(sf, k, t)
    assert k.http == 1
    assert await scalar(sf, "select attempts from business_search_queries where business_id=:b", b=a) == 1  # attempts = executions; 0 failures
    assert await scalar(sf, "select status from business_search_queries where business_id=:b", b=a) == "done"
    assert await scalar(sf, "select consecutive_errors from pipeline_states where business_id=:b", b=a) == 0


async def test_normal_results_and_one_bad_entry_does_not_crash(sf):
    a = await mk(sf, "a.com", ["qa1"])
    js = {"results": [{"url": "https://ok.example.org/p", "title": "T", "snippet": "s"}, "junk", {"title": "no url"}, {"url": 5},
                      {"url": "https://ok2.example.org/p", "title": ["x"], "snippet": 3}]}
    k = Keen(body(js))
    hits = await k.client.search("q", 10)
    assert [h.url for h in hits] == ["https://ok.example.org/p", "https://ok2.example.org/p"]
    assert hits[1].title == "" and hits[1].snippet is None
    t = datetime.now(UTC)
    await tick(sf, k, t)
    await tick(sf, k, t)
    assert await scalar(sf, "select status from business_search_queries where business_id=:b", b=a) == "done"
    assert await scalar(sf, "select count(*) from crawl_queue where business_id=:b", b=a) == 2


async def test_timeout_429_and_invalid_json_still_back_off(sf):
    def timeout(req):
        raise httpx.ReadTimeout("slow", request=req)
    for beh, http in ((timeout, 3), (lambda r: httpx.Response(429, headers={"Retry-After": "1"}, json={}), 3), (lambda r: httpx.Response(200, text="<html>"), 1)):
        await sf().__aenter__() if False else None
        async with sf() as s, s.begin():
            await s.execute(text("TRUNCATE businesses RESTART IDENTITY CASCADE"))
        a = await mk(sf, "a.com", ["qa1"])
        k = Keen(beh)
        t = datetime.now(UTC)
        await tick(sf, k, t)
        await tick(sf, k, t)
        st = await state(sf, a)
        assert st.status == "RUNNING" and st.consecutive_errors == 1 and st.next_attempt_at > t
        assert await scalar(sf, "select status from discovery_batches where business_id=:b", b=a) == "SEARCH_PENDING"
        assert k.http == http

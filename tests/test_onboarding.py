import asyncio

import httpx

from app.integrations.apibacklinks import APIBacklinksProvider
from app.integrations.base import ProviderDomain, ProviderResult, ProviderTimeout
from app.integrations.openpagescore import OpenPageScoreProvider
from app.services import onboarding_service
from tests.conftest import FakeProvider, age_business, link, scalar, settings

URL = "https://codigix.co"
A = lambda i: link(src=f"https://site{i}.example.org/p", anchor=f"a{i}")  # noqa: E731


async def onboard(sf, providers, url=URL):
    return await onboarding_service.onboard(sf, settings(), providers, url)


async def test_first_time_onboarding(sf):
    p = FakeProvider(script=[[A(1), A(2), A(3)]])
    r = await onboard(sf, [p])
    assert (r.status, r.served_from, p.calls) == ("onboarded", "providers", 1)
    assert (r.backlink_count, r.sync.records_inserted, r.sync.records_existing) == (3, 3, 0)
    assert r.business.last_successful_sync_at and r.business.next_refresh_at
    assert await scalar(sf, "select count(*) from sync_history where sync_type='initial' and status='success'") == 1
    assert await scalar(sf, "select count(*) from backlink_observations") == 3


async def test_existing_business_fresh_makes_no_provider_calls(sf):
    p = FakeProvider(script=[[A(1)]])
    await onboard(sf, [p])
    for variant in (URL, "http://www.codigix.co/", "codigix.co"):
        r = await onboard(sf, [p], variant)
        assert (r.status, r.served_from, r.backlink_count) == ("already_exists", "database", 1)
    assert p.calls == 1
    assert await scalar(sf, "select count(*) from businesses") == 1


async def test_refresh_when_due_inserts_only_new_and_keeps_old(sf):
    p = FakeProvider(script=[[A(1), A(2)], [A(2), A(3)]])  # A(1) missing from the second response
    await onboard(sf, [p])
    await age_business(sf)
    r = await onboard(sf, [p])
    assert (r.status, p.calls, r.sync.sync_type) == ("refreshed", 2, "refresh")
    assert (r.sync.records_received, r.sync.records_inserted, r.sync.records_existing) == (2, 1, 1)
    assert r.backlink_count == 3  # A(1) retained although absent from the refresh
    assert await scalar(sf, "select count(*) from backlink_records") == 3
    assert await scalar(sf, "select count(*) from backlink_observations") == 4  # 2 + 2 observations
    assert await scalar(sf, "select count(*) from sync_history") == 2


async def test_duplicates_within_one_provider_response(sf):
    dups = [link(src="https://x.example.org/p"), link(src="http://www.x.example.org/p/?utm_source=a#frag"),
            link(src="https://x.example.org/p", anchor=None)]
    r = await onboard(sf, [FakeProvider(script=[dups])])
    assert r.backlink_count == 1 and r.sync.records_inserted == 1
    assert await scalar(sf, "select metadata->>'duplicates_in_response' from sync_history") == "2"


async def test_same_link_from_two_providers_is_one_record_two_sources(sf):
    a, b = FakeProvider("prov_a", [[A(1)]]), FakeProvider("prov_b", [[A(1), A(2)]])
    r = await onboard(sf, [a, b])
    assert r.backlink_count == 2
    assert await scalar(sf, "select count(*) from backlink_records") == 2
    assert await scalar(sf, "select count(*) from backlink_sources") == 3
    assert await scalar(sf, "select count(distinct provider) from backlink_sources") == 2
    assert sum(p.records_inserted for p in r.sync.providers) == 2  # second provider found 1 already stored


async def test_self_links_are_not_backlinks(sf):
    r = await onboard(sf, [FakeProvider(script=[[link(src="https://www.codigix.co/about"), A(1)]])])
    assert r.backlink_count == 1


async def test_partial_provider_failure_keeps_successful_results(sf):
    ok = FakeProvider("ok", [[A(1), A(2)]])
    bad = FakeProvider("bad", [ProviderTimeout("bad: request timed out")])
    r = await onboard(sf, [ok, bad])
    assert r.status == "partial" and r.sync.failed_providers == 1 and r.backlink_count == 2
    assert {p.provider: p.status for p in r.sync.providers} == {"ok": "success", "bad": "failed"}
    assert r.business.last_successful_sync_at is not None
    assert await scalar(sf, "select error_code from sync_history where provider='bad'") == "timeout"
    # retry is scheduled soon (hours), not after the full 18 days
    again = await onboard(sf, [ok, bad])
    assert again.status == "retry_scheduled" and ok.calls == 1


async def test_total_failure_is_not_reported_as_success(sf):
    r = await onboard(sf, [FakeProvider(script=[ProviderTimeout("x")])])
    assert r.status == "failed" and r.business.last_successful_sync_at is None and r.business.status == "sync_failed"
    # cooldown prevents hammering the provider on every request
    p2 = FakeProvider(script=[[A(1)]])
    assert (await onboard(sf, [p2])).status == "retry_scheduled" and p2.calls == 0


async def test_concurrent_onboarding_runs_single_sync(sf):
    p = FakeProvider(script=[[A(1), A(2)]], delay=0.3)
    results = await asyncio.gather(*(onboard(sf, [p]) for _ in range(5)))
    assert sorted(r.status for r in results) == ["in_progress"] * 4 + ["onboarded"]
    assert p.calls == 1
    assert await scalar(sf, "select count(*) from businesses") == 1
    assert await scalar(sf, "select count(*) from sync_history") == 1


async def test_stale_lock_is_reclaimed(sf):
    await onboard(sf, [FakeProvider(script=[ProviderTimeout("x")])])
    async with sf() as s, s.begin():
        from sqlalchemy import text
        await s.execute(text("UPDATE businesses SET status='syncing', sync_started_at=now()-interval '1 hour', next_refresh_at=NULL"))
    p = FakeProvider(script=[[A(1)]])
    assert (await onboard(sf, [p])).status == "onboarded" and p.calls == 1


async def test_db_failure_rolls_back_whole_provider_result(sf, monkeypatch):
    from app.repositories import backlink_repository as repo

    async def boom(*a, **k):
        raise RuntimeError("db down")

    monkeypatch.setattr(repo, "refresh_aggregates", boom)
    r = await onboard(sf, [FakeProvider(script=[[A(1), A(2)]])])
    assert r.status == "failed"
    assert await scalar(sf, "select count(*) from backlink_records") == 0  # nothing half-written
    assert await scalar(sf, "select error_code from sync_history") == "unexpected_error"


# --- provider-level behaviour with mocked HTTP (no credits spent) ---

def mock_client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_apibacklinks_auth_failure_is_not_retried(sf):
    hits = []

    def handler(req):
        hits.append(req)
        return httpx.Response(401, json={"ok": False, "error": "invalid api key", "code": "invalid_api_key"})

    s = settings(API_BACKLINKS_KEY="secret-key-123")
    r = await onboarding_service.onboard(sf, s, [APIBacklinksProvider(s, mock_client(handler))], URL)
    assert r.status == "failed" and len(hits) == 1
    assert r.sync.providers[0].error_code == "auth_failed"
    assert "secret-key-123" not in r.model_dump_json()


async def test_apibacklinks_insufficient_balance_is_not_retried(sf):
    hits = []

    def handler(req):
        hits.append(req)
        return httpx.Response(402, json={"ok": False, "error": "insufficient balance"})

    s = settings(API_BACKLINKS_KEY="k")
    r = await onboarding_service.onboard(sf, s, [APIBacklinksProvider(s, mock_client(handler))], URL)
    assert r.sync.providers[0].error_code == "insufficient_balance" and len(hits) == 1


async def test_api_key_failover_to_next_key_on_no_balance(sf, monkeypatch):
    monkeypatch.setenv("API_BACKLINKS_KEY1", "key-one")
    monkeypatch.setenv("API_BACKLINKS_KEY2", "key-two")
    used = []

    def handler(req):
        k = req.headers["X-API-Key"]
        used.append(k)
        if k == "key-one":
            return httpx.Response(402, json={"ok": False, "error": "no balance", "code": "insufficient_balance"})
        if req.url.path.endswith("/refdomains"):
            return httpx.Response(200, json={"ok": True, "rows": []})
        return httpx.Response(200, json={"ok": True, "rows": [{"src_url": "https://a.example.org/p", "dst_url": "https://codigix.co/"}], "total": 1})

    s = settings()
    assert [k.get_secret_value() for k in s.apibacklinks_keys()] == ["key-one", "key-two"]
    r = await onboarding_service.onboard(sf, s, [APIBacklinksProvider(s, mock_client(handler))], URL)
    assert r.status == "onboarded" and r.backlink_count == 1
    assert used == ["key-one", "key-two", "key-two"]  # key-one parked after its first 402
    assert await scalar(sf, "select (metadata->>'key_slot')::int from sync_history") == 2


async def test_all_keys_exhausted_reports_insufficient_balance(sf, monkeypatch):
    monkeypatch.setenv("API_BACKLINKS_KEY1", "k1")
    monkeypatch.setenv("API_BACKLINKS_KEY2", "k2")
    hits = []

    def handler(req):
        hits.append(req.headers["X-API-Key"])
        return httpx.Response(402, json={"ok": False, "error": "no balance"})

    s = settings()
    r = await onboarding_service.onboard(sf, s, [APIBacklinksProvider(s, mock_client(handler))], URL)
    assert r.status == "failed" and r.sync.providers[0].error_code == "insufficient_balance"
    assert hits == ["k1", "k2"]  # each key tried once, no retry loops


async def test_openpagescore_timeout_retries_then_fails(sf):
    hits = []

    def handler(req):
        hits.append(req)
        raise httpx.ReadTimeout("slow", request=req)

    s = settings()
    r = await onboarding_service.onboard(sf, s, [OpenPageScoreProvider(s, mock_client(handler))], URL)
    assert r.status == "failed" and r.sync.providers[0].error_code == "timeout"
    assert len(hits) == s.http_max_attempts  # bounded retries with backoff


async def test_apibacklinks_paginates_and_stops_at_limit(sf):
    pages = []

    def handler(req):
        q = dict(req.url.params)
        if req.url.path.endswith("/refdomains"):
            return httpx.Response(200, json={"ok": True, "rows": [{"domain": "site1.example.org", "dr": 40, "links": 7, "dofollow": 5}]})
        pages.append(int(q["page"]))
        rows = [{"src_url": f"https://s{q['page']}-{i}.example.org/p", "target_url": "https://codigix.co/", "anchor": "x",
                 "rel": "nofollow" if i == 0 else "", "first_seen": "2026-01-02"} for i in range(10)]
        return httpx.Response(200, json={"ok": True, "rows": rows, "total": 1000, "_balance": {"usd": 9.9}})

    s = settings(API_BACKLINKS_KEY="k", MAX_RECORDS_PER_PROVIDER=25, page_size=10)
    r = await onboarding_service.onboard(sf, s, [APIBacklinksProvider(s, mock_client(handler))], URL)
    assert r.status == "onboarded" and pages == [1, 2, 3] and r.backlink_count == 25
    assert await scalar(sf, "select count(*) from backlink_records where is_nofollow") == 3
    assert await scalar(sf, "select domain_rating from referring_domains where referring_domain='example.org'") == 40  # stored as registered domain

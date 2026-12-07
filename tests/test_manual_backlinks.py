"""POST /backlinks/manual: only backlink_url is required; stored in backlink_records as unverified, provider 'manual'."""
import asyncio

import pytest
from sqlalchemy import text

from tests.conftest import FakeProvider, scalar
from tests.test_competitors import FakeProvider as CompProvider
from tests.test_competitors import build_gaps, comp_c, mk_business, row, run_sync

URL = "/backlinks/manual"
ART = "https://example.com/articles/ai-development"


@pytest.fixture
async def env(sf, make_client):
    c = make_client([FakeProvider()])
    bid = await mk_business(sf)
    return sf, c, bid


async def post(c, *items):
    r = await c.post(URL, json={"backlinks": list(items)})
    assert r.status_code == 200, r.text
    return r.json()


async def rec(sf, sql="select * from backlink_records"):
    async with sf() as s:
        return [dict(r._mapping) for r in (await s.execute(text(sql)))]


# ---------- request validation ----------

async def test_only_backlink_url_is_accepted_and_kept_as_unresolved_candidate(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": ART})
    assert j["success"] and j["summary"] == {"submitted": 1, "inserted": 0, "duplicates": 0, "unresolved": 1, "invalid": 0}
    assert j["results"][0] | {"reason": None} == {"backlink_url": ART, "status": "unresolved", "verification_status": "unverified",
                                                  "business": None, "reason": None, "warnings": []}
    assert j["results"][0]["reason"] == "no_business_context"
    assert await scalar(sf, "select count(*) from backlink_records") == 0  # not a confirmed backlink
    cand = (await rec(sf, "select * from manual_backlink_candidates"))[0]
    assert cand["business_id"] is None and cand["target_url"] is None and cand["provider"] == "manual"


async def test_domain_only_resolves_business_but_never_invents_a_target(env):
    sf, c, bid = env
    j = await post(c, {"backlink_url": ART, "domain": "https://www.Codigix.co/"})
    assert j["results"][0]["status"] == "unresolved" and j["results"][0]["reason"] == "target_url_missing"
    assert j["results"][0]["business"] == "codigix.co"
    cand = (await rec(sf, "select * from manual_backlink_candidates"))[0]
    assert cand["business_id"] == bid and cand["target_url"] is None
    assert await scalar(sf, "select count(*) from backlink_records") == 0


async def test_target_url_only_resolves_business_and_inserts(env):
    sf, c, bid = env
    j = await post(c, {"backlink_url": ART, "target_url": "https://www.codigix.co/services"})
    assert j["summary"]["inserted"] == 1 and j["results"][0]["business"] == "codigix.co"
    r = (await rec(sf))[0]
    assert r["business_id"] == bid and r["destination_url"] == "https://www.codigix.co/services" and r["destination_domain"] == "codigix.co"
    assert r["anchor_text"] is None and r["placement"] is None and r["is_dofollow"] is None and r["published_at"] is None


async def test_all_fields(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": ART, "domain": "codigix.co", "target_url": "https://codigix.co", "anchor_text": "  AI   development services ",
                       "link_type": "NoFollow", "placement": "Contextual", "publication_date": "2026-11-20"})
    assert j["summary"]["inserted"] == 1
    r = (await rec(sf))[0]
    assert r["anchor_text"] == "AI development services" and r["normalized_anchor_text"] == "ai development services"
    assert (r["is_nofollow"], r["is_dofollow"], r["rel_attributes"], r["placement"]) == (True, False, "nofollow", "CONTENT")
    assert r["published_at"].date().isoformat() == "2026-11-20" and r["published_date_source"] == "manual"
    assert r["link_type"] == "href"  # same identity vocabulary as providers


@pytest.mark.parametrize("body", [{}, {"domain": "codigix.co"}])
async def test_missing_backlink_url_is_422(env, body):
    _, c, _ = env
    assert (await c.post(URL, json={"backlinks": [body]})).status_code == 422
    assert (await c.post(URL, json={"backlinks": []})).status_code == 422


@pytest.mark.parametrize("item,why", [
    ({"backlink_url": ""}, "empty"), ({"backlink_url": "   "}, "empty"),
    ({"backlink_url": "not a url"}, "not valid"), ({"backlink_url": "mailto:a@b.com"}, "not valid"),
    ({"backlink_url": "ftp://example.com/x"}, "http"), ({"backlink_url": "javascript:alert(1)"}, "not valid"),
    ({"backlink_url": "https://"}, "not valid"), ({"backlink_url": "https://127.0.0.1/x"}, "not valid"),
    ({"backlink_url": ART, "target_url": "ftp://codigix.co"}, "target_url"), ({"backlink_url": ART, "target_url": "https://nodot"}, "target_url"),
    ({"backlink_url": ART, "domain": "not a domain"}, "domain"), ({"backlink_url": ART, "domain": "10.0.0.1"}, "domain"),
])
async def test_invalid_items_are_reported_not_fatal(env, item, why):
    sf, c, _ = env
    j = await post(c, item, {"backlink_url": "https://ok.com/a", "target_url": "https://codigix.co"})
    assert j["summary"] | {"x": 0} == {"submitted": 2, "inserted": 1, "duplicates": 0, "unresolved": 0, "invalid": 1, "x": 0}
    assert j["results"][0]["status"] == "invalid" and why in j["results"][0]["reason"]
    assert "sqlalchemy" not in str(j).lower()


async def test_conflicting_domain_and_target_and_self_link_are_invalid(env):
    sf, c, _ = env
    await mk_business(sf, "other.io")
    j = await post(c, {"backlink_url": ART, "domain": "codigix.co", "target_url": "https://other.io/"},
                   {"backlink_url": ART, "domain": "codigix.co", "target_url": "https://elsewhere.com/"},
                   {"backlink_url": "https://blog.codigix.co/post", "target_url": "https://codigix.co/"})
    assert [r["status"] for r in j["results"]] == ["invalid"] * 3
    assert await scalar(sf, "select count(*) from backlink_records") == 0


async def test_unonboarded_domain_or_target_is_kept_unresolved(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": ART, "domain": "unknown.com"}, {"backlink_url": "https://a.com/x", "target_url": "https://unknown.com/p"})
    assert [r["reason"] for r in j["results"]] == ["business_not_onboarded"] * 2
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 2


# ---------- storage ----------

async def test_bulk_and_url_normalization_dedup_incl_within_request(env):
    sf, c, _ = env
    d = "https://codigix.co/"
    j = await post(c, {"backlink_url": "https://Example.com/a/?utm_source=x#frag", "target_url": d},
                   {"backlink_url": "http://www.example.com/a", "target_url": "https://codigix.co"},  # same page, same target
                   {"backlink_url": "https://two.com/b", "target_url": d}, {"backlink_url": "https://three.com/c", "target_url": d})
    assert j["summary"] == {"submitted": 4, "inserted": 3, "duplicates": 1, "unresolved": 0, "invalid": 0}
    again = await post(c, {"backlink_url": "https://example.com/a", "target_url": d})
    assert again["summary"]["duplicates"] == 1 and await scalar(sf, "select count(*) from backlink_records") == 3
    assert await scalar(sf, "select count(*) from backlink_sources where provider='manual'") == 3


async def test_status_provider_and_never_crawler_verified(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": ART, "target_url": "https://codigix.co"})
    assert j["results"][0]["verification_status"] == "unverified"
    r = (await rec(sf))[0]
    assert (r["status"], r["last_verified_at"], r["first_verified_at"]) == ("new", None, None)
    assert await scalar(sf, "select count(*) from backlink_verifications") == 0
    assert await scalar(sf, "select count(*) from crawl_queue") == 0  # no crawl was initiated


async def test_existing_provider_row_and_metadata_untouched_and_reported_verified(env):
    sf, c, bid = env
    j = await post(c, {"backlink_url": ART, "target_url": "https://codigix.co", "anchor_text": "manual", "placement": "footer"})
    async with sf() as s, s.begin():  # a crawl later verifies it, with richer metadata
        await s.execute(text("update backlink_records set status='active', last_verified_at=now(), anchor_text='rich', placement='CONTENT'"))
        await s.execute(text("insert into backlink_sources (backlink_id, provider, first_seen, last_seen) select id,'crawlee',now(),now() from backlink_records"))
    before = (await rec(sf))[0]
    j = await post(c, {"backlink_url": ART, "target_url": "https://codigix.co", "anchor_text": "", "link_type": "nofollow", "placement": "footer"})
    assert j["results"][0] | {"x": 0} == {"backlink_url": ART, "status": "duplicate", "verification_status": "verified",
                                          "business": "codigix.co", "reason": None, "warnings": [], "x": 0}
    assert (await rec(sf))[0] == before
    assert await scalar(sf, "select count(*) from backlink_sources where provider='crawlee'") == 1


async def test_transaction_rolls_back_whole_batch(env, monkeypatch):
    sf, c, _ = env
    from app.repositories import backlink_repository as repo

    async def boom(*a, **k):
        raise RuntimeError("db exploded")
    monkeypatch.setattr(repo, "insert_manual_candidates", boom)
    with pytest.raises(RuntimeError):
        await c.post(URL, json={"backlinks": [{"backlink_url": ART, "target_url": "https://codigix.co"}, {"backlink_url": "https://z.com/q"}]})
    assert await scalar(sf, "select count(*) from backlink_records") == 0
    assert await scalar(sf, "select count(*) from backlink_sources") == 0


async def test_concurrent_duplicate_submissions(env):
    sf, c, _ = env
    body = {"backlinks": [{"backlink_url": f"https://s{i}.com/p", "target_url": "https://codigix.co"} for i in range(20)]
            + [{"backlink_url": f"https://u{i}.com/p"} for i in range(20)]}
    rs = await asyncio.gather(*(c.post(URL, json=body) for _ in range(6)))
    assert all(r.status_code == 200 for r in rs)
    assert sum(r.json()["summary"]["inserted"] for r in rs) == 20 and sum(r.json()["summary"]["unresolved"] for r in rs) == 20
    assert await scalar(sf, "select count(*) from backlink_records") == 20
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 20


# ---------- integration with existing reporting ----------

async def test_retrieval_counts_referring_domains_and_other_providers_unaffected(env):
    sf, c, bid = env
    async with sf() as s, s.begin():  # an APIBacklinks-style row
        await s.execute(text("""INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain,
            first_seen, last_seen, fingerprint, anchor_text) VALUES (:b,'https://old.org/x','https://codigix.co/','old.org','codigix.co',now(),now(),'f1','keep')"""), {"b": bid})
        await s.execute(text("insert into backlink_sources (backlink_id, provider, first_seen, last_seen) select id,'apibacklinks',now(),now() from backlink_records"))
        from datetime import UTC, datetime

        from app.repositories import backlink_repository as repo
        await repo.refresh_aggregates(s, bid, datetime.now(UTC))  # a provider sync always builds the aggregates it leaves behind
    await post(c, {"backlink_url": "https://example.com/a", "target_url": "https://codigix.co", "placement": "contextual"},
               {"backlink_url": "https://example.com/b", "target_url": "https://codigix.co"},
               {"backlink_url": "https://new.org/c", "target_url": "https://codigix.co"},
               {"backlink_url": "https://ghost.org/d"}, {"backlink_url": "https://ghost2.org/d", "domain": "codigix.co"})
    j = (await c.get("/backlinks/codigix.co")).json()
    assert j["total_link_count"] == 4 and j["pagination"]["total"] == 4 and j["backlink_count"] == 1  # candidates excluded; only the content one is editorial
    assert {i["source_domain"] for i in j["items"]} == {"old.org", "example.com", "new.org"}
    assert all(i["status"] == "new" and i["last_verified_at"] is None for i in j["items"])
    rd = (await c.get("/backlinks/codigix.co/referring-domains")).json()
    assert {i["referring_domain"]: i["backlinks_count"] for i in rd["items"]} == {"old.org": 1, "example.com": 2, "new.org": 1}
    assert rd["pagination"]["total"] == 3
    assert await scalar(sf, "select anchor_text from backlink_records where fingerprint='f1'") == "keep"
    assert await scalar(sf, "select count(*) from backlink_sources where provider='apibacklinks'") == 1
    assert await scalar(sf, "select backlink_count from businesses") == 1 and await scalar(sf, "select referring_domain_count from businesses") == 3


async def test_gap_shrinks_when_a_manual_link_covers_a_competitor_domain(env):
    sf, c, bid = env
    await comp_c(c, sf, ("compa.com",))
    await run_sync(sf, CompProvider({"compa.com": [row("https://x1.org/a", "https://compa.com/"), row("https://x2.org/a", "https://compa.com/")]}))
    await build_gaps(sf)
    gap = "/businesses/codigix.co/backlink-gap"
    assert {i["referring_domain"] for i in (await c.get(gap)).json()["items"]} == {"x1.org", "x2.org"}
    await post(c, {"backlink_url": "https://x1.org/mine", "target_url": "https://codigix.co"}, {"backlink_url": "https://x2.org/z"})  # 2nd is unresolved
    await build_gaps(sf)
    assert {i["referring_domain"] for i in (await c.get(gap)).json()["items"]} == {"x2.org"}


async def test_scheme_less_target_and_source_are_accepted(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": "www.glassdoor.co.in/job-listing/jv?jl=1010308760785", "domain": "codigix.co", "target_url": "codigix.co",
                       "anchor_text": "string"})
    assert j["summary"]["inserted"] == 1
    assert (await rec(sf))[0]["destination_url"] == "https://codigix.co"


async def test_unsupported_optional_metadata_is_ignored_with_warnings_not_rejected(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": ART, "target_url": "codigix.co", "link_type": "string", "placement": "string",
                       "publication_date": "string", "anchor_text": "string"})
    assert j["summary"]["inserted"] == 1 and len(j["results"][0]["warnings"]) == 3
    r = (await rec(sf))[0]
    assert (r["is_dofollow"], r["placement"], r["published_at"], r["rel_attributes"]) == (None, None, None, None)


# ---------- audit fixes ----------

async def test_incremental_aggregates_equal_a_full_refresh_and_never_rescan(env, monkeypatch):
    sf, c, bid = env
    from app.repositories import backlink_repository as repo

    async def no_full_scan(*a, **k):
        raise AssertionError("manual submission must not rescan the whole business")
    monkeypatch.setattr(repo, "refresh_aggregates", no_full_scan)
    await post(c, {"backlink_url": "https://a.com/1", "target_url": "codigix.co", "placement": "contextual"},
               {"backlink_url": "https://a.com/2", "target_url": "codigix.co", "placement": "footer"},
               {"backlink_url": "https://b.com/1", "target_url": "codigix.co"})
    await post(c, {"backlink_url": "https://a.com/3", "target_url": "codigix.co", "placement": "content"})
    await post(c, {"backlink_url": "https://a.com/3", "target_url": "codigix.co"})  # duplicate: counters unchanged
    snap = lambda: rec(sf, "select backlink_count, referring_domain_count from businesses")  # noqa: E731
    rd = lambda: rec(sf, "select referring_domain, backlinks_count, dofollow_count from referring_domains order by 1")  # noqa: E731
    inc = (await snap(), await rd())
    monkeypatch.undo()
    async with sf() as s, s.begin():
        await repo.refresh_aggregates(s, bid, __import__("datetime").datetime.now(__import__("datetime").UTC))
    assert (await snap(), await rd()) == inc
    assert inc[0] == [{"backlink_count": 2, "referring_domain_count": 2}]


async def test_manual_sync_and_observations_recorded(env):
    sf, c, _ = env
    await post(c, {"backlink_url": ART, "target_url": "codigix.co", "anchor_text": "Hi", "link_type": "nofollow"})
    await post(c, {"backlink_url": ART, "target_url": "codigix.co"})  # resubmitted: a second observation, no second record
    s = await rec(sf, "select provider, sync_type, status, records_received, records_inserted, records_existing, observations_recorded from sync_history order by id")
    assert s == [dict(provider="manual", sync_type="manual", status="success", records_received=1, records_inserted=1, records_existing=0, observations_recorded=1),
                 dict(provider="manual", sync_type="manual", status="success", records_received=1, records_inserted=0, records_existing=1, observations_recorded=1)]
    o = await rec(sf, "select is_nofollow, anchor_text from backlink_observations order by id")
    assert o == [{"is_nofollow": True, "anchor_text": "Hi"}, {"is_nofollow": False, "anchor_text": None}]


async def test_candidates_are_promoted_once_business_exists(env):
    sf, c, _ = env
    j = await post(c, {"backlink_url": "https://a.com/x", "target_url": "https://later.io/p", "anchor_text": "kept", "placement": "contextual"})
    assert j["results"][0]["reason"] == "business_not_onboarded"
    bid = await mk_business(sf, "later.io")
    j = await post(c, {"backlink_url": "https://other.com/z", "target_url": "codigix.co"})  # any later submission reconciles
    assert j["summary"]["inserted"] == 1
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 0
    r = (await rec(sf, f"select anchor_text, placement, status, destination_url from backlink_records where business_id = {bid}"))[0]
    assert r == {"anchor_text": "kept", "placement": "CONTENT", "status": "new", "destination_url": "https://later.io/p"}
    assert await scalar(sf, f"select referring_domain_count from businesses where id = {bid}") == 1


async def test_domain_only_candidate_is_replaced_when_the_target_arrives(env):
    sf, c, _ = env
    await post(c, {"backlink_url": ART, "domain": "codigix.co"})
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 1
    j = await post(c, {"backlink_url": ART, "target_url": "https://codigix.co/services"})
    assert j["summary"]["inserted"] == 1 and await scalar(sf, "select count(*) from manual_backlink_candidates") == 0


async def test_missing_placement_hint(env):
    _, c, _ = env
    w = (await post(c, {"backlink_url": ART, "target_url": "codigix.co"}))["results"][0]["warnings"]
    assert len(w) == 1 and "backlink_count" in w[0]
    assert (await post(c, {"backlink_url": "https://q.com/1", "target_url": "codigix.co", "placement": "footer"}))["results"][0]["warnings"] == []


# ---------- reconciliation: rotation (no starvation), cap, concurrency, logging, stale domain-only candidates ----------

async def seed_candidates(sf, n, start, resolvable, tag):
    """Stored candidates that need reconciliation: resolvable ones point at codigix.co, the others at a business nobody onboarded."""
    async with sf() as s, s.begin():
        await s.execute(text("""INSERT INTO manual_backlink_candidates (candidate_key, business_id, source_url, normalized_source_url, source_domain, target_url,
            normalized_target_url, reason, provider, anchor_text, placement)
            SELECT md5(CAST(:t AS text) || g::text) || md5(g::text || CAST(:t AS text)), NULL, 'https://' || CAST(:t AS text) || g || '.example.com/p',
                   'https://' || CAST(:t AS text) || g || '.example.com/p', CAST(:t AS text) || g || '.example.com',
                   CASE WHEN CAST(:ok AS boolean) THEN 'https://codigix.co/p' || g ELSE 'https://nobody' || g || '.invalid-biz.com/p' END,
                   CASE WHEN CAST(:ok AS boolean) THEN 'codigix.co/p' || g ELSE 'nobody' || g || '.invalid-biz.com/p' END,
                   'business_not_onboarded', 'manual', 'anc' || g, 'CONTENT'
            FROM generate_series(CAST(:a AS integer), CAST(:b AS integer)) g"""), {"t": tag, "ok": resolvable, "a": start, "b": start + n - 1})


def trigger(i):
    return {"backlink_url": f"https://trigger{i}.com/x", "target_url": "https://codigix.co/", "placement": "content"}


async def test_unresolved_candidates_cannot_starve_newer_resolvable_ones(env):
    sf, c, bid = env
    await seed_candidates(sf, 2000, 1, False, "u")  # older, can never resolve
    await seed_candidates(sf, 50, 1, True, "k")  # newer, resolvable
    r1 = (await post(c, trigger(1)))["reconciliation"]
    assert r1 == {"rechecked": 2000, "promoted": 0, "unresolved": 2000, "cap_reached": True, "more_remaining": True, "skipped_busy": False}
    assert await scalar(sf, "select count(*) from manual_backlink_candidates where last_checked_at is not null") == 2000
    r2 = (await post(c, trigger(2)))["reconciliation"]  # must reach the 50 never-checked rows, not re-read the same 2000
    assert r2["promoted"] == 50 and r2["rechecked"] <= 2000
    assert await scalar(sf, "select count(*) from backlink_records") == 2 + 50
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 2000  # unresolved ones stay stored
    # an earlier-unresolved candidate becomes resolvable later and is picked up on the next rotation
    await mk_business(sf, "invalid-biz.com")  # any nobodyN.invalid-biz.com target now resolves (subdomain of the business)
    r3 = (await post(c, trigger(3)))["reconciliation"]
    assert r3["rechecked"] == 2000 and r3["promoted"] == 2000 and r3["more_remaining"] is False
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 3 + 50 + 2000
    assert await scalar(sf, "select count(*) from (select fingerprint from backlink_records group by 1 having count(*) > 1) d") == 0


async def test_2300_resolvable_candidates_over_requests_and_resubmission(env):
    sf, c, bid = env
    await seed_candidates(sf, 2300, 1, True, "r")
    a = (await post(c, trigger(1)))["reconciliation"]
    assert (a["rechecked"], a["promoted"], a["cap_reached"], a["more_remaining"]) == (2000, 2000, True, True)
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 300
    b = (await post(c, trigger(2)))["reconciliation"]
    assert (b["rechecked"], b["promoted"], b["cap_reached"], b["more_remaining"]) == (300, 300, False, False)
    d = await post(c, trigger(1), trigger(2))  # resubmission: duplicates, nothing left to reconcile
    assert d["summary"]["duplicates"] == 2 and d["reconciliation"]["rechecked"] == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 2302
    assert await scalar(sf, "select backlink_count from businesses where id = :b", b=bid) == 2302


async def test_concurrent_reconciliation_never_double_processes_or_loses_candidates(env):
    sf, c, bid = env
    await seed_candidates(sf, 2300, 1, True, "r")
    res = await asyncio.gather(*(c.post(URL, json={"backlinks": [trigger(i)]}) for i in range(4)))
    stats = [r.json()["reconciliation"] for r in res]
    assert all(r.status_code == 200 for r in res) and all(s["rechecked"] <= 2000 for s in stats)
    assert sum(s["promoted"] for s in stats) <= 2300
    for i in range(10, 13):  # follow-ups finish whatever was left
        await post(c, trigger(i))
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 2300 + 4 + 3
    assert await scalar(sf, "select backlink_count from businesses where id = :b", b=bid) == 2300 + 4 + 3
    assert await scalar(sf, "select count(*) from (select fingerprint from backlink_records group by 1 having count(*) > 1) d") == 0


async def test_reconciliation_is_logged_with_stats(env, caplog):
    sf, c, _ = env
    await seed_candidates(sf, 3, 1, True, "r")
    caplog.set_level("INFO", logger="app.services.manual_backlink_service")
    j = await post(c, trigger(1))
    rec = [r for r in caplog.records if r.getMessage() == "manual_candidates_reconciled"]
    assert len(rec) == 1 and rec[0].ctx["rechecked"] == 3 and rec[0].ctx["promoted"] == 3 and rec[0].ctx["cap_reached"] is False
    assert rec[0].ctx["more_remaining"] is False and sum(rec[0].ctx["promoted_by_business"].values()) == 3
    assert j["reconciliation"]["promoted"] == 3 and "backlink_url" not in str(rec[0].ctx)  # no URLs / secrets in the log


async def test_domain_only_resubmission_does_not_recreate_a_stale_candidate(env):
    sf, c, _ = env
    page = "https://blog.q.com/page"
    assert (await post(c, {"backlink_url": page, "domain": "codigix.co"}))["results"][0]["status"] == "unresolved"
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 1
    assert (await post(c, {"backlink_url": page, "target_url": "https://codigix.co/services"}))["summary"]["inserted"] == 1
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 0
    for _ in range(3):  # domain-only again, repeatedly: idempotent, nothing recreated, link-specific record untouched
        j = await post(c, {"backlink_url": page, "domain": "codigix.co"})
        assert j["results"][0]["status"] == "duplicate" and j["summary"]["unresolved"] == 0
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 0
    assert await scalar(sf, "select count(*) from backlink_records where source_domain = 'q.com'") == 1
    # a different page of the same domain is unaffected
    assert (await post(c, {"backlink_url": "https://blog.q.com/other", "domain": "codigix.co"}))["results"][0]["status"] == "unresolved"
    assert await scalar(sf, "select count(*) from manual_backlink_candidates") == 1

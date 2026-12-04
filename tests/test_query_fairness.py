"""Domain-query generation cap and deterministic category rotation (restart-safe: derived from the batch history)."""
from datetime import UTC, datetime

from sqlalchemy import update

from app.models import BusinessSearchQuery, DiscoveryBatch
from app.repositories import business_repository as repo
from app.services import coordinator, query_service
from app.services.query_service import domain_queries, normalize_query
from tests.conftest import scalar, sf  # noqa: F401
from tests.test_discovery import PAGES, model, profile_service


def test_domain_queries_capped_deduped_and_not_reversed(monkeypatch):
    monkeypatch.undo()
    qs = [q for q, _ in domain_queries("htmx.org", model())]
    assert qs[0] == "htmx.org" and len(qs) <= 4
    assert "www.htmx.org" not in qs
    norm = [normalize_query(q) for q in qs]
    assert len(norm) == len(set(norm))
    for q in qs[1:]:  # keyword first, domain last: never the reversed twin as well
        assert q.endswith(" htmx.org") and not q.startswith("htmx.org ")
    assert all(c == "domain" for _, c in domain_queries("htmx.org", model()))


def test_domain_queries_without_profile_is_just_the_domain(monkeypatch):
    monkeypatch.undo()
    assert domain_queries("htmx.org") == [("htmx.org", "domain")]


async def _setup(sf, domain, queries):
    async with sf() as s, s.begin():
        b, _ = await repo.get_or_create(s, domain, domain, f"https://{domain}")
    async with sf() as s, s.begin():
        row, _ = await profile_service.save_profile(s, b.id, model(domain=domain), "llm", "m", PAGES, datetime.now(UTC))
        await query_service.save_queries(s, b.id, row.profile_hash, queries, datetime.now(UTC), profile_id=row.id)
    return b.id, row


async def _run_batches(sf, bid, row, n, status="COMPLETED"):
    """Pick the next query, record a finished batch for it (what start_next_batch + completion leave behind)."""
    got = []
    for _ in range(n):
        q = await coordinator._next_query(sf, bid, row.profile_hash)
        if q is None:
            break
        async with sf() as s, s.begin():
            num = (await s.execute(__import__("sqlalchemy").text("select coalesce(max(batch_number),0)+1 from discovery_batches where business_id=:b"), {"b": bid})).scalar()
            s.add(DiscoveryBatch(business_id=bid, profile_id=row.id, query_id=q.id, batch_number=num, status=status, page_budget=1000))
            await s.execute(update(BusinessSearchQuery).where(BusinessSearchQuery.id == q.id).values(status="done"))
        got.append((q.category, q.query))
    return got


DOMAINS = [("a.com", "domain"), ("kw1 a.com", "domain"), ("kw2 a.com", "domain"), ("kw3 a.com", "domain")]
OTHERS = [("a brand", "branded"), ("a brand mentions", "brand_mention"), ("best seo companies", "service"), ("seo agency", "industry"),
          ("a directory", "directories")]


async def test_domain_gets_two_turns_then_other_categories_then_domain_again(sf):
    bid, row = await _setup(sf, "a.com", DOMAINS + OTHERS)
    cats = [c for c, _ in await _run_batches(sf, bid, row, 14)]
    assert cats[:2] == ["domain", "domain"]
    assert cats[2] != "domain"                                  # an eligible non-domain query gets the next turn
    assert "domain" not in cats[2:3] and cats.count("domain") == 4  # domain resumed and finished
    for i in range(len(cats) - 2):                              # never three domain batches in a row while others wait
        assert not (cats[i] == cats[i + 1] == cats[i + 2] == "domain")
    assert {"branded", "brand_mention", "service", "industry", "directories"} <= set(cats)  # nothing starved
    assert len(cats) == 9


async def test_no_history_needed_for_a_category_to_run_and_priority_holds_within_it(sf):
    bid, row = await _setup(sf, "a.com", DOMAINS + [("svc low", "service"), ("brand hi", "branded")])
    got = await _run_batches(sf, bid, row, 3)
    assert [c for c, _ in got] == ["domain", "domain", "branded"]  # branded (rank 20) before service (30); no 2-query history required


async def test_rotation_survives_restart_and_failed_batches_count(sf):
    bid, row = await _setup(sf, "a.com", DOMAINS + OTHERS)
    first = await _run_batches(sf, bid, row, 2, status="FAILED")
    assert [c for c, _ in first] == ["domain", "domain"]
    # "restart": nothing in memory, only the database
    nxt = await coordinator._next_query(sf, bid, row.profile_hash)
    assert nxt.category != "domain"


async def test_domain_runs_alone_when_nothing_else_is_pending(sf):
    bid, row = await _setup(sf, "a.com", DOMAINS)
    assert [c for c, _ in await _run_batches(sf, bid, row, 6)] == ["domain"] * 4  # no lockout of the only category


async def test_empty_result_queries_do_not_lock_a_category_out(sf):
    bid, row = await _setup(sf, "a.com", DOMAINS + OTHERS)
    got = await _run_batches(sf, bid, row, 3)
    async with sf() as s, s.begin():  # the non-domain batch found nothing
        await s.execute(update(BusinessSearchQuery).where(BusinessSearchQuery.business_id == bid).values(results_count=0, new_urls_count=0))
    more = await _run_batches(sf, bid, row, 6)
    assert {c for c, _ in got + more} >= {"domain", "branded", "brand_mention"}


async def test_businesses_rotate_independently(sf):
    a, ra = await _setup(sf, "a.com", DOMAINS + OTHERS)
    b, rb = await _setup(sf, "b.com", [("b.com", "domain"), ("b brand", "branded")])
    await _run_batches(sf, a, ra, 2)
    assert (await coordinator._next_query(sf, a, ra.profile_hash)).category != "domain"
    assert (await coordinator._next_query(sf, b, rb.profile_hash)).category == "domain"  # a's history does not affect b
    assert await scalar(sf, "select count(*) from business_search_queries where business_id=:b", b=b) == 2

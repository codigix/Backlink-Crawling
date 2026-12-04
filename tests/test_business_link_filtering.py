"""Business-specific link filtering: every business stores only links to its own targets, decided in memory before any insert,
and one page can yield links for several tracked businesses. Real Crawlee runs against the local fake web."""
from datetime import UTC, datetime

import pytest
from bs4 import BeautifulSoup
from sqlalchemy import text

from app.crawler.extractor import extract_page
from app.models import BusinessTargetDomain
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import onboarding_service, target_domain_resolver
from app.utils.target_match import is_target_business_link, normalize_targets
from app.workers.crawlee_worker import Worker
from tests.conftest import FakeProvider, scalar, settings
from tests.fakeweb import FakeWeb

NOW = datetime(2026, 12, 2, tzinfo=UTC)
A, B, C = "codigix.co", "examplebusiness.com", "anothercompany.com"


# ---------------- matcher ----------------

@pytest.mark.parametrize("url", ["https://codigix.co/", "http://codigix.co/about", "https://www.codigix.co/", "https://blog.codigix.co/article",
                                 "HTTPS://WWW.CODIGIX.CO:443/x", "https://codigix.co./", "https://codigix.co:8080/p"])
def test_matcher_accepts_domain_subdomain_and_normalised_forms(url):
    assert is_target_business_link(url, normalize_targets(["codigix.co"]))


@pytest.mark.parametrize("url", ["https://codigix.co.example.com/", "https://notcodigix.co/", "https://example.com/?ref=codigix.co",
                                 "https://example.com/codigix.co", "mailto:hi@codigix.co", "tel:+123", "javascript:void(0)", "ftp://codigix.co/",
                                 "/relative/path", "", "https://", "https://codigix.co:badport/", "https://127.0.0.1/"])
def test_matcher_rejects_deceptive_invalid_and_non_web(url):
    assert not is_target_business_link(url, normalize_targets(["codigix.co"]))


def test_matcher_idn_and_explicit_subdomain_target():
    assert is_target_business_link("https://münchen.example/", normalize_targets(["xn--mnchen-3ya.example"]))
    docs = normalize_targets(["docs.example.com"])  # an explicitly configured subdomain is a target, its parent is not
    assert is_target_business_link("https://docs.example.com/a", docs) and is_target_business_link("https://x.docs.example.com/", docs)
    assert not is_target_business_link("https://example.com/", docs) and not is_target_business_link("https://www.example.com/", docs)


def test_one_business_target_is_never_another_businesss_target():
    ta, tb = normalize_targets([A]), normalize_targets([B])
    assert is_target_business_link(f"https://{A}/", ta) and not is_target_business_link(f"https://{A}/", tb)
    assert is_target_business_link(f"https://{B}/", tb) and not is_target_business_link(f"https://{B}/", ta)


# ---------------- resolver ----------------

async def rows(sf, sql, **p):
    async with sf() as s:  # always closed: an open session would block the next test's schema rebuild
        return [tuple(r) for r in (await s.execute(text(sql), p)).all()]


async def three(sf, st=None):
    st = st or settings()
    for d in (A, B, C):
        await onboarding_service.onboard(sf, st, [FakeProvider(script=[[]])], f"https://{d}")
    return {d: await scalar(sf, "select id from businesses where normalized_domain = :d", d=d) for d in (A, B, C)}


async def test_resolver_reads_domain_and_aliases_per_business_and_invalidates(sf):
    ids = await three(sf)
    async with sf() as s:
        t = await target_domain_resolver.all_business_targets(s)
    assert t[ids[A]] == {A} and t[ids[B]] == {B} and t[ids[C]] == {C}
    async with sf() as s, s.begin():
        s.add(BusinessTargetDomain(business_id=ids[B], domain="examplebusiness.net"))
    async with sf() as s:
        assert (await target_domain_resolver.get_business_target_domains(s, ids[B])) == {B}  # cached
    target_domain_resolver.invalidate()
    async with sf() as s:
        assert (await target_domain_resolver.get_business_target_domains(s, ids[B])) == {B, "examplebusiness.net"}
        assert (await target_domain_resolver.get_business_target_domains(s, ids[A])) == {A}  # isolated


# ---------------- extraction + persistence ----------------

def page(body, targets=A, url="https://blog.example.org/post/1"):
    return extract_page(BeautifulSoup(f"<html><body><article>{body}</article></body></html>", "lxml"), url, targets, NOW, use_htmldate=False)


def test_page_with_100_links_and_2_targets_keeps_only_2_backlinks():
    body = "".join(f'<a href="https://site{i}.example.net/p">x</a>' for i in range(98))
    body += f'<a href="https://{A}/" rel="nofollow">one</a><a href="https://blog.{A}/post" rel="sponsored ugc">two</a>'
    ex = page(body)
    assert ex.anchors_total == 100 and len(ex.backlinks) == 2 and len(ex.outlinks) == 98  # outlinks are only crawl candidates, never stored
    assert [b.is_nofollow for b in ex.backlinks] == [True, False] or {b.is_sponsored for b in ex.backlinks} == {True, False}


async def make_job(sf, bid, url, domain, others=None):
    item = svc.make_item(url, provider="keenable", priority=70, depth=0, source_ref="q:1")
    async with sf() as s, s.begin():
        await queue.enqueue(s, bid, [item], NOW, settings())
        row = (await s.execute(text(
            "UPDATE crawl_queue SET status = 'leased', lease_owner = 'w', "
            "lease_expires_at = clock_timestamp() + interval '15 minutes', lease_gen = lease_gen + 1 "
            "WHERE business_id = :b AND canonical_url = :c RETURNING id, lease_gen"),
            {"b": bid, "c": item.canonical_url})).one()
    return svc.Job(id=row.id, business_id=bid, url=url, depth=0, provider="keenable", retry_count=0, render_js=False,
                   target_domain=domain, keywords=[], lease_gen=row.lease_gen, others=others or {})


async def test_unrelated_links_never_inserted_and_other_business_gets_its_own_row(sf):
    ids = await three(sf)
    src = "https://blog.example.org/post/1"
    body = (f'<a href="https://{A}/" rel="nofollow">A</a><a href="https://{B}/x" rel="sponsored">B</a><a href="https://{C}/" rel="ugc">C</a>'
            '<a href="https://linkedin.com/in/x">li</a><a href="https://randomwebsite.com/">r</a>')
    others = {ids[B]: frozenset({B}), ids[C]: frozenset({C})}
    job = await make_job(sf, ids[A], src, A, others)
    ex = page(body, A, src)
    oth = {b: page(body, tg, src) for b, tg in others.items()}
    res = await svc.store_page(sf, settings(), job, requested_url=src, ex=ex, status=200, worker_id="w", now=NOW, others=oth)
    assert res["backlinks"] == 1 and res["other_business_backlinks"] == 2
    got = {r[0]: r[1:] for r in await rows(
        sf, "select business_id, destination_domain, is_nofollow, is_sponsored, is_ugc, status from backlink_records order by business_id")}
    assert got == {ids[A]: (A, True, False, False, "active"), ids[B]: (B, False, True, False, "active"), ids[C]: (C, False, False, True, "active")}
    assert await scalar(sf, "select count(*) from backlink_records where destination_domain in ('linkedin.com','randomwebsite.com')") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 3


async def test_existing_backlinks_are_kept_and_global_dedup_does_not_hide_another_business(sf):
    ids = await three(sf)
    src = "https://blog.example.org/post/1"
    async with sf() as s, s.begin():  # A's historical record for this very page already exists
        await s.execute(text("""insert into backlink_records (business_id, fingerprint, source_url, destination_url, source_domain, destination_domain,
            first_seen, last_seen, status, link_type, normalized_source_url, normalized_target_url) values
            (:b, 'hist-fp', :s, 'https://codigix.co/old', 'example.org', 'codigix.co', now(), now(), 'lost', 'a', :s, 'https://codigix.co/old')"""),
                        {"b": ids[A], "s": src})
    body = f'<a href="https://{A}/new">A</a><a href="https://{B}/">B</a>'
    for _ in range(2):  # re-crawl: no duplicates
        job = await make_job(sf, ids[A], src, A, {ids[B]: frozenset({B})})
        await svc.store_page(sf, settings(), job, requested_url=src, ex=page(body, A, src), status=200, worker_id="w", now=NOW,
                             others={ids[B]: page(body, B, src)})
    assert await scalar(sf, "select count(*) from backlink_records where fingerprint = 'hist-fp' and status = 'lost'") == 1  # history untouched
    assert await scalar(sf, "select count(*) from backlink_records where business_id = :b", b=ids[B]) == 1
    assert await scalar(sf, "select count(*) from backlink_records where business_id = :b", b=ids[A]) == 2  # historical + new


# ---------------- end to end: three businesses, real Crawlee, fake web ----------------

@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


def cfg(**kw):
    base = dict(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_MAX_REQUESTS_PER_MINUTE=6000, CRAWLEE_REQUEST_TIMEOUT=5, CRAWLEE_PER_DOMAIN_BATCH=5,
                CRAWLEE_MAX_LEASED_PER_BUSINESS=50, CRAWLEE_RESPECT_ROBOTS_TXT=True, CRAWLEE_MAX_CRAWL_DEPTH=1)
    base.update(kw)
    return settings(**base)


def html(body):
    return f"<html><head><title>t</title></head><body><article><p>{'text ' * 80}</p>{body}</article></body></html>"


async def drain(worker, rounds=10):
    for _ in range(rounds):
        if not await worker.crawl_once():
            return


async def test_three_businesses_each_receive_only_their_own_links(sf, web):
    st = cfg()
    ids = await three(sf, st)
    web.page("news-one.com", "/mixed", html(
        f'<a href="https://{A}/page-a" rel="nofollow">A link</a> <a href="https://{B}/page-b">B link</a> <a href="https://{C}/">C link</a>'
        '<a href="https://linkedin.com/company/x">li</a><a href="https://randomwebsite.com/">rnd</a>'))
    web.page("news-two.com", "/only-b", html(f'<a href="https://www.{B}/">B only</a>'))
    web.page("news-three.com", "/none", html('<a href="https://linkedin.com/">nothing here</a>'))
    async with sf() as s, s.begin():  # pages are queued for DIFFERENT businesses: the first page only for A
        await queue.enqueue(s, ids[A], [svc.make_item(web.url("news-one.com", "/mixed"), provider="keenable", priority=70, depth=0, source_ref="q:1"),
                                        svc.make_item(web.url("news-three.com", "/none"), provider="keenable", priority=70, depth=0, source_ref="q:1")], NOW, st)
        await queue.enqueue(s, ids[B], [svc.make_item(web.url("news-two.com", "/only-b"), provider="keenable", priority=70, depth=0, source_ref="q:2")], NOW, st)
    await drain(Worker(st, sf))
    got = {(r[0], r[1]) for r in await rows(
        sf, "select b.normalized_domain, r.source_domain || r.destination_domain from backlink_records r join businesses b on b.id = r.business_id")}
    assert got == {(A, f"news-one.com{A}"), (B, f"news-one.com{B}"), (C, f"news-one.com{C}"), (B, f"news-two.com{B}")}
    assert await scalar(sf, "select count(*) from backlink_records where destination_domain in ('linkedin.com','randomwebsite.com')") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 4
    # counters / referring domains refreshed for every business that received a link, including those that never crawled the page
    assert await scalar(sf, "select backlink_count from businesses where id = :b", b=ids[C]) == 1
    assert await scalar(sf, "select count(*) from referring_domains where business_id = :b", b=ids[C]) == 1
    # other tracked businesses' own sites are not crawl candidates of this page
    assert not [h for h in web.hits_for(A)] and not web.hits_for(B)


async def test_status_and_backlink_api_return_business_specific_rows(sf, web, make_client):
    st = cfg()
    ids = await three(sf, st)
    web.page("news-one.com", "/mixed", html(f'<a href="https://{A}/">A</a><a href="https://{B}/">B</a>'))
    async with sf() as s, s.begin():
        await queue.enqueue(s, ids[A], [svc.make_item(web.url("news-one.com", "/mixed"), provider="keenable", priority=70, depth=0, source_ref="q:1")], NOW, st)
    await drain(Worker(st, sf))
    c = make_client([FakeProvider()])
    for dom in (A, B):
        body = (await c.get(f"/backlinks/{dom}")).json()
        assert body["target_domain"] == dom and [i["destination_url"].split("/")[2] for i in body["items"]] == [dom]
    assert (await c.get(f"/backlinks/{C}")).json()["items"] == []

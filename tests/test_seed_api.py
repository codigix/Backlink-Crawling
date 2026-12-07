import pytest

from app.services.seed_service import parse_seed
from tests.conftest import FakeProvider, scalar

URL = "/api/v1/backlinks/seed-urls"
SEEDS = ["https://example.com/blog/ai-tools", "https://techsite.com/resources", "startup.com", "https://marketing.com/article/123"]


@pytest.mark.parametrize("target", ["codigix.co", "https://codigix.co/", "https://www.codigix.co/", "HTTP://WWW.Codigix.CO/a/b?x=1#f"])
async def test_target_formats_normalise_to_one_business(make_client, sf, target):
    c = make_client([FakeProvider()])
    r = await c.post(URL, json={"target_domain": target, "seed_urls": SEEDS})
    assert r.status_code == 202, r.text
    assert r.json()["target_domain"] == "codigix.co" and r.json()["seeds_queued"] == 4
    assert await scalar(sf, "select normalized_domain from businesses") == "codigix.co"


async def test_seeds_get_top_priority_and_domain_only_becomes_homepage(make_client, sf):
    c = make_client([FakeProvider()])
    await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": SEEDS})
    assert await scalar(sf, "select count(*) from crawl_queue where provider = 'seed' and priority = 100") == 4
    assert await scalar(sf, "select url from crawl_queue where referring_domain = 'startup.com'") == "https://startup.com"  # homepage (clean_url drops the bare slash)
    assert await scalar(sf, "select depth from crawl_queue where referring_domain = 'startup.com'") == 0  # expands
    assert await scalar(sf, "select depth from crawl_queue where referring_domain = 'example.com'") == 3  # crawled directly only
    assert await scalar(sf, "select count(*) from pipeline_runs where stage = 'profile'") == 1  # normal workflow triggered


async def test_duplicates_and_resubmission(make_client, sf):
    c = make_client([FakeProvider()])
    body = {"target_domain": "codigix.co", "seed_urls": ["https://a.com/x", "https://a.com/x/", "a.com/x", "https://b.com/"]}
    r = (await c.post(URL, json=body)).json()
    assert r["seeds_queued"] == 2 and r["seeds_duplicate"] == 2
    again = (await c.post(URL, json=body)).json()
    assert again["seeds_queued"] == 0 and again["seeds_already_queued"] == 2
    assert await scalar(sf, "select count(*) from crawl_queue") == 2


async def test_seeds_ignore_batch_budget(make_client, sf):
    c = make_client([FakeProvider()], CRAWLEE_MAX_PAGES_PER_BATCH=2)
    seeds = [f"https://site{i}.com/p" for i in range(6)]
    assert (await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": seeds})).json()["seeds_queued"] == 6


@pytest.mark.parametrize("target", ["", "not a domain", "http://127.0.0.1/", "ftp://codigix.co", "localhost"])
async def test_invalid_target_domain(make_client, target):
    r = await make_client([FakeProvider()]).post(URL, json={"target_domain": target, "seed_urls": SEEDS})
    assert r.status_code == 422


async def test_invalid_seeds_are_reported_and_all_invalid_is_422(make_client, sf):
    c = make_client([FakeProvider()])
    r = await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": ["ftp://x.com/a", "http://10.0.0.1/", "good.com", "bad seed"]})
    assert r.status_code == 202 and r.json()["seeds_queued"] == 1 and len(r.json()["seeds_rejected"]) == 3
    r = await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": ["ftp://x.com/a", "http://10.0.0.1/"]})
    assert r.status_code == 422


@pytest.mark.parametrize("body", [{"seed_urls": ["a.com"]}, {"target_domain": "codigix.co"}, {"target_domain": "codigix.co", "seed_urls": []},
                                  {"target_domain": "codigix.co", "seed_urls": ["a.com"], "priority": 5},
                                  {"target_domain": "codigix.co", "seed_urls": ["a.com"], "crawl_config": {}},
                                  {"target_domain": "codigix.co", "seed_urls": "a.com"}])
async def test_missing_extra_or_malformed_fields_rejected(make_client, sf, body):
    r = await make_client([FakeProvider()]).post(URL, json=body)
    assert r.status_code == 422
    assert await scalar(sf, "select count(*) from crawl_queue") == 0


def test_parse_seed():
    assert parse_seed("Startup.com")[1] is True
    assert parse_seed("https://a.com/p?x=1")[1] is False
    with pytest.raises(ValueError):
        parse_seed("javascript:alert(1)")


# ---- GMB exclusion (seed ingestion only) ----
from app.services import seed_service  # noqa: E402
from app.utils.gmb import is_gmb_destination, is_gmb_share_candidate  # noqa: E402

GMB = ["https://share.google/VnL1zMYYWXcvRLm12", "https://share.google/PtMV6gL2kU7GJekZ", "https://share.google/HOIssKQhlLqNP86nx",
       "https://share.google/hvOAlBFKxtumTH3qH", "https://share.google/x4mggPXWwwg86GjKNkN"]


def _resolver(monkeypatch, final, outcome="resolved"):
    calls = []

    async def fake(url, *a, **k):
        calls.append(url)
        return [], (final if outcome == "resolved" else None), outcome
    monkeypatch.setattr(seed_service, "resolve_redirects", fake)
    return calls


async def test_confirmed_gmb_share_links_rejected_and_never_queued(make_client, sf, monkeypatch):
    _resolver(monkeypatch, "https://www.google.com/maps/place/Foo/@1,2,3z")
    c = make_client([FakeProvider()])
    r = await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": [*GMB, "https://example.com/about-us"]})
    assert r.status_code == 202 and r.json()["seeds_queued"] == 1
    assert [x["reason"] for x in r.json()["seeds_rejected"]] == ["excluded_gmb_link"] * 5
    assert await scalar(sf, "select count(*) from crawl_queue where url like '%share.google%'") == 0
    assert await scalar(sf, "select count(*) from crawl_queue") == 1


async def test_all_gmb_is_422_and_nothing_stored(make_client, sf, monkeypatch):
    _resolver(monkeypatch, "https://g.page/foo")
    r = await make_client([FakeProvider()]).post(URL, json={"target_domain": "codigix.co", "seed_urls": GMB})
    assert r.status_code == 422
    assert await scalar(sf, "select count(*) from crawl_queue") == 0


@pytest.mark.parametrize("final,outcome", [("https://example.org/page", "resolved"), (None, "unresolved:blocked_host")])
async def test_unrelated_or_unresolved_share_google_not_rejected(make_client, sf, monkeypatch, final, outcome):
    _resolver(monkeypatch, final, outcome)
    r = await make_client([FakeProvider()]).post(URL, json={"target_domain": "codigix.co", "seed_urls": [GMB[0]]})
    assert r.status_code == 202 and r.json()["seeds_rejected"] == []  # never labelled GMB either way
    if outcome == "resolved":  # confirmed ordinary destination: admitted as before
        assert r.json()["seeds_queued"] == 1 and await scalar(sf, "select count(*) from crawl_queue") == 1
    else:  # unresolved: not GMB, but not safe to crawl either: held for re-verification, original URL and reason kept
        assert r.json()["seeds_queued"] == 0 and r.json()["seeds_pending_verification"] == [{"seed": GMB[0], "reason": outcome}]
        assert await scalar(sf, "select count(*) from crawl_queue") == 0
        assert await scalar(sf, "select concat_ws('|', url, reason, status, attempts) from pending_seed_verifications") == f"{GMB[0]}|{outcome}|pending|1"


async def test_other_google_urls_not_filtered_and_not_resolved(make_client, sf, monkeypatch):
    calls = _resolver(monkeypatch, "https://www.google.com/maps/x")
    seeds = ["https://www.google.com/search?q=codigix", "https://maps.google.com/", "https://sites.google.com/view/foo", "https://example.com/x"]
    r = await make_client([FakeProvider()]).post(URL, json={"target_domain": "codigix.co", "seed_urls": seeds})
    assert r.status_code == 202 and r.json()["seeds_queued"] == 4 and calls == []


def test_gmb_helpers():
    assert all(is_gmb_share_candidate(u) for u in GMB)
    assert not is_gmb_share_candidate("https://share.google/") and not is_gmb_share_candidate("https://google.com/maps")
    assert is_gmb_destination("https://www.google.com/maps/place/x") and is_gmb_destination("https://g.page/foo")
    assert not is_gmb_destination("https://www.google.com/search?q=x") and not is_gmb_destination("https://example.com/maps")


def test_page_with_gmb_link_keeps_other_outlinks():
    from app.crawler.extractor import PageExtract, OutLink
    from app.core.config import Settings
    from app.services.crawl_service import Job, select_outlinks
    ex = PageExtract(source_url="https://example.com/about-us"); ex.outlinks = [OutLink("https://share.google/xxxxx", ""), OutLink("https://other.com/a", "")]
    job = Job(id=1, business_id=1, url="https://example.com/about-us", depth=0, provider="seed", retry_count=0, render_js=False,
              target_domain="codigix.co", keywords=[])
    got = [i.url for i in select_outlinks(ex, job, Settings(), "example.com", 1)]
    assert "https://other.com/a" in got

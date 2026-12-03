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

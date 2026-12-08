from datetime import UTC, datetime

from app.integrations.base import ProviderResult
from app.services import discovery_service as disc
from app.services import profile_service, query_service
from app.services.profile_service import BusinessProfileModel
from tests.conftest import FakeProvider, link, scalar
from tests.test_discovery import PAGES, good


async def test_start_is_202_idempotent_and_creates_business(make_client, sf):
    c = make_client([FakeProvider()])
    r = await c.post("/discovery/pipeline/https://www.newbiz.com/about/start")
    assert r.status_code == 202, r.text
    body = r.json()
    assert (body["status"], body["domain"]) == ("queued", "newbiz.com") and body["job_id"]
    assert await scalar(sf, "select count(*) from businesses") == 1
    again = await c.post("/discovery/pipeline/newbiz.com/start")
    assert again.status_code == 200 and again.json()["status"] == "already_running" and again.json()["job_id"] == body["job_id"]
    assert await scalar(sf, "select count(*) from pipeline_runs") == 1  # no duplicate job
    assert await scalar(sf, "select count(*) from businesses") == 1  # no duplicate business


async def test_start_seeds_verification_of_existing_backlinks_once(make_client, sf):
    p = FakeProvider("apibacklinks", [ProviderResult(backlinks=[link(src=f"https://s{i}.example{i}.org/p") for i in range(5)], received=5)])
    c = make_client([p])
    assert (await c.post("/discovery/onboard", json={"url": "codigix.co"})).status_code == 200
    r = (await c.post("/discovery/pipeline/codigix.co/start")).json()
    assert r["verification_urls_queued"] == 5
    assert await scalar(sf, "select count(*) from crawl_queue where provider = 'verification' and priority = 90") == 5
    again = (await c.post("/discovery/pipeline/codigix.co/start")).json()
    assert again["verification_urls_queued"] == 0 and await scalar(sf, "select count(*) from crawl_queue") == 5


async def test_status_urls_jobs_read_from_postgres(make_client, sf):
    p = FakeProvider("apibacklinks", [ProviderResult(backlinks=[link(src=f"https://s{i}.site{i}.org/p") for i in range(7)], received=7)])
    c = make_client([p])
    await c.post("/discovery/onboard", json={"url": "codigix.co"})
    await c.post("/discovery/pipeline/codigix.co/start")
    bid = await scalar(sf, "select id from businesses")
    prof = BusinessProfileModel.model_validate(good())
    async with sf() as s, s.begin():
        row, _ = await profile_service.save_profile(s, bid, prof, "llm", "m", PAGES, datetime.now(UTC))
        await query_service.save_queries(s, bid, row.profile_hash, [("a b c", "branded"), ("d e f", "service")], datetime.now(UTC))

    st = (await c.get("/discovery/pipeline/codigix.co/status")).json()
    assert st["domain"] == "codigix.co" and st["profile"]["version"] == 1 and st["profile"]["business_name"] == "Codigix"
    assert st["search_queries"] == {"pending": 2} and st["crawl_queue"] == {"pending": 7} and st["discovered_urls"] == 7
    assert st["backlinks_total"] == 7 and st["backlinks_by_status"] == {"new": 7}
    assert st["active_jobs"] == ["profile:queued"] and st["last_activity_at"] is not None

    page = (await c.get("/discovery/pipeline/codigix.co/urls", params={"page_size": 3, "page": 3})).json()
    assert page["pagination"] == {"page": 3, "page_size": 3, "total": 7, "total_pages": 3} and len(page["items"]) == 1
    first = (await c.get("/discovery/pipeline/https%3A%2F%2Fcodigix.co/urls", params={"page_size": 3})).json()["items"]
    assert [i["id"] for i in first] == sorted((i["id"] for i in first), reverse=True)
    assert first[0]["status"] == "pending" and first[0]["provider"] == "verification" and first[0]["discovered_via"] == ["verification: verify"]

    jobs = (await c.get("/discovery/pipeline/codigix.co/jobs")).json()
    assert jobs["pagination"]["total"] == 1 and jobs["items"][0]["stage"] == "profile" and jobs["items"][0]["status"] == "queued"


async def test_pipeline_routes_errors_and_no_provider_calls(make_client):
    p = FakeProvider()
    c = make_client([p])
    assert (await c.get("/discovery/pipeline/unknown.com/status")).status_code == 404
    assert (await c.get("/discovery/pipeline/unknown.com/urls")).status_code == 404
    assert (await c.get("/discovery/pipeline/unknown.com/jobs")).status_code == 404
    assert (await c.post("/discovery/pipeline/not_a_domain/start")).status_code == 422
    assert (await c.get("/discovery/pipeline/x.com/urls", params={"page_size": 5000})).status_code == 422
    assert p.calls == 0


async def test_backlink_route_exposes_new_fields_and_old_ones_unchanged(make_client, sf):
    c = make_client([FakeProvider("apibacklinks", [[link(src="https://blog.example.org/a", rel="nofollow", is_nofollow=True)]])])
    await c.post("/discovery/onboard", json={"url": "codigix.co"})
    item = (await c.get("/backlinks/codigix.co")).json()["items"][0]
    for k in ("id", "source_url", "destination_url", "source_domain", "destination_domain", "anchor_text", "rel_attributes",
              "link_type", "is_nofollow", "is_sponsored", "is_ugc", "first_seen", "last_seen"):
        assert k in item
    assert (item["status"], item["is_dofollow"], item["placement"], item["published_at"], item["is_sitewide"]) == ("new", False, None, None, False)
    assert (await c.delete("/businesses/codigix.co")).status_code == 202  # delete still removes everything, incl. new tables
    for t in ("business_profiles", "business_search_queries", "discovered_pages", "crawl_queue", "pipeline_runs", "backlink_verifications"):
        assert await scalar(sf, f"select count(*) from {t}") == 0


async def test_delete_removes_pipeline_data_too(make_client, sf):
    from app.services import crawl_service as svc
    from app.repositories import crawl_queue_repository as queue
    from tests.conftest import settings
    c = make_client([FakeProvider("apibacklinks", [[link()]])])
    await c.post("/discovery/onboard", json={"url": "codigix.co"})
    await c.post("/discovery/pipeline/codigix.co/start")
    bid = await scalar(sf, "select id from businesses")
    async with sf() as s, s.begin():
        await queue.enqueue(s, bid, [svc.make_item("https://x.site.org/p", provider="keenable", priority=70, depth=0, source_ref="q:1")],
                            datetime.now(UTC), settings())
        row, _ = await profile_service.save_profile(s, bid, BusinessProfileModel.model_validate(good()), "llm", "m", PAGES, datetime.now(UTC))
        await query_service.save_queries(s, bid, row.profile_hash, [("q one", "branded")], datetime.now(UTC))
    await c.post("/discovery/onboard", json={"url": "keep.com"})
    assert (await c.delete("/businesses/codigix.co")).status_code == 202
    for t in ("business_profiles", "business_search_queries", "discovered_pages", "discovered_page_sources", "crawl_queue", "pipeline_runs"):
        assert await scalar(sf, f"select count(*) from {t}") == 0, t
    assert await scalar(sf, "select count(*) from businesses") == 1


async def test_status_loop_fields_batches_pause_resume(make_client, sf):
    from datetime import timedelta
    from app.services import coordinator
    from tests.test_discovery import FakeKeenable, SearchHit, seed_profile
    c = make_client([FakeProvider()])
    await c.post("/discovery/pipeline/codigix.co/start")
    st = (await c.get("/discovery/pipeline/codigix.co/status")).json()
    assert st["pipeline_status"] == "PROFILING" and st["next_batch_status"] == "WAITING_FOR_PROFILE" and st["current_batch"] is None
    await seed_profile(sf, ["codigix seo", "codigix web"])
    k = FakeKeenable([SearchHit("T", "https://a.org/p", "s"), SearchHit("T", "https://b.org/p", "s")])
    now = datetime.now(UTC)
    await coordinator.coordinate_once(sf, __import__("tests.conftest", fromlist=["settings"]).settings(), None, k, now)
    await coordinator.coordinate_once(sf, __import__("tests.conftest", fromlist=["settings"]).settings(), None, k, now)
    st = (await c.get("/discovery/pipeline/codigix.co/status")).json()
    assert (st["pipeline_status"], st["current_batch"], st["current_query"], st["current_batch_status"]) == ("RUNNING", 1, "codigix seo", "CRAWLING")
    assert st["next_batch_status"] == "WAITING_FOR_CURRENT_BATCH" and st["search_queries_executed"] == 1
    assert (st["results_received"], st["unique_urls_discovered"], st["crawl_jobs_pending"], st["crawl_jobs_running"]) == (2, 2, 2, 0)
    b = (await c.get("/discovery/pipeline/codigix.co/batches")).json()
    assert b["pagination"]["total"] == 1 and b["items"][0]["query"] == "codigix seo" and b["items"][0]["unique_urls_discovered"] == 2
    paused = (await c.post("/discovery/pipeline/codigix.co/pause")).json()
    assert paused["pipeline_status"] == "PAUSED"
    assert (await c.get("/discovery/pipeline/codigix.co/status")).json()["pipeline_status"] == "PAUSED"
    assert (await c.post("/discovery/pipeline/codigix.co/resume")).json()["pipeline_status"] == "RUNNING"
    assert (await c.post("/discovery/pipeline/nope.com/pause")).status_code == 404

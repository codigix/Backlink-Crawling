"""DELETE /businesses/{domain} deletes exactly one business; extra path segments never reach the delete."""
import pytest

from tests.conftest import scalar
from tests.test_competitors import FakeProvider, comp_c, mk_business, own_link, rows_for, run_sync


@pytest.fixture
async def env(sf, make_client):
    c = make_client([FakeProvider()], GAP_CACHE_SECONDS=0)
    return sf, c


async def _seed(sf, c, biz, comps):
    await mk_business(sf, biz)
    await comp_c(c, sf, comps, biz=biz)


async def _wait_deleted(c, r):
    assert r.status_code == 202
    assert (await c.get(f"/businesses/delete-status/{r.json()['task_id']}")).json()["status"] == "deleted"


async def test_delete_removes_business_data_and_associations_keeps_shared_competitor(env):
    sf, c = env
    await _seed(sf, c, "business-a.com", ("shared.com", "only-a.com"))
    await _seed(sf, c, "business-b.com", ("shared.com",))
    await run_sync(sf, FakeProvider({"shared.com": rows_for(3, dst="https://shared.com/"), "only-a.com": rows_for(2, dst="https://only-a.com/")}))
    ida = await scalar(sf, "select id from businesses where domain='business-a.com'")
    idb = await scalar(sf, "select id from businesses where domain='business-b.com'")
    await own_link(sf, ida, "a-src.org")
    await own_link(sf, idb, "b-src.org")

    await _wait_deleted(c, await c.delete("/businesses/business-a.com"))

    assert await scalar(sf, "select count(*) from businesses where id=:i".replace(":i", str(ida))) == 0
    assert await scalar(sf, f"select count(*) from backlink_records where business_id={ida}") == 0
    assert await scalar(sf, f"select count(*) from business_competitors where business_id={ida}") == 0
    # business B, its link, its competitor association and the shared competitor + its backlinks survive
    assert await scalar(sf, f"select count(*) from businesses where id={idb}") == 1
    assert await scalar(sf, f"select count(*) from backlink_records where business_id={idb}") == 1
    assert await scalar(sf, f"select count(*) from business_competitors where business_id={idb}") == 1
    assert await scalar(sf, "select count(*) from competitor_domains where normalized_domain='shared.com'") == 1
    assert await scalar(sf, "select count(*) from competitor_backlinks cb join competitor_domains d on d.id=cb.competitor_domain_id "
                            "where d.normalized_domain='shared.com'") == 3
    # competitor-domain rows are not business-owned: existing behaviour keeps them even when no business uses them
    assert await scalar(sf, "select count(*) from competitor_domains where normalized_domain='only-a.com'") == 1


@pytest.mark.parametrize("tail", ["target-domains", "competitors", "random", "random/path"])
async def test_malformed_delete_paths_delete_nothing(env, tail):
    sf, c = env
    await _seed(sf, c, "codigix.co", ("comp1.com",))
    bid = await scalar(sf, "select id from businesses where domain='codigix.co'")
    await own_link(sf, bid, "src.org")
    before = {t: await scalar(sf, f"select count(*) from {t}") for t in ("businesses", "backlink_records", "business_competitors", "competitor_domains")}

    r = await c.delete(f"/businesses/codigix.co/{tail}")

    assert r.status_code in (404, 405), r.text
    assert "task_id" not in r.text
    assert {t: await scalar(sf, f"select count(*) from {t}") for t in before} == before
    assert await scalar(sf, "select status from businesses where domain='codigix.co'") != "deleting"
    from app.api.routes.businesses import _delete_tasks
    assert not _delete_tasks

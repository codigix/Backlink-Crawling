"""backlink-gap keyset pagination: `cursor` walks every page once, stays equal to the offset walk, and rejects bad cursors."""
import base64

from tests.test_competitors import FakeProvider, comp_c, env, expected_gap, gget, row, run_sync  # noqa: F401  (env = fixture)

URL = "/businesses/codigix.co/backlink-gap"


async def seed(env, n=45):
    sf, c, _ = env
    await comp_c(c, sf, ("big1.com", "big2.com"))
    # domain i has 1 + i%4 links (ties on backlinks_count across many domains); the last 10 are shared by both competitors
    big1 = [row(f"https://s{i:03d}.org/p{k}", "https://big1.com/") for i in range(n) for k in range(1 + i % 4)]
    big2 = [row(f"https://s{i:03d}.org/q", "https://big2.com/") for i in range(n - 10, n)]
    await run_sync(sf, FakeProvider({"big1.com": big1, "big2.com": big2}), COMPETITOR_JOBS_PER_TICK=2)


async def walk(c, sf, limit, **params):
    names, cur, pages = [], None, 0
    while True:
        j = (await gget(c, sf, URL, params={"limit": limit, **params, **({"cursor": cur} if cur else {})})).json()
        names += [i["referring_domain"] for i in j["items"]]
        pages += 1
        cur = j["pagination"]["next_cursor"]
        assert (cur is not None) == j["pagination"]["has_more"]
        if not cur:
            return names, j, pages


async def test_cursor_walk_equals_offset_walk_single_and_all(env):
    sf, c, _ = env
    await seed(env)
    for params in ({"competitor": "big1.com"}, {}):
        full = [i["referring_domain"] for i in (await gget(c, sf, URL, params={**params, "limit": 2000})).json()["items"]]
        names, last, pages = await walk(c, sf, 7, **params)
        assert names == full and len(set(names)) == len(names) == 45 and pages == 7  # no duplicates, none missing, same order
        assert last["pagination"]["total"] == 45 and last["pagination"]["offset"] == 42 and last["pagination"]["returned"] == 3
    assert set(names) == set(await expected_gap(sf))


async def test_cursor_exact_multiple_empty_and_offset_clients(env):
    sf, c, _ = env
    await seed(env, 20)
    names, _, pages = await walk(c, sf, 10, competitor="big1.com")  # total is an exact multiple of limit: no phantom empty page
    assert len(names) == 20 and pages == 2
    j = (await gget(c, sf, URL, params={"competitor": "big1.com", "limit": 5, "offset": 5})).json()  # legacy offset client unchanged
    assert j["pagination"]["offset"] == 5 and j["pagination"]["total"] == 20 and j["pagination"]["has_more"] and j["pagination"]["next_cursor"]
    assert (await gget(c, sf, URL, params={"competitor": "big2.com", "limit": 50})).json()["pagination"]["next_cursor"] is None
    assert (await gget(c, sf, URL, params={"competitor": "big2.com", "offset": 500})).json()["items"] == []


async def test_cursor_validation(env):
    sf, c, _ = env
    await seed(env, 20)
    cur = (await gget(c, sf, URL, params={"competitor": "big1.com", "limit": 5})).json()["pagination"]["next_cursor"]
    for bad in ("garbage", base64.urlsafe_b64encode(b'{"s":"c1"}').decode(), ""):
        r = await gget(c, sf, URL, params={"competitor": "big1.com", "cursor": bad})
        assert r.status_code == (200 if bad == "" else 422)
    assert (await gget(c, sf, URL, params={"competitor": "big2.com", "cursor": cur})).status_code == 422  # other competitor's cursor
    assert (await gget(c, sf, URL, params={"cursor": cur})).status_code == 422  # single-scope cursor on the all-scope
    assert (await gget(c, sf, URL, params={"competitor": "big1.com", "cursor": cur, "offset": 5})).status_code == 422
    assert (await gget(c, sf, URL, params={"competitor": "big1.com", "cursor": cur, "limit": 0})).status_code == 422
    assert (await gget(c, sf, URL, params={"competitor": "big1.com", "cursor": "x" * 600})).status_code == 422

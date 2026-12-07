"""Manual increments vs provider recounts: every writer of the derived counters holds the per-business counter lock, so the stored
editorial backlink_count equals an independent recount whichever commits first. Overlap is forced with events and by waiting until
the second writer is really blocked on the lock (pg_locks), not by sleeping."""
import asyncio

import httpx
from sqlalchemy import select, text

from app.main import create_app
from app.models import Business
from app.repositories import backlink_repository as repo
from app.services import sync_service
from tests.conftest import FakeProvider, link, settings
from tests.test_competitors import mk_business

T = "https://codigix.co/"
EDI = "placement IN ('CONTENT','UNKNOWN') AND NOT is_sitewide"


async def rows(sf, sql, **p):
    async with sf() as s:
        return [dict(r._mapping) for r in (await s.execute(text(sql), p))]


async def state(sf, bid):
    b = (await rows(sf, "select backlink_count, referring_domain_count from businesses where id=:b", b=bid))[0]
    t = (await rows(sf, f"select count(*) filter (where {EDI}) editorial, count(distinct source_domain) rd, count(*) total, count(distinct fingerprint) uniq from backlink_records where business_id=:b", b=bid))[0]
    rd = {r["referring_domain"]: r["backlinks_count"] for r in await rows(sf, "select referring_domain, backlinks_count from referring_domains where business_id=:b", b=bid)}
    trd = {r["d"]: r["n"] for r in await rows(sf, "select source_domain d, count(*) n from backlink_records where business_id=:b group by 1", b=bid)}
    return b, t, rd == trd


async def blocked_on_lock(sf, timeout=10.0):
    async def poll():
        while (await rows(sf, "select count(*) n from pg_locks where locktype='advisory' and not granted"))[0]["n"] < 1:
            await asyncio.sleep(0.02)
    await asyncio.wait_for(poll(), timeout)


def manual(c, *urls, placement="content"):
    return c.post("/backlinks/manual", json={"backlinks": [{"backlink_url": u, "target_url": T, "placement": placement} for u in urls]})


async def provider_sync(sf, bid, links, name="fake"):
    async with sf() as s:
        biz = (await s.execute(select(Business).where(Business.id == bid))).scalar_one()
    return await sync_service.run_sync(sf, settings(), [FakeProvider(name=name, script=[links])], biz, "refresh")


async def setup(sf):
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(settings(), [FakeProvider()], sf)), base_url="http://test")
    bid = await mk_business(sf)
    assert (await manual(c, "https://base.example.com/a")).json()["summary"]["inserted"] == 1
    return c, bid


async def test_manual_commits_first_then_provider_recount(sf, monkeypatch):
    c, bid = await setup(sf)
    a_inserted, release_a = asyncio.Event(), asyncio.Event()
    real = repo.insert_manual_backlinks

    async def held(*a, **k):
        out = await real(*a, **k)
        a_inserted.set()
        await release_a.wait()  # manual transaction stays open (counter lock held) until the provider is blocked behind it
        return out
    monkeypatch.setattr(repo, "insert_manual_backlinks", held)
    ta = asyncio.create_task(manual(c, "https://second.example.org/x"))
    await a_inserted.wait()
    tb = asyncio.create_task(provider_sync(sf, bid, [link("https://base.example.com/a", T), link("https://prov.example.net/p", T)]))
    await blocked_on_lock(sf)
    release_a.set()
    ra, sb = await asyncio.gather(ta, tb)
    assert ra.json()["summary"]["inserted"] == 1 and sb.status == "success"
    b, t, rd_ok = await state(sf, bid)
    print("manual first:", b, t)
    assert b["backlink_count"] == t["editorial"] == 2 and t["total"] == t["uniq"] == 3 and rd_ok and b["referring_domain_count"] == t["rd"] == 3


async def test_provider_commits_first_then_manual_increment(sf, monkeypatch):
    c, bid = await setup(sf)
    b_in, release_b = asyncio.Event(), asyncio.Event()
    real = repo.upsert_backlinks

    async def held(*a, **k):
        out = await real(*a, **k)
        b_in.set()
        await release_b.wait()  # provider transaction (counter lock + uncommitted rows) stays open until manual is blocked behind it
        return out
    monkeypatch.setattr(repo, "upsert_backlinks", held)
    tb = asyncio.create_task(provider_sync(sf, bid, [link("https://base.example.com/a", T), link("https://prov.example.net/p", T)]))
    await b_in.wait()
    ta = asyncio.create_task(manual(c, "https://second.example.org/x"))
    await blocked_on_lock(sf)
    release_b.set()
    sb, ra = await asyncio.gather(tb, ta)
    assert ra.json()["summary"]["inserted"] == 1 and sb.status == "success"
    b, t, rd_ok = await state(sf, bid)
    print("provider first:", b, t)
    assert b["backlink_count"] == t["editorial"] == 2 and t["total"] == t["uniq"] == 3 and rd_ok


async def test_many_concurrent_manual_duplicate_and_provider_operations(sf):
    c, bid = await setup(sf)
    for rnd in range(4):
        ops = [manual(c, f"https://r{rnd}-a.example.org/x", f"https://r{rnd}-b.example.org/x"),
               manual(c, f"https://r{rnd}-a.example.org/x", f"https://r{rnd}-c.example.org/x"),  # overlaps the first request
               manual(c, f"https://r{rnd}-d.example.org/x", placement="footer"),
               provider_sync(sf, bid, [link(f"https://r{rnd}-p.example.net/p", T)]),
               provider_sync(sf, bid, [link("https://base.example.com/a", T)], name="fake2")]  # one running sync per provider is a DB rule
        res = await asyncio.gather(*ops)
        assert all(r.status_code == 200 for r in res[:3]) and all(r.status == "success" for r in res[3:])
        b, t, rd_ok = await state(sf, bid)
        assert b["backlink_count"] == t["editorial"] and rd_ok and t["total"] == t["uniq"], (rnd, b, t)
    assert b["backlink_count"] == 1 + 4 * 3 and b["referring_domain_count"] == t["rd"]


async def test_every_counter_writer_takes_the_same_lock_before_writing(sf):
    """Audit: manual submit, provider persist and crawler finalize each take pg_advisory_xact_lock(ns, business_id) - same key - before
    their first link-row / counter write."""
    from datetime import UTC, datetime

    from sqlalchemy import event

    from app.services import crawl_service
    c, bid = await setup(sf)
    log: list = []
    eng = sf.kw["bind"].sync_engine

    def rec(conn, cur, st, params, ctx, many):
        log.append((" ".join(st.split())[:90], params))
    event.listen(eng, "before_cursor_execute", rec)
    WRITES = ("INSERT INTO backlink_records", "UPDATE backlink_records", "UPDATE businesses", "INSERT INTO referring_domains")

    async def audited(label, coro):
        log.clear()
        await coro
        idx_lock = [i for i, (st, _) in enumerate(log) if "pg_advisory_xact_lock" in st]
        idx_write = [i for i, (st, _) in enumerate(log) if st.startswith(WRITES)]
        assert idx_lock and idx_write and min(idx_lock) < min(idx_write), (label, [s for s, _ in log][:12])
        keys = {tuple(p) if isinstance(p, (list, tuple)) else tuple(sorted(p.items())) for st, p in log if "pg_advisory_xact_lock" in st}
        assert len(keys) == 1, (label, keys)  # one lock key (namespace, business id), identical across writers
        return keys.pop()

    k1 = await audited("manual", manual(c, "https://audit.example.org/x"))
    k2 = await audited("provider", provider_sync(sf, bid, [link("https://audit2.example.net/p", T)]))
    k3 = await audited("crawler finalize", crawl_service.finalize_business(sf, settings(), bid, datetime.now(UTC)))
    assert len({str(k1), str(k2), str(k3)}) == 1, (k1, k2, k3)

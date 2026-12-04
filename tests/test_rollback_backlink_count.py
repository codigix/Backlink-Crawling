"""scripts/rollback_backlink_count.sql restores pre-Phase-3 counter semantics and keeps links created after deployment."""
from pathlib import Path
from sqlalchemy import text
from tests.conftest import scalar, settings
from tests.test_backlink_counting import crawl, A
from tests.test_crawl_ingest import NOW, business
from app.services import crawl_service as svc

SQL = Path("scripts/rollback_backlink_count.sql").read_text()

async def run_rollback(sf):
    body = "\n".join(l for l in SQL.splitlines() if not l.startswith("--") and l.strip() not in ("BEGIN;", "COMMIT;"))
    async with sf() as s, s.begin():
        for stmt in [x for x in body.split(";") if x.strip()]:
            r = await s.execute(text(stmt))
    return r.all()

async def test_rollback(sf):
    bid = await business(sf)
    await crawl(sf, bid, 1, f"<article>{A}</article>")
    await crawl(sf, bid, 2, f"<footer>{A}</footer>", "two.org")
    await crawl(sf, bid, 3, f"<aside>{A}</aside>", "three.org")
    await svc.finalize_business(sf, settings(), bid, NOW)
    assert await scalar(sf, "select backlink_count from businesses") == 1          # new semantics
    await crawl(sf, bid, 4, f"<article>{A}</article>", "post-deploy.org")           # link created after deployment
    await crawl(sf, bid, 5, f"<header>{A}</header>", "post2.org")
    before = await scalar(sf, "select count(*) from backlink_records")
    assert await run_rollback(sf) == []                                             # verify select returns no mismatch
    assert await scalar(sf, "select backlink_count from businesses") == before == 5  # old semantics: all links incl. post-deploy
    assert await scalar(sf, "select count(*) from backlink_records") == before       # no link lost
    assert await run_rollback(sf) == []                                              # idempotent
    await svc.finalize_business(sf, settings(), bid, NOW)                            # roll forward again
    assert await scalar(sf, "select backlink_count from businesses") == 2

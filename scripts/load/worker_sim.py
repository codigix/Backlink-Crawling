"""Simulated crawler workers for load tests: N OS processes, each running the REAL queue.lease / crawl_service.store_page /
finalize_business code against the DB, with the network replaced by a short sleep. Usage:
  python worker_sim.py --workers 4 --seconds 60 [--concurrency 10] [--pages-per-finalize 40]
Prints one JSON line: pages stored, pages/s, errors. Uses BF_DATABASE_URL (must be a scratch DB)."""
import argparse, asyncio, json, multiprocessing as mp, os, random, sys, time
from datetime import UTC, datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from app.crawler import compat  # noqa: F401,E402
from app.core.config import Settings  # noqa: E402
from app.core.database import make_engine, make_session_factory  # noqa: E402
from app.crawler.extractor import ExtractedLink, OutLink, PageExtract  # noqa: E402
from app.repositories import crawl_queue_repository as queue  # noqa: E402
from app.services import crawl_service as svc  # noqa: E402


def _page(job, i):
    src = job.url
    links = [ExtractedLink(target_url=f"https://{job.target_domain}/p{random.randint(0, 50)}", tag="a", link_kind="TEXT",
                           anchor_text="anchor", anchor_norm="anchor", rel_tokens=[], is_nofollow=False, is_sponsored=False,
                           is_ugc=False, is_dofollow=True, placement="CONTENT") for _ in range(2)]
    outs = [OutLink(url=f"https://n{random.randint(0, 5000)}.example/x/{random.randint(0, 10**9)}", anchor="a") for _ in range(20)]
    return PageExtract(source_url=src, title="t", backlinks=links, outlinks=outs, anchors_total=22)


async def one_worker(wid, seconds, conc, fin_every, out):
    s = Settings(_env_file=None, SCHEDULER_ENABLED=False, CRAWLEE_HOST_MIN_INTERVAL=0)
    eng = make_engine(s, **{"pool_size": int(os.environ.get("WORKER_POOL", s.db_pool_size)), "max_overflow": 0})
    sf = make_session_factory(eng)
    worker_id = f"sim-{os.getpid()}"
    end, pages, errs, seen = time.time() + seconds, 0, 0, {}
    sem = asyncio.Semaphore(conc)

    async def do(job):
        nonlocal pages, errs
        async with sem:
            await asyncio.sleep(random.uniform(0.05, 0.3))  # "network"
            try:
                await svc.store_page(sf, s, job, requested_url=job.url, ex=_page(job, 0), status=200, worker_id=worker_id,
                                     now=datetime.now(UTC))
                pages += 1
                seen[job.business_id] = seen.get(job.business_id, 0) + 1
            except Exception:
                errs += 1
    while time.time() < end:
        now = datetime.now(UTC)
        async with sf() as ss, ss.begin():
            rows = await queue.lease(ss, worker_id, now, s)
            snap = [(r.id, r.business_id, r.url, r.depth, r.provider, r.retry_count, r.render_js, r.batch_id, r.lease_gen) for r in rows]
            ctx = await svc.load_job_context(ss, {r[1] for r in snap}) if snap else {}
        jobs = [svc.Job(id=i, business_id=b, url=u, depth=d, provider=p, retry_count=rc, render_js=js, target_domain=ctx[b][0],
                        keywords=ctx[b][1], aliases=ctx[b][2], batch_id=bt, lease_gen=lg) for i, b, u, d, p, rc, js, bt, lg in snap if b in ctx]
        if not jobs:
            await asyncio.sleep(1)
            continue
        await asyncio.gather(*(do(j) for j in jobs))
        for b, n in list(seen.items()):
            if n >= fin_every:
                seen[b] = 0
                try:
                    await svc.finalize_business(sf, s, b, datetime.now(UTC))
                except Exception:
                    errs += 1
    await eng.dispose()
    out.put((pages, errs))


def proc(wid, seconds, conc, fin_every, out):
    asyncio.run(one_worker(wid, seconds, conc, fin_every, out))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--concurrency", type=int, default=10)
    ap.add_argument("--pages-per-finalize", type=int, default=40)
    a = ap.parse_args()
    q = mp.Queue()
    ps = [mp.Process(target=proc, args=(i, a.seconds, a.concurrency, a.pages_per_finalize, q)) for i in range(a.workers)]
    t0 = time.time()
    [p.start() for p in ps]
    res = [q.get() for _ in ps]
    [p.join() for p in ps]
    dt = time.time() - t0
    pages = sum(r[0] for r in res)
    print(json.dumps({"workers": a.workers, "pages": pages, "errors": sum(r[1] for r in res), "pages_per_s": round(pages / dt, 1)}))

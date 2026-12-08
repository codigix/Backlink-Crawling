"""Real two-OS-process PostgreSQL lease-fencing tests against the isolated restored database `bf_fencing_real_e2e`."""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from bs4 import BeautifulSoup
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import Settings
from app.crawler.extractor import extract_page
from app.models.business import Business
from app.models.scheduler import ExecutionTurn
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc

# Fail closed: this test INSERTs/DELETEs a business, so it only ever talks to a loopback copy named exactly bf_fencing_real_e2e,
# given by BF_FENCING_TEST_DATABASE_URL. It never reads BF_DATABASE_URL / DATABASE_URL / API_DATABASE_URL / WORKER_DATABASE_URL.
REAL_FENCING_DB = "bf_fencing_real_e2e"
FENCING_URL_ENV = "BF_FENCING_TEST_DATABASE_URL"
LOOPBACK_HOSTS = ("localhost", "127.0.0.1", "::1")
# Default = the restored 0019 copy. Override to run against a clone migrated to head (the new code reads 0025 columns).
EXPECTED_REV = os.environ.get("BF_FENCING_REV", "0019")
BASELINE_TABLES = (
    "businesses",
    "crawl_queue",
    "backlink_records",
    "backlink_observations",
    "crawl_attempts",
    "discovery_batches",
    "business_profiles",
)


def fencing_db_url(env: Any = os.environ) -> str | None:
    """None when the dedicated URL is unset (caller skips); ValueError (never containing the URL) when it is unsafe."""
    raw = env.get(FENCING_URL_ENV)
    if not raw:
        return None
    try:
        u = make_url(raw)
    except Exception:  # noqa: BLE001 - the parser's message can echo the URL
        raise ValueError(f"{FENCING_URL_ENV} is not a valid database URL") from None
    if u.host not in LOOPBACK_HOSTS:
        raise ValueError(f"{FENCING_URL_ENV} host must be one of {LOOPBACK_HOSTS}, got {u.host!r}")
    if u.database != REAL_FENCING_DB:
        raise ValueError(f"{FENCING_URL_ENV} database must be exactly {REAL_FENCING_DB!r}, got {u.database!r}")
    return raw


def _settings(db_url: str, *, lease_seconds: int = 2) -> Settings:
    return Settings(
        _env_file=None,
        BF_DATABASE_URL=db_url,
        SCHEDULER_ENABLED=True,
        CRAWLEE_LEASE_SECONDS=lease_seconds,
        CRAWLEE_HOST_MIN_INTERVAL=0,
        http_backoff_base_seconds=0,
        http_max_attempts=3,
    )


def _make_sf(db_url: str):
    engine = create_async_engine(db_url, poolclass=NullPool)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


def _job_to_dict(job: svc.Job) -> dict[str, Any]:
    return {
        "id": job.id,
        "business_id": job.business_id,
        "url": job.url,
        "depth": job.depth,
        "provider": job.provider,
        "retry_count": job.retry_count,
        "render_js": job.render_js,
        "target_domain": job.target_domain,
        "keywords": list(job.keywords),
        "batch_id": job.batch_id,
        "lease_gen": job.lease_gen,
    }


def _job_from_dict(data: dict[str, Any]) -> svc.Job:
    return svc.Job(**data)


def _extract_link(url: str, target_domain: str):
    html = f'<html><body><article><a href="https://{target_domain}/">Target</a></article></body></html>'
    return extract_page(BeautifulSoup(html, "lxml"), url, target_domain, datetime.now(UTC), use_htmldate=False)


async def _wait_until_expired(sf, queue_id: int) -> None:
    while True:
        async with sf() as s:
            expired = (
                await s.execute(
                    text("SELECT lease_expires_at < clock_timestamp() FROM crawl_queue WHERE id = :id"),
                    {"id": queue_id},
                )
            ).scalar_one()
        if expired:
            return
        await asyncio.sleep(0.05)


async def _wait_until_lock_waiter(sf, locker_pg_pid: int, waiter_pg_pid: int) -> None:
    while True:
        async with sf() as s:
            waiting = (
                await s.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE pid = :wpid AND wait_event_type = 'Lock' AND state = 'active'"
                    ),
                    {"wpid": waiter_pg_pid},
                )
            ).scalar_one()
            locker_exists = (
                await s.execute(text("SELECT count(*) FROM pg_stat_activity WHERE pid = :lpid"), {"lpid": locker_pg_pid})
            ).scalar_one()
        assert locker_exists == 1
        if waiting == 1:
            return
        await asyncio.sleep(0.05)


# ---------------- Child process entrypoints (top-level for Windows spawn) ----------------

def _proc_lease_then_store(
    db_url: str,
    worker_id: str,
    lease_seconds: int,
    recover_first: bool,
    leased_q: multiprocessing.Queue,
    proceed_ev: Any,
    result_q: multiprocessing.Queue,
) -> None:
    async def run() -> None:
        engine, sf = _make_sf(db_url)
        try:
            st = _settings(db_url, lease_seconds=lease_seconds)
            async with sf() as s, s.begin():
                pg_pid = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                db_now = (await s.execute(text("SELECT clock_timestamp()"))).scalar_one()
                if recover_first:
                    await queue.recover_and_schedule(s, db_now, st)
                rows = await queue.lease(s, worker_id, db_now, st)
                ctx = await svc.load_job_context(s, {r.business_id for r in rows}) if rows else {}
            assert len(rows) == 1, f"expected 1 leased row, got {len(rows)}"
            r = rows[0]
            job = svc.Job(
                id=r.id,
                business_id=r.business_id,
                url=r.url,
                depth=r.depth,
                provider=r.provider,
                retry_count=r.retry_count,
                render_js=r.render_js,
                target_domain=ctx[r.business_id][0],
                keywords=ctx[r.business_id][1],
                aliases=ctx[r.business_id][2],
                batch_id=r.batch_id,
                lease_gen=r.lease_gen,
            )
            leased_q.put((os.getpid(), pg_pid, _job_to_dict(job)))
            await asyncio.to_thread(proceed_ev.wait, 30)
            res = await svc.store_page(
                sf,
                st,
                job,
                requested_url=job.url,
                ex=_extract_link(job.url, job.target_domain),
                status=200,
                worker_id=worker_id,
                now=datetime.now(UTC),
            )
            result_q.put((os.getpid(), pg_pid, res))
        finally:
            await engine.dispose()

    asyncio.run(run())


def _proc_store_stale_job(
    db_url: str,
    worker_id: str,
    job_dict: dict[str, Any],
    barrier_or_ev: Any,
    use_barrier: bool,
    also_fail: bool,
    result_q: multiprocessing.Queue,
) -> None:
    async def run() -> None:
        engine, sf = _make_sf(db_url)
        try:
            st = _settings(db_url)
            job = _job_from_dict(job_dict)
            async with sf() as s:
                pg_pid = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            if use_barrier:
                await asyncio.to_thread(barrier_or_ev.wait, 30)
            else:
                await asyncio.to_thread(barrier_or_ev.wait, 30)
            fail_res = None
            if also_fail:
                fail_res = await svc.store_failure(
                    sf,
                    st,
                    job,
                    requested_url=job.url,
                    outcome="http_transient",
                    status=500,
                    error="HTTP 500",
                    worker_id=worker_id,
                    now=datetime.now(UTC),
                )
            store_res = await svc.store_page(
                sf,
                st,
                job,
                requested_url=job.url,
                ex=_extract_link(job.url, job.target_domain),
                status=200,
                worker_id=worker_id,
                now=datetime.now(UTC),
            )
            result_q.put((os.getpid(), pg_pid, fail_res, store_res))
        finally:
            await engine.dispose()

    asyncio.run(run())


def _proc_lock_holder(
    db_url: str,
    queue_id: int,
    locked_q: multiprocessing.Queue,
    release_ev: Any,
) -> None:
    async def run() -> None:
        engine, sf = _make_sf(db_url)
        try:
            async with sf() as s, s.begin():
                pg_pid = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                await s.execute(text("SELECT id FROM crawl_queue WHERE id = :id FOR UPDATE"), {"id": queue_id})
                locked_q.put((os.getpid(), pg_pid))
                await asyncio.to_thread(release_ev.wait, 30)
        finally:
            await engine.dispose()

    asyncio.run(run())


def _proc_store_after_pid_report(
    db_url: str,
    worker_id: str,
    job_dict: dict[str, Any],
    pid_q: multiprocessing.Queue,
    result_q: multiprocessing.Queue,
) -> None:
    async def run() -> None:
        engine, sf = _make_sf(db_url)
        try:
            st = _settings(db_url)
            job = _job_from_dict(job_dict)
            # NullPool opens a new connection per transaction, so run inside one explicit session to keep the same pg_backend_pid
            async with sf() as s, s.begin():
                pg_pid = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                pid_q.put((os.getpid(), pg_pid))
                ok = await queue.hold(s, job.id, worker_id, job.lease_gen)  # type: ignore[arg-type]
            # Also confirm full service write rejects once unlocked
            store_res = await svc.store_page(
                sf,
                st,
                job,
                requested_url=job.url,
                ex=_extract_link(job.url, job.target_domain),
                status=200,
                worker_id=worker_id,
                now=datetime.now(UTC),
            )
            result_q.put((os.getpid(), pg_pid, ok, store_res))
        finally:
            await engine.dispose()

    asyncio.run(run())


# ---------------- Isolated real-DB test fixture ----------------

@pytest.fixture
async def real_db_probe():
    try:
        db_url = fencing_db_url()  # validated before any engine exists
    except ValueError as e:
        pytest.fail(str(e))
    if db_url is None:
        pytest.skip(f"set {FENCING_URL_ENV} to a loopback postgres URL for {REAL_FENCING_DB} to run the multiprocess fencing tests")
    engine, sf = _make_sf(db_url)
    tag = uuid.uuid4().hex[:8]
    domain = f"fencing-e2e-{tag}.example.com"
    url = f"https://probe-{tag}.example.org/post/1"
    bid: int | None = None
    try:
        async with sf() as s:
            rev = (await s.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
            assert rev == EXPECTED_REV, f"Unexpected revision on {REAL_FENCING_DB}: {rev}"
            before_counts = {
                t: (await s.execute(text(f"SELECT count(*) FROM {t}"))).scalar_one() for t in BASELINE_TABLES
            }

        async with sf() as s, s.begin():
            biz = Business(domain=domain, original_url=f"https://{domain}", normalized_domain=domain, business_name="Fencing Probe")
            s.add(biz)
            await s.flush()
            bid = biz.id
            now = (await s.execute(text("SELECT clock_timestamp()"))).scalar_one()
            s.add(ExecutionTurn(business_id=bid, status="active", budget_s=10800.0, used_s=0.0, started_at=now, last_accounted_at=now))
            item = svc.make_item(url, provider="keenable", priority=70, depth=0, source_ref="q:probe")
            assert item is not None
            await queue.enqueue(s, bid, [item], now, _settings(db_url))
            qid = (await s.execute(text("SELECT id FROM crawl_queue WHERE business_id = :b"), {"b": bid})).scalar_one()

        yield db_url, sf, bid, qid, domain, url
    finally:
        if bid is not None:
            async with sf() as s, s.begin():
                await s.execute(text("DELETE FROM businesses WHERE id = :b"), {"b": bid})
        async with sf() as s:
            after_counts = {
                t: (await s.execute(text(f"SELECT count(*) FROM {t}"))).scalar_one() for t in BASELINE_TABLES
            }
        await engine.dispose()
        assert after_counts == before_counts, f"Baseline mutation detected: {before_counts} -> {after_counts}"


async def _row_summary(sf, qid: int) -> tuple[str, str | None, int, int]:
    async with sf() as s:
        r = (await s.execute(text("SELECT status, lease_owner, lease_gen, retry_count FROM crawl_queue WHERE id = :i"), {"i": qid})).one()
        return r.status, r.lease_owner, r.lease_gen, r.retry_count


async def _probe_counts(sf, bid: int) -> tuple[int, int, int, int, int]:
    queries = (
        "SELECT count(*) FROM backlink_records WHERE business_id = :b",
        "SELECT count(*) FROM backlink_observations o JOIN backlink_records r ON r.id = o.backlink_id WHERE r.business_id = :b",
        "SELECT count(*) FROM backlink_verifications v JOIN crawl_attempts a ON a.id = v.attempt_id WHERE a.business_id = :b",
        "SELECT count(*) FROM crawl_attempts WHERE business_id = :b",
        "SELECT count(*) FROM crawl_queue WHERE business_id = :b",
    )
    async with sf() as s:
        return tuple([(await s.execute(text(sql), {"b": bid})).scalar_one() for sql in queries])  # type: ignore[return-value]


# ---------------- Process Tests A-E ----------------

async def test_mp_a_expired_lease_rejected_before_recovery(real_db_probe):
    db_url, sf, bid, qid, _, _ = real_db_probe
    ctx = multiprocessing.get_context("spawn")
    leased_q: multiprocessing.Queue = ctx.Queue()
    result_q: multiprocessing.Queue = ctx.Queue()
    proceed_ev = ctx.Event()

    pa = ctx.Process(target=_proc_lease_then_store, args=(db_url, "mp-A", 1, False, leased_q, proceed_ev, result_q))
    pa.start()
    try:
        pid_a1, _pg_a1, job_a = await asyncio.to_thread(leased_q.get, True, 30)
        assert job_a["id"] == qid and job_a["lease_gen"] == 1
        await _wait_until_expired(sf, qid)  # lease expires; NO recover_and_schedule() run
        proceed_ev.set()
        pid_a2, _, res_a = await asyncio.to_thread(result_q.get, True, 30)
        assert pid_a1 == pid_a2
        assert res_a.get("stale") == 1 and res_a["backlinks"] == 0
        assert await _row_summary(sf, qid) == ("leased", "mp-A", 1, 0)
        assert await _probe_counts(sf, bid) == (0, 0, 0, 0, 1)
    finally:
        pa.join(timeout=15)
        assert pa.exitcode == 0


async def test_mp_b_reclaimed_lease_rejects_old_and_commits_new(real_db_probe):
    db_url, sf, bid, qid, _, _ = real_db_probe
    ctx = multiprocessing.get_context("spawn")
    leased_a: multiprocessing.Queue = ctx.Queue()
    res_a_q: multiprocessing.Queue = ctx.Queue()
    leased_b: multiprocessing.Queue = ctx.Queue()
    res_b_q: multiprocessing.Queue = ctx.Queue()
    ev_a = ctx.Event()
    ev_b = ctx.Event()

    pa = ctx.Process(target=_proc_lease_then_store, args=(db_url, "mp-A", 1, False, leased_a, ev_a, res_a_q))
    pa.start()
    pb = None
    try:
        pid_a, _, job_a = await asyncio.to_thread(leased_a.get, True, 30)
        await _wait_until_expired(sf, qid)

        pb = ctx.Process(target=_proc_lease_then_store, args=(db_url, "mp-B", 30, True, leased_b, ev_b, res_b_q))
        pb.start()
        pid_b, _, job_b = await asyncio.to_thread(leased_b.get, True, 30)
        assert pid_a != pid_b
        assert job_b["id"] == qid and job_b["lease_gen"] > job_a["lease_gen"]

        ev_a.set()
        _, _, res_a = await asyncio.to_thread(res_a_q.get, True, 30)
        assert res_a.get("stale") == 1
        assert await _probe_counts(sf, bid) == (0, 0, 0, 0, 1)

        ev_b.set()
        _, _, res_b = await asyncio.to_thread(res_b_q.get, True, 30)
        assert res_b["backlinks"] == 1 and res_b["inserted"] == 1
        assert await _row_summary(sf, qid) == ("completed", None, job_b["lease_gen"], 0)
        assert await _probe_counts(sf, bid) == (1, 1, 1, 1, 1)
    finally:
        pa.join(timeout=15)
        if pb is not None:
            pb.join(timeout=15)
        assert pa.exitcode == 0 and (pb is None or pb.exitcode == 0)


async def test_mp_c_same_worker_reacquisition_rejects_a1_commits_a2(real_db_probe):
    db_url, sf, bid, qid, _, _ = real_db_probe
    ctx = multiprocessing.get_context("spawn")
    leased_1: multiprocessing.Queue = ctx.Queue()
    res_1_q: multiprocessing.Queue = ctx.Queue()
    leased_2: multiprocessing.Queue = ctx.Queue()
    res_2_q: multiprocessing.Queue = ctx.Queue()
    ev_1 = ctx.Event()
    ev_2 = ctx.Event()

    p1 = ctx.Process(target=_proc_lease_then_store, args=(db_url, "same-worker", 1, False, leased_1, ev_1, res_1_q))
    p1.start()
    p2 = None
    try:
        pid_1, _, job_a1 = await asyncio.to_thread(leased_1.get, True, 30)
        await _wait_until_expired(sf, qid)

        p2 = ctx.Process(target=_proc_lease_then_store, args=(db_url, "same-worker", 30, True, leased_2, ev_2, res_2_q))
        p2.start()
        pid_2, _, job_a2 = await asyncio.to_thread(leased_2.get, True, 30)
        assert pid_1 != pid_2 and job_a2["lease_gen"] > job_a1["lease_gen"]

        ev_1.set()
        _, _, res_a1 = await asyncio.to_thread(res_1_q.get, True, 30)
        assert res_a1.get("stale") == 1
        assert await _probe_counts(sf, bid) == (0, 0, 0, 0, 1)

        ev_2.set()
        _, _, res_a2 = await asyncio.to_thread(res_2_q.get, True, 30)
        assert res_a2["backlinks"] == 1
        assert await _row_summary(sf, qid) == ("completed", None, job_a2["lease_gen"], 0)
        assert await _probe_counts(sf, bid) == (1, 1, 1, 1, 1)
    finally:
        p1.join(timeout=15)
        if p2 is not None:
            p2.join(timeout=15)
        assert p1.exitcode == 0 and (p2 is None or p2.exitcode == 0)


async def test_mp_d_row_lock_wait_beyond_expiry_evaluates_db_clock_after_lock(real_db_probe):
    db_url, sf, bid, qid, domain, _url = real_db_probe
    st = _settings(db_url, lease_seconds=2)
    async with sf() as s, s.begin():
        db_now = (await s.execute(text("SELECT clock_timestamp()"))).scalar_one()
        [r] = await queue.lease(s, "mp-A", db_now, st)
    job = svc.Job(
        id=r.id, business_id=r.business_id, url=r.url, depth=r.depth, provider=r.provider,
        retry_count=r.retry_count, render_js=r.render_js, target_domain=domain, keywords=[], lease_gen=r.lease_gen,
    )

    ctx = multiprocessing.get_context("spawn")
    locked_q: multiprocessing.Queue = ctx.Queue()
    pid_q: multiprocessing.Queue = ctx.Queue()
    res_q: multiprocessing.Queue = ctx.Queue()
    release_ev = ctx.Event()

    p_lock = ctx.Process(target=_proc_lock_holder, args=(db_url, qid, locked_q, release_ev))
    p_lock.start()
    p_wait = None
    try:
        pid_lock, pg_lock = await asyncio.to_thread(locked_q.get, True, 30)

        p_wait = ctx.Process(target=_proc_store_after_pid_report, args=(db_url, "mp-A", _job_to_dict(job), pid_q, res_q))
        p_wait.start()
        pid_wait, pg_wait = await asyncio.to_thread(pid_q.get, True, 30)
        assert pid_lock != pid_wait and pg_lock != pg_wait

        # Wait deterministically until process 2 is actually blocked on the row lock AND the lease expires on DB clock
        await _wait_until_lock_waiter(sf, pg_lock, pg_wait)
        await _wait_until_expired(sf, qid)

        release_ev.set()
        _, _, hold_ok, store_res = await asyncio.to_thread(res_q.get, True, 30)
        assert hold_ok is False
        assert store_res.get("stale") == 1 and store_res["backlinks"] == 0
        assert await _row_summary(sf, qid) == ("leased", "mp-A", job.lease_gen, 0)
        assert await _probe_counts(sf, bid) == (0, 0, 0, 0, 1)
    finally:
        release_ev.set()
        p_lock.join(timeout=15)
        if p_wait is not None:
            p_wait.join(timeout=15)
        assert p_lock.exitcode == 0 and (p_wait is None or p_wait.exitcode == 0)


async def test_mp_e_simultaneous_completion_different_generations(real_db_probe):
    db_url, sf, bid, qid, domain, _ = real_db_probe
    st1 = _settings(db_url, lease_seconds=1)
    async with sf() as s, s.begin():
        db_now = (await s.execute(text("SELECT clock_timestamp()"))).scalar_one()
        [r1] = await queue.lease(s, "mp-A", db_now, st1)
    job_a = svc.Job(
        id=r1.id, business_id=r1.business_id, url=r1.url, depth=r1.depth, provider=r1.provider,
        retry_count=r1.retry_count, render_js=r1.render_js, target_domain=domain, keywords=[], lease_gen=r1.lease_gen,
    )
    await _wait_until_expired(sf, qid)
    st2 = _settings(db_url, lease_seconds=30)
    async with sf() as s, s.begin():
        db_now2 = (await s.execute(text("SELECT clock_timestamp()"))).scalar_one()
        await queue.recover_and_schedule(s, db_now2, st2)
        [r2] = await queue.lease(s, "mp-B", db_now2, st2)
    job_b = svc.Job(
        id=r2.id, business_id=r2.business_id, url=r2.url, depth=r2.depth, provider=r2.provider,
        retry_count=r2.retry_count, render_js=r2.render_js, target_domain=domain, keywords=[], lease_gen=r2.lease_gen,
    )
    assert job_b.lease_gen > job_a.lease_gen

    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    qa: multiprocessing.Queue = ctx.Queue()
    qb: multiprocessing.Queue = ctx.Queue()

    pa = ctx.Process(target=_proc_store_stale_job, args=(db_url, "mp-A", _job_to_dict(job_a), barrier, True, False, qa))
    pb = ctx.Process(target=_proc_store_stale_job, args=(db_url, "mp-B", _job_to_dict(job_b), barrier, True, False, qb))
    pa.start()
    pb.start()
    try:
        pid_a, pg_a, _, res_a = await asyncio.to_thread(qa.get, True, 30)
        pid_b, pg_b, _, res_b = await asyncio.to_thread(qb.get, True, 30)
        assert pid_a != pid_b and pg_a != pg_b
        assert res_a.get("stale") == 1 and res_a["backlinks"] == 0
        assert res_b["backlinks"] == 1 and res_b["inserted"] == 1
        assert await _row_summary(sf, qid) == ("completed", None, job_b.lease_gen, 0)
        assert await _probe_counts(sf, bid) == (1, 1, 1, 1, 1)
        async with sf() as s:
            w = (await s.execute(text("SELECT worker_id FROM crawl_attempts WHERE business_id = :b"), {"b": bid})).scalar_one()
            assert w == "mp-B"
    finally:
        pa.join(timeout=15)
        pb.join(timeout=15)
        assert pa.exitcode == 0 and pb.exitcode == 0

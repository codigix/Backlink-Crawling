"""Continuous worker:  python -m app.workers.crawlee_worker

One process does everything between HTTP requests: pipeline jobs (profile -> queries -> Keenable search), lease
recovery, re-crawl scheduling, rediscovery, and the Crawlee crawl loop. Safe to run several copies (all claims are
atomic in PostgreSQL), restartable at any time (leases expire and are recovered), stops cleanly on Ctrl+C."""
from app.crawler import compat  # noqa: F401

import asyncio
import logging
import os
import signal
import socket
import uuid

from app.core.config import Settings, get_settings
from app.core.database import make_session_factory, make_worker_engine
from app.core.logging import log, setup_logging
from app.crawler.runner import check_crawler_config, crawl_batch
from app.integrations.apibacklinks import APIBacklinksProvider
from app.integrations.keenable import KeenableClient
from app.integrations.llm import build_llm
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import competitor_sync, coordinator, db_pressure, gap_snapshot, scheduler, target_domain_resolver
from app.services import discovery_service as discovery
from app.services import first_seen_history, seed_service
from app.services.sync_service import utcnow

logger = logging.getLogger(__name__)


class Worker:
    def __init__(self, settings: Settings, sf, llm=None, keenable=None):
        self.settings, self.sf = settings, sf
        self.llm, self.keenable = llm, keenable
        self.competitor_provider = APIBacklinksProvider(settings) if settings.apibacklinks_keys() else None  # injectable (tests)
        self.http_client = None  # injectable (tests); None = a real client per website read
        self.worker_id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.stop = asyncio.Event()
        self.last_rediscovery = 0.0

    async def run_pipeline_jobs(self) -> int:
        n = 0
        while not self.stop.is_set():
            job = await discovery.claim_job(self.sf, self.worker_id, self.settings)
            if job is None:
                break
            log(logger, "pipeline job", job_id=job.id, stage=job.stage, business_id=job.business_id)
            await discovery.process_job(self.sf, self.settings, self.llm, self.keenable, job, self.http_client)
            n += 1
        return n

    async def crawl_once(self, lease_settings: Settings | None = None) -> dict | None:
        now = utcnow()
        async with self.sf() as s, s.begin():
            if self.settings.scheduler_enabled:
                await scheduler.lock_active_turns(s)  # same lock order as scheduler.tick (turns before crawl rows): no deadlock, no stale gate
            recovered, rescheduled = await queue.recover_and_schedule(s, now, self.settings)
            rows = await queue.lease(s, self.worker_id, now, lease_settings or self.settings)
            snapshot = [(r.id, r.business_id, r.url, r.depth, r.provider, r.retry_count, r.render_js, r.batch_id, r.lease_gen) for r in rows]
            ctx = await svc.load_job_context(s, {r[1] for r in snapshot}) if snapshot else {}
            tracked = await target_domain_resolver.all_business_targets(s) if snapshot else {}  # cached: no query per job
        if recovered or rescheduled:
            log(logger, "queue maintenance", recovered_leases=recovered, recrawls_scheduled=rescheduled)
        jobs = [svc.Job(id=i, business_id=b, url=u, depth=d, provider=p, retry_count=rc, render_js=js,
                        target_domain=ctx[b][0], keywords=ctx[b][1], aliases=ctx[b][2], batch_id=bt, lease_gen=lg,
                        others={k: v for k, v in tracked.items() if k != b}) for i, b, u, d, p, rc, js, bt, lg in snapshot if b in ctx]
        if not jobs:
            return None
        stats = await crawl_batch(self.sf, self.settings, self.worker_id, jobs, self.stop)
        if stats.get("shutdown"):  # Crawlee consumed the CTRL+C: stop the worker loop too; in-flight jobs are already back in the queue
            self.stop.set()
        log(logger, "crawl batch done", worker=self.worker_id, **stats)
        return stats

    async def tick(self) -> bool:
        """One scheduling round. True if any work was done (the loop then immediately goes again)."""
        loop_t = asyncio.get_running_loop().time()
        pressure = await db_pressure.level(self.sf, self.settings)
        if pressure != db_pressure.NORMAL:
            log(logger, "db pressure: throttling background work", level=pressure)
        if pressure == db_pressure.NORMAL and loop_t - self.last_rediscovery > 3600:
            self.last_rediscovery = loop_t
            n = await discovery.schedule_rediscovery(self.sf, self.settings)
            if n:
                log(logger, "rediscovery scheduled", businesses=n)
        if self.settings.scheduler_enabled:
            await scheduler.tick(self.sf, self.settings)  # turns first: everything below only serves businesses that hold one
        did = await self.run_pipeline_jobs()
        did += await seed_service.verify_pending(self.sf, self.settings)  # held short-link seeds: bounded re-verification
        # coordinator: finishes completed batches and starts the next search; stateless, so restarts just continue
        steps = await coordinator.coordinate_once(self.sf, self.settings, self.llm, self.keenable)
        # competitor backlink ingestion / 18-day refresh: atomic leases, one job per competitor domain
        calm = pressure == db_pressure.NORMAL  # HIGH/CRITICAL: bulk writers and low-priority jobs wait for the DB to recover
        comp = await competitor_sync.run_due(self.sf, self.settings, self.competitor_provider, self.worker_id) if self.competitor_provider and calm else 0
        # backlink-gap snapshots: built here (leased, atomic), never inside a GET; runs even when no competitor provider is configured
        gap = await gap_snapshot.run_due(self.sf, self.settings, self.worker_id) if calm else 0
        hist = await first_seen_history.run_due(self.sf, self.settings) if calm and self.settings.history_enabled else 0  # best-effort: never raises
        stats = None
        if pressure == db_pressure.NORMAL:
            stats = await self.crawl_once()
        elif pressure == db_pressure.HIGH:  # half-size batches keep the crawl moving while the DB recovers
            stats = await self.crawl_once(self.settings.model_copy(update={"crawlee_batch_size": max(1, self.settings.crawlee_batch_size // 2)}))
        return bool(did or steps or comp or gap or hist or stats)

    async def run_forever(self) -> None:
        log(logger, "worker started", worker=self.worker_id, llm=getattr(self.llm, "model", None) or "fallback-only",
            keenable=bool(self.keenable))
        streak = 0
        if self.settings.scheduler_enabled:
            await scheduler.on_worker_start(self.sf)
        while not self.stop.is_set():
            try:
                busy = await self.tick()
                streak = 0
            except Exception as e:  # noqa: BLE001 - keep the worker alive; the next tick retries
                streak += 1
                log(logger, "worker tick failed", level=logging.ERROR, error=repr(e)[:300], consecutive=streak)
                busy = False
                # A programming/configuration error repeats forever: stop with a clear message instead of retrying it.
                if isinstance(e, (TypeError, AttributeError, ImportError, NameError)) and streak >= 3:
                    log(logger, "FATAL: repeated configuration/code error, worker stopping", level=logging.CRITICAL, error=repr(e)[:300])
                    self.stop.set()
                    break
            if not busy:  # queue empty: wait for new work (backpressure: no busy-loop)
                try:
                    await asyncio.wait_for(self.stop.wait(), timeout=self.settings.worker_poll_seconds)
                except asyncio.TimeoutError:
                    pass
        log(logger, "worker stopped", worker=self.worker_id)


async def main() -> None:
    settings = get_settings()
    setup_logging(settings.log_level, settings.secrets())
    try:
        log(logger, "crawler configuration ok", **check_crawler_config(settings))
    except Exception as e:  # noqa: BLE001
        raise SystemExit(f"FATAL crawler configuration error (Crawlee version/code mismatch): {type(e).__name__}: {e}") from e
    engine = make_worker_engine(settings)
    sf = make_session_factory(engine)
    worker = Worker(settings, sf, build_llm(settings), KeenableClient(settings) if settings.keenable_api_key else None)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, worker.stop.set)
        except NotImplementedError:  # Windows: Ctrl+C surfaces as KeyboardInterrupt below
            pass
    try:
        await worker.run_forever()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

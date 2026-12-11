"""Runs one leased batch of queue jobs through Crawlee. Crawlee is the fetch engine (HTTP, concurrency, rate limit,
robots.txt, timeouts); PostgreSQL is the queue. Newly found links go to the DB queue (not Crawlee's in-memory one),
so discovery survives restarts, is deduplicated by the DB, and stays fair across businesses."""
from app.crawler import compat  # noqa: F401  (must precede any crawlee import)

import asyncio
import logging
import re
import time
from datetime import timedelta
from urllib.parse import urlparse

import httpx
from bs4 import BeautifulSoup
from crawlee import ConcurrencySettings, Request, service_locator
from crawlee.configuration import Configuration
from crawlee.crawlers import BeautifulSoupCrawler, BeautifulSoupCrawlingContext
from crawlee.events import LocalEventManager
from crawlee.http_clients import HttpxHttpClient
from crawlee.storage_clients import MemoryStorageClient

from app.core.config import Settings
from app.core.logging import log
from app.crawler.extractor import add_resolved_redirect, extract_page, is_redirect_candidate, reg_domain_of_url
from app.crawler.page_quality import validate_page
from app.crawler.pubdate import extract_published
from app.crawler import throttle
from app.crawler.redirects import UA, resolve_redirects
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import scheduler
from app.services.sync_service import utcnow
from app.utils.netsafe import host_resolves_public
from app.utils.target_match import is_target_business_link
from app.utils.url_filter import is_excluded_url

logger = logging.getLogger(__name__)
# Crawlee prints a full traceback for every failed request; failures are already stored in crawl_attempts / crawl_queue.
BLOCKED_MARK = "blocked non-public host"


class _SigintWatcher(logging.Handler):
    """Crawlee swallows the first CTRL+C (it only pauses the crawl and logs 'Pausing...'), so the worker never sees the
    signal. This handler is how the runner learns that in-flight requests are being cancelled by a shutdown."""
    def __init__(self) -> None:
        super().__init__(logging.INFO)
        self.hit = False

    def emit(self, record: logging.LogRecord) -> None:
        if "Pausing" in record.getMessage():
            self.hit = True


_sigint = _SigintWatcher()
for _n in ("BeautifulSoupCrawler", "PlaywrightCrawler", "crawlee._utils.robots"):
    _l = logging.getLogger(_n)
    _l.setLevel(logging.INFO)
    _l.propagate = False  # tracebacks of failed requests are already stored in crawl_attempts / crawl_queue
    _l.addHandler(_sigint)

_EVENT_MANAGER: LocalEventManager | None = None


def event_manager() -> LocalEventManager:
    """One explicit LocalEventManager (statistics, autoscaling snapshots, persistence events), registered with the global
    service locator and passed to every crawler, so Crawlee never falls back to an implicit one."""
    global _EVENT_MANAGER
    if _EVENT_MANAGER is None:
        _EVENT_MANAGER = LocalEventManager()
        service_locator.set_event_manager(_EVENT_MANAGER)
    return _EVENT_MANAGER


class RobotsBlocked(Exception):
    """The shared robots policy forbids this URL (or its policy is restricted): the page is never fetched."""


class DeferredError(Exception):
    """Raised by the politeness gate: the domain is in a crawl-delay / 429 window, so the job goes back to the queue."""
    def __init__(self, until) -> None:
        super().__init__(f"deferred until {until}")
        self.until = until


class BlockedHostError(Exception):
    pass


BROWSER_LAUNCH_MARKS = ("Running as root without --no-sandbox", "Chromium sandboxing failed", "BrowserType.launch")


class ExcludedPathError(Exception):
    """A redirect (or browser navigation) led to a URL whose path is excluded: that URL is never requested."""


def path_guard(settings: Settings):
    """httpx request hook, next to the SSRF guard: a redirect hop to an excluded path is stopped BEFORE it is requested.
    (The first request was already filtered when the batch was built, and robots.txt is never an excluded path.)"""
    async def guard(request) -> None:
        if r := is_excluded_url(str(request.url), settings.excluded_paths):
            raise ExcludedPathError(r.reason)
    return guard


def ssrf_guard(settings: Settings):
    """httpx request hook: runs for the first request AND every redirect hop, and for robots.txt fetches."""
    async def guard(request) -> None:
        if settings.crawlee_allow_private_hosts:
            return
        if not await host_resolves_public(request.url.host):
            raise BlockedHostError(f"{BLOCKED_MARK}: {request.url.host}")
    return guard


def _make_http_client(settings: Settings) -> HttpxHttpClient:
    return HttpxHttpClient(http2=False,  # many sites reset HTTP/2 streams from automated clients; HTTP/1.1 is accepted more often
                           event_hooks={"request": [ssrf_guard(settings), path_guard(settings)]},
                           timeout=settings.crawlee_request_timeout)


def _common_kwargs(settings: Settings, n_jobs: int) -> dict:
    return dict(
        max_request_retries=0,  # retries are owned by the DB queue (backoff, limits, history)
        ignore_http_error_status_codes=list(range(400, 600)),  # 4xx/5xx reach our handler once; never re-requested by Crawlee
        event_manager=event_manager(),
        max_session_rotations=0, retry_on_blocked=False,
        concurrency_settings=ConcurrencySettings(
            min_concurrency=1, max_concurrency=max(1, settings.crawlee_max_concurrency),
            desired_concurrency=max(1, min(settings.crawlee_max_concurrency, n_jobs)),
            max_tasks_per_minute=settings.crawlee_max_requests_per_minute),
        request_handler_timeout=timedelta(seconds=settings.crawlee_request_timeout * 2),
        navigation_timeout=timedelta(seconds=settings.crawlee_request_timeout),
        respect_robots_txt_file=False,  # replaced by the PostgreSQL-backed robots gate (throttle.robots_decision) in _gate
        configure_logging=False, configuration=Configuration(purge_on_start=True),
        storage_client=MemoryStorageClient(),
    )


class BatchRunner:
    def __init__(self, sf, settings: Settings, worker_id: str, stop: asyncio.Event | None = None):
        self.sf, self.settings, self.worker_id, self.stop = sf, settings, worker_id, stop
        self.done: set[int] = set()
        self.touched: set[int] = set()
        self.key_of: dict[int, str] = {}
        self.path_skipped: dict[str, str] = {}  # unique_key -> reason, for browser redirects aborted in the route handler
        self.t0: dict[str, float] = {}  # unique_key -> monotonic start of the fetch
        self.lost: set[int] = set()  # queue ids whose lease the heartbeat could no longer renew: never started, never worked on
        self._auth: dict[int, tuple[float, bool]] = {}  # business_id -> (monotonic time, may start new work); 1 s cache
        # Per-batch counters, one meaning each: jobs = pages + requeued_js + failed + deferred + interrupted + released.
        # Crawlee's own statistics (engine_*) cover only the requests handed to that one crawler run, never the whole batch.
        self.stats = {"jobs": 0, "pages": 0, "backlinks": 0, "new_backlinks": 0, "new_urls": 0, "failed": 0, "blocked": 0,
                      "requeued_js": 0, "skipped_path_rule": 0, "deferred": 0, "interrupted": 0, "released": 0, "stale": 0}

    @property
    def interrupted(self) -> bool:
        return _sigint.hit or bool(self.stop and self.stop.is_set())

    # ----- outcomes -----
    async def _failure(self, job: svc.Job, outcome: str, status: int | None, error: str, audit: dict | None = None,
                       retry_after: float | None = None) -> None:
        final = await svc.store_failure(self.sf, self.settings, job, requested_url=job.url, outcome=outcome, status=status, error=error,
                                        worker_id=self.worker_id, now=utcnow(), audit=audit, retry_after=retry_after)
        self.done.add(job.id)
        if final == "stale":  # our lease was recovered and re-granted meanwhile: the job is not ours any more
            self.stats["stale"] += 1
            return
        self.stats["failed"] += 1
        self.stats["blocked"] += outcome == "blocked"

    async def _http_error(self, job: svc.Job, status: int, headers, audit: dict) -> None:
        """One request, one recorded response. 403/401/robots -> blocked (never re-requested); 429 -> domain back-off."""
        retry_after = None
        if status == 429:
            now = utcnow()
            retry_after = await throttle.record_rate_limit(self.sf, self.settings, throttle.domain_key(job.url),
                                                           throttle.parse_retry_after(headers.get("retry-after"), now), now)
        await self._failure(job, svc.classify_http(status, None), status, f"HTTP {status}", audit, retry_after)

    async def _defer(self, job: svc.Job, until) -> None:
        async with self.sf() as s, s.begin():
            ok = await queue.defer(s, job.id, until, self.worker_id, job.lease_gen)
        self.done.add(job.id)
        self.stats["deferred" if ok else "stale"] += 1

    async def _interrupt(self, job: svc.Job) -> None:
        ok = await svc.record_interrupted(self.sf, job, worker_id=self.worker_id, now=utcnow(),
                                          audit=self._fetch_audit(self.key_of[job.id], "", None, None))
        self.done.add(job.id)
        self.stats["interrupted" if ok else "stale"] += 1

    async def _success(self, job: svc.Job, final_url: str, status: int, soup: BeautifulSoup, audit: dict | None = None,
                       html_for_dates: bool = True, raw: tuple[int | None, int | None] = (None, None), x_robots: str | None = None) -> None:
        now = utcnow()
        audit = dict(audit or {})
        ex = extract_page(soup, final_url, job.targets, now, x_robots=x_robots)
        if ex.published is None and html_for_dates:  # structured metadata missed: let htmldate estimate (conf 0.4)
            ex.published = extract_published(soup, now, str(soup), use_htmldate=True)
        if ex.needs_js and not job.render_js:  # static HTML is only an app shell
            if self.settings.crawlee_playwright_enabled and await self._js_budget_left(job):
                if await svc.record_attempt(self.sf, job, worker_id=self.worker_id, now=now, outcome="ok", status=status,
                                            audit={**audit, "final_url": final_url, "page_state": "JS_RENDER_REQUIRED",
                                                   "failure_category": "js_required", "anchors_extracted": ex.anchors_total}):
                    await self._requeue_for_js(job)
                else:
                    self.done.add(job.id)
                    self.stats["stale"] += 1
                return
        # Is this the real source page? A shell the renderer could not (or was not allowed to) resolve, a challenge / login / consent /
        # soft-404 page or a cut-off body is stored as 'unknown': found links still count, a missing link never does.
        quality = validate_page(soup, text_length=ex.text_length, anchors=ex.anchors_total, needs_js=ex.needs_js,
                                declared_length=raw[0], body_length=raw[1])
        if quality:
            audit["page_state"], audit["failure_category"] = quality, svc._QUALITY_CATEGORY[quality]
        await throttle.record_success(self.sf, throttle.domain_key(job.url), now)
        others = self._other_business_extracts(soup, ex, job, final_url, now, x_robots)  # same page, links to the other tracked businesses
        redirects = await self._resolve_redirects(ex, job, others)
        if redirects:
            audit["redirect_chain"] = redirects
        uncertain = any(r["outcome"] != "resolved" for r in redirects)  # some shortener / wrapper link on this page is still unknown
        res = await svc.store_page(self.sf, self.settings, job, requested_url=job.url, ex=ex, status=status,
                                   worker_id=self.worker_id, now=now, audit=audit, others={b: o for b, o in others.items() if o.backlinks},
                                   quality=quality, redirect_uncertain=uncertain)
        self.done.add(job.id)
        if res.get("stale"):
            self.stats["stale"] += 1
            return
        self.touched.add(job.business_id)
        self.touched.update(b for b, o in others.items() if o.backlinks)
        self.stats["pages"] += 1
        self.stats["backlinks"] += res["backlinks"]
        self.stats["new_backlinks"] += res["inserted"]
        self.stats["new_urls"] += res["new_urls"]

    async def _js_budget_left(self, job: svc.Job) -> bool:
        from sqlalchemy import func, select

        from app.models import CrawlQueue
        async with self.sf() as s:
            n = (await s.execute(select(func.count()).select_from(CrawlQueue).where(
                CrawlQueue.business_id == job.business_id, CrawlQueue.render_js))).scalar_one()
        return n < self.settings.crawlee_playwright_max_per_business

    @staticmethod
    def _other_business_extracts(soup, ex, job: svc.Job, final_url: str, now, x_robots: str | None = None) -> dict[int, "PageExtract"]:
        """In-memory only. A page crawled for one business may also link to other tracked businesses; evaluate it for each of
        those too, but only when some link on it can possibly match (cheap host pre-check on the already-extracted outlinks)."""
        if not job.others:
            return {}
        urls = [o.url for o in ex.outlinks] + [c.target_url for c in ex.redirect_candidates]
        out = {}
        for bid, tg in job.others.items():
            if any(is_target_business_link(u, tg) or is_redirect_candidate(u, tg) for u in urls):
                ox = extract_page(soup, final_url, tg, now, skip_published=True, x_robots=x_robots)
                ox.published = ex.published
                if ox.backlinks or ox.redirect_candidates:
                    out[bid] = ox
        return out

    async def _resolve_redirects(self, ex, job: svc.Job, others: dict | None = None) -> list[dict]:
        """Shortener / wrapper links: follow the chain safely (each distinct link once per page); those that end on a business's
        target domain become backlinks of THAT business."""
        subjects = [(job.targets, ex), *((job.others[b], o) for b, o in (others or {}).items())]
        if not any(e.redirect_candidates for _, e in subjects):
            return [{"link": None, "outcome": "unresolved:candidate_limit", "chain": [], "target_match": False}] if ex.redirect_candidates_truncated else []
        out = []
        cache: dict[str, tuple] = {}
        if ex.redirect_candidates_truncated:  # processing was limited: recorded, and read as 'unknown' for redirect-derived links
            out.append({"link": None, "outcome": "unresolved:candidate_limit", "chain": [], "target_match": False})

        async def gate(u: str):  # same robots + throttle policy as the crawler, per hop and per origin
            return await throttle.page_gate(self.sf, self.settings, u) if self.settings.crawlee_respect_robots_txt else None
        async with httpx.AsyncClient(timeout=self.settings.crawlee_redirect_timeout, headers={"User-Agent": UA}) as client:
            for targets, e in subjects:
                for link in e.redirect_candidates:
                    if link.target_url not in cache:
                        cache[link.target_url] = await resolve_redirects(link.target_url, self.settings, client, targets, gate)
                    chain, final, outcome = cache[link.target_url]
                    if outcome == "unresolved:http_429" and chain:  # the redirect host asked us to slow down: the shared domain window now holds every worker back
                        await throttle.record_rate_limit(self.sf, self.settings, throttle.domain_key(chain[-1]["url"]),
                                                         throttle.parse_retry_after(chain[-1].get("retry_after"), utcnow()), utcnow())
                    hit = outcome == "resolved" and is_target_business_link(final, targets)
                    if e is ex:
                        out.append({"link": link.target_url, "outcome": outcome, "chain": chain, "target_match": hit})
                    if hit:
                        add_resolved_redirect(e, link, final, chain)
        return out

    async def _requeue_for_js(self, job: svc.Job) -> None:
        async with self.sf() as s, s.begin():
            ok = await queue.requeue_for_js(s, job.id, self.worker_id, job.lease_gen, utcnow())
        self.done.add(job.id)
        self.stats["requeued_js" if ok else "stale"] += 1

    async def _gate(self, ctx) -> None:
        """Pre-navigation hook of BOTH renderers: robots crawl-delay, per-domain interval and 429 windows, shared by all
        workers through PostgreSQL. A long wait defers the job instead of occupying a crawler slot."""
        job = self.by_key.get(ctx.request.unique_key)
        if job is not None and not await self._authorized(job):
            raise DeferredError(utcnow())  # no new request for a yielding business: the URL goes straight back to the queue, no attempt consumed
        url, dom = ctx.request.url, throttle.domain_key(ctx.request.url)
        host = urlparse(url).hostname or ""
        if not (self.settings.crawlee_allow_private_hosts or await host_resolves_public(host)):
            raise BlockedHostError(f"{BLOCKED_MARK}: {host}")  # SSRF check before any robots/page request
        if self.settings.crawlee_respect_robots_txt:  # our own shared policy; Crawlee's built-in robots check is disabled
            d = await throttle.robots_decision(self.sf, self.settings, url, utcnow())
            if d.allowed is False:
                raise RobotsBlocked(d.reason)
            if d.allowed is None:  # policy unknown (unreachable / rate limited): never fail open, come back later
                raise DeferredError(d.retry_at)
        wait, until = await throttle.reserve(self.sf, self.settings, dom, utcnow())
        if until is not None:
            raise DeferredError(until)
        if wait > 0:
            await asyncio.sleep(wait)
        self.t0[ctx.request.unique_key] = time.monotonic()  # fetch time excludes the politeness wait

    async def _guarded_navigation(self, route, key: str) -> None:
        """Chromium follows redirects internally and never routes the hops, so a navigation is resolved hop by hop here first:
        a hop into an excluded path (or a non-public host) is never requested. A redirect chain ends as one 302 to the vetted final URL."""
        from urllib.parse import urljoin
        cur = route.request.url
        try:
            for _ in range(self.settings.crawlee_max_redirect_hops + 1):
                resp = await route.fetch(url=cur, max_redirects=0)
                loc = resp.headers.get("location")
                if resp.status not in (301, 302, 303, 307, 308) or not loc:
                    break
                nxt = urljoin(cur, loc)
                if ex := is_excluded_url(nxt, self.settings.excluded_paths):
                    self.path_skipped[key] = ex.reason
                    return await route.abort()
                if not (self.settings.crawlee_allow_private_hosts or await host_resolves_public(urlparse(nxt).hostname or "")):
                    return await route.abort()
                cur = nxt
            else:
                return await route.abort()  # too many hops
        except Exception:  # noqa: BLE001 - the browser reports the real network error itself
            return await route.continue_()
        if cur == route.request.url:
            return await route.fulfill(response=resp)
        await route.fulfill(status=302, headers={"location": cur})

    def _fetch_audit(self, key: str, ctype: str, final_url: str | None, length: int | None) -> dict:
        t = self.t0.get(key)
        return {"content_type": ctype[:100] or None, "content_length": length, "final_url": final_url,
                "fetch_ms": int((time.monotonic() - t) * 1000) if t else None}

    async def _on_static(self, ctx: BeautifulSoupCrawlingContext) -> None:
        job = self.by_key[ctx.request.unique_key]
        status = ctx.http_response.status_code
        ctype = (ctx.http_response.headers.get("content-type") or "").lower()
        final = ctx.request.loaded_url or ctx.request.url
        audit = {**self._fetch_audit(ctx.request.unique_key, ctype, final, len(str(ctx.soup))), "renderer": "HTTP"}
        if status >= 400:
            return await self._http_error(job, status, ctx.http_response.headers, audit)
        if ctype and "html" not in ctype:
            return await self._failure(job, "skipped", status, f"not HTML: {ctype[:60]}", audit)
        raw = (None, None)
        try:  # truncation check: only when the body is not content-encoded (then Content-Length is the body length)
            hdr = ctx.http_response.headers
            if hdr.get("content-length", "").isdigit() and not hdr.get("content-encoding") and "chunked" not in (hdr.get("transfer-encoding") or ""):
                raw = (int(hdr["content-length"]), len(await ctx.http_response.read()))
        except Exception:  # noqa: BLE001 - best effort; no evidence means no truncation verdict
            raw = (None, None)
        await self._success(job, final, status, ctx.soup, audit, raw=raw, x_robots=ctx.http_response.headers.get("x-robots-tag"))

    async def _on_failed(self, ctx, error: Exception) -> None:
        job = self.by_key.get(ctx.request.unique_key)
        if job is None or job.id in self.done:
            return
        chain, e = [], error
        while e is not None and e not in chain:
            chain.append(e)
            e = e.__cause__ or e.__context__
        ep = next((x for x in chain if isinstance(x, ExcludedPathError)), None) or self.path_skipped.get(ctx.request.unique_key)
        if ep:
            self.stats["skipped_path_rule"] += 1
            return await self._failure(job, "skipped", None, str(ep))
        rb = next((x for x in chain if isinstance(x, RobotsBlocked)), None)
        if rb:
            return await self._failure(job, "blocked", None, str(rb))
        deferred = next((x for x in chain if isinstance(x, DeferredError)), None)
        if deferred:
            return await self._defer(job, deferred.until)
        if self.interrupted:  # shutdown cut the request short (e.g. net::ERR_ABORTED): resumable, not a website failure
            return await self._interrupt(job)
        text = f"{type(error).__name__}: {error}"
        if any(m in str(x) for x in chain for m in BROWSER_LAUNCH_MARKS):  # our infrastructure failed, not the website: deferred, no retry consumed
            # shortcut: fixed wait, not escalating (no per-job state to keep it); upgrade if browser outages outlast minutes
            return await self._defer(job, utcnow() + timedelta(seconds=self.settings.crawlee_retry_backoff_seconds))
        cause = error.__cause__ or error
        if BLOCKED_MARK in text or isinstance(cause, BlockedHostError):
            outcome = "blocked"
        elif isinstance(error, asyncio.TimeoutError) or "timeout" in text.lower() or "timed out" in text.lower():
            outcome = "timeout"
        else:
            outcome = "error"
        m = re.search(r"status code[: ]+(\d{3})", text, re.I)  # an HTTP error Crawlee raised itself: keep the real status
        status = int(m.group(1)) if m else None
        if status and status >= 400:
            return await self._failure(job, svc.classify_http(status, None), status, text[:300])
        await self._failure(job, outcome, None, text[:300])

    async def _on_skipped(self, url: str, reason: str) -> None:
        for job in self.by_key.values():
            if job.url == url and job.id not in self.done:
                await self._failure(job, "blocked", None, f"skipped: {reason}")

    # ----- lease heartbeat / cooperative cancellation -----
    async def _heartbeat(self, jobs: list[svc.Job]) -> None:
        """Renews every lease of this batch that is not finished yet, every lease_seconds/3, under the original lease_gen. A lease the database
        refuses to renew (superseded, fenced, or its business lost its turn past the drain window) goes to self.lost: _gate then returns its
        job to the queue instead of starting a request."""
        every = max(0.2, self.settings.crawlee_lease_seconds / 3)
        live = {j.id: j.lease_gen for j in jobs}
        while True:
            await asyncio.sleep(every)
            pending = {i: g for i, g in live.items() if i not in self.done and i not in self.lost}
            if not pending:
                continue
            try:
                async with self.sf() as s, s.begin():
                    ok = await queue.renew(s, self.worker_id, pending, self.settings)
            except Exception as e:  # noqa: BLE001 - a failed heartbeat must not kill the batch; the next beat retries (the lease still has 2/3 left)
                log(logger, "lease heartbeat failed", level=logging.WARNING, worker_id=self.worker_id, error=repr(e)[:200])
                continue
            if lost := set(pending) - ok:
                self.lost |= lost
                log(logger, "lease lost", level=logging.WARNING, worker_id=self.worker_id, jobs=len(lost))

    async def _authorized(self, job: svc.Job) -> bool:
        """May this job START a request? Not after its lease was lost, and not once its business no longer holds an active turn."""
        if job.id in self.lost:
            return False
        if not self.settings.scheduler_enabled:
            return True
        hit = self._auth.get(job.business_id)
        if hit and time.monotonic() - hit[0] < 1.0:
            return hit[1]
        ok = await scheduler.is_active(self.sf, self.settings, job.business_id)
        self._auth[job.business_id] = (time.monotonic(), ok)
        return ok

    # ----- run -----
    async def run(self, jobs: list[svc.Job]) -> dict:
        hb = asyncio.create_task(self._heartbeat(jobs))
        try:
            return await self._run(jobs)
        finally:
            hb.cancel()
            await asyncio.gather(hb, return_exceptions=True)

    async def _run(self, jobs: list[svc.Job]) -> dict:
        # Crawlee de-duplicates by unique_key in a process-wide queue, so every attempt needs a fresh key
        # (a re-crawl of the same DB row must not be mistaken for an already-handled request).
        _sigint.hit = False
        self.stats["jobs"] = len(jobs)
        rest = []
        for j in jobs:  # rows already in the persistent queue (older than the rule, or added by hand) are checked before any fetch
            if r := is_excluded_url(j.url, self.settings.excluded_paths):
                async with self.sf() as s, s.begin():  # no fetch, no attempt record, no page record: the queue row just becomes 'skipped'
                    final = await queue.finish(s, j.id, outcome="skipped", http_status=None, error=r.reason, now=utcnow(),
                                               retry_count=j.retry_count, settings=self.settings, worker_id=self.worker_id, lease_gen=j.lease_gen)
                self.done.add(j.id)
                self.stats["stale" if final == "stale" else "skipped_path_rule"] += 1
            else:
                rest.append(j)
        if self.stats["skipped_path_rule"]:
            log(logger, "URL_SKIPPED_PATH_RULE", worker_id=self.worker_id, skipped=self.stats["skipped_path_rule"], fetched=len(rest))
        jobs = rest
        tag = f"{time.time_ns()}"
        self.key_of = {j.id: f"{j.id}-{tag}" for j in jobs}
        self.by_key = {self.key_of[j.id]: j for j in jobs}
        static = [j for j in jobs if not (j.render_js and self.settings.crawlee_playwright_enabled)]
        js = [j for j in jobs if j.render_js and self.settings.crawlee_playwright_enabled]
        if static:
            crawler = BeautifulSoupCrawler(http_client=_make_http_client(self.settings),
                                           **_common_kwargs(self.settings, len(static)))
            crawler.pre_navigation_hook(self._gate)
            crawler.router.default_handler(self._on_static)
            crawler.failed_request_handler(self._on_failed)
            crawler.on_skipped_request(self._on_skipped)
            self._engine("static", await crawler.run([Request.from_url(j.url, unique_key=self.key_of[j.id]) for j in static]))
        if js and not self._cancelled():
            await self._run_js(js)
        if self._cancelled():  # Crawlee swallows task cancellation; the batch must still unwind as a cancellation
            raise asyncio.CancelledError
        left = [j for j in jobs if j.id not in self.done]  # anything the crawler never reported on goes straight back to the queue
        for j in left:
            if self.interrupted and self.key_of[j.id] in self.t0:  # was in flight when the shutdown hit
                await self._interrupt(j)
        rem = [j for j in left if j.id not in self.done]
        async with self.sf() as s, s.begin():
            released = await queue.release_unfinished(s, self.worker_id, [j.id for j in rem], {j.id: j.lease_gen for j in rem})
        self.stats["released"] += released
        self.stats["stale"] += len(rem) - released
        self.stats["shutdown"] = self.interrupted
        st = self.stats
        st["reconciled"] = st["jobs"] == sum(st[k] for k in ("pages", "requeued_js", "failed", "deferred", "interrupted", "released", "stale"))
        now = utcnow()
        for bid in self.touched:
            await svc.finalize_business(self.sf, self.settings, bid, now)
        return self.stats

    @staticmethod
    def _cancelled() -> bool:
        t = asyncio.current_task()
        return bool(t and t.cancelling())

    def _engine(self, name: str, fin) -> None:
        """Crawlee's own numbers for ONE crawler run, kept apart from the batch totals."""
        self.stats[f"engine_{name}_total"] = fin.requests_total
        self.stats[f"engine_{name}_finished"] = fin.requests_finished
        self.stats[f"engine_{name}_failed"] = fin.requests_failed

    async def _run_js(self, jobs: list[svc.Job]) -> None:
        """JavaScript-rendered pages only (jobs flagged render_js after a static fetch found an empty shell)."""
        from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext

        from urllib.parse import urlparse

        async def pre_nav(ctx) -> None:
            async def route(r) -> None:  # every browser sub-request is checked, not just the document
                host = urlparse(r.request.url).hostname or ""
                if r.request.is_navigation_request():
                    return await self._guarded_navigation(r, ctx.request.unique_key)
                if r.request.resource_type in ("image", "media", "font") or not (
                        self.settings.crawlee_allow_private_hosts or await host_resolves_public(host)):
                    return await r.abort()
                await r.continue_()
            await ctx.page.route("**/*", route)

        async def on_js(ctx: PlaywrightCrawlingContext) -> None:
            job = self.by_key[ctx.request.unique_key]
            status = ctx.response.status if ctx.response else 200
            audit = {"renderer": "PLAYWRIGHT", **self._fetch_audit(ctx.request.unique_key, "text/html", ctx.page.url, None)}
            if status >= 400:
                return await self._http_error(job, status, ctx.response.headers if ctx.response else {}, audit)
            soup = BeautifulSoup(await ctx.page.content(), "lxml")
            await self._success(job, ctx.page.url, status, soup, audit,
                                x_robots=ctx.response.headers.get("x-robots-tag") if ctx.response else None)

        crawler = PlaywrightCrawler(browser_type="chromium", headless=True, use_incognito_pages=True,  # one isolated context per page: no shared profile dir
                                    **_common_kwargs(self.settings, len(jobs)))
        crawler.pre_navigation_hook(pre_nav)
        crawler.pre_navigation_hook(self._gate)  # hooks are registered by method; the constructor has no such argument
        crawler.router.default_handler(on_js)
        crawler.failed_request_handler(self._on_failed)
        self._engine("js", await crawler.run([Request.from_url(j.url, unique_key=self.key_of[j.id]) for j in jobs]))


def check_crawler_config(settings: Settings) -> dict:
    """Builds the real crawlers with the real kwargs (nothing is run). A TypeError here is a code/version mismatch, so the
    worker refuses to start instead of failing the same way on every tick."""
    import importlib.metadata as md

    from crawlee.crawlers import PlaywrightCrawler

    kw = _common_kwargs(settings, 1)
    BeautifulSoupCrawler(http_client=_make_http_client(settings), **kw)
    if settings.crawlee_playwright_enabled:
        PlaywrightCrawler(browser_type="chromium", headless=True, **_common_kwargs(settings, 1)).pre_navigation_hook(lambda ctx: None)
    return {"crawlee": md.version("crawlee"), "event_manager": type(event_manager()).__name__, "crawler": "BeautifulSoupCrawler", "http_client": "HttpxHttpClient",
            "playwright": settings.crawlee_playwright_enabled, "concurrency": settings.crawlee_max_concurrency,
            "timeout_s": settings.crawlee_request_timeout, "queue": "postgresql"}


async def crawl_batch(sf, settings: Settings, worker_id: str, jobs: list[svc.Job], stop: asyncio.Event | None = None) -> dict:
    runner = BatchRunner(sf, settings, worker_id, stop)
    try:
        return await runner.run(jobs)
    except BaseException as e:  # noqa: BLE001 - never lose leased jobs: engine crash, CancelledError and KeyboardInterrupt alike
        log(logger, "crawl batch crashed; releasing unfinished jobs", level=logging.ERROR, worker_id=worker_id, error=repr(e)[:200])
        for j in jobs:  # in flight when it was cut short: leave an INTERRUPTED attempt (resumable, no retry consumed)
            if j.id not in runner.done and runner.key_of.get(j.id) in runner.t0 and not isinstance(e, Exception):
                await svc.record_interrupted(sf, j, worker_id=worker_id, now=utcnow())
                runner.done.add(j.id)
        async with sf() as s, s.begin():
            await queue.release_unfinished(s, worker_id, [j.id for j in jobs if j.id not in runner.done], {j.id: j.lease_gen for j in jobs})
        raise

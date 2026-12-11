"""Seed-URL submission: user-supplied pages that may link to the target are crawled before everything else, then the
normal discovery pipeline (profile -> Keenable batches) runs as usual."""
import asyncio
import hashlib
import logging
from datetime import timedelta
from urllib.parse import urlsplit

from fastapi import HTTPException
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import Settings
from app.crawler import throttle
from app.crawler.redirects import resolve_redirects
from app.utils.gmb import (EXCLUDED_GMB, UNSAFE_REDIRECT, is_direct_gmb_profile, is_gmb_destination, is_gmb_place_destination,
                           is_gmb_short_candidate)
from app.core.logging import log
from app.models import Business, PendingSeedVerification
from app.repositories import crawl_queue_repository as queue
from app.schemas.seed import SeedUrlsResponse
from app.services import pipeline_service, scheduler
from app.services.crawl_service import make_item, url_rejection
from app.services.sync_service import utcnow
from app.utils.fingerprint import url_key
from app.utils.netsafe import url_is_well_formed
from app.utils.url_filter import DEFAULT_EXCLUDED_PATHS, is_excluded_url

logger = logging.getLogger(__name__)
from app.utils.domain_normalizer import InvalidDomainError, normalize_domain


def parse_seed(raw: str, excluded: tuple[str, ...] = DEFAULT_EXCLUDED_PATHS) -> tuple[str, bool]:
    """-> (absolute http(s) URL, domain_only). Raises ValueError with the reason."""
    v = (raw or "").strip()
    if not v or any(c.isspace() for c in v):
        raise ValueError("empty or contains whitespace")
    if not v.isprintable():
        raise ValueError("contains control characters")
    if "://" not in v:
        v = "https://" + v  # bare domain or scheme-less URL
    p = urlsplit(v)
    if p.scheme.lower() not in ("http", "https"):
        raise ValueError("only http/https")
    try:
        normalize_domain(v)  # rejects IPs, credentials, bad hosts, unknown suffixes
    except InvalidDomainError as e:
        raise ValueError(str(e)) from e
    if not url_is_well_formed(v):
        raise ValueError("invalid host or port")
    why = url_rejection(v, junk=False)
    if why:
        raise ValueError(why)
    if r := is_excluded_url(v, excluded):
        raise ValueError(r.reason)
    return v, p.path in ("", "/") and not p.query and not p.fragment


RETRY_BACKOFF_SECONDS = (300, 1800, 7200, 21600, 86400)  # unverified short links: bounded retries, then 'abandoned' (row kept)
_UNSAFE = ("unresolved:invalid_redirect", "unresolved:unsupported_scheme", "unresolved:invalid_host")
VERIFY_BATCH = 20


async def admission_verdict(sf, settings: Settings, url: str) -> tuple[str, str]:
    """Three-way seed classification -> (verdict, reason):
    reject  - confirmed GMB (direct profile URL, or short link whose destination is GMB), or a malformed / non-http(s) redirect
    accept  - not redirect-dependent, or short link whose destination is confirmed an ordinary http(s) page
    pending - redirect-dependent but the destination could not be verified (timeout, robots, loop, hops, blocked host ...): NOT
              crawled, kept for bounded re-verification. Unresolved never means GMB and never means safe to crawl."""
    if is_direct_gmb_profile(url):
        return "reject", EXCLUDED_GMB
    if not is_gmb_short_candidate(url):
        return "accept", ""

    async def gate(u: str):  # same robots + throttle policy as the crawler's redirect resolution
        return await throttle.page_gate(sf, settings, u) if settings.crawlee_respect_robots_txt else None
    _, final, outcome = await resolve_redirects(url, settings, None, frozenset(), gate)
    if outcome in _UNSAFE:
        return "reject", UNSAFE_REDIRECT
    if outcome != "resolved" or not final:
        return "pending", outcome
    hit = is_gmb_place_destination if "goo.gl" in url.lower().split("/")[2] else is_gmb_destination
    return ("reject", EXCLUDED_GMB) if hit(final) else ("accept", "")


async def gmb_rejection(sf, settings: Settings, url: str) -> str | None:
    """Reject reason (excluded_gmb_link | unsafe_redirect) or None; a pending verdict is not a rejection."""
    verdict, why = await admission_verdict(sf, settings, url)
    return why if verdict == "reject" else None


async def is_confirmed_gmb(sf, settings: Settings, url: str) -> bool:
    return await gmb_rejection(sf, settings, url) == EXCLUDED_GMB


def _item(settings: Settings, url: str, domain_only: bool):
    # complete page: crawl it directly (no link following); bare domain: homepage + bounded internal expansion
    return make_item(url, provider="seed", priority=settings.seed_priority, depth=0 if domain_only else settings.crawlee_max_crawl_depth,
                     source_ref="seed", junk=False)


async def verify_pending(sf, settings: Settings, limit: int = VERIFY_BATCH) -> int:
    """Re-verify due pending short-link seeds (called by the worker each tick; cheap when none are due). Confirmed ordinary ->
    admitted to crawl_queue; confirmed GMB / unsafe -> excluded; still unverifiable -> backoff, abandoned after the last retry
    (row and reason kept). A claim pushes next_attempt_at forward so concurrent workers do not verify the same row."""
    now = utcnow()
    async with sf() as s, s.begin():
        gate = settings.scheduler_enabled  # the check fetches the short link for its business: only a business holding an active turn (exclusive priority) may
        if gate:
            await scheduler.lock_active_turns(s)  # atomic with the claim: tick cannot end a turn between the check and the UPDATE
        rows = (await s.execute(text("""UPDATE pending_seed_verifications SET next_attempt_at = :lease
            WHERE id IN (SELECT p.id FROM pending_seed_verifications p WHERE p.status = 'pending' AND p.next_attempt_at <= :now
                         AND (NOT :gate OR EXISTS (SELECT 1 FROM execution_turns t WHERE t.business_id = p.business_id AND t.status = 'active'))
                         ORDER BY p.next_attempt_at LIMIT :n FOR UPDATE OF p SKIP LOCKED)
            RETURNING id, business_id, url, domain_only, attempts"""), {"now": now, "lease": now + timedelta(minutes=5), "n": limit, "gate": gate})).all()
    for id_, bid, url, domain_only, attempts in rows:
        verdict, why = await admission_verdict(sf, settings, url)
        async with sf() as s, s.begin():
            if verdict == "accept":
                it = _item(settings, url, domain_only)
                if it is not None:
                    await queue.enqueue(s, bid, [it], utcnow(), settings)
                status, why = ("admitted", "verified ordinary destination") if it is not None else ("excluded", "not crawlable")
            elif verdict == "reject":
                status = "excluded"
            else:
                attempts += 1
                status = "pending" if attempts < len(RETRY_BACKOFF_SECONDS) + 1 else "abandoned"
            nxt = utcnow() + timedelta(seconds=RETRY_BACKOFF_SECONDS[min(attempts - 1, len(RETRY_BACKOFF_SECONDS) - 1)]) if status == "pending" else utcnow()
            await s.execute(text("""UPDATE pending_seed_verifications SET status = :st, reason = left(:why, 64), attempts = :a, next_attempt_at = :nxt,
                updated_at = now() WHERE id = :id"""), {"st": status, "why": why, "a": attempts, "nxt": nxt, "id": id_})
        log(logger, "pending_seed_verified", business_id=bid, outcome=status, reason=why[:64], attempts=attempts)
    return len(rows)


async def submit(sf: async_sessionmaker, settings: Settings, target: str, seeds: list[str]) -> SeedUrlsResponse:
    items, rejected, pending, seen, dups = [], [], {}, set(), 0
    parsed = []
    for raw in seeds:
        try:
            parsed.append((raw, *parse_seed(raw, settings.excluded_paths)))
        except ValueError as e:
            rejected.append({"seed": str(raw)[:200], "reason": str(e)})
    sem = asyncio.Semaphore(20)  # only short links hit the network; verify them concurrently, not one by one

    async def verdict_of(url: str):
        async with sem:
            return await admission_verdict(sf, settings, url)
    verdicts = await asyncio.gather(*(verdict_of(u) for _, u, _ in parsed))
    for (raw, url, domain_only), (verdict, why) in zip(parsed, verdicts):
        if verdict == "reject":
            rejected.append({"seed": str(raw)[:200], "reason": why})
            continue
        if verdict == "pending":  # unverified short link: never queued for crawling, kept for re-verification
            pending.setdefault(url_key(url), (url, domain_only, why, str(raw)[:200]))
            continue
        it = _item(settings, url, domain_only)
        if it is None:
            rejected.append({"seed": str(raw)[:200], "reason": "not crawlable"})
        elif it.canonical_url in seen:
            dups += 1
        else:
            seen.add(it.canonical_url)
            items.append(it)
    if not items and not pending:
        raise HTTPException(422, {"detail": "no valid seed URLs", "rejected": rejected})
    started = await pipeline_service.start(sf, settings, target)  # business + profile job + discovery loop (idempotent)
    async with sf() as s, s.begin():
        bid = (await s.execute(select(Business.id).where(Business.normalized_domain == started.domain))).scalar_one()
        _, new_rows = await queue.enqueue(s, bid, items, utcnow(), settings)
        if pending:  # one row per (business, url): resubmission / retries never duplicate
            await s.execute(pg_insert(PendingSeedVerification).values([
                {"business_id": bid, "url": u, "url_key": hashlib.sha256(k.encode()).hexdigest(), "domain_only": d, "reason": w[:64], "attempts": 1,  # this submission was attempt 1
                 "next_attempt_at": utcnow() + timedelta(seconds=RETRY_BACKOFF_SECONDS[0])} for k, (u, d, w, _) in pending.items()])
                .on_conflict_do_nothing(constraint="uq_pending_seed"))
    return SeedUrlsResponse(
        target_domain=started.domain, seeds_received=len(seeds), seeds_queued=new_rows, seeds_already_queued=len(items) - new_rows,
        seeds_duplicate=dups, seeds_rejected=rejected, pipeline_status=started.status,
        seeds_pending_verification=[{"seed": r, "reason": w} for _, _, w, r in pending.values()],
        message="Seeds queued with top priority; the discovery pipeline runs alongside (python -m app.workers.crawlee_worker)."
                + (" Short links whose destination could not be verified are held and re-checked, not crawled." if pending else ""))

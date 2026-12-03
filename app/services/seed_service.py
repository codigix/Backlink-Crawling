"""Seed-URL submission: user-supplied pages that may link to the target are crawled before everything else, then the
normal discovery pipeline (profile -> Keenable batches) runs as usual."""
from urllib.parse import urlsplit

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import Settings
from app.models import Business
from app.repositories import crawl_queue_repository as queue
from app.schemas.seed import SeedUrlsResponse
from app.services import pipeline_service
from app.services.crawl_service import make_item, url_rejection
from app.services.sync_service import utcnow
from app.utils.url_filter import DEFAULT_EXCLUDED_PATHS, is_excluded_url
from app.utils.domain_normalizer import InvalidDomainError, normalize_domain


def parse_seed(raw: str, excluded: tuple[str, ...] = DEFAULT_EXCLUDED_PATHS) -> tuple[str, bool]:
    """-> (absolute http(s) URL, domain_only). Raises ValueError with the reason."""
    v = (raw or "").strip()
    if not v or any(c.isspace() for c in v):
        raise ValueError("empty or contains whitespace")
    if "://" not in v:
        v = "https://" + v  # bare domain or scheme-less URL
    p = urlsplit(v)
    if p.scheme.lower() not in ("http", "https"):
        raise ValueError("only http/https")
    try:
        normalize_domain(v)  # rejects IPs, credentials, bad hosts, unknown suffixes
    except InvalidDomainError as e:
        raise ValueError(str(e)) from e
    why = url_rejection(v)
    if why:
        raise ValueError(why)
    if r := is_excluded_url(v, excluded):
        raise ValueError(r.reason)
    return v, p.path in ("", "/") and not p.query and not p.fragment


async def submit(sf: async_sessionmaker, settings: Settings, target: str, seeds: list[str]) -> SeedUrlsResponse:
    items, rejected, seen, dups = [], [], set(), 0
    for raw in seeds:
        try:
            url, domain_only = parse_seed(raw, settings.excluded_paths)
        except ValueError as e:
            rejected.append({"seed": str(raw)[:200], "reason": str(e)})
            continue
        # complete page: crawl it directly (no link following); bare domain: homepage + bounded internal expansion
        it = make_item(url, provider="seed", priority=settings.seed_priority, depth=0 if domain_only else settings.crawlee_max_crawl_depth,
                       source_ref="seed")
        if it is None:
            rejected.append({"seed": str(raw)[:200], "reason": "not crawlable"})
        elif it.canonical_url in seen:
            dups += 1
        else:
            seen.add(it.canonical_url)
            items.append(it)
    if not items:
        raise HTTPException(422, {"detail": "no valid seed URLs", "rejected": rejected})
    started = await pipeline_service.start(sf, settings, target)  # business + profile job + discovery loop (idempotent)
    async with sf() as s, s.begin():
        bid = (await s.execute(select(Business.id).where(Business.normalized_domain == started.domain))).scalar_one()
        _, new_rows = await queue.enqueue(s, bid, items, utcnow(), settings)
    return SeedUrlsResponse(
        target_domain=started.domain, seeds_received=len(seeds), seeds_queued=new_rows, seeds_already_queued=len(items) - new_rows,
        seeds_duplicate=dups, seeds_rejected=rejected, pipeline_status=started.status,
        message="Seeds queued with top priority; the discovery pipeline runs alongside (python -m app.workers.crawlee_worker).")

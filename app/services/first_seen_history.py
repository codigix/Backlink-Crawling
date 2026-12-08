"""first_seen from archive evidence: the earliest Wayback Machine snapshot of the SOURCE page whose raw HTML contains an anchor to the
exact destination URL. Free, cached (history_next_check_at), bounded; failures never touch crawling.

A snapshot containing the link proves it existed by then, not that it was inserted then:
  wayback_earliest_snapshot  the earliest snapshot already has the link   -> first_seen = that snapshot (existed no later than)
  wayback_interval           an earlier snapshot lacks it, a later has it  -> first_seen = first snapshot WITH it, first_seen_after = last WITHOUT
No snapshot with the link (or no snapshots, or an error) leaves first_seen NULL. Article dates (JSON-LD, htmldate ...) are never used."""
import asyncio
import logging
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urljoin

import httpx
from bs4 import BeautifulSoup
from sqlalchemy import text

from app.core.config import Settings
from app.core.logging import log
from app.utils.fingerprint import url_key

logger = logging.getLogger(__name__)
CDX = "https://web.archive.org/cdx/search/cdx"
RAW = "https://web.archive.org/web/{ts}id_/{url}"  # id_ = original bytes, links not rewritten
MAX_SNAPSHOTS = 200  # distinct versions (collapse=digest), oldest first. shortcut: a page with more versions only resolves links older than its 200th version (else first_seen stays NULL); upgrade by also querying limit=-1 if that matters
MAX_FETCHES = 12  # snapshot pages per source URL: 2 end checks + log2(200)
CONCURRENCY = 2  # shortcut: polite global cap for the free service; raise only with evidence of headroom
ERROR_RETRY, NONE_RETRY = timedelta(hours=6), timedelta(days=30)
SPACING, COOLDOWN = 1.0, 600  # seconds between archive requests per slot; pause after an HTTP 429 (process-wide)
_cool_until = 0.0
UA = "Mozilla/5.0 (compatible; BacklinkFinderBot/1.0)"


class HistoryError(Exception):
    """Archive unreachable / rate-limited: no conclusion either way."""


class RateLimited(HistoryError):
    pass


def has_link(html: str, source_url: str, dest_url: str) -> bool:
    want = url_key(dest_url)
    return any(url_key(urljoin(source_url, a["href"])) == want for a in BeautifulSoup(html, "lxml").find_all("a", href=True))


def parse_ts(ts: str) -> datetime:
    return datetime.strptime(ts[:14], "%Y%m%d%H%M%S").replace(tzinfo=UTC)


async def _get(client: httpx.AsyncClient, url: str, params=None) -> httpx.Response:
    global _cool_until
    for attempt in range(3):
        if time.monotonic() < _cool_until:
            raise RateLimited("cooling down after HTTP 429")
        await asyncio.sleep(SPACING)
        try:
            r = await client.get(url, params=params)
        except httpx.HTTPError as e:
            if attempt == 2:
                raise HistoryError(repr(e)[:100]) from e
        else:
            if r.status_code < 400:
                return r
            if r.status_code == 429:  # the free service asked us to slow down: stop all lookups for a while, no retry storm
                _cool_until = time.monotonic() + COOLDOWN
                raise RateLimited("HTTP 429")
            if r.status_code not in (429, 500, 502, 503, 504) or attempt == 2:
                raise HistoryError(f"HTTP {r.status_code}")
        await asyncio.sleep(2 ** attempt)
    raise HistoryError("unreachable")


async def snapshots(client: httpx.AsyncClient, source_url: str) -> list[str]:
    r = await _get(client, CDX, {"url": source_url, "output": "json", "fl": "timestamp", "filter": "statuscode:200",
                                 "collapse": "digest", "limit": MAX_SNAPSHOTS})
    try:
        rows = r.json()
    except ValueError:
        rows = []  # CDX answers an empty body when nothing is archived
    return [row[0] for row in rows[1:]]  # row 0 is the header


async def earliest_evidence(snaps: list[str], present) -> tuple[str, str | None, str] | None:
    """present(ts) -> bool (awaitable). snaps oldest-first. -> (first_ts, after_ts, basis) or None.
    shortcut: assumes the link, once added, stays in later versions (binary search); a remove/re-add in between can only make the date later, never earlier than a snapshot that holds the link."""
    if not snaps:
        return None
    if await present(snaps[0]):
        return snaps[0], None, "wayback_earliest_snapshot"
    if len(snaps) == 1 or not await present(snaps[-1]):
        return None
    lo, hi = 0, len(snaps) - 1  # lo lacks the link, hi has it
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if await present(snaps[mid]):
            hi = mid
        else:
            lo = mid
    return snaps[hi], snaps[lo], "wayback_interval"


async def check_source(client: httpx.AsyncClient, source_url: str, dests: list[str]) -> dict[str, tuple | None]:
    """-> {destination: evidence | None}. Raises HistoryError (retry later). One CDX call and one fetch per snapshot, shared by all destinations."""
    snaps = await snapshots(client, source_url)
    pages: dict[str, str] = {}

    async def html(ts: str) -> str:
        if ts not in pages:
            if len(pages) >= MAX_FETCHES:
                raise HistoryError("fetch budget exhausted")
            pages[ts] = (await _get(client, RAW.format(ts=ts, url=source_url))).text
        return pages[ts]

    out = {}
    for d in dests:
        async def present(ts, d=d):
            return has_link(await html(ts), source_url, d)
        out[d] = await earliest_evidence(snaps, present)
    return out


async def run_due(sf, settings: Settings, client: httpx.AsyncClient | None = None) -> int:
    """One bounded pass: claim source URLs whose crawl-verified links have no first_seen, look them up, store the evidence.
    -> source URLs processed. Never raises."""
    try:
        if time.monotonic() < _cool_until:
            return 0
        now = datetime.now(UTC)
        async with sf() as s, s.begin():
            rows = (await s.execute(text("""UPDATE backlink_records SET history_next_check_at = :lease
                WHERE id IN (SELECT id FROM backlink_records WHERE first_seen IS NULL AND first_verified_at IS NOT NULL
                       AND normalized_source_url IN (SELECT normalized_source_url FROM backlink_records
                            WHERE first_seen IS NULL AND first_verified_at IS NOT NULL AND (history_next_check_at IS NULL OR history_next_check_at <= :now)
                            GROUP BY 1 ORDER BY min(coalesce(history_next_check_at, 'epoch')) LIMIT :n)
                       AND (history_next_check_at IS NULL OR history_next_check_at <= :now) FOR UPDATE SKIP LOCKED)
                RETURNING id, source_url, destination_url, normalized_source_url"""),
                {"now": now, "lease": now + timedelta(minutes=30), "n": settings.history_batch})).all()
        by_src: dict[str, tuple[str, list]] = {}
        for id_, src, dst, nsrc in rows:
            by_src.setdefault(nsrc, (src, []))[1].append((id_, dst))
        own = client or httpx.AsyncClient(timeout=settings.http_timeout_seconds, headers={"User-Agent": UA}, follow_redirects=True)
        sem = asyncio.Semaphore(CONCURRENCY)

        async def one(src: str, recs: list) -> None:
            try:
                async with sem:
                    ev = await check_source(own, src, sorted({d for _, d in recs}))
                err = False
            except HistoryError as e:
                ev, err = {}, True
                log(logger, "history lookup failed", level=logging.WARNING, source=src[:200], error=str(e))
            except (ValueError, httpx.InvalidURL) as e:  # a stored URL the client cannot build (bad port ...): permanent, never retried soon, never aborts the pass
                ev, err = {}, False
                log(logger, "history lookup skipped: unusable URL", level=logging.WARNING, source=src[:200], error=repr(e)[:100])
            async with sf() as s, s.begin():
                for id_, dst in recs:
                    e = ev.get(dst)
                    if e:
                        await s.execute(text("""UPDATE backlink_records SET first_seen = :f, first_seen_after = :a, first_seen_source = :b,
                            history_next_check_at = NULL WHERE id = :id AND first_seen IS NULL"""),
                                        {"f": parse_ts(e[0]), "a": parse_ts(e[1]) if e[1] else None, "b": e[2], "id": id_})
                    else:
                        await s.execute(text("UPDATE backlink_records SET history_next_check_at = :t WHERE id = :id AND first_seen IS NULL"),
                                        {"t": datetime.now(UTC) + (ERROR_RETRY if err else NONE_RETRY), "id": id_})
        try:
            await asyncio.gather(*(one(src, recs) for src, recs in by_src.values()))
        finally:
            if client is None:
                await own.aclose()
        return len(by_src)
    except Exception as e:  # noqa: BLE001 - best effort; claimed rows' short lease expires and they retry
        log(logger, "history pass failed", level=logging.ERROR, error=repr(e)[:200])
        return 0

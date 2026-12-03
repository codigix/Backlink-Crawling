"""Persistent per-domain politeness shared by every worker process and by both renderers (HTTP and Playwright).

Crawlee's ThrottlingRequestManager is per-process, in-memory and needs the domain list up front, so it cannot coordinate
several workers and would duplicate the PostgreSQL queue. The state lives in `domain_throttle` instead:
  * next_allowed_at : the next free request slot (min interval or robots crawl-delay, whichever is larger)
  * blocked_until   : 429 / Retry-After back-off; the lease query skips such domains entirely
Slots are handed out under a row lock, so concurrent workers get strictly increasing slots."""
import asyncio
import logging
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from app.crawler.robots_rules import Rules

import httpx
from sqlalchemy import text

from app.core.config import Settings
from app.crawler.redirects import UA
from app.utils.netsafe import host_resolves_public

logger = logging.getLogger(__name__)


def parse_retry_after(value: str | None, now: datetime) -> float | None:
    """Retry-After is delta-seconds or an HTTP date. None when absent or unparsable."""
    if not value:
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
        return max(0.0, ((dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)) - now).total_seconds())
    except (TypeError, ValueError):
        return None


ROBOTS_TOKEN = "BacklinkFinderBot"  # the product token inside our User-Agent; robots groups are matched on it


def robots_crawl_delay(robots_txt: str) -> float | None:
    return Rules(robots_txt, ROBOTS_TOKEN).crawl_delay


ROBOTS_UNREACHABLE_RETRY = 300  # seconds before an unreachable robots.txt is tried again
MAX_ROBOTS_REDIRECTS = 5


def origin_of(url: str) -> str:
    p = urlsplit(url)
    scheme = (p.scheme or "http").lower()
    return f"{scheme}://{(p.hostname or '').lower()}:{p.port or (443 if scheme == 'https' else 80)}"


class RobotsDecision:
    """allowed=True/False is a verdict; allowed=None means 'cannot decide yet' (defer until retry_at, never fail open)."""
    def __init__(self, allowed: bool | None, reason: str, delay: float | None = None, retry_at: datetime | None = None):
        self.allowed, self.reason, self.delay, self.retry_at = allowed, reason, delay, retry_at


async def _fetch_robots(settings: Settings, url: str) -> tuple[str, int | None, str | None, str | None, float | None]:
    """-> (fetch_status, http_status, content, error, retry_after). Redirects are followed manually (<=5), each hop SSRF-checked."""
    parts = urlsplit(url)
    cur = f"{parts.scheme}://{parts.netloc}/robots.txt"
    try:
        async with httpx.AsyncClient(timeout=min(10.0, settings.crawlee_request_timeout), headers={"User-Agent": UA},
                                     follow_redirects=False) as c:
            for _ in range(MAX_ROBOTS_REDIRECTS + 1):
                host = urlsplit(cur).hostname or ""
                if not (settings.crawlee_allow_private_hosts or await host_resolves_public(host)):
                    return "unreachable", None, None, f"blocked non-public host {host}", None
                r = await c.get(cur)
                if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
                    cur = str(httpx.URL(cur).join(r.headers["location"]))
                    continue
                break
            else:
                return "unreachable", None, None, "too many robots redirects", None
        st = r.status_code
        if 200 <= st < 300:
            try:
                robots_crawl_delay(r.text)
            except Exception as e:  # noqa: BLE001
                return "invalid", st, None, repr(e)[:200], None
            return "ok", st, r.text, None, None
        if st in (404, 410):
            return "unavailable", st, None, None, None
        if st in (401, 403):
            return "restricted", st, None, None, None
        if st == 429:
            return "rate_limited", st, None, None, parse_retry_after(r.headers.get("retry-after"), datetime.now(timezone.utc))
        return "unreachable", st, None, f"HTTP {st}", None
    except Exception as e:  # noqa: BLE001 - DNS / TLS / network
        return "unreachable", None, None, f"{type(e).__name__}: {e}"[:200], None


def _verdict(row, url: str, ua: str, fail_open: bool = False) -> RobotsDecision:
    st = row.fetch_status
    if fail_open and st in ("unreachable", "invalid"):  # owner opt-in: robots.txt could not be read at all -> crawl anyway
        return RobotsDecision(True, f"robots.txt {st}: crawling anyway (CRAWLEE_ROBOTS_UNREACHABLE_FAIL_OPEN)")
    if st == "ok":
        if not Rules(row.robots_content or "", ROBOTS_TOKEN).allowed(url):
            return RobotsDecision(False, "robots: disallowed by robots.txt", row.crawl_delay_s)
        return RobotsDecision(True, "ok", row.crawl_delay_s)
    if st == "unavailable":
        return RobotsDecision(True, "robots.txt unavailable (404/410): no restrictions per RFC 9309")
    if st == "restricted":
        return RobotsDecision(False, f"robots: policy fetch restricted (HTTP {row.http_status}); kept unverified")
    return RobotsDecision(None, f"robots: policy {st}", retry_at=row.expires_at)  # rate_limited / unreachable / invalid


async def robots_decision(sf, settings: Settings, url: str, now: datetime) -> RobotsDecision:
    """Shared robots.txt gate for HTTP and Playwright. A failed fetch is cached as a failure (short expiry), never as 'allow'."""
    origin = origin_of(url)
    async with sf() as s:
        row = (await s.execute(text("SELECT * FROM robots_policy_cache WHERE origin = :o"), {"o": origin})).mappings().first()
    row = SimpleNamespace(**row) if row else None
    if row is None or row.expires_at <= now:
        status, http, content, err, retry_after = await _fetch_robots(settings, url)
        if status in ("ok", "unavailable", "restricted"):
            expires = now + timedelta(hours=settings.crawlee_robots_cache_hours)
        elif status == "rate_limited":
            expires = now + timedelta(seconds=min(max(retry_after or 60.0, 60.0), settings.crawlee_retry_after_cap))
            await record_rate_limit(sf, settings, domain_key(url), retry_after, now)
        else:
            expires = now + timedelta(seconds=ROBOTS_UNREACHABLE_RETRY)
        if status != "ok" and row is not None and row.fetch_status == "ok":
            # temporary outage: keep using the last valid policy, retry the fetch after the short interval
            async with sf() as s, s.begin():
                await s.execute(text("UPDATE robots_policy_cache SET expires_at = :e, fetch_error = :er, updated_at = :n WHERE origin = :o"),
                                {"e": expires, "er": f"{status}: {err or http}", "n": now, "o": origin})
            row.expires_at = expires
        else:
            delay = None
            if status == "ok":
                delay = robots_crawl_delay(content or "")
                delay = min(delay, settings.crawlee_max_crawl_delay) if delay is not None else None
            async with sf() as s, s.begin():
                await s.execute(text("""INSERT INTO robots_policy_cache (origin, user_agent, robots_content, fetch_status, http_status, fetched_at,
                    expires_at, crawl_delay_s, fetch_error, updated_at) VALUES (:o, :ua, :c, :st, :h, :n, :e, :d, :er, :n)
                    ON CONFLICT (origin) DO UPDATE SET user_agent = :ua, robots_content = :c, fetch_status = :st, http_status = :h, fetched_at = :n,
                    expires_at = :e, crawl_delay_s = :d, fetch_error = :er, updated_at = :n"""),
                                {"o": origin, "ua": UA, "c": content, "st": status, "h": http, "n": now, "e": expires, "d": delay, "er": err})
            row = SimpleNamespace(fetch_status=status, robots_content=content, crawl_delay_s=delay, http_status=http, expires_at=expires)
    d = _verdict(row, url, UA, settings.crawlee_robots_unreachable_fail_open)
    if d.allowed and d.delay:  # crawl-delay feeds the shared per-domain slot
        async with sf() as s, s.begin():
            await s.execute(text("""INSERT INTO domain_throttle (domain, crawl_delay_s, updated_at) VALUES (:d, :cd, :n)
                ON CONFLICT (domain) DO UPDATE SET crawl_delay_s = GREATEST(COALESCE(domain_throttle.crawl_delay_s, 0), :cd), updated_at = :n"""),
                            {"d": domain_key(url), "cd": d.delay, "n": now})
    return d


async def reserve(sf, settings: Settings, domain: str, now: datetime) -> tuple[float, datetime | None]:
    """Claim the next request slot of a domain. -> (seconds to wait before fetching, defer_until).
    When the wait would exceed CRAWLEE_MAX_INLINE_WAIT nothing is claimed and defer_until says when to come back."""
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO domain_throttle (domain, updated_at) VALUES (:d, :now) ON CONFLICT (domain) DO NOTHING"),
                        {"d": domain, "now": now})
        row = (await s.execute(text("SELECT next_allowed_at, blocked_until, crawl_delay_s FROM domain_throttle WHERE domain = :d FOR UPDATE"),
                               {"d": domain})).one()
        slot = max([now] + [t for t in (row.next_allowed_at, row.blocked_until) if t])
        wait = (slot - now).total_seconds()
        if wait > settings.crawlee_max_inline_wait:
            return wait, slot
        interval = max(settings.crawlee_host_min_interval, row.crawl_delay_s or 0.0)
        await s.execute(text("UPDATE domain_throttle SET next_allowed_at = :n, updated_at = :now WHERE domain = :d"),
                        {"n": slot + timedelta(seconds=interval), "now": now, "d": domain})
        return wait, None


async def record_rate_limit(sf, settings: Settings, domain: str, retry_after: float | None, now: datetime) -> float:
    """429: honour Retry-After, otherwise back off exponentially per consecutive 429 (base = retry backoff setting). -> seconds blocked."""
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO domain_throttle (domain, updated_at) VALUES (:d, :now) ON CONFLICT (domain) DO NOTHING"),
                        {"d": domain, "now": now})
        hits = (await s.execute(text("SELECT rate_limit_hits FROM domain_throttle WHERE domain = :d FOR UPDATE"), {"d": domain})).scalar_one()
        backoff = settings.crawlee_retry_backoff_seconds * 2 ** min(hits, 10)
        secs = min(max(retry_after or 0.0, backoff if retry_after is None else 0.0), settings.crawlee_retry_after_cap)
        await s.execute(text("UPDATE domain_throttle SET blocked_until = :u, rate_limit_hits = :h, updated_at = :now WHERE domain = :d"),
                        {"u": now + timedelta(seconds=secs), "h": hits + 1, "now": now, "d": domain})
        return secs


async def page_gate(sf, settings: Settings, url: str) -> str | None:
    """Shared pre-request gate for requests made outside Crawlee (redirect hops): robots policy of the URL's own origin,
    then the shared per-domain slot. -> None when the request may be made now, otherwise the reason it must not be."""
    d = await robots_decision(sf, settings, url, datetime.now(timezone.utc))
    if d.allowed is False:
        return "robots_disallowed"
    if d.allowed is None:
        return "robots_unknown"
    wait, until = await reserve(sf, settings, domain_key(url), datetime.now(timezone.utc))
    if until is not None:
        return "deferred"
    if wait > 0:
        await asyncio.sleep(wait)
    return None


async def record_success(sf, domain: str, now: datetime) -> None:
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE domain_throttle SET rate_limit_hits = 0, updated_at = :now WHERE domain = :d AND rate_limit_hits > 0"),
                        {"d": domain, "now": now})


def domain_key(url: str) -> str:
    """Throttle key: registered domain (same granularity as the queue's referring_domain), the bare host for IP literals."""
    from app.crawler.extractor import reg_domain_of_url
    return reg_domain_of_url(url) or (urlsplit(url).hostname or "")

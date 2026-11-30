"""Source page publication dates. Additive: the worker writes ONLY the page_dates table (never discovered_urls, outgoing_links, backlinks, history).

  fetch HTML (in memory) -> extract date -> batch-write page_dates -> HTML dropped. No HTML is ever stored.

A page's publication date is NOT the date its backlink was added; it is exposed as `source_page_published` next to (never instead of) first_seen / last_seen.
Disabled unless PAGE_DATES_ENABLED=1 (worker and API field). Extraction is two levels: explicit metadata (regex, no DOM), then htmldate (fast mode).
"""

import asyncio
import codecs
import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser

import httpx

import crawler_core as core
import egress_proxy

log = logging.getLogger("crawler.page_dates")

CONCURRENCY = int(os.environ.get("PAGE_DATES_CONCURRENCY", 20))  # fetches in flight = HTML bodies in memory (each capped by MAX_BYTES)
PER_DOMAIN = int(os.environ.get("PAGE_DATES_PER_DOMAIN", 2))
TIMEOUT = float(os.environ.get("PAGE_DATES_TIMEOUT", 15))
DELAY = float(os.environ.get("PAGE_DATES_DOMAIN_DELAY", 0.2))  # held inside the per-domain slot after each request
BATCH = int(os.environ.get("PAGE_DATES_BATCH", 100))  # rows per write transaction
CLAIM = int(os.environ.get("PAGE_DATES_CLAIM", 200))
CPU_SLOTS = int(os.environ.get("PAGE_DATES_CPU", 2))  # concurrent extractions (threads; the GIL makes more useless)
MAX_BYTES = int(os.environ.get("PAGE_DATES_MAX_BYTES", 2_000_000))  # a longer page is cut: the date is nearly always in the head
MAX_ATTEMPTS = int(os.environ.get("PAGE_DATES_MAX_ATTEMPTS", 3))
MAX_REDIRECTS = 5
LEASE_SECONDS = int(os.environ.get("PAGE_DATES_LEASE_SECONDS", 600))
SEED_EVERY = float(os.environ.get("PAGE_DATES_SEED_EVERY", 900))
UA_TOKEN = "BacklinkGraphBot"
MIN_DATE = date(1995, 1, 1)


def enabled() -> bool:
    return os.environ.get("PAGE_DATES_ENABLED") == "1"


# ---------- extraction ----------

_YMD = re.compile(r"^\s*(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?!\d)")


def parse_date(s) -> date | None:
    """YYYY-MM-DD at the start of s (the date as written, time and zone ignored), between 1995 and tomorrow; else None. A bare year is not a date."""
    m = _YMD.match(s) if isinstance(s, str) else None
    if not m:
        return None
    try:
        d = date(int(m[1]), int(m[2]), int(m[3]))
    except ValueError:
        return None
    return d if MIN_DATE <= d <= date.today() + timedelta(days=1) else None


_LD = re.compile(r'<script\b[^>]*type\s*=\s*["\']application/ld\+json["\'][^>]*>(.*?)</script>', re.I | re.S)
_TAG = re.compile(r"<(?:meta|time)\b[^>]*>", re.I)
_ATTR = re.compile(r'([\w:.-]+)\s*=\s*(?:"([^"]*)"|\'([^\']*)\')')
_LD_SKIP = {"comment", "review", "reviews", "itemlistelement", "relatedlink", "haspart"}  # nested items are other pages' dates
# publication only: never modified / updated / created-on-a-feed names
_META_KEYS = {"article:published_time", "og:article:published_time", "article:published", "og:published_time", "datepublished", "publishdate",
              "publish_date", "publish-date", "pubdate", "dc.date.issued", "dcterms.issued", "dcterms.created", "dc.date.created",
              "parsely-pub-date", "sailthru.date", "citation_publication_date"}


def _walk(node, out: list, depth: int = 0) -> None:
    if depth > 6:
        return
    if isinstance(node, list):
        for n in node:
            _walk(n, out, depth + 1)
    elif isinstance(node, dict):
        if isinstance(node.get("datePublished"), str):
            out.append(node["datePublished"])
        for k, v in node.items():
            if k.lower() not in _LD_SKIP and isinstance(v, (dict, list)):
                _walk(v, out, depth + 1)


def level1(html: str) -> tuple[str, date, str] | None:
    """(source, date, confidence) from explicit publication markup, or None. No DOM is built: JSON-LD is parsed, meta/time tags are scanned.
    JSON-LD with several different datePublished values is a listing page, not one article: ignored. Candidates that disagree by more than a
    day lower the confidence to 'estimated'."""
    cands: list[tuple[str, date]] = []
    ld = set()
    for m in _LD.finditer(html):
        try:
            body = m[1].strip()
            if len(body) > 300_000:
                continue
            _walk(json.loads(re.sub(r"^\s*<!--|-->\s*$", "", body).replace("<![CDATA[", "").replace("]]>", "")), found := [])
        except ValueError:
            continue
        ld.update(d for d in map(parse_date, found) if d)
    if len(ld) == 1:
        cands.append(("jsonld", next(iter(ld))))
    for m in _TAG.finditer(html[:600_000]):
        attrs = {k.lower(): (a or b) for k, a, b in _ATTR.findall(m[0])}
        is_time = m[0][:5].lower() == "<time"
        key = (attrs.get("property") or attrs.get("name") or attrs.get("itemprop") or "").lower()
        val = attrs.get("datetime" if is_time else "content")
        if not val:
            continue
        if is_time:
            tokens = set(attrs.get("class", "").lower().split())
            ok = key == "datepublished" or ("published" in tokens and "updated" not in tokens)  # hAtom / WordPress "entry-date published"
            src = "time"
        else:
            ok, src = key in _META_KEYS, ("microdata" if key == "datepublished" else "meta")
        if ok and (d := parse_date(val)):
            cands.append((src, d))
    if not cands:
        return None
    first = cands[0]
    return first[0], first[1], "reliable" if all(abs((d - first[1]).days) <= 1 for _, d in cands) else "estimated"


_MOD_KEY = re.compile(r"modif|lastmod|updat|revis", re.I)
_MOD_ANY = re.compile(r"""(?:modif|updat|revis|lastmod)\w*\\?["']?\s*[:=]\s*\\?["']?(\d{4}[-/]\d{1,2}[-/]\d{1,2})""", re.I)  # JSON / attribute / JS: lastUpdatedDate, modifyDate, ...
_STRIP = re.compile(r"<(script|style|noscript)\b.*?</\1>|<!--.*?-->|<[^>]+>", re.S | re.I)
_MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"]
_MODWORD = re.compile(r"updat|modif|revis|edited|last|changed", re.I)


def modified_dates(html: str) -> set[date]:
    """Dates the page itself marks as modification dates (htmldate returns one when it is the only date on the page: not a publication date)."""
    out = {parse_date(v) for v in _MOD_ANY.findall(html)}
    for m in _TAG.finditer(html[:600_000]):
        attrs = {k.lower(): (a or b) for k, a, b in _ATTR.findall(m[0])}
        key = attrs.get("property") or attrs.get("name") or attrs.get("itemprop") or attrs.get("http-equiv") or ""
        if _MOD_KEY.search(key) or (m[0][:5].lower() == "<time" and _MOD_KEY.search(attrs.get("class", ""))):
            out.add(parse_date(attrs.get("content") or attrs.get("datetime") or ""))
    out.discard(None)
    return out


def _forms(d: date) -> list[str]:
    mn, dd, mm, y = _MONTHS[d.month - 1], d.day, d.month, d.year
    names = rf"(?:{mn}|{mn[:3]})\.?"
    return [rf"\b{y}-0?{mm}-0?{dd}\b", rf"\b0?{dd}[./-]0?{mm}[./-]{y}\b", rf"\b0?{mm}[./-]0?{dd}[./-]{y}\b",
            rf"\b{names} 0?{dd}(?:st|nd|rd|th)?,? {y}\b", rf"\b0?{dd}(?:st|nd|rd|th)? (?:of )?{names},? {y}\b"]


def visible_unmodified(html: str, d: date) -> bool:
    """True if d is written in the page's visible text and not right after an 'updated / modified / last ...' label. htmldate's guesses that fail this
    are dates from image paths, scripts, JSON blobs, hidden attributes or 'last updated' notes."""
    import html as H
    text = H.unescape(_STRIP.sub(" ", html))
    for f in _forms(d):
        for m in re.finditer(f, text, re.I):
            if not _MODWORD.search(text[max(0, m.start() - 40):m.start()]):
                return True
    return False


_URL_YM = re.compile(r"/(\d{4})/(\d{1,2})/")
_ARCHIVE = re.compile(r"/(?:author|category|tag|tags|categories|archive|archives|search|feed)/|/page/\d+", re.I)  # listing pages: any date on them belongs to a post they list
_LISTING = re.compile(r"^/?$|" + _ARCHIVE.pattern, re.I)  # plus the homepage, for the weak htmldate fallback only


def _tag_dates(html: str) -> set[date]:
    """Dates written in meta content / time datetime attributes (modification-marked ones are excluded by the caller)."""
    out = set()
    for m in _TAG.finditer(html[:600_000]):
        attrs = {k.lower(): (a or b) for k, a, b in _ATTR.findall(m[0])}
        out.add(parse_date(attrs.get("content") or attrs.get("datetime") or ""))
    out.discard(None)
    return out


def level2(html: str, url: str | None, extensive: bool = False) -> date | None:
    """htmldate result, accepted only if it is not a marked modification date, the URL is not a homepage/archive, and the date is a meta/time value,
    visible page text, or matches a /YYYY/MM/ URL date (htmldate also returns dates from image paths, scripts and JSON blobs: those are rejected)."""
    from htmldate import find_date  # lazy: only pages without explicit metadata pay for it
    if _LISTING.search(urlsplit(url or "").path or "/"):
        return None
    d = parse_date(find_date(html, original_date=True, extensive_search=extensive, url=url, min_date=MIN_DATE.isoformat(),
                             max_date=date.today().isoformat()))
    if d is None or d in modified_dates(html):
        return None
    m = _URL_YM.search(url or "")
    return d if (m and (int(m[1]), int(m[2])) == (d.year, d.month)) or d in _tag_dates(html) or visible_unmodified(html, d) else None


def extract(html: str, url: str | None = None, extensive: bool = False) -> tuple[date | None, str | None, str | None]:
    """(published, source, confidence); (None, None, None) when no reliable date exists. Never invents one."""
    if _ARCHIVE.search(urlsplit(url or "").path):
        return None, None, None  # a tag / category / author / paged archive has no publication date of its own
    r = level1(html)
    if r:
        return r[1], r[0], r[2]
    d = level2(html, url, extensive)
    return (d, "htmldate_ext" if extensive else "htmldate_fast", "estimated") if d else (None, None, None)


# ---------- worker ----------

class Outcome:
    __slots__ = ("url_id", "gen", "status", "published", "source", "conf", "error", "retry_at", "attempt")

    def __init__(self, row, status, published=None, source=None, conf=None, error=None, retry_s=None, attempt=True):
        self.url_id, self.gen, self.status, self.published, self.source, self.conf, self.error = row["url_id"], row["lease_gen"], status, published, source, conf, error
        self.attempt = attempt
        tries = row["date_attempts"] + int(attempt)
        if status == "retryable" and tries >= MAX_ATTEMPTS:  # bounded: give up (deferred), never loop
            self.status, self.error = "skipped", f"gave up after {tries} attempts: {error}"
        self.retry_at = datetime.now(timezone.utc) + timedelta(seconds=retry_s if retry_s is not None else 3600 * 2 ** row["date_attempts"]) \
            if self.status == "retryable" else None


class Denied(Exception):
    pass


def _charset(ctype: str | None) -> str:
    m = re.search(r"charset=([\w-]+)", ctype or "", re.I)
    try:
        return codecs.lookup(m[1]).name if m else "utf-8"
    except LookupError:
        return "utf-8"


def retry_after(h: str | None, default: float) -> float:
    try:
        if h and h.strip().isdigit():
            return min(float(h), 86400)
        if h:
            return min(max((parsedate_to_datetime(h) - datetime.now(timezone.utc)).total_seconds(), 0), 86400)
    except (TypeError, ValueError):
        pass
    return default


def _db():
    """The worker's connection. With PAGE_DATES_DATABASE_URL (a role that may write ONLY page_dates, see deploy/page_dates_grants.sql) the database itself
    refuses any other write; without it the shared pool is used (local development)."""
    dsn = os.environ.get("PAGE_DATES_DATABASE_URL")
    return core.Connection.connect(dsn, **core._conn_kwargs()) if dsn else core.connect()


def pool_busy() -> bool:
    """True when the shared DB pool is exhausted: the crawler and API come first."""
    s = core.pool_stats()
    return s.get("requests_waiting", 0) > 0 or (s.get("pool_size", 0) >= s["pool_max"] and s.get("pool_available", 1) == 0)


def seed(conn) -> int:
    """Queue (idempotently) every source page of an active html link into a registered business / competitor, and of a verified backlink. Bounded by the
    targets' own links (index idx_outgoing_dest_active), never a scan of the whole table; a new target or a newly found link is picked up on the next run."""
    n = conn.execute(
        "INSERT INTO page_dates (url_id) SELECT d.id FROM businesses b JOIN outgoing_links l ON l.destination_domain=b.domain AND l.link_type='html'"
        " AND l.is_active=1 AND l.source_domain<>b.domain JOIN discovered_urls d ON d.url=l.source_url WHERE b.active=1 ON CONFLICT DO NOTHING").rowcount
    n += conn.execute("INSERT INTO page_dates (url_id) SELECT d.id FROM backlinks k JOIN discovered_urls d ON d.url=k.source_url WHERE k.is_active=1"
                      " ON CONFLICT DO NOTHING").rowcount
    return n


def claim(conn, owner: str, n: int) -> list[dict]:
    """Atomically lease up to n eligible rows (pending, due retries, expired leases). lease_gen is the fencing token of the later write."""
    return [dict(r) for r in conn.execute(
        "WITH c AS (SELECT url_id FROM page_dates WHERE (date_status IN ('pending','retryable') AND (date_next_retry_at IS NULL OR date_next_retry_at<=now()))"
        " OR (date_status='processing' AND lease_expires<now()) ORDER BY (url_id * 2654435761) % 4294967296 LIMIT ? FOR UPDATE SKIP LOCKED)"
        " UPDATE page_dates p SET date_status='processing', lease_owner=?, lease_expires=now()+(? * interval '1 second'), lease_gen=p.lease_gen+1"
        " FROM c, discovered_urls d WHERE p.url_id=c.url_id AND d.id=p.url_id RETURNING p.url_id, p.lease_gen, p.date_attempts, d.url", (n, owner, LEASE_SECONDS))]


def write(conn, outs: list[Outcome]) -> int:
    """One statement per batch. Fenced: a stale worker (lease expired and re-claimed) or a row no longer 'processing' is not touched."""
    c = [list(x) for x in zip(*[(o.url_id, o.gen, o.status, o.published, o.source, o.conf, int(o.attempt), o.retry_at, (o.error or "")[:300] or None) for o in outs])]
    return conn.execute(
        "UPDATE page_dates p SET date_status=t.s, published_at=t.d, published_source=t.src, published_confidence=t.c, date_checked_at=now(),"
        " date_attempts=p.date_attempts+t.a, date_next_retry_at=t.nr, date_error=t.err, lease_owner=NULL, lease_expires=NULL"
        " FROM unnest(?::bigint[], ?::int[], ?::text[], ?::date[], ?::text[], ?::text[], ?::int[], ?::timestamptz[], ?::text[]) AS t(id, gen, s, d, src, c, a, nr, err)"
        " WHERE p.url_id=t.id AND p.lease_gen=t.gen AND p.date_status='processing'", c).rowcount


class Enricher:
    """One per process. Keep-alive HTTP pool, robots cache, per-domain slots; every request goes through the egress proxy and the SSRF check."""

    def __init__(self, owner: str = "page_dates") -> None:
        self.owner, self.client = f"{owner}:{os.getpid()}:{id(self) & 0xffff}", None
        self.robots: dict = {}
        self.rlocks: dict = {}
        self.slots: dict = {}
        self.cool: dict = {}  # registrable domain -> monotonic time before which it answered 429
        self.cpu = asyncio.Semaphore(CPU_SLOTS)
        self.wlock = asyncio.Lock()
        self.last_seed = None  # None = decide on the first cycle
        self.stats = {"fetched": 0, "found": 0, "unknown": 0, "retryable": 0, "skipped": 0, "http": 0, "cpu_s": 0.0}

    def _client(self) -> httpx.AsyncClient:
        if self.client is None:
            self.client = httpx.AsyncClient(
                proxy=egress_proxy.ensure(), trust_env=False, follow_redirects=False, timeout=httpx.Timeout(TIMEOUT),
                limits=httpx.Limits(max_connections=CONCURRENCY + 4, max_keepalive_connections=CONCURRENCY, keepalive_expiry=30),
                headers={"User-Agent": core.USER_AGENT, "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.3"})
        return self.client

    async def aclose(self) -> None:
        if self.client:
            await self.client.aclose()
            self.client = None

    async def _robots(self, url: str) -> bool | None:
        """True allowed, False disallowed, None robots.txt unreachable (5xx / network: try later). 4xx = no robots = allowed."""
        p = urlsplit(url)
        origin = f"{p.scheme}://{p.netloc}"
        async with self.rlocks.setdefault(origin, asyncio.Lock()):
            hit = self.robots.get(origin)
            if hit is None or hit[0] < time.monotonic():
                rp = None
                try:
                    r = await self._fetch(origin + "/robots.txt", 500_000, robots=False)
                    rp = RobotFileParser()
                    if r[0] < 300:
                        rp.parse(r[2].decode("utf-8", "replace").splitlines())
                    elif r[0] < 500:
                        rp.allow_all = True
                    else:
                        rp = None
                except (httpx.HTTPError, Denied, asyncio.TimeoutError, OSError):
                    rp = None
                hit = self.robots[origin] = (time.monotonic() + (3600 if rp else 300), rp)
                if len(self.robots) > 5000:
                    self.robots.clear()
        return None if hit[1] is None else hit[1].can_fetch(UA_TOKEN, url)

    async def _fetch(self, url: str, cap: int, robots: bool = True) -> tuple[int, dict, bytes, str]:
        """GET with manual redirects: SSRF check (and robots.txt) before every hop, body cut at `cap` bytes. Returns (status, headers, body, final_url)."""
        for _ in range(MAX_REDIRECTS + 1):
            why = await asyncio.to_thread(core.blocked_reason, url)
            if why:
                raise Denied(("dns: " if why.startswith("DNS failure") else "blocked: ") + why)
            if robots:
                ok = await self._robots(url)
                if ok is None:
                    raise Denied("robots_unreachable")
                if not ok:
                    raise Denied("robots_disallowed")
            real, extra = core.test_route(url)
            self.stats["http"] += 1
            for attempt in (0, 1):  # a kept-alive connection the peer/proxy closed meanwhile fails on reuse: one fresh try
                try:
                    async with asyncio.timeout(TIMEOUT * 2):
                        async with self._client().stream("GET", real, headers=extra) as r:
                            if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
                                url = urljoin(url, r.headers["location"])
                                break
                            ctype = (r.headers.get("content-type") or "").lower()
                            if r.status_code < 300 and ctype and "html" not in ctype and "xml" not in ctype and robots:
                                raise Denied("not_html")
                            chunks, n = [], 0
                            async for ch in r.aiter_bytes():
                                chunks.append(ch)
                                n += len(ch)
                                if n >= cap:
                                    break
                            return r.status_code, dict(r.headers), b"".join(chunks)[:cap], url
                except (httpx.RemoteProtocolError, httpx.ReadError):
                    if attempt:
                        raise
        raise Denied("too_many_redirects")

    async def _one(self, row: dict, stop: asyncio.Event | None) -> Outcome | None:
        url, dom = row["url"], core.registrable_domain(core.hostname(row["url"]))
        if stop is not None and stop.is_set():
            return None  # lease expires, the row is re-claimed later
        if (wait := self.cool.get(dom, 0) - time.monotonic()) > 0:  # a 429 host is not hammered by the other rows of the batch
            return Outcome(row, "retryable", error="host rate limited", retry_s=max(60, wait), attempt=False)
        try:
            async with self.slots.setdefault(dom, asyncio.Semaphore(PER_DOMAIN)):
                try:
                    status, headers, body, final = await self._fetch(url, MAX_BYTES)
                finally:
                    await asyncio.sleep(DELAY)
        except Denied as e:
            m = str(e)
            return Outcome(row, "retryable" if m.startswith(("dns", "robots_unreachable")) else "skipped", error=m)
        except (httpx.HTTPError, asyncio.TimeoutError, OSError) as e:
            return Outcome(row, "retryable", error=f"{type(e).__name__}: {e}"[:200])
        if status == 429:
            ra = retry_after(headers.get("retry-after"), 300 * 2 ** row["date_attempts"])
            self.cool[dom] = time.monotonic() + min(ra, 60)
            return Outcome(row, "retryable", error="HTTP 429", retry_s=ra)
        if status >= 500:
            return Outcome(row, "retryable", error=f"HTTP {status}")
        if status == 403:
            return Outcome(row, "retryable" if row["date_attempts"] < 1 else "skipped", error="HTTP 403", retry_s=86400)  # one retry, never a bypass
        if status >= 300:
            return Outcome(row, "skipped", error=f"HTTP {status}")
        html = body.decode(_charset(headers.get("content-type")), "replace")
        del body
        try:
            async with self.cpu:
                t = time.perf_counter()
                d, src, conf = await asyncio.to_thread(extract, html, final)
                self.stats["cpu_s"] += time.perf_counter() - t
        except Exception as e:  # noqa: BLE001 - a parser failure is an 'unknown' page, never a crash
            return Outcome(row, "unknown", error=f"extract failed: {type(e).__name__}: {e}"[:200])
        finally:
            html = None  # released
        return Outcome(row, "found", d, src, conf) if d else Outcome(row, "unknown")

    async def process(self, rows: list[dict], stop: asyncio.Event | None = None) -> int:
        sem, out, done = asyncio.Semaphore(CONCURRENCY), [], 0

        async def flush(force: bool) -> None:
            nonlocal done
            if len(out) >= BATCH or (force and out):
                batch = out[:BATCH] if not force else out[:]
                del out[:len(batch)]
                async with self.wlock:  # one writer connection at a time
                    def w():
                        with _db() as c:
                            return write(c, batch)
                    try:
                        done += await asyncio.to_thread(core.retry_locked, w)
                    except Exception:  # noqa: BLE001 - rows stay 'processing' and come back when their lease expires
                        log.exception("page_dates write failed (%d rows stay leased)", len(batch))

        async def one(row) -> None:
            async with sem:
                o = await self._one(row, stop)
            if o is not None:
                self.stats[o.status] += 1
                out.append(o)
                await flush(False)

        await asyncio.gather(*(one(r) for r in rows))
        while out:
            await flush(True)
        self.stats["fetched"] += len(rows)
        return done

    async def cycle(self, stop: asyncio.Event | None = None) -> bool:
        """One worker round; True = there was work (the supervisor comes back quickly)."""
        if await asyncio.to_thread(pool_busy):
            return False
        if self.last_seed is None:  # first round of this process: queue everything only if nothing was ever queued; else the next queueing is SEED_EVERY away
            def empty():
                with _db() as c:
                    return c.execute("SELECT 1 FROM page_dates LIMIT 1").fetchone() is None
            self.last_seed = -SEED_EVERY - 1 if await asyncio.to_thread(empty) else time.monotonic()
        if time.monotonic() - self.last_seed > SEED_EVERY:
            def s():
                with _db() as c:
                    return seed(c)
            n = await asyncio.to_thread(core.retry_locked, s)
            self.last_seed = time.monotonic()
            if n:
                log.info("page_dates: %d source pages queued", n)

        def cl():
            with _db() as c:
                return claim(c, self.owner, CLAIM)
        rows = await asyncio.to_thread(core.retry_locked, cl)
        if not rows:
            return False
        await self.process(rows, stop)
        return True


# ---------- API ----------

def attach(items: list[dict], key: str = "source_url") -> None:
    """Add `source_page_published` to each item of an already-paginated result: ONE indexed lookup (discovered_urls.url is unique, page_dates PK is the
    id), no HTTP, no parsing. Any failure leaves the response exactly as it was. No-op unless PAGE_DATES_ENABLED=1."""
    if not enabled() or not items:
        return
    try:
        urls = list({i[key] for i in items if i.get(key)})
        with core.connect() as c:  # ONE json value instead of 1000 rows: building a row object per result was half of the cost
            got = c.execute(
                "SELECT COALESCE(jsonb_object_agg(u.url, jsonb_build_array(p.published_at::text, p.published_source, p.published_confidence, p.date_status)), '{}'::jsonb) AS j"
                " FROM unnest(?::text[]) u(url) JOIN discovered_urls d ON d.url=u.url JOIN page_dates p ON p.url_id=d.id", (urls,)).fetchone()["j"]
        for i in items:
            r = got.get(i.get(key))
            i["source_page_published"] = ({"date": r[0], "source": r[1], "confidence": r[2], "status": r[3]} if r
                                          else {"date": None, "source": None, "confidence": None, "status": "not_queued"})
    except Exception:  # noqa: BLE001
        log.warning("page_dates attach failed; response unchanged", exc_info=True)


async def _main() -> None:
    """Standalone worker process (own GIL, so it cannot slow the crawler's event loop): python page_dates.py. Needs PAGE_DATES_ENABLED=1 and a migrated database."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one INFO line per request buries the real messages
    e = Enricher()
    while True:
        try:
            busy = await e.cycle()
        except Exception:  # noqa: BLE001 - keep the worker alive; leases recover whatever was in flight
            log.exception("page_dates cycle failed")
            busy = False
        await asyncio.sleep(0 if busy else 60)  # busy: straight to the next batch (the pool/backlog checks inside cycle() are the throttle)


if __name__ == "__main__":
    if not enabled():
        raise SystemExit("PAGE_DATES_ENABLED is not 1: nothing to do")
    if not os.environ.get("PAGE_DATES_DATABASE_URL"):
        core.refuse_tunnel_writes("run the page_dates worker")  # on a tunnel it must use the restricted role or be explicitly allowed
    asyncio.run(_main())

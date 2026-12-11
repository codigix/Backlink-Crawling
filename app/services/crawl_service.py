"""Turns one crawled page into database facts: backlinks (deduplicated against every provider), verification
results / status changes, newly discovered URLs, and the queue row's next state."""
import hashlib
import re
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import urlsplit

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.logging import log
from app.crawler.extractor import ExtractedLink, PageExtract, reg_domain_of_url
from app.crawler.platforms import classify_platform
from app.models import Business, BacklinkVerification, CrawlAttempt, SyncHistory
from app.repositories import backlink_repository as repo
from app.repositories import crawl_queue_repository as queue
from app.repositories.crawl_queue_repository import QueueItem
from app.utils.gmb import is_maps_source
from app.utils.fingerprint import backlink_fingerprint, occurrence_fingerprint, url_key
from app.utils.target_match import is_target_business_link, normalize_targets
from app.utils.url_filter import is_excluded_url
from app.utils.netsafe import SKIP_EXTENSIONS, host_is_syntactically_safe, is_adult_host

import logging

logger = logging.getLogger(__name__)


@dataclass
class Job:
    """Plain snapshot of a leased queue row (safe to use outside a DB session)."""

    id: int
    business_id: int
    url: str
    depth: int
    provider: str
    retry_count: int
    render_js: bool
    target_domain: str
    keywords: list[str]
    batch_id: int | None = None
    lease_gen: int | None = None  # fencing token of the lease this job was claimed under (None fails closed on writes)
    aliases: frozenset[str] = frozenset()  # owner-declared extra domains
    others: dict[int, frozenset[str]] = field(default_factory=dict)  # every OTHER tracked business: id -> target hostnames

    @property
    def targets(self) -> frozenset[str]:
        return normalize_targets({self.target_domain, *self.aliases})


# Utility pages with no backlink value, by host + path prefix (never a whole domain: profile/company pages stay crawlable).
_G = r"(?:www\.)?google\.[a-z.]+"
_JUNK_RULES: list[tuple[str, tuple[str, ...], str]] = [
    (_G, ("/search", "/url", "/imgres", "/travel", "/preferences"), "excluded_search_page"),
    (r"(?:www\.)?bing\.com", ("/search", "/images/search", "/videos/search", "/news/search", "/ck/", "/travel"), "excluded_search_page"),
    (r"(?:www\.)?(?:duckduckgo\.com|search\.yahoo\.com|yandex\.[a-z.]+|search\.brave\.com)", ("/",), "excluded_search_page"),
    (r"(?:www\.)?bing\.com", ("/maps",), "excluded_maps_page"),
    (r"(?:maps\.apple\.com|(?:www\.)?waze\.com|(?:www\.)?openstreetmap\.org)", ("/",), "excluded_maps_page"),
    (r"(?:api\.|web\.|chat\.)whatsapp\.com|wa\.me", ("/",), "excluded_social_action"),
    (r"(?:www\.)?whatsapp\.com", ("/send",), "excluded_social_action"),
    (r"(?:[a-z]+\.)?linkedin\.com", ("/login", "/signup", "/uas/", "/checkpoint", "/authwall", "/share", "/sharing/", "/sharearticle"),
     "excluded_login_page"),
    (r"(?:[a-z]+\.)?(?:facebook|fb)\.com", ("/sharer", "/sharer.php", "/share", "/share.php", "/dialog/", "/plugins/", "/tr", "/l.php"), "excluded_social_action"),
    (r"(?:[a-z]+\.)?(?:facebook|fb)\.com", ("/login", "/login.php", "/recover", "/r.php"), "excluded_login_page"),
    (r"(?:[a-z]+\.)?(?:twitter|x)\.com", ("/intent/", "/share", "/i/flow", "/i/oauth"), "excluded_social_action"),
    (r"(?:[a-z]+\.)?(?:twitter|x)\.com", ("/login", "/i/flow/login"), "excluded_login_page"),
    (r"(?:www\.)?instagram\.com", ("/accounts/",), "excluded_login_page"),
    (r"(?:www\.)?pinterest\.[a-z.]+", ("/pin/create", "/pin-builder"), "excluded_social_action"),
    (r"(?:www\.)?reddit\.com", ("/submit",), "excluded_social_action"),
    (r"(?:www\.)?reddit\.com", ("/login",), "excluded_login_page"),
    (r"(?:www\.)?tumblr\.com", ("/share", "/widgets/share"), "excluded_social_action"),
    (r"(?:t|telegram)\.me", ("/share",), "excluded_social_action"),
    (r"accounts\.google\.com|login\.microsoftonline\.com|login\.live\.com", ("/",), "excluded_login_page"),
]
_JUNK_RULES = [(re.compile(h + "$"), pre, why) for h, pre, why in _JUNK_RULES]
_LOGIN_PATHS = {"/login", "/log-in", "/signin", "/sign-in", "/signup", "/sign-up", "/wp-login.php", "/logout"}
_UTILITY_PREFIXES = ("/cdn-cgi/", "/wp-admin", "/xmlrpc.php")
_SHARE_QUERY = re.compile(r"(?:^|&)(?:share|replytocom)=", re.I)


def _junk_reason(host: str, path: str, query: str) -> str | None:
    """Search / maps / login / social-action / utility URL (None = not junk). Matches path prefixes on segment boundaries."""
    path = path.lower().rstrip("/") or "/"
    for host_re, prefixes, why in _JUNK_RULES:
        if host_re.match(host) and any(path == pre.rstrip("/") or path.startswith(pre if pre.endswith("/") else pre + "/") for pre in prefixes):
            return why
    if path in _LOGIN_PATHS:
        return "excluded_login_page"
    if path.startswith(_UTILITY_PREFIXES) or _SHARE_QUERY.search(query):
        return "excluded_utility_page"
    return None


def url_rejection(url: str, junk: bool = True) -> str | None:
    """Why a URL may not enter the crawl queue (None = fine). Every rejection is recorded, never silently dropped.
    junk=False skips the search/maps/login/social-action rules (a URL the owner submitted as a seed is taken as given)."""
    from urllib.parse import urlsplit

    from app.utils.fingerprint import clean_url

    cleaned = clean_url(url)
    if not cleaned:
        return "invalid_url"
    p = urlsplit(cleaned)
    if not host_is_syntactically_safe(p.hostname):
        return "non_public_host"
    if is_adult_host(p.hostname):
        return "adult_site"
    if is_maps_source(cleaned):
        return "excluded_gmb_link"
    if p.path.lower().endswith(SKIP_EXTENSIONS):
        return "unsupported_file_type"
    if junk and (why := _junk_reason((p.hostname or "").lower(), p.path, p.query)):
        return why
    if len(cleaned) > 2000:
        return "url_too_long"
    return None if reg_domain_of_url(cleaned) else "invalid_url"


def make_item(url: str, *, provider: str, priority: int, depth: int, source_ref: str, query_id: int | None = None,
              title: str | None = None, snippet: str | None = None, published_at: datetime | None = None, batch_id: int | None = None,
              junk: bool = True) -> QueueItem | None:
    """Validate + normalise a URL into a queue item (None when it is not something we may crawl)."""
    from app.utils.fingerprint import clean_url

    cleaned = clean_url(url)
    if not cleaned or url_rejection(cleaned, junk):
        return None
    domain = reg_domain_of_url(cleaned)
    if not domain:
        return None
    canonical = url_key(cleaned)
    return QueueItem(url=cleaned, canonical_url=canonical, domain=domain, provider=provider, priority=priority, depth=depth,
                     source_ref=source_ref, query_id=query_id, title=(title or None) and title[:500],
                     snippet=(snippet or None) and snippet[:1000], published_at=published_at,
                     fingerprint=hashlib.sha256(canonical.encode()).hexdigest(), batch_id=batch_id)


_STOP = {"the", "and", "for", "with", "our", "you", "your", "best", "top", "inc", "llc", "ltd"}


def keyword_tokens(keywords: list[str]) -> list[str]:
    out = []
    for k in keywords:
        out.extend(w for w in re.split(r"\W+", k.lower()) if len(w) >= 3 and w not in _STOP)
    return sorted(set(out))


def select_outlinks(ex: PageExtract, job: Job, settings: Settings, page_domain: str | None, queue_id: int) -> list[QueueItem]:
    """Which links on this page become crawl jobs. Bounded by depth, a per-page cap, and relevance: near the
    seed we follow broadly, deeper we only follow links that look related to the business."""
    next_depth = job.depth + 1
    if next_depth > settings.crawlee_max_crawl_depth:
        return []
    kw = keyword_tokens(job.keywords)
    scored: list[tuple[int, QueueItem]] = []
    skipped = 0
    for ol in ex.outlinks:
        if is_excluded_url(ol.url, settings.excluded_paths):  # before scoring, so it cannot take one of the capped link slots
            skipped += 1
            continue
        dom = reg_domain_of_url(ol.url)
        if not dom or is_target_business_link(ol.url, job.targets):
            continue
        if any(is_target_business_link(ol.url, tg) for tg in job.others.values()):  # another tracked business's own site: a backlink target here, not a page to crawl
            continue
        hay = f"{ol.url} {ol.anchor}".lower()
        hits = sum(1 for k in kw if k in hay)
        if next_depth >= 2 and hits == 0:
            continue
        bonus = min(hits, 3) * 8 + (0 if dom == page_domain else 4)  # prefer related, then external (new domains)
        item = make_item(ol.url, provider="seed" if job.provider == "seed" else "crawlee", priority=max(1, 60 - 10 * next_depth + bonus), depth=next_depth,
                         source_ref=f"page:{queue_id}", title=ol.anchor or None, batch_id=job.batch_id)
        if item:
            scored.append((item.priority, item))
    if skipped:
        logger.debug("URL_SKIPPED_PATH_RULE: %d outlinks of queue row %s", skipped, queue_id)
    scored.sort(key=lambda t: -t[0])
    return [it for _, it in scored[:settings.crawlee_max_links_per_page]]


def _rows_for_page(job: Job, ex: PageExtract, status: int | None, now: datetime, existing_anchor: dict[str, str | None]
                   ) -> tuple[list[dict[str, Any]], set[str]]:
    """Build upsert rows. Identity rule: one distinct link from the page to a destination -> the plain
    source/destination fingerprint (this is what merges it with a record APIBacklinks stored). Several distinct
    links -> the one matching the stored record's anchor keeps the plain fingerprint, the rest get
    occurrence-specific fingerprints. Returns (rows, base fingerprints that stay ambiguous)."""
    src_domain = reg_domain_of_url(ex.source_url) or (urlsplit(ex.source_url).hostname or "")  # IP literals / unknown suffixes have no registered domain
    groups: dict[str, list[ExtractedLink]] = {}
    for l in ex.backlinks:
        groups.setdefault(backlink_fingerprint(ex.source_url, l.target_url, l.tag), []).append(l)
    rows, ambiguous = [], set()
    pub = ex.published
    for base_fp, links in groups.items():
        base_taken = len(links) == 1
        if len(links) > 1:
            stored = existing_anchor.get(base_fp)
            for l in links:
                if base_fp in existing_anchor and stored == l.anchor_norm and not base_taken:
                    base_taken = True
                    l.occ_key = ""  # takes the plain fingerprint
                    break
            if not base_taken and base_fp in existing_anchor:
                ambiguous.add(base_fp)
        for l in links:
            plain = len(links) == 1 or l.occ_key == ""
            fp = base_fp if plain else occurrence_fingerprint(base_fp, l.occ_key)
            rows.append({
                "business_id": job.business_id, "fingerprint": fp, "source_target_fingerprint": base_fp,
                "occurrence_key": "" if plain else l.occ_key, "source_url": ex.source_url, "destination_url": l.target_url,
                "source_domain": src_domain, "destination_domain": reg_domain_of_url(l.target_url) or job.target_domain, "anchor_text": l.anchor_text,
                "normalized_anchor_text": l.anchor_norm, "rel_attributes": " ".join(l.rel_tokens) or None, "link_type": l.tag,
                "is_nofollow": l.is_nofollow, "is_sponsored": l.is_sponsored, "is_ugc": l.is_ugc, "is_dofollow": l.is_dofollow,
                "link_kind": l.link_kind, "placement": l.placement, "image_url": l.image_url, "image_alt": l.image_alt,
                "image_title": l.image_title, "surrounding_context": l.context, "redirect_chain": l.redirect_chain,
                "normalized_source_url": url_key(ex.source_url), "normalized_target_url": url_key(l.target_url),
                "source_title": ex.title, "source_language": ex.language, "source_http_status": status,
                "published_at": pub.value if pub else None, "published_date_source": pub.source if pub else None,
                "published_date_confidence": pub.confidence if pub else None, "published_date_raw": pub.raw if pub else None,
                "last_seen": now, "first_verified_at": now, "last_verified_at": now, "status": "active", "last_verification_result": "present"})
    return rows, ambiguous


async def _verification_unknown(s: AsyncSession, job: Job, keys: list[str], status: int | None, attempt_id: int, now: datetime,
                                state: str | None = None) -> None:
    """A failed fetch is not evidence either way: record 'unknown', change no status, but note the attempt. last_verified_at (the last
    time evidence was obtained) is NOT moved; the outcome and its time are kept in last_verification_*."""
    ids = [r[0] for r in (await s.execute(text(
        "SELECT id FROM backlink_records WHERE business_id = :b AND normalized_source_url = ANY(:k)"),
        {"b": job.business_id, "k": keys})).all()]
    if ids:
        await s.execute(pg_insert(BacklinkVerification).values([
            {"backlink_id": i, "attempt_id": attempt_id, "verified_at": now, "result": "unknown", "http_status": status} for i in ids]))
        await _mark_unknown(s, ids, now, state)


_QUALITY_CATEGORY = {"JS_RENDER_REQUIRED": "js_required", "CHALLENGE_PAGE": "challenge", "LOGIN_REQUIRED": "login",
                     "CONSENT_REQUIRED": "consent", "SOFT_404": "soft_404", "CONTENT_TRUNCATED": "truncated"}


def page_state(outcome: str, status: int | None, error: str | None = None, *, found: int = 0, js_needed: bool = False,
               quality: str | None = None) -> tuple[str, str | None]:
    """-> (page_state, failure_category). A blocked or failed page is never reported as 'no target link'. `quality` = the page_quality
    verdict for a 200 page that is not a usable observation (it wins over 'no target link', never over a found link)."""
    e = (error or "").lower()
    if outcome == "ok":
        if js_needed:
            quality = quality or "JS_RENDER_REQUIRED"
        if quality and not found:
            return quality, _QUALITY_CATEGORY[quality]
        return ("TARGET_LINK_FOUND" if found else "NO_TARGET_LINK_FOUND"), None
    if "robots" in e or "skipped:" in e:
        return "ROBOTS_DISALLOWED", "robots"
    if status == 451:
        return "HTTP_451", "legal_restriction"  # restricted: a policy answer, never evidence that the link was removed
    if status == 403:
        return "HTTP_403", "access_denied"
    if status == 401:
        return "AUTH_REQUIRED", "access_denied"
    if outcome == "interrupted":
        return "INTERRUPTED", "interrupted"
    if status == 429:
        return "HTTP_429", "rate_limited"
    if status is not None and status >= 500:
        return "HTTP_5XX", "http_error"
    if "not html" in e:
        return "INVALID_CONTENT_TYPE", "content_type"
    if outcome == "timeout" or "timeout" in e or "timed out" in e:
        return "TIMEOUT", "timeout"
    if any(w in e for w in ("getaddrinfo", "name resolution", "name or service", "nodename", "non-public host", "err_name_not_resolved")):
        return "DNS_ERROR", "dns"
    if "ssl" in e or "certificate" in e or "tls" in e:
        return "TLS_ERROR", "tls"
    if status in (404, 410):
        return "HTTP_" + str(status), "not_found"
    return "FAILED", "other"


async def _record_misses(s: AsyncSession, ids: list[int], now: datetime, settings: Settings, state: str) -> dict[int, tuple[str, str]]:
    """One clean, content-validated miss for these backlinks. -> {id: (status, last_verification_result)}.
    The miss only counts when the previous one is at least crawlee_confirm_interval_hours old (a duplicate / replayed result adds nothing,
    so this is idempotent), and 'lost' needs crawlee_confirm_misses counted misses. Runs inside the queue-row lock held by store_*()."""
    if not ids:
        return {}
    res = await s.execute(text("""
        UPDATE backlink_records b SET
            miss_count = CASE WHEN d.due THEN b.miss_count + 1 ELSE b.miss_count END,
            first_missed_at = coalesce(b.first_missed_at, :now),
            last_missed_at = CASE WHEN d.due THEN :now ELSE b.last_missed_at END,
            status = CASE WHEN b.status = 'lost' THEN 'lost'
                          WHEN b.status = 'active' THEN (CASE WHEN d.due AND b.miss_count + 1 >= :n THEN 'lost' ELSE 'active' END)
                          ELSE 'unknown' END,
            last_verification_result = CASE WHEN b.status = 'lost' OR (b.status = 'active' AND d.due AND b.miss_count + 1 >= :n)
                                            THEN 'absent' ELSE 'absent_pending' END,
            last_verified_at = :now, last_verification_at = :now, last_verification_state = :st, updated_at = :now
        FROM (SELECT id, (last_missed_at IS NULL OR last_missed_at <= CAST(:now AS timestamptz) - make_interval(secs => CAST(:iv AS double precision))) AS due
              FROM backlink_records WHERE id = ANY(:ids) ORDER BY id FOR UPDATE) d
        WHERE b.id = d.id RETURNING b.id, b.status, b.last_verification_result"""),
        {"now": now, "n": settings.crawlee_confirm_misses, "iv": settings.crawlee_confirm_interval_hours * 3600, "ids": sorted(ids), "st": state})
    return {r[0]: (r[1], r[2]) for r in res}


async def _mark_unknown(s: AsyncSession, ids: list[int], now: datetime, state: str | None) -> None:
    if ids:
        await s.execute(text("UPDATE backlink_records SET last_verification_result = 'unknown', last_verification_at = :now, "
                             "last_verification_state = :st WHERE id = ANY(:ids)"), {"ids": ids, "now": now, "st": state})


def _audit_cols(audit: dict | None, job: Job, url: str) -> dict:
    a = dict(audit or {})
    a.setdefault("source_platform", classify_platform(url)[0])
    a.setdefault("renderer", "PLAYWRIGHT" if job.render_js else "HTTP")
    return {k: v for k, v in a.items() if k in ("page_state", "failure_category", "renderer", "final_url", "content_type", "content_length",
                                                 "fetch_ms", "anchors_extracted", "target_links_matched", "source_platform", "redirect_chain")}


async def _store_other_business(s: AsyncSession, job: Job, bid: int, ox: PageExtract, status: int, now: datetime) -> tuple[int, int]:
    """Links on this page that point at ANOTHER tracked business. Only genuine target links reach this point (filtered in memory by
    the central matcher); they are inserted/enriched for that business. Nothing else about that business is touched: no 'lost'
    marking, no counters (the worker refreshes aggregates), so historical records stay as they are. -> (links, inserted)."""
    bjob = replace(job, business_id=bid, target_domain=next(iter(sorted(job.others[bid]))) if job.others.get(bid) else job.target_domain)
    base_fps = {backlink_fingerprint(ox.source_url, l.target_url, l.tag) for l in ox.backlinks}
    existing_anchor = {r[0]: r[1] for r in (await s.execute(text(
        "SELECT fingerprint, normalized_anchor_text FROM backlink_records WHERE fingerprint = ANY(:f)"), {"f": list(base_fps)})).all()}
    rows, _ = _rows_for_page(bjob, ox, status, now, existing_anchor)
    if not rows:
        return 0, 0
    sync = SyncHistory(business_id=bid, provider="crawlee", sync_type="crawl", status="success", started_at=now, completed_at=now,
                       records_received=len(rows), sync_metadata={"source_url": ox.source_url, "via_business": job.business_id})
    s.add(sync)
    await s.flush()
    present, inserted, obs = await repo.upsert_crawled_backlinks(s, rows, sync_id=sync.id, now=now)
    sync.records_inserted, sync.records_existing, sync.observations_recorded = inserted, len(present) - inserted, obs
    return len(rows), inserted


class _StaleLease(Exception):
    pass


async def store_page(sf: async_sessionmaker, settings: Settings, job: Job, *, requested_url: str, ex: PageExtract,
                     status: int, worker_id: str, now: datetime, audit: dict | None = None,
                     others: dict[int, PageExtract] | None = None, quality: str | None = None,
                     redirect_uncertain: bool = False) -> dict[str, int]:
    """Persist one successfully fetched HTML page (single short transaction, no network inside). `others`: the same page's links
    to other tracked businesses ({business_id: extract}); each is stored for ITS business. `quality`: page_quality verdict (None = a
    usable page); only a usable page may produce a clean miss. `redirect_uncertain`: some shortener/wrapper link on this page could not be
    resolved (or the candidate cap was hit), so a stored redirect-derived link is not provably gone."""
    keys = sorted({url_key(requested_url), url_key(ex.source_url)})
    try:
        async with sf() as s, s.begin():
            if not await queue.hold(s, job.id, worker_id, job.lease_gen):  # stale/expired/missing lease: persist nothing
                raise _StaleLease
            attempt = CrawlAttempt(queue_id=job.id, business_id=job.business_id, worker_id=worker_id, started_at=now,
                                   finished_at=now, outcome="ok", http_status=status, links_found=len(ex.outlinks) + len(ex.backlinks),
                                   **_audit_cols({"final_url": ex.source_url, "anchors_extracted": ex.anchors_total,
                                                  "target_links_matched": len(ex.backlinks),
                                                  "page_state": page_state("ok", status, found=len(ex.backlinks), quality=quality)[0],
                                                  "failure_category": page_state("ok", status, found=len(ex.backlinks), quality=quality)[1],
                                                  **(audit or {})}, job, requested_url))
            s.add(attempt)
            await s.flush()

            base_fps = {backlink_fingerprint(ex.source_url, l.target_url, l.tag) for l in ex.backlinks}
            existing_anchor = {}
            if base_fps:
                existing_anchor = {r[0]: r[1] for r in (await s.execute(text(
                    "SELECT fingerprint, normalized_anchor_text FROM backlink_records WHERE fingerprint = ANY(:f)"),
                    {"f": list(base_fps)})).all()}
            rows, ambiguous = _rows_for_page(job, ex, status, now, existing_anchor)

            inserted = 0
            present_ids: dict[str, int] = {}
            if rows:
                sync = SyncHistory(business_id=job.business_id, provider="crawlee", sync_type="crawl", status="success", started_at=now,
                                   completed_at=now, records_received=len(rows), sync_metadata={"source_url": ex.source_url})
                s.add(sync)
                await s.flush()
                present_ids, inserted, obs = await repo.upsert_crawled_backlinks(s, rows, sync_id=sync.id, now=now)
                sync.records_inserted, sync.records_existing, sync.observations_recorded = inserted, len(present_ids) - inserted, obs
                if present_ids:  # empty when every row was a Maps/GMB source and filtered out
                    await s.execute(pg_insert(BacklinkVerification).values([
                        {"backlink_id": i, "attempt_id": attempt.id, "verified_at": now, "result": "present", "http_status": status}
                        for i in present_ids.values()]))

            # Stored links that live on this page but were NOT found. A usable page gives a clean miss (counted, 'lost' only after the
            # confirming one); anything else (challenge, shell, truncated, unresolved redirect...) is 'unknown' and never counted.
            stored = (await s.execute(text(
                "SELECT id, status, source_target_fingerprint, redirect_chain IS NOT NULL AS via_redirect FROM backlink_records "
                "WHERE business_id = :b AND normalized_source_url = ANY(:k)"), {"b": job.business_id, "k": keys})).all()
            found_ids = set(present_ids.values())
            absent = [r for r in stored if r.id not in found_ids]
            unclear = [r for r in absent if quality is not None or r.source_target_fingerprint in ambiguous  # several links, cannot tell which
                       or (redirect_uncertain and r.via_redirect)]
            clear = [r for r in absent if r not in unclear]
            outcome_of = await _record_misses(s, [r.id for r in clear], now, settings, "NO_TARGET_LINK_FOUND")
            if any(r.status == "active" and outcome_of[r.id][0] == "lost" for r in clear):
                await s.execute(text("SELECT gap_mark_businesses(ARRAY[CAST(:b AS integer)])"), {"b": job.business_id})  # a link just turned 'lost'
            for why, group in ((quality, [r.id for r in unclear if quality]),
                               ("REDIRECT_UNRESOLVED", [r.id for r in unclear if not quality and redirect_uncertain and r.via_redirect]),
                               ("AMBIGUOUS_LINKS", [r.id for r in unclear if not quality and not (redirect_uncertain and r.via_redirect)])):
                await _mark_unknown(s, group, now, why)
            verdicts = [(r.id, "absent" if outcome_of[r.id][1] == "absent" else "unknown") for r in clear] + [(r.id, "unknown") for r in unclear]
            if verdicts:
                await s.execute(pg_insert(BacklinkVerification).values([
                    {"backlink_id": i, "attempt_id": attempt.id, "verified_at": now, "result": res, "http_status": status}
                    for i, res in verdicts]))
            pending = any(v[1] == "absent_pending" for v in outcome_of.values())

            other_links = other_inserted = 0
            for obid, ox in (others or {}).items():
                n, ins = await _store_other_business(s, job, obid, ox, status, now)
                other_links, other_inserted = other_links + n, other_inserted + ins

            items = select_outlinks(ex, job, settings, reg_domain_of_url(ex.source_url), job.id)
            _, new_urls = await queue.enqueue(s, job.business_id, items, now, settings)
            attempt.backlinks_found, attempt.new_urls_queued, attempt.backlinks_inserted = len(rows), new_urls, inserted
            final = await queue.finish(s, job.id, outcome="ok", http_status=status, error=None, now=now, retry_count=job.retry_count,
                                       settings=settings, worker_id=worker_id, lease_gen=job.lease_gen,
                                       recheck_after=timedelta(hours=settings.crawlee_confirm_interval_hours) if pending else None,
                                       unclean=bool(unclear))
            if final == "stale":
                raise _StaleLease
    except _StaleLease:
        return {"stale": 1, "backlinks": 0, "inserted": 0, "absent": 0, "new_urls": 0,
                "other_business_backlinks": 0, "other_business_inserted": 0}
    return {"backlinks": len(rows), "inserted": inserted, "absent": len(clear), "new_urls": new_urls,
            "other_business_backlinks": other_links, "other_business_inserted": other_inserted}


def classify_http(status: int | None, error: str | None) -> str:
    """-> outcome used by queue.finish."""
    if status is None:
        return "timeout" if error and "timeout" in error.lower() else "error"
    if status in (401, 403, 451):
        return "blocked"
    if status in (404, 410):
        return "gone"
    if status == 429 or status >= 500:
        return "http_transient"
    return "failed"


async def store_failure(sf: async_sessionmaker, settings: Settings, job: Job, *, requested_url: str, outcome: str,
                        status: int | None, error: str, worker_id: str, now: datetime, audit: dict | None = None,
                        retry_after: float | None = None) -> str:
    state, category = page_state(outcome, status, error)
    try:
        async with sf() as s, s.begin():
            if not await queue.hold(s, job.id, worker_id, job.lease_gen):
                raise _StaleLease
            attempt = CrawlAttempt(queue_id=job.id, business_id=job.business_id, worker_id=worker_id, started_at=now, finished_at=now,
                                   outcome={"timeout": "timeout", "blocked": "blocked", "skipped": "http_error", "failed": "http_error", "gone": "http_error",
                                            "http_transient": "http_error"}.get(outcome, "error"),
                                   http_status=status, error=(error or "")[:500],
                                   **_audit_cols({**(audit or {}), "page_state": state, "failure_category": category}, job, requested_url))
            s.add(attempt)
            await s.flush()
            known = [r[0] for r in (await s.execute(text(
                "SELECT id FROM backlink_records WHERE business_id = :b AND normalized_source_url = ANY(:k)"),
                {"b": job.business_id, "k": [url_key(requested_url)]})).all()]
            if outcome == "gone" and known:  # 404/410 is definitive but unconfirmed: counts like a clean miss, 'lost' only on the repeat
                res = await _record_misses(s, known, now, settings, state)
                if any(v[0] == "lost" for v in res.values()):
                    await s.execute(text("SELECT gap_mark_businesses(ARRAY[CAST(:b AS integer)])"), {"b": job.business_id})
                await s.execute(pg_insert(BacklinkVerification).values([
                    {"backlink_id": i, "attempt_id": attempt.id, "verified_at": now, "result": "absent" if v[1] == "absent" else "unknown",
                     "http_status": status} for i, v in res.items()]))
            else:
                if outcome == "gone":
                    outcome = "skipped"  # nothing stored depends on this page: the old terminal behaviour
                await _verification_unknown(s, job, [url_key(requested_url)], status, attempt.id, now, state)
            final = await queue.finish(s, job.id, outcome=outcome, http_status=status, error=(error or "")[:500], now=now,
                                       retry_count=job.retry_count, settings=settings, retry_after=retry_after,
                                       worker_id=worker_id, lease_gen=job.lease_gen)
            if final == "stale":
                raise _StaleLease
            if final == "failed" and outcome in ("timeout", "error", "http_transient"):
                attempt.page_state = "FAILED_AFTER_RETRIES"  # retries used up; failure_category keeps the underlying cause
            return final
    except _StaleLease:
        return "stale"


async def record_interrupted(sf: async_sessionmaker, job: Job, *, worker_id: str, now: datetime, audit: dict | None = None) -> bool:
    """Shutdown cut this fetch short. The job goes straight back to the queue: no retry consumed, never 'no backlink'."""
    try:
        async with sf() as s, s.begin():
            if not await queue.hold(s, job.id, worker_id, job.lease_gen):
                raise _StaleLease
            s.add(CrawlAttempt(queue_id=job.id, business_id=job.business_id, worker_id=worker_id, started_at=now, finished_at=now,
                               outcome="interrupted", error="interrupted by shutdown",
                               **_audit_cols({**(audit or {}), "page_state": "INTERRUPTED", "failure_category": "interrupted"}, job, job.url)))
            if await queue.release_unfinished(s, worker_id, [job.id], {job.id: job.lease_gen}) == 0:
                raise _StaleLease
            return True
    except _StaleLease:
        return False


async def record_attempt(sf: async_sessionmaker, job: Job, *, worker_id: str, now: datetime, outcome: str, status: int | None,
                         audit: dict) -> bool:
    """An attempt that is neither a stored page nor a failure (e.g. static fetch handed over to the browser renderer). False = stale lease."""
    async with sf() as s, s.begin():
        if not await queue.hold(s, job.id, worker_id, job.lease_gen):
            return False
        s.add(CrawlAttempt(queue_id=job.id, business_id=job.business_id, worker_id=worker_id, started_at=now, finished_at=now,
                           outcome=outcome, http_status=status, **_audit_cols(audit, job, job.url)))
    return True


async def finalize_business(sf: async_sessionmaker, settings: Settings, business_id: int, now: datetime) -> None:
    """Once per batch per business (not per page): rebuild referring domains + counters, flag sitewide links."""
    async with sf() as s, s.begin():
        await repo.lock_business_counters(s, business_id)
        await repo.refresh_sitewide(s, business_id, settings.crawlee_sitewide_threshold)
        await repo.refresh_aggregates(s, business_id, now)
    log(logger, "business_aggregates_refreshed", business_id=business_id)  # a batch's counters only; NOT the end of the pipeline


async def load_job_context(s: AsyncSession, business_ids: set[int]) -> dict[int, tuple[str, list[str], frozenset[str]]]:
    """business id -> (registered domain, keywords from the current profile)."""
    from app.models import BusinessProfile

    out: dict[int, tuple[str, list[str], frozenset[str]]] = {}
    from app.models import BusinessTargetDomain

    aliases: dict[int, set[str]] = {}
    for bid, dom in (await s.execute(select(BusinessTargetDomain.business_id, BusinessTargetDomain.domain)
                                     .where(BusinessTargetDomain.business_id.in_(business_ids)))).all():
        aliases.setdefault(bid, set()).add(dom)
    for b in (await s.execute(select(Business).where(Business.id.in_(business_ids)))).scalars():
        prof = (await s.execute(select(BusinessProfile.profile).where(
            BusinessProfile.business_id == b.id, BusinessProfile.is_current))).scalar_one_or_none() or {}
        kws = [b.business_name or "", *prof.get("brand_names", []), *prof.get("primary_keywords", []),
               *prof.get("services", [])[:8], *prof.get("related_industry_keywords", [])[:5]]
        out[b.id] = (b.normalized_domain, [k for k in kws if k], frozenset(aliases.get(b.id, ())))
    return out

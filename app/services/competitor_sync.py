"""Competitor backlink ingestion + 18-day refresh. Runs inside the existing worker tick; nothing here is reachable from a GET.

One `competitor_domains` row is the single job for a domain. Claiming is one atomic UPDATE .. FOR UPDATE SKIP LOCKED, so
concurrent workers never process the same domain. Every provider page is committed in its own short transaction together with
a checkpoint, so a crash or a provider error resumes at the failed page and never loses committed rows. No DB transaction is
open while the provider is being called. Links absent from a later response are never deleted.

Data model (verified against the raw provider rows of a real competitor): a provider row is ONE OBSERVATION of a link on ONE seen_date.
  * link instance  = source URL + destination URL + link type + normalized anchor  -> competitor_backlinks (one row)
  * observation    = (link instance, seen_date) with the provider row verbatim      -> competitor_backlink_observations
Several anchors from one page to one destination on the same date are distinct links; the same link seen on many dates is ONE link.
Every raw row ends in exactly one outcome (rejected_<reason>, duplicate_in_page, observation_new, observation_existing, undated), so
`received == sum(outcomes)` can be checked and a sync that lost rows cannot look fully successful."""
import json
import logging
from collections import Counter
from datetime import datetime, timedelta
from typing import Any, NamedTuple
from urllib.parse import urlsplit

from sqlalchemy import and_, case, func, literal_column, or_, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.core.config import Settings
from app.core.logging import log
from app.integrations.apibacklinks import MAX_DEEP_PAGES, _date, _num, _pick
from app.integrations.base import ProviderError
from app.models import CompetitorBacklink, CompetitorBacklinkObservation
from app.services.sync_service import utcnow
from app.utils.domain_normalizer import registered_domain_of
from app.utils.fingerprint import anchor_key, backlink_fingerprint, clean_url

logger = logging.getLogger(__name__)
CHUNK = 500
_CORE = {"src_url", "source_url", "dst_url", "target_url", "anchor", "anchor_text", "rel", "nofollow", "link_type", "ltype",
         "type", "seen_date", "first_seen", "last_seen", "src_domain", "dr"}
REJECT_REASONS = ("missing_source_url", "invalid_source_url", "unresolvable_source_domain", "internal_link", "invalid_destination")
_LINK_COLS = ("fingerprint", "anchor_key", "provider_backlink_id", "source_url", "destination_url", "source_domain", "destination_domain",
              "anchor_text", "rel_attributes", "link_type", "is_nofollow", "is_sponsored", "is_ugc", "link_class", "placement", "context",
              "domain_rating", "metrics", "raw", "published_at", "first_seen", "last_seen", "first_ingested_at", "last_observed_at")


def classify(nofollow: Any, rel: str | None) -> tuple[bool | None, bool, bool, str]:
    """-> (is_nofollow, is_sponsored, is_ugc, link_class). 'unknown' when the provider said nothing about follow status
    (never silently 'follow')."""
    tokens = set((rel or "").lower().replace(",", " ").split())  # providers join rel tokens with a comma or a space
    sponsored, ugc = "sponsored" in tokens, "ugc" in tokens
    flag = None if nofollow in (None, "") else str(nofollow).lower() in ("1", "true", "yes", "nofollow")
    is_nf = True if ("nofollow" in tokens or flag) else flag
    if sponsored:
        cls = "sponsored"
    elif ugc:
        cls = "ugc"
    elif is_nf:
        cls = "nofollow"
    elif flag is False or tokens:
        cls = "follow"
    else:
        cls = "unknown"
    return is_nf, sponsored, ugc, cls


def parse(row: dict, competitor: str, now: datetime) -> tuple[dict | None, str | None]:
    """Raw provider row -> (competitor_backlinks columns + observed_on, None) or (None, reason). The reason is one of REJECT_REASONS.
    Only identity fields are required (a valid source page and a valid destination); every other field is optional metadata, so a
    nofollow/sponsored/undated/unscored link is never rejected for lacking one. A missing destination is rejected, not guessed:
    inventing the competitor homepage would store a link that was never reported."""
    raw_src = _pick(row, "source")
    if raw_src is None or not str(raw_src).strip():
        return None, "missing_source_url"
    src = clean_url(str(raw_src))
    if not src:
        return None, "invalid_source_url"
    src_domain = registered_domain_of(src)
    if not src_domain:
        return None, "unresolvable_source_domain"
    if src_domain == competitor:
        return None, "internal_link"
    raw_dst = _pick(row, "target")
    # Only the identity of the target is validated: an explicit http(s) URL with a resolvable host. Junk inside the path or query (the provider
    # does report hrefs such as 'https://site.com/ style=') is kept verbatim: the link exists and points at that host.
    raw_dst = str(raw_dst).strip() if raw_dst is not None else ""
    dst = clean_url(raw_dst) if "://" in raw_dst else None  # clean_url would turn 'mailto:a@b.c' into 'https://mailto:a@b.c'
    dst_host = urlsplit(dst).hostname if dst else None
    dst_domain = registered_domain_of(dst_host) if dst_host else None
    if not dst or not dst_domain:
        return None, "invalid_destination"
    rel = _pick(row, "rel")
    rel = " ".join(rel) if isinstance(rel, list) else (str(rel).lower().strip() or None) if rel else None
    is_nf, spons, ugc, cls = classify(row.get("nofollow", row.get("follow")), rel)
    anchor = _pick(row, "anchor")
    anchor = str(anchor).strip() or None if anchor else None
    lt = str(_pick(row, "ltype") or "href").lower()
    last = _date(row.get("last_seen") or row.get("last_seen_date") or row.get("seen_date"))
    first = _date(row.get("first_seen") or row.get("first_seen_date")) or last  # a row is an observation: it is evidence from that date
    return {
        "fingerprint": backlink_fingerprint(src, dst, lt), "anchor_key": anchor_key(anchor),
        "provider_backlink_id": str(row["id"]) if row.get("id") not in (None, "") else None,
        "source_url": src, "destination_url": dst, "source_domain": src_domain,
        "destination_domain": dst_domain,
        "anchor_text": anchor, "rel_attributes": rel, "link_type": lt,
        "is_nofollow": is_nf, "is_sponsored": spons, "is_ugc": ugc, "link_class": cls,
        "placement": None, "context": None,  # providers do not supply these; never guessed
        "domain_rating": _num(row.get("dr")),  # the REFERRING (donor) domain's rating, not the competitor's own
        "metrics": {k: v for k, v in row.items() if k not in _CORE and v not in (None, "")}, "raw": row,
        "published_at": _date(row.get("published_at") or row.get("published_date")),  # never derived from seen_date
        "first_seen": first, "last_seen": last, "first_ingested_at": now, "last_observed_at": now,
        "observed_on": (last or first).date() if (last or first) else None,
    }, None


def parse_row(row: dict, competitor: str, now: datetime) -> dict | None:
    return parse(row, competitor, now)[0]


class PageResult(NamedTuple):
    inserted: int  # new link instances
    updated: int  # existing link instances touched
    obs_new: int  # new observations stored
    dup_in_page: int  # rows that repeat an (instance, date) already in the same page
    undated: int  # unique (instance) rows without a seen_date: the link is stored, no observation can be
    obs_existing: int  # unique dated observations that were already stored
    keys: frozenset  # (fingerprint, anchor_key, observed_on) of this page: lets the caller see repeats across pages


def collapse(parsed: list[dict]) -> tuple[dict, dict, int]:
    """One page of parsed rows -> ({instance: link row}, {(instance, date): observation row}, in-page duplicates).
    The newest observation supplies the mutable attributes; first/last_seen span every observation."""
    links: dict[tuple, dict] = {}
    obs: dict[tuple, dict] = {}
    dup = 0
    for p in parsed:
        ik = (p["fingerprint"], p["anchor_key"])
        ok = (ik, p["observed_on"])
        if ok in obs:
            dup += 1
            continue
        obs[ok] = p
        cur = links.get(ik)
        if cur is None:
            links[ik] = dict(p)
            continue
        newest = p if (p["last_seen"] is not None and (cur["last_seen"] is None or p["last_seen"] > cur["last_seen"])) else cur
        merged = dict(newest)
        merged["first_seen"] = min([d for d in (cur["first_seen"], p["first_seen"]) if d is not None], default=None)
        merged["last_seen"] = max([d for d in (cur["last_seen"], p["last_seen"]) if d is not None], default=None)
        links[ik] = merged
    return links, obs, dup


async def upsert_page(s, competitor_id: int, rows: list[dict], now: datetime, sync_id: int | None = None) -> PageResult:
    """Bulk upsert one page of parsed rows: link instances, then their observations. Existing instances are refreshed, never duplicated;
    an OLDER observation arriving later cannot overwrite attributes set by a newer one."""
    links, obs, dup = collapse(rows)
    inserted = updated = 0
    ids: dict[tuple, int] = {}
    ordered = sorted(links.items(), key=lambda kv: kv[0])  # stable lock order between workers
    for i in range(0, len(ordered), CHUNK):
        ins = pg_insert(CompetitorBacklink).values([{**{c: l[c] for c in _LINK_COLS}, "competitor_domain_id": competitor_id}
                                                    for _, l in ordered[i:i + CHUNK]])
        ex, cur = ins.excluded, CompetitorBacklink
        newer = or_(ex.last_seen.is_(None), cur.last_seen.is_(None), ex.last_seen >= cur.last_seen)

        def take(col: str, nullable: bool = False):
            """The newer observation's value wins; a NULL (provider said nothing) never erases a known value."""
            cond = and_(newer, getattr(ex, col).is_not(None)) if nullable else newer
            return case((cond, getattr(ex, col)), else_=getattr(cur, col))

        stmt = ins.on_conflict_do_update(index_elements=["competitor_domain_id", "fingerprint", "anchor_key"], set_={
            "first_seen": func.least(cur.first_seen, ex.first_seen), "last_seen": func.greatest(cur.last_seen, ex.last_seen),
            "last_observed_at": ex.last_observed_at,
            "anchor_text": take("anchor_text", True), "rel_attributes": take("rel_attributes"),
            "is_nofollow": take("is_nofollow", True), "is_sponsored": take("is_sponsored"), "is_ugc": take("is_ugc"),
            "link_class": text("CASE WHEN (excluded.last_seen IS NULL OR competitor_backlinks.last_seen IS NULL OR excluded.last_seen >= competitor_backlinks.last_seen) "
                               "AND excluded.link_class <> 'unknown' THEN excluded.link_class ELSE competitor_backlinks.link_class END"),
            "domain_rating": take("domain_rating", True),
            "metrics": case((newer, cur.metrics.op("||")(ex.metrics)), else_=ex.metrics.op("||")(cur.metrics)),
            "raw": take("raw"),  # the LATEST observation; every observation is kept in competitor_backlink_observations
            "published_at": func.coalesce(ex.published_at, cur.published_at),
            "provider_backlink_id": func.coalesce(cur.provider_backlink_id, ex.provider_backlink_id),
        }).returning(cur.id, cur.fingerprint, cur.anchor_key, literal_column("(xmax = 0)").label("inserted"))
        for r in (await s.execute(stmt)).all():
            ids[(r.fingerprint, r.anchor_key)] = r.id
            inserted, updated = inserted + bool(r.inserted), updated + (not r.inserted)
    dated = [(ok, p) for ok, p in obs.items() if ok[1] is not None]
    obs_new = 0
    dated.sort(key=lambda kv: (ids[kv[0][0]], kv[0][1]))
    for i in range(0, len(dated), CHUNK):
        vals = [{"backlink_id": ids[ok[0]], "competitor_domain_id": competitor_id, "observed_on": ok[1], "is_nofollow": p["is_nofollow"],
                 "rel": p["rel_attributes"], "anchor_text": p["anchor_text"], "domain_rating": p["domain_rating"], "first_sync_id": sync_id,
                 "raw": p["raw"]} for ok, p in dated[i:i + CHUNK]]
        res = await s.execute(pg_insert(CompetitorBacklinkObservation).values(vals)
                              .on_conflict_do_nothing(index_elements=["backlink_id", "observed_on"]).returning(CompetitorBacklinkObservation.id))
        obs_new += len(res.all())
    undated = sum(1 for ok in obs if ok[1] is None)
    return PageResult(inserted, updated, obs_new, dup, undated, len(dated) - obs_new, frozenset((ok[0][0], ok[0][1], ok[1]) for ok in obs))


# ---------------- job claim / bookkeeping ----------------

async def claim_due(sf, worker_id: str, settings: Settings, now: datetime) -> dict | None:
    """Atomically lease one due competitor that still has at least one consuming business."""
    async with sf() as s, s.begin():
        r = (await s.execute(text("""
            UPDATE competitor_domains SET sync_status = 'processing', lease_owner = :w, lease_expires_at = :exp, updated_at = :now
            WHERE id = (SELECT cd.id FROM competitor_domains cd
                        WHERE cd.next_attempt_at IS NOT NULL AND cd.next_attempt_at <= :now
                          AND (cd.sync_status <> 'processing' OR cd.lease_expires_at IS NULL OR cd.lease_expires_at < :now)
                          AND EXISTS (SELECT 1 FROM business_competitors bc WHERE bc.competitor_domain_id = cd.id)
                        ORDER BY cd.next_attempt_at, cd.id LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING id, normalized_domain, checkpoint_page, checkpoint_sync_id, initial_sync_completed_at"""),
                                {"w": worker_id, "exp": now + timedelta(seconds=settings.competitor_sync_lease_seconds), "now": now})).mappings().first()
    return dict(r) if r else None


async def _begin_run(sf, job: dict, now: datetime) -> tuple[int, int]:
    """-> (history id, first page). Resumes the unfinished run when there is one, otherwise starts a fresh one."""
    async with sf() as s, s.begin():
        if job["checkpoint_sync_id"]:
            # 'running' = a worker died mid-run, 'failed' = the last attempt errored: both continue at the checkpoint
            ok = (await s.execute(text("UPDATE competitor_sync_history SET status = 'running', completed_at = NULL, error_message = NULL "
                                       "WHERE id = :h AND competitor_domain_id = :c AND status IN ('running', 'failed') RETURNING id"),
                                  {"h": job["checkpoint_sync_id"], "c": job["id"]})).first()
            if ok:
                return job["checkpoint_sync_id"], job["checkpoint_page"]
        await s.execute(text("UPDATE competitor_sync_history SET status = 'failed', completed_at = :n, error_message = 'abandoned' "
                             "WHERE competitor_domain_id = :c AND status = 'running'"), {"c": job["id"], "n": now})
        hid = (await s.execute(text("""INSERT INTO competitor_sync_history (competitor_domain_id, provider, sync_type, status, started_at)
            VALUES (:c, 'apibacklinks', :t, 'running', :n) RETURNING id"""),
                                 {"c": job["id"], "t": "refresh" if job["initial_sync_completed_at"] else "initial", "n": now})).scalar_one()
        await s.execute(text("UPDATE competitor_domains SET checkpoint_page = 1, checkpoint_sync_id = :h, last_sync_started_at = :n WHERE id = :c"),
                        {"h": hid, "n": now, "c": job["id"]})
    return hid, 1


async def refresh_summary(s, competitor_id: int, domains: list[str]) -> None:
    """Recompute the summary rows of exactly the referring domains a page touched (indexed by ix_cbl_srcdomain), inside the page's
    own transaction, so competitor_referring_domains always agrees with competitor_backlinks."""
    if not domains:
        return
    await s.execute(text("""
        INSERT INTO competitor_referring_domains AS t
        SELECT competitor_domain_id, source_domain, count(*), count(*) FILTER (WHERE link_class = 'follow'), count(*) FILTER (WHERE is_nofollow),
               count(*) FILTER (WHERE is_sponsored), count(*) FILTER (WHERE is_ugc), count(*) FILTER (WHERE link_class = 'unknown'),
               count(DISTINCT destination_url), count(DISTINCT source_url), count(DISTINCT link_type), min(first_seen), max(last_seen),
               min(first_ingested_at), max(published_at), max(domain_rating)
        FROM competitor_backlinks WHERE competitor_domain_id = :c AND source_domain = ANY(CAST(:d AS text[]))
        GROUP BY competitor_domain_id, source_domain
        ON CONFLICT (competitor_domain_id, source_domain) DO UPDATE SET
            backlinks_count = EXCLUDED.backlinks_count, follow_count = EXCLUDED.follow_count, nofollow_count = EXCLUDED.nofollow_count,
            sponsored_count = EXCLUDED.sponsored_count, ugc_count = EXCLUDED.ugc_count, unknown_count = EXCLUDED.unknown_count,
            linked_pages_count = EXCLUDED.linked_pages_count, source_pages_count = EXCLUDED.source_pages_count,
            link_types_count = EXCLUDED.link_types_count, first_seen = EXCLUDED.first_seen, last_seen = EXCLUDED.last_seen,
            first_ingested_at = EXCLUDED.first_ingested_at, latest_published_at = EXCLUDED.latest_published_at, domain_rating = EXCLUDED.domain_rating"""),
                    {"c": competitor_id, "d": domains})


async def refresh_stats(s, competitor_id: int) -> None:
    """Headline counters, derived from the summary (one row per referring domain), never from the raw links.
    backlink_count counts link INSTANCES; observation_count counts provider observation rows kept."""
    await s.execute(text("""
        UPDATE competitor_domains cd SET backlink_count = a.n, referring_domain_count = a.rd, follow_count = a.f,
               nofollow_count = a.nf, sponsored_count = a.sp, ugc_count = a.u, unknown_count = a.un,
               observation_count = (SELECT count(*) FROM competitor_backlink_observations WHERE competitor_domain_id = :c)
        FROM (SELECT coalesce(sum(backlinks_count), 0)::int AS n, count(*)::int AS rd, coalesce(sum(follow_count), 0)::int AS f,
                     coalesce(sum(nofollow_count), 0)::int AS nf, coalesce(sum(sponsored_count), 0)::int AS sp,
                     coalesce(sum(ugc_count), 0)::int AS u, coalesce(sum(unknown_count), 0)::int AS un
              FROM competitor_referring_domains WHERE competitor_domain_id = :c) a
        WHERE cd.id = :c"""), {"c": competitor_id})


_ACCOUNTED = ("duplicate_in_page", "observation_new", "observation_existing", "undated")


async def _add_outcomes(s, hid: int, page: dict) -> dict:
    """Add one page's row outcomes to the run's totals (the history row is this worker's own, locked for the update)."""
    cur = (await s.execute(text("SELECT outcomes FROM competitor_sync_history WHERE id = :h FOR UPDATE"), {"h": hid})).scalar_one()
    merged = dict(cur or {})
    for k, v in page.items():
        merged[k] = merged.get(k, 0) + v
    await s.execute(text("UPDATE competitor_sync_history SET outcomes = CAST(:o AS jsonb) WHERE id = :h"), {"o": json.dumps(merged), "h": hid})
    return merged


def assess(outcomes: dict, total: int | None, truncated: bool) -> tuple[str, list[str]]:
    """Quality of a finished sync, separate from 'pagination completed': complete | complete_with_warnings + the reasons."""
    warn: list[str] = []
    received = outcomes.get("rows_received", 0)
    accounted = sum(v for k, v in outcomes.items() if k.startswith("rejected_") or k in _ACCOUNTED)
    if accounted != received:
        warn.append(f"{received - accounted} of {received} received rows are not accounted for")
    if total is not None and not truncated and received != total:
        warn.append(f"received {received} of the provider's {total} rows")
    bad = {k[len("rejected_"):]: v for k, v in outcomes.items() if k.startswith("rejected_") and k != "rejected_internal_link" and v}
    if bad:
        warn.append("rows rejected: " + ", ".join(f"{k}={v}" for k, v in sorted(bad.items())))
    if outcomes.get("cross_page_repeats"):
        pages = sorted(int(k.rsplit("_p", 1)[1]) for k, v in outcomes.items() if k.startswith("cross_page_repeats_p") and v)
        where = f" (boundaries before page {', '.join(map(str, pages))})" if pages else ""
        warn.append(f"{outcomes['cross_page_repeats']} observations were returned on two pages{where} (the provider orders by day only and has no "
                    "tiebreaker or cursor, so rows tied on a day can swap places between requests); other rows may have been missed in this pass; "
                    "the next refresh fills any gap")
    if truncated:
        warn.append("the provider reports more rows than its deep-pagination limit returns")
    return ("complete_with_warnings" if warn else "complete"), warn


async def _has_consumer(sf, competitor_id: int) -> bool:
    async with sf() as s:
        return bool((await s.execute(text("SELECT EXISTS (SELECT 1 FROM business_competitors WHERE competitor_domain_id = :c)"),
                                     {"c": competitor_id})).scalar_one())


async def _fail(sf, settings: Settings, job: dict, hid: int | None, err: Exception) -> None:
    now = utcnow()
    msg = f"{type(err).__name__}: {err}"[:500]
    async with sf() as s, s.begin():
        n = (await s.execute(text("SELECT retry_count FROM competitor_domains WHERE id = :c FOR UPDATE"), {"c": job["id"]})).scalar_one()
        wait = min(settings.competitor_retry_base_seconds * 2 ** min(n, 20), settings.competitor_retry_max_seconds)
        await refresh_stats(s, job["id"])  # committed pages stay visible, flagged failed (not 'completed')
        await s.execute(text("""UPDATE competitor_domains SET sync_status = 'failed', retry_count = retry_count + 1, last_error = :e,
            next_attempt_at = :next, lease_owner = NULL, lease_expires_at = NULL, updated_at = :n WHERE id = :c"""),
                        {"e": msg, "next": now + timedelta(seconds=wait), "n": now, "c": job["id"]})
        if hid:
            await s.execute(text("UPDATE competitor_sync_history SET status = 'failed', completed_at = :n, error_message = :e WHERE id = :h"),
                            {"n": now, "e": msg, "h": hid})
    log(logger, "competitor sync failed", level=logging.WARNING, competitor=job["normalized_domain"], retry_in_s=wait, error=msg[:200])


async def sync_competitor(sf, settings: Settings, provider, job: dict) -> str:
    """Ingest every available page for a leased competitor. -> 'completed' | 'failed' | 'cancelled'."""
    cid, domain = job["id"], job["normalized_domain"]
    per = max(10, min(settings.page_size, 1000))
    hid = None
    seen_obs: set = set()  # observations already stored by an EARLIER PAGE OF THIS RUN: a repeat means a page-boundary overlap
    try:
        hid, page = await _begin_run(sf, job, utcnow())
        while True:
            if not await _has_consumer(sf, cid):  # the last business removed it: stop spending credits, keep the checkpoint
                async with sf() as s, s.begin():
                    await s.execute(text("UPDATE competitor_domains SET sync_status = 'pending', lease_owner = NULL, lease_expires_at = NULL WHERE id = :c"), {"c": cid})
                return "cancelled"
            rows, total = await provider.fetch_backlinks_page(domain, page, per)  # no DB transaction open here
            now = utcnow()
            parsed: list[dict] = []
            rejected: Counter = Counter()
            for raw in rows:
                p, reason = parse(raw, domain, now)
                if p:
                    parsed.append(p)
                else:
                    rejected[reason] += 1
            last_page = (not rows) or len(rows) < per or (total is not None and page * per >= total) or page >= MAX_DEEP_PAGES
            async with sf() as s, s.begin():
                res = await upsert_page(s, cid, parsed, now, hid)
                await refresh_summary(s, cid, sorted({p["source_domain"] for p in parsed}))
                await refresh_stats(s, cid)  # counters track committed rows page by page, so partial data is never shown with stale totals
                outcomes = await _add_outcomes(s, hid, {
                    "rows_received": len(rows), **{f"rejected_{k}": v for k, v in rejected.items()}, "duplicate_in_page": res.dup_in_page,
                    "observation_new": res.obs_new, "observation_existing": res.obs_existing, "undated": res.undated,
                    "cross_page_repeats": (rep := len(res.keys & seen_obs)),
                    **({f"cross_page_repeats_p{page}": rep} if rep else {})})  # which page boundary overlapped, for the quality warning
                await s.execute(text("""UPDATE competitor_sync_history SET pages_fetched = pages_fetched + 1, records_received = records_received + :r,
                    records_inserted = records_inserted + :i, records_updated = records_updated + :u, records_skipped = records_skipped + :k WHERE id = :h"""),
                                {"r": len(rows), "i": res.inserted, "u": res.updated, "k": sum(rejected.values()) + res.dup_in_page, "h": hid})
                await s.execute(text("UPDATE competitor_domains SET checkpoint_page = :p, lease_expires_at = :exp WHERE id = :c"),
                                {"p": page + 1, "exp": now + timedelta(seconds=settings.competitor_sync_lease_seconds), "c": cid})
                if last_page:
                    truncated = bool(total and page >= MAX_DEEP_PAGES and total > page * per)
                    quality, warnings = assess(outcomes, total, truncated)
                    nxt = now + timedelta(days=settings.competitor_refresh_days)
                    await s.execute(text("""UPDATE competitor_domains SET sync_status = 'completed', last_successful_sync_at = :n,
                        initial_sync_completed_at = COALESCE(initial_sync_completed_at, :n), next_refresh_at = :nx, next_attempt_at = :nx,
                        retry_count = 0, last_error = NULL, checkpoint_page = 1, checkpoint_sync_id = NULL, lease_owner = NULL,
                        lease_expires_at = NULL, provider_total = :t, provider_truncated = :tr, sync_quality = :q,
                        sync_warnings = CAST(:w AS jsonb), updated_at = :n WHERE id = :c"""),
                                    {"n": now, "nx": nxt, "t": total, "tr": truncated, "q": quality, "w": json.dumps(warnings), "c": cid})
                    await s.execute(text("""UPDATE competitor_sync_history SET status = 'success', completed_at = :n,
                        metadata = jsonb_build_object('total_available', CAST(:t AS integer), 'truncated', CAST(:tr AS boolean),
                                                      'quality', CAST(:q AS text), 'warnings', CAST(:w AS jsonb)) WHERE id = :h"""),
                                    {"n": now, "t": total, "tr": truncated, "q": quality, "w": json.dumps(warnings), "h": hid})
            seen_obs |= res.keys
            if last_page:
                log(logger, "competitor sync complete", competitor=domain, pages=page, quality=quality)
                return "completed"
            page += 1
    except Exception as e:  # noqa: BLE001 - any failure -> failed + backoff; ProviderError is the expected kind
        if not isinstance(e, ProviderError):
            logger.exception("competitor sync crashed")
        await _fail(sf, settings, job, hid, e)
        return "failed"


async def run_due(sf, settings: Settings, provider, worker_id: str, limit: int | None = None) -> int:
    """Scheduler entry (called from Worker.tick): process up to `limit` due competitors. -> number of jobs run."""
    n = 0
    for _ in range(limit or settings.competitor_jobs_per_tick):
        job = await claim_due(sf, worker_id, settings, utcnow())
        if job is None:
            break
        try:
            await sync_competitor(sf, settings, provider, job)
        except Exception as e:  # noqa: BLE001 - even the failure bookkeeping failed (DB down, schema mismatch): the lease expires and
            # the job is reclaimed; this job must not stop the others or break the worker tick
            log(logger, "competitor sync bookkeeping failed", level=logging.ERROR, competitor=job["normalized_domain"], error=repr(e)[:300])
        n += 1
    return n

"""Manual backlink submission. Nothing here fetches a submitted URL or touches the crawl queue.

A submission becomes a backlink_records row only when the business AND the destination URL are known (the table requires both).
Anything less is kept as a ManualBacklinkCandidate: never counted, nothing invented. Rows are stored as status 'new' with no
last_verified_at, i.e. exactly like an APIBacklinks row: unverified until a crawl confirms it."""
import hashlib
import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime

from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.logging import log
from app.models import Business, ManualBacklinkCandidate

from app.repositories import backlink_repository as repo
from app.schemas.manual_backlink import (ManualBacklinkIn, ManualBacklinkResult, ManualBacklinksRequest, ManualBacklinksResponse,
                                         ManualBacklinksSummary, ReconciliationStats)
from app.services import target_domain_resolver as resolver
from app.utils.domain_normalizer import InvalidDomainError, normalize_domain, registered_domain_of
from app.utils.fingerprint import backlink_fingerprint, clean_url, normalize_anchor, url_key
from app.utils.target_match import is_target_business_link

LINK_TYPES = {"dofollow", "nofollow", "sponsored", "ugc"}
PLACEMENTS = {"contextual": "CONTENT", "content": "CONTENT", "editorial": "CONTENT", "header": "HEADER", "footer": "FOOTER",
              "navigation": "NAVIGATION", "nav": "NAVIGATION", "sidebar": "SIDEBAR", "other": "OTHER", "unknown": "UNKNOWN"}
MAX_URL, MAX_ANCHOR = 2048, 2000
logger = logging.getLogger(__name__)


class Invalid(ValueError):
    pass


@dataclass
class Item:
    index: int
    src: str = ""
    src_domain: str = ""
    dst: str | None = None
    domain: str | None = None
    anchor: str | None = None
    link_type: str | None = None
    placement: str | None = None
    published_at: datetime | None = None
    business_id: int | None = None
    business: str | None = None
    status: str = ""
    reason: str | None = None
    verified: bool = False
    fp: str = ""
    warnings: list[str] = field(default_factory=list)
    extra_id: int = 0  # candidate id when re-resolving a stored candidate


def _url(v: str, what: str) -> tuple[str, str]:
    v = (v or "").strip()
    if not v:
        raise Invalid(f"{what} is empty")
    if len(v) > MAX_URL:
        raise Invalid(f"{what} is too long")
    if "://" not in v:
        v = "https://" + v  # scheme-less input ("codigix.co") is accepted like the seed route; other schemes are rejected below
    elif not re.match(r"https?://", v, re.I):
        raise Invalid(f"{what} must be an http or https URL")
    try:
        reg = normalize_domain(v).registered_domain  # rejects IPs, credentials, bad hosts, unknown suffixes
    except InvalidDomainError as e:
        raise Invalid(f"{what} is not valid: {e}") from e
    cleaned = clean_url(v)
    if not cleaned:
        raise Invalid(f"{what} is not a valid http(s) URL")
    return cleaned, reg


def _parse(i: int, b: ManualBacklinkIn) -> Item:
    it = Item(index=i)
    it.src, it.src_domain = _url(b.backlink_url, "backlink_url")
    if b.target_url and b.target_url.strip():
        it.dst, _ = _url(b.target_url, "target_url")
    if b.domain and b.domain.strip():
        try:
            it.domain = normalize_domain(b.domain).registered_domain
        except InvalidDomainError as e:
            raise Invalid(f"domain is not valid: {e}") from e
    # unsupported optional metadata is dropped (stored as NULL) and reported as a warning; it never rejects the link
    lt = (b.link_type or "").strip().lower()
    if lt in LINK_TYPES:
        it.link_type = lt
    elif lt:
        it.warnings.append(f"link_type ignored: must be one of {sorted(LINK_TYPES)}")
    pl = (b.placement or "").strip().lower()
    if pl in PLACEMENTS:
        it.placement = PLACEMENTS[pl]
    elif pl:
        it.warnings.append(f"placement ignored: must be one of {sorted(PLACEMENTS)}")
    if b.anchor_text and b.anchor_text.strip():
        it.anchor = " ".join(b.anchor_text.split())
        if len(it.anchor) > MAX_ANCHOR:
            raise Invalid("anchor_text is too long")
    if b.publication_date and b.publication_date.strip():
        try:
            d = datetime.fromisoformat(b.publication_date.strip())
            it.published_at = d if d.tzinfo else d.replace(tzinfo=UTC)
        except ValueError:
            it.warnings.append("publication_date ignored: must be an ISO date or datetime")
    return it


def _backlink_row(it: Item, now: datetime) -> dict:
    lt = it.link_type
    fp = backlink_fingerprint(it.src, it.dst)  # same identity as every provider's row: cross-provider dedup works
    return {
        "business_id": it.business_id, "fingerprint": fp, "source_url": it.src, "destination_url": it.dst,
        "source_domain": it.src_domain, "destination_domain": registered_domain_of(it.dst) or it.domain,
        "anchor_text": it.anchor, "rel_attributes": lt if lt in ("nofollow", "sponsored", "ugc") else None, "link_type": "href",
        "is_nofollow": lt == "nofollow", "is_sponsored": lt == "sponsored", "is_ugc": lt == "ugc",
        "is_dofollow": None if lt is None else lt == "dofollow", "placement": it.placement,
        "first_seen": None, "last_seen": now, "source_target_fingerprint": fp,  # submission time is not when the link appeared
        "normalized_source_url": url_key(it.src), "normalized_target_url": url_key(it.dst),
        "normalized_anchor_text": normalize_anchor(it.anchor), "status": "new",
        "published_at": it.published_at, "published_date_source": "manual" if it.published_at else None,
    }


def _candidate_row(it: Item) -> dict:
    key = hashlib.sha256(f"{url_key(it.src)}\n{url_key(it.dst) if it.dst else ''}".encode()).hexdigest()
    return {"candidate_key": key, "business_id": it.business_id, "source_url": it.src, "normalized_source_url": url_key(it.src),
            "source_domain": it.src_domain, "target_url": it.dst, "normalized_target_url": url_key(it.dst) if it.dst else None,
            "requested_domain": it.domain, "anchor_text": it.anchor, "link_type": it.link_type, "placement": it.placement,
            "published_at": it.published_at, "reason": it.reason, "provider": "manual"}


EDITORIAL = ("CONTENT", "UNKNOWN")
RECONCILE_LIMIT = 2000  # shortcut: at most this many candidates re-resolved per request (least recently checked first, rotating); raise or background it when the unresolved backlog stays above it
RECONCILE_LOCK = 724102  # advisory key: one reconciler at a time, other requests skip it instead of re-selecting the same rows
PLACEMENT_HINT = "placement not given: stored and counted in total_link_count, but not in the editorial backlink_count"


@dataclass
class Stored:
    entries: list = field(default_factory=list)  # (backlink_id, inserted, row) per business link
    domains: set = field(default_factory=set)  # source domains of newly inserted rows
    editorial: int = 0  # newly inserted rows that count as editorial


async def _store(s, items: list[Item], now: datetime, per_biz: dict[int, Stored]) -> None:
    """Persist resolved items (sets status/verified on each). Records go to backlink_records, the rest to candidates."""
    rows: dict[str, Item] = {}  # fingerprint -> first item of this batch that carries it
    cands: dict[str, Item] = {}
    for it in items:
        if it.status:
            continue
        key = _backlink_row(it, now)["fingerprint"] if it.business_id and it.dst else _candidate_row(it)["candidate_key"]
        bucket = rows if it.business_id and it.dst else cands
        if key in bucket:
            it.status = "duplicate"
        else:
            bucket[key] = it
    stored = await repo.insert_manual_backlinks(s, [_backlink_row(it, now) for it in rows.values()], now) if rows else {}
    for fp, it in rows.items():
        bl_id, inserted, status = stored[fp]
        it.status, it.verified = ("inserted" if inserted else "duplicate"), status == "active"
        row = _backlink_row(it, now)
        st = per_biz.setdefault(it.business_id, Stored())
        st.entries.append((bl_id, inserted, row))
        if inserted:
            st.domains.add(it.src_domain)
            st.editorial += row["placement"] in EDITORIAL
            if not it.placement and not any(w.startswith("placement") for w in it.warnings):
                it.warnings.append(PLACEMENT_HINT)
    if rows:  # a stored link supersedes the earlier no-target / no-business candidate for the same page
        await s.execute(text("""DELETE FROM manual_backlink_candidates c
            USING unnest(CAST(:srcs AS text[]), CAST(:tgts AS text[]), CAST(:bids AS integer[])) AS t(src, tgt, bid)
            WHERE c.normalized_source_url = t.src AND (c.normalized_target_url IS NULL OR c.normalized_target_url = t.tgt)
              AND (c.business_id IS NULL OR c.business_id = t.bid)"""),
                        {"srcs": [url_key(i.src) for i in rows.values()], "tgts": [url_key(i.dst) for i in rows.values()],
                         "bids": [i.business_id for i in rows.values()]})
    # a domain-only candidate for a page the business already has a link-specific record for is stale: never recreated
    dom_only = {k: it for k, it in cands.items() if it.business_id and not it.dst}
    if dom_only:
        have = {(r[0], r[1]) for r in (await s.execute(text("""SELECT DISTINCT business_id, normalized_source_url FROM backlink_records
            WHERE business_id = ANY(CAST(:b AS integer[])) AND source_domain = ANY(CAST(:d AS text[]))
              AND normalized_source_url = ANY(CAST(:u AS text[]))"""),
                                       {"b": sorted({i.business_id for i in dom_only.values()}), "d": sorted({i.src_domain for i in dom_only.values()}),
                                        "u": [url_key(i.src) for i in dom_only.values()]})).all()}
        for k, it in dom_only.items():
            if (it.business_id, url_key(it.src)) in have:
                it.status, it.reason = "duplicate", "page already recorded with a target_url"
                del cands[k]
    new_keys = await repo.insert_manual_candidates(s, [_candidate_row(it) for it in cands.values()]) if cands else set()
    for key, it in cands.items():
        it.status = "unresolved" if key in new_keys else "duplicate"


async def _select_ready(s, targets, names) -> tuple[list[Item], list[int], ReconciliationStats]:
    """Re-check earlier candidates (business onboarded / alias declared / target given since). Rows are taken least recently
    checked first, so unresolved ones rotate to the back and newer resolvable ones are reached. -> (promotable, checked ids, stats)"""
    st = ReconciliationStats()
    if not (await s.execute(text("SELECT pg_try_advisory_xact_lock(CAST(:k AS bigint))"), {"k": RECONCILE_LOCK})).scalar_one():
        st.skipped_busy = True
        return [], [], st
    C = ManualBacklinkCandidate
    cs = (await s.execute(select(C).where((C.business_id.is_(None)) | (C.target_url.is_(None)))
                          .order_by(C.last_checked_at.asc().nulls_first(), C.id).limit(RECONCILE_LIMIT + 1))).scalars().all()
    st.more_remaining = len(cs) > RECONCILE_LIMIT
    cs = cs[:RECONCILE_LIMIT]
    ready: list[Item] = []
    for c in cs:
        it = Item(index=-1, src=c.source_url, src_domain=c.source_domain, dst=c.target_url, domain=c.requested_domain, anchor=c.anchor_text,
                  link_type=c.link_type, placement=c.placement, published_at=c.published_at)
        _resolve(it, targets, names)
        if it.business_id and it.dst and not it.status:
            ready.append(it)
            it.extra_id = c.id
    st.rechecked, st.promoted = len(cs), len(ready)
    st.unresolved = st.rechecked - st.promoted
    st.cap_reached = st.rechecked >= RECONCILE_LIMIT
    return ready, [c.id for c in cs], st


async def _finish_reconcile(s, ready: list[Item], checked: list[int], now: datetime, per_biz: dict[int, Stored]) -> None:
    if ready:
        await _store(s, ready, now, per_biz)
        # _store already deleted the superseded candidates; ids of promoted ones that were not matched by it go too
        await s.execute(delete(ManualBacklinkCandidate).where(ManualBacklinkCandidate.id.in_([i.extra_id for i in ready])))
    left = sorted(set(checked) - {i.extra_id for i in ready})
    if left:  # still unresolved: stay stored and eligible, but go to the back of the queue
        await s.execute(text("UPDATE manual_backlink_candidates SET last_checked_at = :now WHERE id = ANY(CAST(:ids AS integer[]))"),
                        {"now": now, "ids": left})


async def submit(sf: async_sessionmaker, body: ManualBacklinksRequest) -> ManualBacklinksResponse:
    now = datetime.now(UTC)
    items: list[Item] = []
    results: dict[int, ManualBacklinkResult] = {}
    for i, b in enumerate(body.backlinks):
        try:
            items.append(_parse(i, b))
        except Invalid as e:
            results[i] = ManualBacklinkResult(backlink_url=(b.backlink_url or "")[:300], status="invalid", verification_status="unverified",
                                              reason=str(e))

    async with sf() as s, s.begin():  # one transaction: any failure rolls the whole batch back
        resolver.invalidate()  # a business onboarded seconds ago must resolve
        targets = await resolver.all_business_targets(s)
        names = dict((await s.execute(select(Business.id, Business.normalized_domain))).all())
        for it in items:
            _resolve(it, targets, names)
        ready, checked, rec = await _select_ready(s, targets, names)
        # counter locks for every business this request will write, in id order, BEFORE any link row is written
        for bid in sorted({i.business_id for i in (*items, *ready) if i.business_id}):
            await repo.lock_business_counters(s, bid)
        per_biz: dict[int, Stored] = {}
        await _store(s, items, now, per_biz)
        await _finish_reconcile(s, ready, checked, now, per_biz)
        for bid, st in per_biz.items():
            await repo.record_manual_sync(s, bid, st.entries, now)
            if st.domains:  # only inserts change counts; a duplicate-only submission touches no aggregate
                await repo.refresh_aggregates_for_domains(s, bid, st.domains, st.editorial, now)

    by_biz: dict[int, int] = {}
    for it in ready:
        by_biz[it.business_id] = by_biz.get(it.business_id, 0) + 1
    log(logger, "manual_candidates_reconciled", **rec.model_dump(), promoted_by_business=by_biz, submitted=len(body.backlinks))
    for it in items:
        results[it.index] = ManualBacklinkResult(
            backlink_url=it.src, status=it.status, verification_status="verified" if it.verified else "unverified",
            business=it.business, reason=it.reason, warnings=it.warnings)
    ordered = [results[i] for i in range(len(body.backlinks))]
    count = lambda st: sum(1 for r in ordered if r.status == st)  # noqa: E731
    return ManualBacklinksResponse(
        summary=ManualBacklinksSummary(submitted=len(ordered), inserted=count("inserted"), duplicates=count("duplicate"),
                                       unresolved=count("unresolved"), invalid=count("invalid")),
        results=ordered, reconciliation=rec)


def _resolve(it: Item, targets: dict[int, frozenset[str]], names: dict[int, str]) -> None:
    """Sets business_id/business, or status+reason. Never guesses: no domain and no matching target means no business."""
    by_domain = {bid for bid, t in targets.items() if it.domain and is_target_business_link("https://" + it.domain, t)}
    by_target = {bid for bid, t in targets.items() if it.dst and is_target_business_link(it.dst, t)}
    if it.domain and it.dst and by_domain and by_target and not by_domain & by_target:
        it.status, it.reason = "invalid", "domain and target_url belong to different businesses"
    elif it.domain and it.dst and by_domain and not by_target:
        it.status, it.reason = "invalid", "target_url is not a destination of the business given in domain"
    if it.status:
        return
    candidates = (by_domain & by_target) if (by_domain and by_target) else (by_domain or by_target)
    if len(candidates) > 1:  # e.g. one alias declared by two businesses: never pick one
        it.reason = "ambiguous_business"
        return
    if len(candidates) == 1:
        it.business_id = next(iter(candidates))
        it.business = names.get(it.business_id)
        if it.src_domain in targets[it.business_id] or is_target_business_link(it.src, targets[it.business_id]):
            it.status, it.reason = "invalid", "source is the business's own site, not a backlink"
        elif not it.dst:
            it.reason = "target_url_missing"
    elif it.domain or it.dst:
        it.reason = "business_not_onboarded"
    else:
        it.reason = "no_business_context"

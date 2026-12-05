"""Competitor module: registration, removal and every read. Reads are PostgreSQL-only: this module imports no provider.
Aggregation, filtering, sorting and pagination all happen in SQL; no backlink row set is ever aggregated in Python."""

import base64
import json

from fastapi import HTTPException
from sqlalchemy import text

from app.models import BusinessTargetDomain
from app.schemas.business import Pagination
from app.schemas.competitor import (AddCompetitorsOut, CompetitorBacklinkOut, CompetitorBacklinksPage, CompetitorOut,
                                    CompetitorsPage, CompetitorState, GapItem, GapPage, GapSample, GapSnapshotInfo, OffsetPagination,
                                    ReferringDomainAgg, ReferringDomainsPage, RemoveCompetitorOut)
from app.services import backlink_service, gap_snapshot
from app.utils.domain_normalizer import InvalidDomainError, normalize_domain

MAX_LISTED_COMPETITORS = 500


class CompetitorNotFound(LookupError):
    pass


def norm(domain: str) -> str:
    return normalize_domain(domain).registered_domain


async def _business_and_own(s, business_domain: str):
    b = await backlink_service.resolve_business(s, business_domain)
    from sqlalchemy import select
    aliases = (await s.execute(select(BusinessTargetDomain.domain).where(BusinessTargetDomain.business_id == b.id))).scalars().all()
    return b, {b.normalized_domain, *aliases}


# ---------------- POST / DELETE ----------------

async def add_competitors(sf, business_domain: str, raw: list[str]) -> AddCompetitorsOut:
    async with sf() as s:
        b, own = await _business_and_own(s, business_domain)
    ordered: list[str] = []
    invalid: list[str] = []
    for r in raw:
        try:
            d = norm(r)
        except InvalidDomainError:
            invalid.append(r)
            continue
        if d not in ordered:
            ordered.append(d)
    own_hits = [d for d in ordered if d in own]
    if invalid or own_hits:
        raise HTTPException(422, {"message": "no competitor was added", "invalid_domains": invalid, "same_as_business": own_hits})
    ordered.sort()  # one global lock order -> concurrent identical requests cannot deadlock
    async with sf() as s, s.begin():
        new = set((await s.execute(text("""INSERT INTO competitor_domains (normalized_domain) SELECT unnest(CAST(:d AS text[]))
            ON CONFLICT (normalized_domain) DO NOTHING RETURNING normalized_domain"""), {"d": ordered})).scalars().all())
        rows = (await s.execute(text("SELECT id, normalized_domain, sync_status, initial_sync_completed_at FROM competitor_domains "
                                     "WHERE normalized_domain = ANY(CAST(:d AS text[])) ORDER BY normalized_domain"), {"d": ordered})).all()
        by_dom = {r.normalized_domain: r for r in rows}
        linked = set((await s.execute(text("""INSERT INTO business_competitors (business_id, competitor_domain_id)
            SELECT :b, unnest(CAST(:ids AS int[])) ON CONFLICT (business_id, competitor_domain_id) DO NOTHING RETURNING competitor_domain_id"""),
                                      {"b": b.id, "ids": [by_dom[d].id for d in ordered]})).scalars().all())
    added = [d for d in ordered if by_dom[d].id in linked]
    return AddCompetitorsOut(
        business_domain=b.normalized_domain, added_competitors=added,
        existing_competitors=[d for d in ordered if by_dom[d].id not in linked],
        shared_datasets_reused=[d for d in added if d not in new and by_dom[d].initial_sync_completed_at is not None],
        jobs_created=len(new), status="accepted" if new else "unchanged")


async def remove_competitor(sf, business_domain: str, competitor_domain: str) -> RemoveCompetitorOut:
    cdom = norm(competitor_domain)
    async with sf() as s, s.begin():
        b = await backlink_service.resolve_business(s, business_domain)
        cid = (await s.execute(text("""DELETE FROM business_competitors bc USING competitor_domains cd
            WHERE bc.competitor_domain_id = cd.id AND bc.business_id = :b AND cd.normalized_domain = :d RETURNING cd.id"""),
                               {"b": b.id, "d": cdom})).scalar_one_or_none()
        if cid is None:
            raise CompetitorNotFound(f"'{cdom}' is not a competitor of '{b.normalized_domain}'")
        others = (await s.execute(text("SELECT count(*) FROM business_competitors WHERE competitor_domain_id = :c"), {"c": cid})).scalar_one()
    # Only the relationship is gone. Backlinks, history and the shared registry row stay. With no consumer left the
    # scheduler stops claiming the job (claim requires a consumer), an in-flight run stops at its next page.
    return RemoveCompetitorOut(business_domain=b.normalized_domain, competitor_domain=cdom, removed=True,
                               other_businesses_using_it=others, refresh_suspended=others == 0)


# ---------------- GET /businesses/{d}/competitors ----------------

def _initial_status(r) -> str:
    return "completed" if r.initial_sync_completed_at else r.sync_status


async def list_competitors(s, business_domain: str) -> CompetitorsPage:
    """One indexed join; every count is a counter maintained by the sync, nothing is aggregated here."""
    b = await backlink_service.resolve_business(s, business_domain)
    rows = (await s.execute(text("""SELECT bc.id AS relationship_id, bc.created_at AS added_at, cd.normalized_domain, cd.sync_status,
        cd.initial_sync_completed_at, cd.last_successful_sync_at, cd.next_refresh_at, cd.next_attempt_at, cd.retry_count, cd.last_error,
        cd.provider_total, cd.provider_truncated, cd.backlink_count, cd.referring_domain_count, cd.follow_count, cd.nofollow_count,
        cd.sponsored_count, cd.ugc_count, cd.unknown_count, cd.observation_count, cd.sync_quality, cd.sync_warnings
        FROM business_competitors bc JOIN competitor_domains cd ON cd.id = bc.competitor_domain_id
        WHERE bc.business_id = :b ORDER BY bc.created_at DESC, bc.id DESC LIMIT :lim"""), {"b": b.id, "lim": MAX_LISTED_COMPETITORS})).all()
    return CompetitorsPage(
        business_domain=b.normalized_domain, total_competitors=len(rows),
        competitors=[CompetitorOut(
            relationship_id=r.relationship_id, domain=r.normalized_domain, added_at=r.added_at, backlink_count=r.backlink_count,
            referring_domains_count=r.referring_domain_count, follow_count=r.follow_count, nofollow_count=r.nofollow_count,
            sponsored_count=r.sponsored_count, ugc_count=r.ugc_count, unknown_count=r.unknown_count,
            initial_ingestion_status=_initial_status(r), initial_sync_completed_at=r.initial_sync_completed_at,
            sync_status=r.sync_status, last_synced_at=r.last_successful_sync_at, next_refresh_at=r.next_refresh_at,
            next_attempt_at=r.next_attempt_at, retry_count=r.retry_count, last_error=r.last_error,
            provider_total=r.provider_total, provider_truncated=r.provider_truncated, observations_count=r.observation_count,
            sync_quality=r.sync_quality, sync_warnings=r.sync_warnings or []) for r in rows])


# ---------------- shared helpers for the competitor-scoped reads ----------------

def _state(r) -> CompetitorState:
    return CompetitorState(domain=r.normalized_domain, sync_status=r.sync_status, initial_sync_completed=r.initial_sync_completed_at is not None,
                           last_synced_at=r.last_successful_sync_at, next_refresh_at=r.next_refresh_at, backlink_count=r.backlink_count,
                           referring_domain_count=r.referring_domain_count, observations_count=r.observation_count, sync_quality=r.sync_quality,
                           last_error=r.last_error, provider_truncated=r.provider_truncated)


async def _competitor(s, domain: str):
    cdom = norm(domain)
    r = (await s.execute(text("""SELECT id, normalized_domain, sync_status, initial_sync_completed_at, last_successful_sync_at, next_refresh_at,
        backlink_count, referring_domain_count, observation_count, sync_quality, last_error, provider_truncated FROM competitor_domains WHERE normalized_domain = :d"""), {"d": cdom})).first()
    if r is None:
        raise CompetitorNotFound(f"'{cdom}' is not a tracked competitor. POST /businesses/{{business}}/competitors first.")
    return r


# ---------------- GET /competitors/{d}/backlinks ----------------

_BL_COLS = """id, provider_backlink_id, source_url, destination_url, source_domain, destination_domain, anchor_text, link_type, placement, context,
    rel_attributes, is_nofollow, is_sponsored, is_ugc, link_class, published_at, first_seen, last_seen, first_ingested_at, last_observed_at,
    domain_rating, metrics"""  # no `raw`: the verbatim provider row stays in the table, never in list responses


async def list_backlinks(s, competitor_domain: str, *, page: int, page_size: int) -> CompetitorBacklinksPage:
    """Newest provider observation first (undated last), id as tiebreak: a stable order served by ix_cbl_recent.
    `total` is the competitor's maintained counter, so no COUNT(*) runs per request."""
    cd = await _competitor(s, competitor_domain)
    rows = (await s.execute(text(f"""SELECT {_BL_COLS} FROM competitor_backlinks WHERE competitor_domain_id = :c
        ORDER BY last_seen DESC NULLS LAST, id DESC LIMIT :lim OFFSET :off"""), {"c": cd.id, "lim": page_size, "off": (page - 1) * page_size})).mappings().all()
    return CompetitorBacklinksPage(competitor=_state(cd), pagination=Pagination.of(page, page_size, cd.backlink_count),
                                   items=[CompetitorBacklinkOut(**r) for r in rows])


# ---------------- GET /competitors/{d}/referring-domains ----------------

async def list_referring_domains(s, competitor_domain: str, *, page: int, page_size: int) -> ReferringDomainsPage:
    """Reads the maintained summary (served by ix_crd_rank): no aggregation over the links per request."""
    cd = await _competitor(s, competitor_domain)
    rows = (await s.execute(text("""SELECT source_domain AS referring_domain, backlinks_count, follow_count, nofollow_count, sponsored_count,
            ugc_count, unknown_count, linked_pages_count, source_pages_count, link_types_count, first_seen, last_seen, first_ingested_at,
            latest_published_at, domain_rating
        FROM competitor_referring_domains WHERE competitor_domain_id = :c
        ORDER BY backlinks_count DESC, source_domain LIMIT :lim OFFSET :off"""), {"c": cd.id, "lim": page_size, "off": (page - 1) * page_size})).mappings().all()
    return ReferringDomainsPage(competitor=_state(cd), pagination=Pagination.of(page, page_size, cd.referring_domain_count),
                                items=[ReferringDomainAgg(**r) for r in rows])


# ---------------- GET /businesses/{d}/backlink-gap ----------------

_SAMPLE_KEYS = tuple(GapSample.model_fields)  # computed once: evaluating model_fields per row/key cost ~17 ms per 1,000-sample response
_AGG_COLS = gap_snapshot.AGG_COLS


def _enc_cursor(**kw) -> str:
    return base64.urlsafe_b64encode(json.dumps(kw, separators=(",", ":")).encode()).decode().rstrip("=")


def _dec_cursor(raw: str, scope: str) -> dict:
    """Opaque cursor -> dict; any malformed or foreign (other scope) cursor is a 422, never a 500 or a silent wrong page."""
    try:
        c = json.loads(base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)))
        if c["s"] != scope or not isinstance(c["o"], int) or not isinstance(c["t"], int) or c["o"] < 0 or c["t"] < 0:
            raise ValueError
        return c
    except Exception:
        raise HTTPException(422, "invalid cursor for this request: restart from the first page") from None


async def _single_competitor_page(s, b, own, cid: int, limit: int, offset: int, cur: dict | None):
    """One competitor: nothing to aggregate, so read its summary in rank order through ix_crd_rank_c and stop after the page; the two
    anti-joins are probed only for the rows scanned until `limit` survivors are found. With a cursor the scan resumes AFTER the last
    returned (backlinks_count, source_domain) instead of skipping `offset` rows, and the total is carried in the cursor (no count)."""
    p = {"b": b.id, "own": sorted(own), "c": cid}
    seek, extra = "", {"off": offset}
    if cur:
        # `backlinks_count <= :bc` is the index range bound; the OR only trims the ties already returned
        seek = ' AND crd.backlinks_count <= :bc AND (crd.backlinks_count < :bc OR crd.source_domain COLLATE "C" > :sd)'
        extra = {"bc": cur["bc"], "sd": cur["sd"], "off": 0}
    rows = (await s.execute(text(f"""SELECT crd.source_domain, 1 AS competitors_count, ARRAY[crd.competitor_domain_id] AS competitor_ids,
            {", ".join("crd." + c for c in _AGG_COLS)}
        FROM competitor_referring_domains crd WHERE crd.competitor_domain_id = :c AND {gap_snapshot.NOT_OWN}{seek}
        ORDER BY crd.backlinks_count DESC, crd.source_domain COLLATE "C" LIMIT :lim OFFSET :off"""), {**p, **extra, "lim": limit + 1})).mappings().all()
    more = len(rows) > limit
    rows = rows[:limit]
    if cur:
        total = cur["t"]
    elif rows and not more:  # a short, non-empty page is the last one: the total is known without counting
        total = offset + len(rows)
    else:
        total = (await s.execute(text(f"SELECT count(*) FROM competitor_referring_domains crd WHERE crd.competitor_domain_id = :c AND {gap_snapshot.NOT_OWN}"), p)).scalar_one()
    nxt = _enc_cursor(s=f"c{cid}", o=(cur["o"] if cur else offset) + len(rows), t=total, bc=rows[-1]["backlinks_count"], sd=rows[-1]["source_domain"]) if more else None
    return total, rows, nxt


def _snapshot_info(m) -> tuple[GapSnapshotInfo, str | None]:
    """-> (freshness metadata, note). `m` is the business_gap_snapshots row or None."""
    if m is None or m.revision == 0:
        return (GapSnapshotInfo(status="pending", rebuild_pending=True, rebuild_requested_at=m.rebuild_requested_at if m else None,
                                last_rebuild_error=m.last_error if m else None),
                "the combined gap has not been calculated yet (a worker builds it in the background): `items` is empty because nothing was "
                "calculated, not because there is no opportunity. Retry shortly.")
    stale = m.built_source_revision < m.source_revision
    info = GapSnapshotInfo(status="stale" if stale else "ready", computed_at=m.computed_at, age_seconds=round(float(m.age), 1),
                           rebuild_pending=stale, rebuild_requested_at=m.rebuild_requested_at if stale else None, last_rebuild_error=m.last_error)
    return info, ("this is the last completed snapshot; data changed since it was built and a rebuild is pending" if stale else None)


async def backlink_gap(s, business_domain: str, *, competitor: str | None, limit: int, offset: int, cursor: str | None = None, samples: int = 5) -> GapPage:
    """Referring domains that link to the business's competitor(s) but not to the business, most-shared first.
    `competitor` narrows the comparison to one competitor of this business (404 when it is not one).
    Order is total: competitors_count DESC, backlinks_count DESC, referring domain ascending (byte order).
    All-competitors scope reads the stored ranked snapshot and NEVER builds one (see gap_snapshot): it returns the last complete
    snapshot with freshness metadata, or a `pending` status when none exists yet. One-competitor scope reads the live summary."""
    if cursor and offset:
        raise HTTPException(422, "use either `cursor` or `offset`, not both")
    b, own = await _business_and_own(s, business_domain)
    comp_dom = norm(competitor) if competitor else None
    comps = (await s.execute(text("""SELECT cd.id, cd.normalized_domain, cd.sync_status, cd.initial_sync_completed_at, cd.last_successful_sync_at,
        cd.next_refresh_at, cd.backlink_count, cd.referring_domain_count, cd.observation_count, cd.sync_quality, cd.last_error, cd.provider_truncated
        FROM business_competitors bc JOIN competitor_domains cd ON cd.id = bc.competitor_domain_id
        WHERE bc.business_id = :b AND (CAST(:comp AS text) IS NULL OR cd.normalized_domain = :comp) ORDER BY cd.normalized_domain"""),
                             {"b": b.id, "comp": comp_dom})).all()
    if comp_dom and not comps:
        raise CompetitorNotFound(f"'{comp_dom}' is not a competitor of '{b.normalized_domain}'")
    incomplete = [c.normalized_domain for c in comps if c.initial_sync_completed_at is None]
    notes = []
    if not comps:
        notes.append("this business has no competitors yet: POST /businesses/{domain}/competitors")
    if incomplete:
        notes.append("initial ingestion not finished for: " + ", ".join(incomplete) + ". The gap below covers only data stored so far.")
    notes.append("'already linked' = the domain is in the business's referring_domains list or has a stored, non-lost backlink to it. "
                 "Competitor links carry no placement data, so header/footer/sitewide filtering cannot apply to the competitor side.")
    empty = GapPage(business_domain=b.normalized_domain, competitor=comp_dom, data_complete=not incomplete and bool(comps), notes=notes,
                    competitors=[_state(c) for c in comps], pagination=OffsetPagination.of(limit, offset, 0, 0), items=[])
    if not comps:
        return empty
    if comp_dom:
        empty.snapshot = GapSnapshotInfo(status="live")
        cur = _dec_cursor(cursor, f"c{comps[0].id}") if cursor else None
        offset = cur["o"] if cur else offset
        total, page_rows, nxt = await _single_competitor_page(s, b, own, comps[0].id, limit, offset, cur)
    else:
        m = await gap_snapshot.meta(s, b.id)
        empty.snapshot, note = _snapshot_info(m)
        if note:
            empty.notes.append(note)
        if m is None or m.revision == 0:
            if m is None:  # nothing queued yet: queue the first build (one cheap upsert), never build here
                await gap_snapshot.request(s, b.id)
                await s.commit()
            empty.data_complete = False
            return empty
        cur = _dec_cursor(cursor, f"a{m.revision}") if cursor else None  # ranks are only meaningful within one snapshot revision
        offset = cur["o"] if cur else offset
        total, page_rows = m.total_rows, await gap_snapshot.read_page(s, b.id, m.revision, limit, offset)
        nxt = _enc_cursor(s=f"a{m.revision}", o=offset + limit, t=total) if offset + len(page_rows) < total else None
    if not page_rows:
        return empty.model_copy(update={"pagination": OffsetPagination.of(limit, offset, total, 0)})
    page_pg = OffsetPagination.of(limit, offset, total, len(page_rows))
    page_pg.next_cursor = nxt if page_pg.has_more else None
    names = {c.id: c.normalized_domain for c in comps}
    by_dom: dict[str, list[GapSample]] = {r["source_domain"]: [] for r in page_rows}
    if samples:  # ONE query for every domain on the page (no N+1): the newest `samples` links per domain
        srows = (await s.execute(text(f"""
            SELECT * FROM (
              SELECT cb.source_domain, cd.normalized_domain AS competitor_domain, cb.source_url, cb.destination_url, cb.anchor_text,
                     cb.link_type, cb.link_class, cb.is_nofollow, cb.is_sponsored, cb.is_ugc, cb.placement, cb.published_at,
                     cb.first_seen, cb.last_seen,
                     row_number() OVER (PARTITION BY cb.source_domain ORDER BY cb.last_seen DESC NULLS LAST, cb.id) AS rn
              FROM competitor_backlinks cb
              JOIN business_competitors bc ON bc.competitor_domain_id = cb.competitor_domain_id AND bc.business_id = :b
              JOIN competitor_domains cd ON cd.id = cb.competitor_domain_id
              WHERE cb.source_domain = ANY(CAST(:doms AS text[])) {"AND cd.normalized_domain = :comp" if comp_dom else ""}
            ) t WHERE rn <= :n ORDER BY source_domain, rn"""), {"b": b.id, "doms": list(by_dom), "n": samples, **({"comp": comp_dom} if comp_dom else {})})).all()
        for r in srows:  # positional: columns 1..13 are GapSample's fields in declaration order
            by_dom[r[0]].append(GapSample(**dict(zip(_SAMPLE_KEYS, r[1:14]))))
    items = [GapItem(referring_domain=r["source_domain"], competitors_count=r["competitors_count"],
                     competitor_domains=sorted(names[i] for i in r["competitor_ids"] if i in names), samples=by_dom[r["source_domain"]],
                     **{k: r[k] for k in _AGG_COLS}) for r in page_rows]
    return empty.model_copy(update={"pagination": page_pg, "items": items})

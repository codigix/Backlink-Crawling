from datetime import datetime
from typing import Any

from sqlalchemy import and_, case, func, literal_column, or_, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import BacklinkObservation, BacklinkRecord, BacklinkSource, ReferringDomain
from app.utils.gmb import is_maps_source

CHUNK = 500  # 500 rows * ~16 columns stays far below asyncpg's 32767 parameter limit


# ---------- writes ----------

async def upsert_backlinks(s: AsyncSession, rows: list[dict[str, Any]], *, sync_id: int, provider: str,
                           now: datetime) -> tuple[int, int, int]:
    """Bulk upsert unique rows (already deduplicated by fingerprint) + provider attribution +
    observations. Returns (inserted, existing, observations_recorded)."""
    inserted = existing = observations = 0
    rows = [r for r in rows if not is_maps_source(r["source_url"])]  # Maps / Business Profile pages are never backlink sources
    rows = sorted(rows, key=lambda r: r["fingerprint"])  # stable lock order -> no deadlocks between syncs
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        ins = pg_insert(BacklinkRecord).values(chunk)
        ex, cur = ins.excluded, BacklinkRecord
        newer = and_(ex.last_seen >= cur.last_seen, cur.last_verified_at.is_(None))  # crawl-verified facts win

        def keep_new(col, nullable=False):
            cond = and_(newer, getattr(ex, col).is_not(None)) if nullable else newer
            return case((cond, getattr(ex, col)), else_=getattr(cur, col))

        earlier = and_(ex.first_seen.is_not(None), or_(cur.first_seen.is_(None), ex.first_seen < cur.first_seen))  # earliest evidence wins, with its basis
        stmt = ins.on_conflict_do_update(index_elements=["fingerprint"], set_={
            "first_seen": case((earlier, ex.first_seen), else_=cur.first_seen),
            "first_seen_source": case((earlier, ex.first_seen_source), else_=cur.first_seen_source),
            "first_seen_after": case((earlier, ex.first_seen_after), else_=cur.first_seen_after),
            # a crawl-verified row's last_seen moves only on a crawl verification, never on a provider re-sync
            "last_seen": case((cur.last_verified_at.is_not(None), cur.last_seen), else_=func.greatest(cur.last_seen, ex.last_seen)),
            "anchor_text": keep_new("anchor_text", True),
            "rel_attributes": keep_new("rel_attributes", True),
            "is_nofollow": keep_new("is_nofollow"), "is_sponsored": keep_new("is_sponsored"), "is_ugc": keep_new("is_ugc"),
            "updated_at": now,
            # fill identity columns on rows stored before they existed; never overwrite existing values
            "normalized_source_url": func.coalesce(cur.normalized_source_url, ex.normalized_source_url),
            "normalized_target_url": func.coalesce(cur.normalized_target_url, ex.normalized_target_url),
            "normalized_anchor_text": func.coalesce(cur.normalized_anchor_text, ex.normalized_anchor_text),
            "source_target_fingerprint": func.coalesce(cur.source_target_fingerprint, ex.source_target_fingerprint),
        }).returning(cur.id, cur.fingerprint, literal_column("(xmax = 0)").label("inserted"))
        res = (await s.execute(stmt)).all()
        ids = {r.fingerprint: r.id for r in res}
        new_count = sum(1 for r in res if r.inserted)
        inserted += new_count
        existing += len(res) - new_count

        src = [{"backlink_id": ids[r["fingerprint"]], "provider": provider, "first_seen": r["first_seen"] or now,  # per-provider report time, not a link date
                "last_seen": r["last_seen"]} for r in chunk]
        s_ins = pg_insert(BacklinkSource).values(src)
        await s.execute(s_ins.on_conflict_do_update(
            index_elements=["backlink_id", "provider"],
            set_={"last_seen": func.greatest(BacklinkSource.last_seen, s_ins.excluded.last_seen)}))

        obs = [{"backlink_id": ids[r["fingerprint"]], "sync_id": sync_id, "observed_at": now,
                "is_nofollow": r["is_nofollow"], "anchor_text": r["anchor_text"], "rel_attributes": r["rel_attributes"]}
               for r in chunk]
        o = await s.execute(pg_insert(BacklinkObservation).values(obs)
                            .on_conflict_do_nothing(index_elements=["backlink_id", "sync_id"])
                            .returning(BacklinkObservation.id))
        observations += len(o.all())
    return inserted, existing, observations


async def upsert_provider_domains(s: AsyncSession, business_id: int, domains: list[dict[str, Any]], now: datetime) -> None:
    for i in range(0, len(domains), CHUNK):
        ins = pg_insert(ReferringDomain).values([{**d, "business_id": business_id} for d in domains[i:i + CHUNK]])
        ex, cur = ins.excluded, ReferringDomain
        await s.execute(ins.on_conflict_do_update(
            index_elements=["business_id", "referring_domain"],
            set_={  # only fill what the provider knows; never wipe other providers' values
                "domain_rating": func.coalesce(ex.domain_rating, cur.domain_rating),
                "openpage_score": func.coalesce(ex.openpage_score, cur.openpage_score),
                "backlinks_count": func.coalesce(cur.backlinks_count, ex.backlinks_count),
                "dofollow_count": func.coalesce(cur.dofollow_count, ex.dofollow_count),
                "first_seen": func.least(cur.first_seen, ex.first_seen),
                "last_seen": func.greatest(cur.last_seen, ex.last_seen),
                "updated_at": now,
            }))


# Editorial = a link a person put in the page's content: placement CONTENT/UNKNOWN and not repeated site-wide. NULL placement
# (never classified by a crawl) is reported as unclassified, not counted. HEADER/FOOTER/NAVIGATION/SIDEBAR and sitewide are template links.
# lost/unknown links (gone, or the page could not be read) are kept as history but never counted.
EDITORIAL_SQL = "placement IN ('CONTENT','UNKNOWN') AND NOT is_sitewide AND status NOT IN ('lost','unknown')"
TEMPLATE_SQL = "(is_sitewide OR placement IN ('HEADER','FOOTER','NAVIGATION','SIDEBAR'))"


async def link_counts(s: AsyncSession, business_id: int) -> dict[str, int]:
    """One pass over the business's links: editorial (= businesses.backlink_count), total, template/sitewide, unclassified."""
    r = (await s.execute(text(f"""SELECT count(*) FILTER (WHERE {EDITORIAL_SQL}) AS backlink_count, count(*) AS total_link_count,
        count(*) FILTER (WHERE {TEMPLATE_SQL}) AS sitewide_count, count(*) FILTER (WHERE placement IS NULL) AS unclassified_count
        FROM backlink_records WHERE business_id = :b"""), {"b": business_id})).one()
    return dict(r._mapping)


COUNTER_LOCK_NS = 7241


async def lock_business_counters(s: AsyncSession, business_id: int) -> None:
    """Transaction-scoped per-business lock shared by EVERY writer of the derived counters (manual increment, provider recount,
    crawler finalize). A recount takes its snapshot after the lock is granted, so it always sees rows a concurrent writer committed;
    an increment is applied on top of a finished recount. Re-entrant within one transaction. Take it BEFORE writing link rows
    (writers that hold link-row locks while waiting here could otherwise deadlock with a writer that holds this lock)."""
    await s.execute(text("SELECT pg_advisory_xact_lock(CAST(:ns AS integer), CAST(:b AS integer))"), {"ns": COUNTER_LOCK_NS, "b": business_id})


async def refresh_aggregates(s: AsyncSession, business_id: int, now: datetime) -> None:
    """Rebuild derived read models from stored links: referring-domain counts and the
    per-business counters that paginated reads use as totals."""
    await lock_business_counters(s, business_id)
    await s.execute(text("""
        INSERT INTO referring_domains (business_id, referring_domain, backlinks_count, dofollow_count,
                                       first_seen, last_seen, created_at, updated_at)
        SELECT business_id, source_domain, count(*) FILTER (WHERE status NOT IN ('lost','unknown')),
               count(*) FILTER (WHERE status NOT IN ('lost','unknown') AND NOT (is_nofollow OR is_sponsored OR is_ugc)),
               min(first_seen), max(last_seen), :now, :now
        FROM backlink_records WHERE business_id = :b GROUP BY business_id, source_domain
        ON CONFLICT (business_id, referring_domain) DO UPDATE SET
            backlinks_count = EXCLUDED.backlinks_count, dofollow_count = EXCLUDED.dofollow_count,
            first_seen = LEAST(referring_domains.first_seen, EXCLUDED.first_seen),
            last_seen = GREATEST(referring_domains.last_seen, EXCLUDED.last_seen), updated_at = :now
    """), {"b": business_id, "now": now})
    await s.execute(text(f"""
        UPDATE businesses SET
            backlink_count = (SELECT count(*) FROM backlink_records WHERE business_id = :b AND {EDITORIAL_SQL}),
            referring_domain_count = (SELECT count(*) FROM referring_domains WHERE business_id = :b)
        WHERE id = :b
    """), {"b": business_id})
    await s.execute(text("SELECT gap_mark_businesses(ARRAY[CAST(:b AS integer)])"), {"b": business_id})  # the business's links changed: gap snapshot is stale


# ---------- reads ----------

async def list_backlinks(s: AsyncSession, business_id: int, limit: int, offset: int) -> list[BacklinkRecord]:
    return list((await s.execute(
        select(BacklinkRecord).where(BacklinkRecord.business_id == business_id)
        .order_by(BacklinkRecord.last_seen.desc(), BacklinkRecord.id.desc())  # served by ix_backlink_business_recent
        .limit(limit).offset(offset))).scalars().all())


async def list_referring_domains(s: AsyncSession, business_id: int, limit: int, offset: int) -> list[ReferringDomain]:
    return list((await s.execute(
        select(ReferringDomain).where(ReferringDomain.business_id == business_id)
        .order_by(ReferringDomain.backlinks_count.desc().nulls_last(), ReferringDomain.id)  # ix_refdomain_rank
        .limit(limit).offset(offset))).scalars().all())


# ---------- crawler writes ----------

_CRAWL_FIELDS = ("anchor_text", "normalized_anchor_text", "rel_attributes", "is_nofollow", "is_sponsored", "is_ugc",
                 "is_dofollow", "link_kind", "placement", "image_url", "image_alt", "image_title", "surrounding_context",
                 "source_title", "source_language", "source_http_status", "occurrence_key", "redirect_chain")


async def upsert_crawled_backlinks(s: AsyncSession, rows: list[dict[str, Any]], *, sync_id: int, now: datetime
                                   ) -> tuple[dict[str, int], int, int]:
    """Insert/enrich backlinks a crawl actually observed on the live page.
    Returns ({fingerprint: id}, inserted, observations). A crawl observation is positive evidence, so the
    row becomes ACTIVE and its anatomy fields are refreshed. Publication date is only overwritten by a
    value that is present (a page that stops exposing its date does not erase a known one)."""
    ids: dict[str, int] = {}
    inserted = observations = 0
    rows = sorted({r["fingerprint"]: r for r in rows if not is_maps_source(r["source_url"])}.values(), key=lambda r: r["fingerprint"])
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        ins = pg_insert(BacklinkRecord).values(chunk)
        ex, cur = ins.excluded, BacklinkRecord
        set_ = {f: getattr(ex, f) for f in _CRAWL_FIELDS}
        set_.update({
            "last_seen": func.greatest(cur.last_seen, ex.last_seen),  # first_seen is never touched by a crawl
            "status": "active", "miss_count": 0, "first_missed_at": None, "last_missed_at": None, "last_verification_result": "present", "last_verification_at": now,
            "last_verification_state": "TARGET_LINK_FOUND",  # seen again: streak over
            "first_verified_at": func.coalesce(cur.first_verified_at, ex.first_verified_at),
            "last_verified_at": ex.last_verified_at, "updated_at": now,
            "normalized_source_url": func.coalesce(cur.normalized_source_url, ex.normalized_source_url),
            "normalized_target_url": func.coalesce(cur.normalized_target_url, ex.normalized_target_url),
            "source_target_fingerprint": func.coalesce(cur.source_target_fingerprint, ex.source_target_fingerprint),
            "published_at": func.coalesce(ex.published_at, cur.published_at),
            "published_date_source": case((ex.published_at.is_not(None), ex.published_date_source), else_=cur.published_date_source),
            "published_date_confidence": case((ex.published_at.is_not(None), ex.published_date_confidence), else_=cur.published_date_confidence),
            "published_date_raw": case((ex.published_at.is_not(None), ex.published_date_raw), else_=cur.published_date_raw),
        })
        res = (await s.execute(ins.on_conflict_do_update(index_elements=["fingerprint"], set_=set_)
                               .returning(cur.id, cur.fingerprint, literal_column("(xmax = 0)").label("inserted")))).all()
        ids.update({r.fingerprint: r.id for r in res})
        inserted += sum(1 for r in res if r.inserted)
        src = [{"backlink_id": ids[r["fingerprint"]], "provider": "crawlee", "first_seen": now, "last_seen": now} for r in chunk]
        si = pg_insert(BacklinkSource).values(src)
        await s.execute(si.on_conflict_do_update(index_elements=["backlink_id", "provider"],
                                                 set_={"last_seen": func.greatest(BacklinkSource.last_seen, si.excluded.last_seen)}))
        obs = [{"backlink_id": ids[r["fingerprint"]], "sync_id": sync_id, "observed_at": now, "is_nofollow": r["is_nofollow"],
                "anchor_text": r["anchor_text"], "rel_attributes": r["rel_attributes"]} for r in chunk]
        o = await s.execute(pg_insert(BacklinkObservation).values(obs)
                            .on_conflict_do_nothing(index_elements=["backlink_id", "sync_id"]).returning(BacklinkObservation.id))
        observations += len(o.all())
    return ids, inserted, observations


async def refresh_sitewide(s: AsyncSession, business_id: int, threshold: int) -> None:
    """Flag links that repeat from one source domain in header/footer/nav/sidebar placements across many pages.
    Page-level rows are all kept; only the flag + occurrence count are set. Counts reset every run, so a link
    that stops being repeated loses the flag."""
    await s.execute(text("""
        UPDATE backlink_records SET is_sitewide = false, sitewide_occurrences = NULL, sitewide_detection_method = NULL
        WHERE business_id = :b AND is_sitewide
    """), {"b": business_id})
    await s.execute(text("""
        UPDATE backlink_records r SET is_sitewide = true, sitewide_occurrences = g.n,
               sitewide_detection_method = 'repeated_placement'
        FROM (SELECT source_domain, normalized_target_url, coalesce(normalized_anchor_text, '') AS anc, placement, count(*) AS n
              FROM backlink_records
              WHERE business_id = :b AND placement IN ('HEADER','FOOTER','NAVIGATION','SIDEBAR')
              GROUP BY 1, 2, 3, 4 HAVING count(*) >= :t) g
        WHERE r.business_id = :b AND r.source_domain = g.source_domain AND r.normalized_target_url = g.normalized_target_url
          AND coalesce(r.normalized_anchor_text, '') = g.anc AND r.placement = g.placement
    """), {"b": business_id, "t": threshold})


# ---------- manual submissions ----------

async def insert_manual_backlinks(s: AsyncSession, rows: list[dict[str, Any]], now: datetime) -> dict[str, tuple[int, bool, str]]:
    """Insert-only: an existing row (any provider, crawler-verified or not) is never modified, so richer metadata can't be lost.
    Adds the 'manual' attribution to every row. -> {fingerprint: (id, inserted, status)}"""
    out: dict[str, tuple[int, bool, str]] = {}
    rows = sorted(rows, key=lambda r: r["fingerprint"])  # same lock order as upsert_backlinks
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        new = {r.fingerprint: (r.id, r.status) for r in (await s.execute(
            pg_insert(BacklinkRecord).values(chunk).on_conflict_do_nothing(index_elements=["fingerprint"])
            .returning(BacklinkRecord.id, BacklinkRecord.fingerprint, BacklinkRecord.status))).all()}
        out.update({fp: (v[0], True, v[1]) for fp, v in new.items()})
        missing = [r["fingerprint"] for r in chunk if r["fingerprint"] not in new]
        if missing:  # lost the race to a concurrent insert, or already stored
            out.update({r.fingerprint: (r.id, False, r.status) for r in (await s.execute(
                select(BacklinkRecord.id, BacklinkRecord.fingerprint, BacklinkRecord.status)
                .where(BacklinkRecord.fingerprint.in_(missing)))).all()})
        si = pg_insert(BacklinkSource).values([{"backlink_id": out[r["fingerprint"]][0], "provider": "manual", "first_seen": now,
                                                "last_seen": now} for r in chunk])
        await s.execute(si.on_conflict_do_update(index_elements=["backlink_id", "provider"],
                                                 set_={"last_seen": func.greatest(BacklinkSource.last_seen, si.excluded.last_seen)}))
    return out


async def insert_manual_candidates(s: AsyncSession, rows: list[dict[str, Any]]) -> set[str]:
    """-> candidate_keys that were new (the rest already existed)."""
    from app.models import ManualBacklinkCandidate as C
    new: set[str] = set()
    for i in range(0, len(rows), CHUNK):
        res = await s.execute(pg_insert(C).values(rows[i:i + CHUNK]).on_conflict_do_nothing(index_elements=["candidate_key"])
                              .returning(C.candidate_key))
        new.update(r[0] for r in res.all())
    return new


async def refresh_aggregates_for_domains(s: AsyncSession, business_id: int, domains: set[str], editorial_added: int, now: datetime) -> None:
    """refresh_aggregates for an insert-only change touching few source domains: recounts only those referring_domains rows
    (ix_backlink_business_srcdomain) and adds the new editorial links to the counter, instead of rescanning the whole business."""
    await s.execute(text("""
        INSERT INTO referring_domains (business_id, referring_domain, backlinks_count, dofollow_count,
                                       first_seen, last_seen, created_at, updated_at)
        SELECT business_id, source_domain, count(*) FILTER (WHERE status NOT IN ('lost','unknown')),
               count(*) FILTER (WHERE status NOT IN ('lost','unknown') AND NOT (is_nofollow OR is_sponsored OR is_ugc)), min(first_seen), max(last_seen), :now, :now
        FROM backlink_records WHERE business_id = :b AND source_domain = ANY(:d) GROUP BY business_id, source_domain
        ON CONFLICT (business_id, referring_domain) DO UPDATE SET
            backlinks_count = EXCLUDED.backlinks_count, dofollow_count = EXCLUDED.dofollow_count,
            first_seen = LEAST(referring_domains.first_seen, EXCLUDED.first_seen),
            last_seen = GREATEST(referring_domains.last_seen, EXCLUDED.last_seen), updated_at = :now
    """), {"b": business_id, "d": sorted(domains), "now": now})
    await s.execute(text("""UPDATE businesses SET backlink_count = backlink_count + :e,
        referring_domain_count = (SELECT count(*) FROM referring_domains WHERE business_id = :b) WHERE id = :b"""),
                    {"b": business_id, "e": editorial_added})
    await s.execute(text("SELECT gap_mark_businesses(ARRAY[CAST(:b AS integer)])"), {"b": business_id})


async def record_manual_sync(s: AsyncSession, business_id: int, entries: list[tuple[int, bool, dict[str, Any]]], now: datetime) -> None:
    """History of a manual submission: one finished 'manual' sync per business, one observation per submitted link
    (what the user reported: nofollow flag, anchor, rel). entries = [(backlink_id, inserted, row)]."""
    from app.models import SyncHistory
    inserted = sum(1 for _, ins, _ in entries if ins)
    sync = SyncHistory(business_id=business_id, provider="manual", sync_type="manual", status="success", started_at=now, completed_at=now,
                       records_received=len(entries), records_inserted=inserted, records_existing=len(entries) - inserted)
    s.add(sync)
    await s.flush()
    seen: dict[int, dict[str, Any]] = {}
    for bid, _, r in entries:
        seen.setdefault(bid, {"backlink_id": bid, "sync_id": sync.id, "observed_at": now, "is_nofollow": r["is_nofollow"],
                              "anchor_text": r["anchor_text"], "rel_attributes": r["rel_attributes"]})
    vals = list(seen.values())
    for j in range(0, len(vals), CHUNK):
        chunk = vals[j:j + CHUNK]
        await s.execute(pg_insert(BacklinkObservation).values(chunk).on_conflict_do_nothing(index_elements=["backlink_id", "sync_id"]))
    sync.observations_recorded = len(seen)

"""Shared competitor data. A competitor domain, its backlinks and its sync state exist ONCE, independent of how many
businesses track it; `business_competitors` only records who consumes it."""
from datetime import datetime

from sqlalchemy import BigInteger, Boolean, Date, DateTime, Float, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Timestamps


class CompetitorDomain(Base, Timestamps):
    """One row per competitor domain = the single ingestion job for it (uniqueness makes duplicate jobs impossible)."""

    __tablename__ = "competitor_domains"
    __table_args__ = (
        # due-job scan: only rows that still have a next run
        Index("ix_competitor_due", "next_attempt_at", postgresql_where=text("next_attempt_at IS NOT NULL")),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    normalized_domain: Mapped[str] = mapped_column(String(255), unique=True)
    provider: Mapped[str] = mapped_column(String(32), default="apibacklinks", server_default="apibacklinks")
    # pending | processing | completed | failed
    sync_status: Mapped[str] = mapped_column(String(16), default="pending", server_default="pending")
    initial_sync_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_sync_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_successful_sync_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_refresh_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), server_default=text("now()"))  # when a worker may claim it
    lease_owner: Mapped[str | None] = mapped_column(String(100))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    checkpoint_page: Mapped[int] = mapped_column(Integer, default=1, server_default="1")  # next provider page to fetch
    checkpoint_sync_id: Mapped[int | None] = mapped_column(Integer)  # the unfinished run this checkpoint belongs to
    retry_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_error: Mapped[str | None] = mapped_column(Text)
    provider_total: Mapped[int | None] = mapped_column(Integer)  # rows the provider reports as available at the last sync
    provider_truncated: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    # precomputed after every successful sync so list reads never aggregate the backlink table
    backlink_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    referring_domain_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    follow_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    nofollow_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    sponsored_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    ugc_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    unknown_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    observation_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # provider observation rows kept (one per link per seen_date)
    # quality of the LAST COMPLETED sync, separate from sync_status: complete | complete_with_warnings (NULL = never completed)
    sync_quality: Mapped[str | None] = mapped_column(String(24))
    sync_warnings: Mapped[list] = mapped_column(JSONB, default=list, server_default=text("'[]'::jsonb"))


class BusinessCompetitor(Base, Timestamps):
    __tablename__ = "business_competitors"
    __table_args__ = (UniqueConstraint("business_id", "competitor_domain_id"),
                      Index("ix_business_competitors_domain", "competitor_domain_id"))

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    competitor_domain_id: Mapped[int] = mapped_column(ForeignKey("competitor_domains.id", ondelete="CASCADE"))


class CompetitorBacklink(Base):
    __tablename__ = "competitor_backlinks"
    __table_args__ = (
        UniqueConstraint("competitor_domain_id", "fingerprint", "anchor_key", name="uq_cbl_identity"),  # a link instance = pages + type + anchor
        # default listing, served in order with keyset pagination
        Index("ix_cbl_recent", "competitor_domain_id", text("last_seen DESC NULLS LAST"), text("id DESC")),
        Index("ix_cbl_ingested", "competitor_domain_id", text("first_ingested_at DESC"), text("id DESC")),
        # referring-domain grouping and the gap join
        Index("ix_cbl_srcdomain", "competitor_domain_id", "source_domain"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    competitor_domain_id: Mapped[int] = mapped_column(ForeignKey("competitor_domains.id", ondelete="CASCADE"))
    fingerprint: Mapped[str] = mapped_column(String(64))  # sha256(source, destination, link type): same rule as backlink_records
    anchor_key: Mapped[str] = mapped_column(String(16), default="", server_default="")  # hash of the normalized anchor: distinct anchors = distinct links
    provider_backlink_id: Mapped[str | None] = mapped_column(String(100))  # APIBacklinks supplies none: NULL
    source_url: Mapped[str] = mapped_column(Text)
    destination_url: Mapped[str] = mapped_column(Text)
    source_domain: Mapped[str] = mapped_column(String(255))
    destination_domain: Mapped[str] = mapped_column(String(255))
    anchor_text: Mapped[str | None] = mapped_column(Text)
    rel_attributes: Mapped[str | None] = mapped_column(Text)
    link_type: Mapped[str] = mapped_column(String(32), default="href", server_default="href")
    is_nofollow: Mapped[bool | None] = mapped_column(Boolean)  # NULL = provider did not say
    is_sponsored: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    is_ugc: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    link_class: Mapped[str] = mapped_column(String(10))  # follow | nofollow | sponsored | ugc | unknown
    placement: Mapped[str | None] = mapped_column(String(16))  # providers do not supply it: NULL
    context: Mapped[str | None] = mapped_column(Text)  # providers do not supply it: NULL
    domain_rating: Mapped[float | None] = mapped_column(Float)
    metrics: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))
    raw: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))  # provider row, verbatim
    # four different clocks, never merged:
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # article date (provider rarely has it)
    first_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # earliest provider observation date returned (APIBacklinks seen_date history)
    last_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # latest provider observation date (seen_date)
    first_ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))  # we first stored it
    last_observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))  # the latest sync that returned it


class CompetitorSyncHistory(Base):
    __tablename__ = "competitor_sync_history"
    __table_args__ = (
        Index("ix_competitor_sync_domain", "competitor_domain_id", "started_at"),
        Index("uq_competitor_sync_running", "competitor_domain_id", unique=True, postgresql_where=text("status = 'running'")),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    competitor_domain_id: Mapped[int] = mapped_column(ForeignKey("competitor_domains.id", ondelete="CASCADE"))
    provider: Mapped[str] = mapped_column(String(32))
    sync_type: Mapped[str] = mapped_column(String(16))  # initial | refresh
    status: Mapped[str] = mapped_column(String(16))  # running | success | failed
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    pages_fetched: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    records_received: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    records_inserted: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    records_updated: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    records_skipped: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    error_message: Mapped[str | None] = mapped_column(Text)
    # exclusive per-row accounting: rejected_<reason>, duplicate_in_page, observation_new, observation_existing, undated (+ cross_page_repeats, a diagnostic)
    outcomes: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))
    sync_metadata: Mapped[dict] = mapped_column("metadata", JSONB, default=dict, server_default=text("'{}'::jsonb"))


class CompetitorReferringDomain(Base):
    """Maintained summary: one row per (competitor, referring domain). Updated inside the same transaction as each ingested page
    for exactly the domains that page touched, so it always agrees with competitor_backlinks. The referring-domains endpoint and
    the backlink gap read this instead of aggregating every link on each request."""

    __tablename__ = "competitor_referring_domains"
    __table_args__ = (Index("ix_crd_rank", "competitor_domain_id", text("backlinks_count DESC"), "source_domain"),
                      # the one-competitor gap orders by byte-order domain; the index must carry the same collation to serve ORDER BY ... LIMIT
                      Index("ix_crd_rank_c", "competitor_domain_id", text("backlinks_count DESC"), text('source_domain COLLATE "C"')))

    competitor_domain_id: Mapped[int] = mapped_column(ForeignKey("competitor_domains.id", ondelete="CASCADE"), primary_key=True)
    source_domain: Mapped[str] = mapped_column(String(255), primary_key=True)
    backlinks_count: Mapped[int] = mapped_column(Integer)
    follow_count: Mapped[int] = mapped_column(Integer)
    nofollow_count: Mapped[int] = mapped_column(Integer)
    sponsored_count: Mapped[int] = mapped_column(Integer)
    ugc_count: Mapped[int] = mapped_column(Integer)
    unknown_count: Mapped[int] = mapped_column(Integer)
    linked_pages_count: Mapped[int] = mapped_column(Integer)
    source_pages_count: Mapped[int] = mapped_column(Integer)
    link_types_count: Mapped[int] = mapped_column(Integer)
    first_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    first_ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    latest_published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    domain_rating: Mapped[float | None] = mapped_column(Float)


class CompetitorBacklinkObservation(Base):
    """One provider row = one observation of a link on one date. Kept per (link, date) with the provider row verbatim, so the history that
    the link row's `raw` (latest observation only) cannot hold is never lost."""

    __tablename__ = "competitor_backlink_observations"
    __table_args__ = (UniqueConstraint("backlink_id", "observed_on"), Index("ix_cbo_competitor", "competitor_domain_id"))

    id: Mapped[int] = mapped_column(primary_key=True)
    backlink_id: Mapped[int] = mapped_column(ForeignKey("competitor_backlinks.id", ondelete="CASCADE"))
    competitor_domain_id: Mapped[int] = mapped_column(ForeignKey("competitor_domains.id", ondelete="CASCADE"))
    observed_on: Mapped[datetime] = mapped_column(Date)  # provider seen_date (day resolution)
    is_nofollow: Mapped[bool | None] = mapped_column(Boolean)
    rel: Mapped[str | None] = mapped_column(Text)
    anchor_text: Mapped[str | None] = mapped_column(Text)
    domain_rating: Mapped[float | None] = mapped_column(Float)
    first_sync_id: Mapped[int | None] = mapped_column(Integer)  # the sync run that first stored it
    raw: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class BusinessGapSnapshot(Base):
    """State of a business's combined-gap snapshot. `revision` is the active complete revision (0 = none yet); fresh iff
    built_source_revision >= source_revision. Built by the worker under a lease, never by a GET."""

    __tablename__ = "business_gap_snapshots"

    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"), primary_key=True)
    revision: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    signature: Mapped[str | None] = mapped_column(String(64))  # legacy (0016), unused
    total_rows: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    computed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_revision: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    built_source_revision: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    marked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    rebuild_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_owner: Mapped[str | None] = mapped_column(Text)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    fail_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_error: Mapped[str | None] = mapped_column(Text)
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_build_seconds: Mapped[float | None] = mapped_column(Float)


class BusinessGapRow(Base):
    """One ranked row per referring domain of a snapshot revision. Derived data: rebuilt from competitor_referring_domains, never edited."""

    __tablename__ = "business_gap_rows"

    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"), primary_key=True)
    revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    rank: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_domain: Mapped[str] = mapped_column(String(255))
    competitors_count: Mapped[int] = mapped_column(Integer)
    competitor_ids: Mapped[list[int]] = mapped_column(ARRAY(Integer))
    backlinks_count: Mapped[int] = mapped_column(Integer)
    follow_count: Mapped[int] = mapped_column(Integer)
    nofollow_count: Mapped[int] = mapped_column(Integer)
    sponsored_count: Mapped[int] = mapped_column(Integer)
    ugc_count: Mapped[int] = mapped_column(Integer)
    unknown_count: Mapped[int] = mapped_column(Integer)
    first_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    first_ingested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    latest_published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    domain_rating: Mapped[float | None] = mapped_column(Float)

from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Timestamps


class BacklinkRecord(Base, Timestamps):
    __tablename__ = "backlink_records"
    __table_args__ = (
        # Matches the list query exactly (WHERE business_id ORDER BY last_seen DESC, id DESC): no sort step.
        Index("ix_backlink_business_recent", "business_id", text("last_seen DESC"), text("id DESC")),
        # crawler verification: "which stored links live on this source page?"
        Index("ix_backlink_business_srcurl", "business_id", "normalized_source_url"),
        # backlink-gap anti-join: "does this business already have a link from this source domain?"
        Index("ix_backlink_business_srcdomain", "business_id", "source_domain"),
        # /status "backlinks_by_status": index-only GROUP BY instead of scanning every row of the business (migration 0021)
        Index("ix_backlink_business_status", "business_id", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    source_url: Mapped[str] = mapped_column(Text)
    destination_url: Mapped[str] = mapped_column(Text)
    source_domain: Mapped[str] = mapped_column(String(255))
    destination_domain: Mapped[str] = mapped_column(String(255))
    anchor_text: Mapped[str | None] = mapped_column(Text)
    rel_attributes: Mapped[str | None] = mapped_column(Text)
    link_type: Mapped[str] = mapped_column(String(32), default="href", server_default="href")
    is_nofollow: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    is_sponsored: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    is_ugc: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    # first_seen = earliest evidence-backed date the link existed on the source page (NULL = unknown). NEVER a crawl/seed/ingest time.
    # Detection time (when we stored it) is created_at; last_seen = last successful verification.
    first_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    first_seen_source: Mapped[str | None] = mapped_column(String(32))  # wayback_earliest_snapshot | wayback_interval | provider
    first_seen_after: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # wayback_interval: last snapshot WITHOUT the link (exclusive lower bound)
    history_next_check_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # NULL = never checked; also the claim lease
    last_seen: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # DB-level identity of one link occurrence (globally unique; a destination belongs to exactly one business,
    # so this also guarantees UNIQUE(business_id, fingerprint)). sha256(source, destination, tag), or that plus
    # occurrence_key when one page links to the same destination in several distinct ways.
    fingerprint: Mapped[str] = mapped_column(String(64), unique=True)
    source_target_fingerprint: Mapped[str | None] = mapped_column(String(64))  # page-pair level identity
    occurrence_key: Mapped[str] = mapped_column(String(32), default="", server_default="")
    normalized_source_url: Mapped[str | None] = mapped_column(Text)
    normalized_target_url: Mapped[str | None] = mapped_column(Text)
    normalized_anchor_text: Mapped[str | None] = mapped_column(Text)

    # --- link anatomy (filled by the crawler; NULL = never verified by a crawl) ---
    link_kind: Mapped[str | None] = mapped_column(String(16))  # TEXT | IMAGE | FORM | FRAME | OTHER
    placement: Mapped[str | None] = mapped_column(String(16))  # CONTENT|HEADER|FOOTER|NAVIGATION|SIDEBAR|OTHER|UNKNOWN
    is_dofollow: Mapped[bool | None] = mapped_column(Boolean)
    image_url: Mapped[str | None] = mapped_column(Text)
    image_alt: Mapped[str | None] = mapped_column(Text)
    image_title: Mapped[str | None] = mapped_column(Text)
    surrounding_context: Mapped[str | None] = mapped_column(Text)
    is_sitewide: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    sitewide_occurrences: Mapped[int | None] = mapped_column(Integer)
    sitewide_detection_method: Mapped[str | None] = mapped_column(String(32))

    # --- source page facts ---
    source_title: Mapped[str | None] = mapped_column(Text)
    source_language: Mapped[str | None] = mapped_column(String(16))
    source_http_status: Mapped[int | None] = mapped_column(Integer)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # article date, NOT discovery date
    published_date_source: Mapped[str | None] = mapped_column(String(32))
    published_date_confidence: Mapped[float | None] = mapped_column(Float)
    published_date_raw: Mapped[str | None] = mapped_column(Text)

    # --- lifecycle: new | active | lost | unknown ---
    status: Mapped[str] = mapped_column(String(10), default="new", server_default="new")
    redirect_chain: Mapped[list | None] = mapped_column(JSONB)  # set when the link reaches us through a redirect
    first_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # first confirmed present
    last_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # last time EVIDENCE was obtained (link seen / clean miss); failed or unverifiable checks do not move it
    # --- removal confirmation (migration 0027): 'lost' needs crawlee_confirm_misses clean misses, spaced apart ---
    miss_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # consecutive clean misses; reset when the link is seen again
    first_missed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # first miss of the current streak (NULL = no streak)
    last_missed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_verification_result: Mapped[str | None] = mapped_column(String(16))  # present | absent_pending | absent | unknown
    last_verification_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # when that result was set (migration 0028); an 'unknown' result is NOT fresh evidence
    last_verification_state: Mapped[str | None] = mapped_column(String(28))  # the page_state behind it (HTTP_403, JS_RENDER_REQUIRED, ...)

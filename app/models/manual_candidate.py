from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, String, Text, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class ManualBacklinkCandidate(Base):
    """A user-submitted source URL that cannot become a backlink_records row yet (no business or no target URL known).
    Never counted as a backlink; nothing is invented to fill the gaps. business_id is set when only the target URL is missing."""

    __tablename__ = "manual_backlink_candidates"
    __table_args__ = (Index("ix_manual_candidate_business", "business_id", postgresql_where=text("business_id IS NOT NULL")),
                      # reconciliation scans only unresolved-eligible rows, least recently checked first (fair, no starvation)
                      Index("ix_manual_candidate_recheck", text("last_checked_at NULLS FIRST"), "id",
                            postgresql_where=text("business_id IS NULL OR target_url IS NULL")))

    id: Mapped[int] = mapped_column(primary_key=True)
    # sha256(url_key(source) + url_key(target) or ''): the candidate's identity; the unique index makes concurrent resubmits safe
    candidate_key: Mapped[str] = mapped_column(String(64), unique=True)
    business_id: Mapped[int | None] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    source_url: Mapped[str] = mapped_column(Text)
    normalized_source_url: Mapped[str] = mapped_column(Text)
    source_domain: Mapped[str] = mapped_column(String(255))
    target_url: Mapped[str | None] = mapped_column(Text)
    normalized_target_url: Mapped[str | None] = mapped_column(Text)
    requested_domain: Mapped[str | None] = mapped_column(String(255))
    anchor_text: Mapped[str | None] = mapped_column(Text)
    link_type: Mapped[str | None] = mapped_column(String(16))  # dofollow | nofollow | sponsored | ugc, as submitted
    placement: Mapped[str | None] = mapped_column(String(16))
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reason: Mapped[str] = mapped_column(String(32))  # no_business_context | business_not_onboarded | ambiguous_business | target_url_missing
    provider: Mapped[str] = mapped_column(String(32), default="manual", server_default="manual")
    last_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # last reconciliation attempt that did not promote it
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))

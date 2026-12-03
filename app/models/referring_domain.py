from datetime import datetime

from sqlalchemy import DateTime, Float, ForeignKey, Index, Integer, String, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Timestamps


class ReferringDomain(Base, Timestamps):
    __tablename__ = "referring_domains"
    __table_args__ = (
        UniqueConstraint("business_id", "referring_domain"),
        Index("ix_refdomain_rank", "business_id", text("backlinks_count DESC NULLS LAST"), "id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    referring_domain: Mapped[str] = mapped_column(String(255))
    domain_rating: Mapped[float | None] = mapped_column(Float)  # APIBacklinks DR (0-100)
    openpage_score: Mapped[float | None] = mapped_column(Float)  # OpenPageScore (0-100), a different scale
    # NULL = unknown. Counts come from locally stored links; provider totals only fill domains with no local links.
    backlinks_count: Mapped[int | None] = mapped_column(Integer)
    dofollow_count: Mapped[int | None] = mapped_column(Integer)
    first_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

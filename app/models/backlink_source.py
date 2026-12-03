from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class BacklinkSource(Base):
    """Which provider supplied which link (one row per link+provider)."""

    __tablename__ = "backlink_sources"
    __table_args__ = (UniqueConstraint("backlink_id", "provider"), Index("ix_backlink_sources_provider", "provider"))

    id: Mapped[int] = mapped_column(primary_key=True)
    backlink_id: Mapped[int] = mapped_column(ForeignKey("backlink_records.id", ondelete="CASCADE"))
    provider: Mapped[str] = mapped_column(String(32))
    first_seen: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_seen: Mapped[datetime] = mapped_column(DateTime(timezone=True))

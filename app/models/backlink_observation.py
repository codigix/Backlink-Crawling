from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class BacklinkObservation(Base):
    """A link seen in a specific sync (the sync row carries provider and time context)."""

    __tablename__ = "backlink_observations"
    __table_args__ = (UniqueConstraint("backlink_id", "sync_id"), Index("ix_observation_sync", "sync_id"))

    id: Mapped[int] = mapped_column(primary_key=True)
    backlink_id: Mapped[int] = mapped_column(ForeignKey("backlink_records.id", ondelete="CASCADE"))
    sync_id: Mapped[int] = mapped_column(ForeignKey("sync_history.id", ondelete="CASCADE"))
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    is_nofollow: Mapped[bool] = mapped_column(Boolean)
    anchor_text: Mapped[str | None] = mapped_column(Text)
    rel_attributes: Mapped[str | None] = mapped_column(Text)

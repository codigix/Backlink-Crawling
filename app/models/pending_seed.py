from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class PendingSeedVerification(Base):
    """A redirect-dependent seed (share.google/<id>, maps.app.goo.gl/<id>) whose destination could not be verified yet (timeout,
    robots, loop, blocked host ...). It is NOT in crawl_queue: it is re-checked with bounded backoff and only admitted once the
    destination is confirmed ordinary. The original URL and the last reason are kept. One row per (business, url)."""

    __tablename__ = "pending_seed_verifications"
    __table_args__ = (UniqueConstraint("business_id", "url_key", name="uq_pending_seed"),
                      Index("ix_pending_seed_due", "next_attempt_at", postgresql_where=text("status = 'pending'")))

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    url: Mapped[str] = mapped_column(Text)
    url_key: Mapped[str] = mapped_column(String(64))  # sha256(url_key(url))
    domain_only: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    reason: Mapped[str] = mapped_column(String(64))  # last unverified reason, e.g. unresolved:ReadTimeout
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    status: Mapped[str] = mapped_column(String(12), default="pending", server_default="pending")  # pending|admitted|excluded|abandoned
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))

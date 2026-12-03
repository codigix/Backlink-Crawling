from datetime import datetime

from sqlalchemy import DateTime, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Timestamps


class Business(Base, Timestamps):
    __tablename__ = "businesses"

    id: Mapped[int] = mapped_column(primary_key=True)
    domain: Mapped[str] = mapped_column(String(255))  # host as submitted, without www.
    original_url: Mapped[str] = mapped_column(String(2048))
    normalized_domain: Mapped[str] = mapped_column(String(255), unique=True)  # registered domain
    business_name: Mapped[str | None] = mapped_column(String(255))
    # new | syncing | active | partial | sync_failed
    status: Mapped[str] = mapped_column(String(20), default="new", server_default="new")
    # Precomputed after each sync so paginated reads never COUNT(*) large tables.
    backlink_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    referring_domain_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    sync_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_successful_sync_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_refresh_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

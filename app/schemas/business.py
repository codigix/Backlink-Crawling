from datetime import datetime

from pydantic import BaseModel, ConfigDict


class BusinessOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    domain: str
    original_url: str
    normalized_domain: str
    business_name: str | None
    status: str
    created_at: datetime
    last_successful_sync_at: datetime | None
    next_refresh_at: datetime | None


class Pagination(BaseModel):
    page: int
    page_size: int
    total: int
    total_pages: int

    @classmethod
    def of(cls, page: int, page_size: int, total: int) -> "Pagination":
        return cls(page=page, page_size=page_size, total=total, total_pages=-(-total // page_size))

from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.schemas.business import Pagination


class ReferringDomainOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    referring_domain: str
    domain_rating: float | None
    openpage_score: float | None
    backlinks_count: int | None
    dofollow_count: int | None
    first_seen: datetime | None
    last_seen: datetime | None


class ReferringDomainPage(BaseModel):
    target_domain: str
    pagination: Pagination
    items: list[ReferringDomainOut]

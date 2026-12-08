from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.business import Pagination


class BacklinkOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    source_url: str
    destination_url: str
    source_domain: str
    destination_domain: str
    anchor_text: str | None
    rel_attributes: str | None
    link_type: str
    is_nofollow: bool
    is_sponsored: bool
    is_ugc: bool
    first_seen: datetime | None  # earliest evidence-backed date the link existed; NULL = unknown
    first_seen_source: str | None = None  # wayback_earliest_snapshot | wayback_interval | provider
    first_seen_after: datetime | None = None  # wayback_interval: link was absent at this earlier snapshot
    detected_at: datetime | None = Field(None, validation_alias="created_at")  # when our crawler first stored it
    last_seen: datetime
    # added in phase 2 (all optional: existing clients keep working). NULL = not verified by a crawl yet.
    status: str = "new"
    is_dofollow: bool | None = None
    link_kind: str | None = None
    placement: str | None = None
    image_url: str | None = None
    is_sitewide: bool = False
    published_at: datetime | None = None
    last_verified_at: datetime | None = None


class BacklinkPage(BaseModel):
    target_domain: str
    pagination: Pagination  # total = every stored link (what items pages through)
    backlink_count: int = 0  # editorial: CONTENT/UNKNOWN placement, not sitewide
    total_link_count: int = 0
    sitewide_count: int = 0  # sitewide + header/footer/navigation/sidebar template links
    unclassified_count: int = 0  # placement not known yet
    items: list[BacklinkOut]

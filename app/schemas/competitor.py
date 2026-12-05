from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

from app.schemas.business import Pagination


class CompetitorsIn(BaseModel):
    competitor_domains: list[str] = Field(min_length=1, max_length=50)


class AddCompetitorsOut(BaseModel):
    business_domain: str
    added_competitors: list[str]  # relationship created now
    existing_competitors: list[str]  # already tracked by this business
    shared_datasets_reused: list[str]  # added, but another business had already registered them: no new ingestion
    jobs_created: int  # new competitor domains queued for their ONE initial ingestion
    status: str  # accepted | unchanged


class CompetitorOut(BaseModel):
    relationship_id: int
    domain: str
    added_at: datetime
    backlink_count: int
    referring_domains_count: int
    follow_count: int
    nofollow_count: int
    sponsored_count: int
    ugc_count: int
    unknown_count: int
    initial_ingestion_status: str  # pending | processing | completed | failed
    initial_sync_completed_at: datetime | None
    sync_status: str  # pending | processing | completed | failed
    last_synced_at: datetime | None
    next_refresh_at: datetime | None
    next_attempt_at: datetime | None
    retry_count: int
    last_error: str | None
    provider_total: int | None
    provider_truncated: bool
    observations_count: int = Field(0, description="Provider observation rows kept (one per link per seen_date). backlink_count counts distinct links; the same link observed on many dates is ONE backlink with many observations.")
    sync_quality: str | None = Field(None, description="Quality of the last completed sync, separate from sync_status: complete | complete_with_warnings | unverified (synced before per-row accounting) | null (never completed).")
    sync_warnings: list[str] = Field(default_factory=list, description="Why a completed sync is not 'complete' (rejected rows, rows not accounted for, page-boundary overlap).")


class CompetitorsPage(BaseModel):
    business_domain: str
    total_competitors: int
    competitors: list[CompetitorOut]


class RemoveCompetitorOut(BaseModel):
    business_domain: str
    competitor_domain: str
    removed: bool
    other_businesses_using_it: int
    shared_data_retained: bool = True
    refresh_suspended: bool  # True only when no business uses the competitor any more


class CompetitorState(BaseModel):
    domain: str
    sync_status: str
    initial_sync_completed: bool
    last_synced_at: datetime | None
    next_refresh_at: datetime | None
    backlink_count: int
    referring_domain_count: int
    observations_count: int = 0
    sync_quality: str | None = None
    last_error: str | None = None
    provider_truncated: bool = False


class CompetitorBacklinkOut(BaseModel):
    id: int
    provider_backlink_id: str | None
    source_url: str
    destination_url: str
    source_domain: str
    destination_domain: str
    anchor_text: str | None
    link_type: str
    placement: str | None
    context: str | None
    rel_attributes: str | None
    is_nofollow: bool | None
    is_sponsored: bool
    is_ugc: bool
    link_class: str
    published_at: datetime | None
    first_seen: datetime | None = Field(None, description="Earliest provider observation date returned for this link (APIBacklinks seen_date history).")
    last_seen: datetime | None = Field(None, description="Latest provider observation date (seen_date). Not a publication date.")
    first_ingested_at: datetime  # when we first stored the link
    last_observed_at: datetime  # latest sync that returned it
    domain_rating: float | None = Field(None, description="Rating of the REFERRING (donor) domain as reported by the provider. It is not the competitor's own Domain Rating, which this data source does not supply.")
    metrics: dict[str, Any]


class CompetitorBacklinksPage(BaseModel):
    competitor: CompetitorState
    pagination: Pagination
    items: list[CompetitorBacklinkOut]


class ReferringDomainAgg(BaseModel):
    referring_domain: str
    backlinks_count: int
    follow_count: int
    nofollow_count: int
    sponsored_count: int
    ugc_count: int
    unknown_count: int
    linked_pages_count: int  # distinct competitor pages linked to
    source_pages_count: int  # distinct pages that carry the links
    link_types_count: int
    first_seen: datetime | None
    last_seen: datetime | None
    first_ingested_at: datetime
    latest_published_at: datetime | None
    domain_rating: float | None = Field(None, description="Rating of the REFERRING (donor) domain as reported by the provider. It is not the competitor's own Domain Rating, which this data source does not supply.")


class ReferringDomainsPage(BaseModel):
    competitor: CompetitorState
    pagination: Pagination
    items: list[ReferringDomainAgg]


class GapSample(BaseModel):
    competitor_domain: str
    source_url: str
    destination_url: str
    anchor_text: str | None
    link_type: str
    link_class: str
    is_nofollow: bool | None
    is_sponsored: bool
    is_ugc: bool
    placement: str | None
    published_at: datetime | None
    first_seen: datetime | None
    last_seen: datetime | None


class GapItem(BaseModel):
    referring_domain: str
    source: str = "postgres"  # origin of the opportunity: stored competitor backlinks (PostgreSQL)
    competitors_count: int
    competitor_domains: list[str]
    backlinks_count: int
    follow_count: int
    nofollow_count: int
    sponsored_count: int
    ugc_count: int
    unknown_count: int
    first_seen: datetime | None
    last_seen: datetime | None
    first_ingested_at: datetime
    latest_published_at: datetime | None
    domain_rating: float | None = Field(None, description="Rating of the REFERRING (donor) domain as reported by the provider. It is not the competitor's own Domain Rating, which this data source does not supply.")
    samples: list[GapSample]  # at most `samples` links per domain; counts above cover all links


class OffsetPagination(BaseModel):
    limit: int
    offset: int
    total: int  # all opportunities, not just this slice
    returned: int
    has_more: bool
    next_cursor: str | None = None  # additive: pass as `cursor` for the next page (keyset, no OFFSET scan); null on the last page

    @classmethod
    def of(cls, limit: int, offset: int, total: int, returned: int) -> "OffsetPagination":
        return cls(limit=limit, offset=offset, total=total, returned=returned, has_more=offset + returned < total)


class GapSnapshotInfo(BaseModel):
    """Where the items come from. `ready`: the stored snapshot reflects every change we know of. `stale`: it is the last complete
    snapshot and a rebuild is pending (changes since it was built are not in it yet). `pending`: no snapshot has been built yet, so
    `items` is empty because nothing was calculated, NOT because there is no opportunity. `live`: one competitor, read directly."""
    status: str
    computed_at: datetime | None = None
    age_seconds: float | None = None
    rebuild_pending: bool = False
    rebuild_requested_at: datetime | None = None
    last_rebuild_error: str | None = None


class GapPage(BaseModel):
    business_domain: str
    competitor: str | None  # the single competitor compared, or null = all of the business's competitors combined
    data_complete: bool  # False while any competitor has not finished its initial ingestion
    notes: list[str]
    competitors: list[CompetitorState]
    pagination: OffsetPagination
    items: list[GapItem]
    snapshot: GapSnapshotInfo | None = None  # additive: older clients ignore it

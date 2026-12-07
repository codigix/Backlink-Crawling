from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ManualBacklinkIn(BaseModel):
    """Only backlink_url is mandatory. Content problems (bad URL, unknown link_type ...) mark that one item invalid, not the batch."""
    model_config = ConfigDict(extra="forbid")

    backlink_url: str = Field(description="URL of the page that contains the link. Not fetched.")
    domain: str | None = Field(None, description="Business domain to associate with, e.g. 'codigix.co'.")
    target_url: str | None = Field(None, description="Destination URL being linked to; also identifies the business if it is a target of one.")
    anchor_text: str | None = None
    link_type: str | None = Field(None, description="dofollow | nofollow | sponsored | ugc")
    placement: str | None = Field(None, description="contextual | content | header | footer | navigation | sidebar | other | unknown")
    publication_date: str | None = Field(None, description="ISO date or datetime of the source page.")


class ManualBacklinksRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    backlinks: list[ManualBacklinkIn] = Field(min_length=1, max_length=1000)


class ManualBacklinkResult(BaseModel):
    backlink_url: str
    status: Literal["inserted", "duplicate", "unresolved", "invalid"]
    verification_status: Literal["unverified", "verified"]  # verified = a crawl confirmed the link (never set by this route)
    business: str | None = None
    reason: str | None = None
    warnings: list[str] = []  # optional fields that were ignored because their value is unsupported


class ManualBacklinksSummary(BaseModel):
    submitted: int
    inserted: int
    duplicates: int
    unresolved: int
    invalid: int


class ReconciliationStats(BaseModel):
    """Earlier unresolved candidates re-checked by this submission (at most 2,000 per request, least recently checked first)."""
    rechecked: int = 0
    promoted: int = 0
    unresolved: int = 0
    cap_reached: bool = False
    more_remaining: bool = False
    skipped_busy: bool = False  # another request was reconciling; this one left it to that request


class ManualBacklinksResponse(BaseModel):
    success: bool = True
    message: str = "Manual backlink submission processed"
    summary: ManualBacklinksSummary
    results: list[ManualBacklinkResult]
    reconciliation: ReconciliationStats = ReconciliationStats()

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.utils.domain_normalizer import normalize_domain


class SeedUrlsRequest(BaseModel):
    """Public contract: exactly these two fields. Priority, depth and limits are internal settings."""
    model_config = ConfigDict(extra="forbid")

    target_domain: str = Field(description="Domain ('codigix.co') or URL ('https://www.codigix.co/'); only the host is used.")
    seed_urls: list[str] = Field(min_length=1, max_length=1000, description="Page URLs and/or bare domains of pages that may link to the target.")

    @field_validator("target_domain")
    @classmethod
    def _target(cls, v: str) -> str:
        return normalize_domain(v).registered_domain  # InvalidDomainError is a ValueError -> HTTP 422


class SeedUrlsResponse(BaseModel):
    target_domain: str
    seeds_received: int
    seeds_queued: int  # new crawl-queue rows
    seeds_already_queued: int  # known URL: kept, priority raised
    seeds_duplicate: int  # repeated inside this request
    seeds_rejected: list[dict]  # [{"seed": ..., "reason": ...}]
    seeds_pending_verification: list[dict] = []  # redirect-dependent seeds not verifiable yet: kept, NOT crawled, re-checked later [{"seed","reason"}]
    pipeline_status: str  # discovery workflow triggered (queued | already_running)
    message: str

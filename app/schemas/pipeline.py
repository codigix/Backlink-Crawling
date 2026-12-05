from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.schemas.business import Pagination


class StartResponse(BaseModel):
    status: str  # queued | already_running | held
    domain: str
    job_id: int | None
    verification_urls_queued: int
    message: str


class ControlResponse(BaseModel):
    domain: str
    pipeline_status: str
    message: str


class ProfileSummary(BaseModel):
    version: int
    source: str
    model: str | None
    confidence: float | None
    business_name: str | None
    primary_industry: str | None
    services: list[str]
    created_at: datetime
    last_confirmed_at: datetime | None


class PipelineStatus(BaseModel):
    domain: str
    # continuous-loop view (all numbers are real database counts)
    pipeline_status: str  # NOT_STARTED | PROFILING | RUNNING | PAUSED | EXHAUSTED | ERROR
    pipeline_reason: str | None
    current_batch: int | None
    current_query: str | None
    current_batch_status: str | None
    search_batches_completed: int
    search_queries_executed: int
    results_received: int
    unique_urls_discovered: int
    crawl_jobs_pending: int
    crawl_jobs_running: int
    crawl_jobs_completed: int
    crawl_jobs_failed: int
    unique_backlinks_discovered: int
    unique_backlinks_inserted: int
    next_batch_status: str
    consecutive_empty_batches: int
    next_attempt_at: datetime | None
    # continuous-discovery view: per-batch budget vs lifetime totals; `activity` tells a working pipeline from an idle poll loop
    activity: str  # CRAWLING_BATCH | SEARCHING | WAITING | PAUSED | ERROR | NOT_STARTED | READY_TO_SEARCH
    page_budget_per_batch: int | None = None
    pages_in_current_batch: int = 0
    pages_remaining_in_batch: int | None = None
    batch_budget_reached: bool = False
    lifetime_pages: int = 0
    lifetime_queries_executed: int = 0
    pending_queries: int = 0
    # overall view
    profile: ProfileSummary | None
    search_queries: dict[str, int]
    discovered_urls: int
    crawl_queue: dict[str, int]
    backlinks_total: int
    backlinks_by_status: dict[str, int]
    new_unique_records_inserted_by_crawler: int
    last_activity_at: datetime | None
    active_jobs: list[str]


class UrlOut(BaseModel):
    id: int
    url: str
    referring_domain: str
    provider: str
    depth: int
    priority: int
    status: str
    retry_count: int
    last_http_status: int | None
    last_error: str | None
    last_crawled_at: datetime | None
    next_crawl_at: datetime
    first_discovered_at: datetime
    batch_id: int | None = None
    title: str | None = None
    discovered_via: list[str] = []


class UrlPage(BaseModel):
    domain: str
    pagination: Pagination
    items: list[UrlOut]


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    stage: str
    status: str
    attempts: int
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    detail: dict
    error: str | None


class JobPage(BaseModel):
    domain: str
    pagination: Pagination
    items: list[JobOut]


class BatchOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    batch_number: int
    status: str
    query: str | None = None
    query_category: str | None = None
    results_received: int
    duplicate_urls: int
    unique_urls_discovered: int
    crawl_jobs_created: int
    crawl_jobs_completed: int
    crawl_jobs_failed: int
    backlinks_discovered: int
    unique_backlinks_inserted: int
    started_at: datetime | None
    completed_at: datetime | None
    error: str | None


class BatchPage(BaseModel):
    domain: str
    pagination: Pagination
    items: list[BatchOut]

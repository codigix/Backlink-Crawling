from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class BusinessProfile(Base):
    """Versioned LLM (or fallback) understanding of a business. Old versions are kept."""

    __tablename__ = "business_profiles"
    __table_args__ = (
        UniqueConstraint("business_id", "profile_hash"),
        UniqueConstraint("business_id", "version"),
        Index("uq_profile_current", "business_id", unique=True, postgresql_where=text("is_current")),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    version: Mapped[int] = mapped_column(Integer)
    profile_hash: Mapped[str] = mapped_column(String(64))
    profile: Mapped[dict] = mapped_column(JSONB)
    source: Mapped[str] = mapped_column(String(16))  # llm | fallback
    model: Mapped[str | None] = mapped_column(String(64))
    confidence: Mapped[float | None] = mapped_column(Float)
    pages_used: Mapped[list] = mapped_column(JSONB, default=list, server_default=text("'[]'::jsonb"))
    is_current: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    last_confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class BusinessSearchQuery(Base):
    __tablename__ = "business_search_queries"
    __table_args__ = (
        UniqueConstraint("business_id", "profile_hash", "normalized_query"),
        Index("ix_search_query_todo", "business_id", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    profile_hash: Mapped[str] = mapped_column(String(64))
    query: Mapped[str] = mapped_column(Text)
    normalized_query: Mapped[str] = mapped_column(String(400))
    category: Mapped[str] = mapped_column(String(32), default="other", server_default="other")
    status: Mapped[str] = mapped_column(String(12), default="pending", server_default="pending")  # pending|done|failed
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    results_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    new_urls_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    relevant_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # results classified relevant (not irrelevant/uncertain)
    error_code: Mapped[str | None] = mapped_column(String(32))
    executed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    query_fingerprint: Mapped[str | None] = mapped_column(String(64))  # sha256(normalized_query)
    profile_id: Mapped[int | None] = mapped_column(ForeignKey("business_profiles.id", ondelete="SET NULL"))
    batch_id: Mapped[int | None] = mapped_column(Integer)  # the discovery batch that executed it
    priority_rank: Mapped[int] = mapped_column(Integer, default=50, server_default="50")  # lower = run earlier
    is_rediscovery: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))


class DiscoveredPage(Base):
    """One row per (business, canonical URL), however many queries/providers surfaced it."""

    __tablename__ = "discovered_pages"
    __table_args__ = (
        UniqueConstraint("business_id", "canonical_url"),
        Index("ix_discovered_business_id", "business_id", "id"),  # listing in id order (offset or keyset)
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    url: Mapped[str] = mapped_column(Text)
    canonical_url: Mapped[str] = mapped_column(Text)
    url_fingerprint: Mapped[str] = mapped_column(String(64))
    referring_domain: Mapped[str] = mapped_column(String(255))
    title: Mapped[str | None] = mapped_column(Text)
    snippet: Mapped[str | None] = mapped_column(Text)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # as reported by the search provider
    first_provider: Mapped[str] = mapped_column(String(32))
    first_discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class DiscoveredPageSource(Base):
    """Attribution: which provider (and which query) surfaced a page. No attribution is ever discarded."""

    __tablename__ = "discovered_page_sources"
    __table_args__ = (UniqueConstraint("page_id", "provider", "source_ref"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    page_id: Mapped[int] = mapped_column(ForeignKey("discovered_pages.id", ondelete="CASCADE"))
    provider: Mapped[str] = mapped_column(String(32))
    source_ref: Mapped[str] = mapped_column(String(64))  # "q:<query id>" | "page:<parent page id>"
    query_id: Mapped[int | None] = mapped_column(ForeignKey("business_search_queries.id", ondelete="SET NULL"))
    batch_id: Mapped[int | None] = mapped_column(Integer)
    discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class CrawlQueue(Base):
    """Persistent crawl queue. Exactly one row per (business, canonical_url); re-crawls reschedule it."""

    __tablename__ = "crawl_queue"
    __table_args__ = (
        UniqueConstraint("business_id", "canonical_url"),
        # Lease query: per business, best priority first, only rows that can run.
        Index("ix_crawl_eligible", "business_id", text("priority DESC"), "next_crawl_at", "id",
              postgresql_where=text("status IN ('pending','retry_wait')")),
        # Lease recovery scans only rows that currently hold a lease.
        Index("ix_crawl_business_nonverify", "business_id", postgresql_where=text("provider <> 'verification'")),  # /status lifetime_pages (0021)
        Index("ix_crawl_leases", "lease_expires_at", postgresql_where=text("status IN ('leased','running')")),
        # Re-crawl scheduler: finished rows that are due again.
        Index("ix_crawl_recrawl_due", "next_crawl_at", postgresql_where=text("status = 'completed'")),
        Index("ix_crawl_business_status", "business_id", "status"),
        # batch completion check: "does this batch still have non-terminal jobs?" scans only live rows
        Index("ix_crawl_batch_open", "batch_id", postgresql_where=text("status IN ('pending','leased','running','retry_wait')")),
        Index("ix_crawl_batch", "batch_id"),
        Index("ix_crawl_business_recent", "business_id", text("id DESC")),  # GET .../urls pagination
        Index("ix_crawl_business_domain", "business_id", "referring_domain"),  # per-domain page budget
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    page_id: Mapped[int | None] = mapped_column(ForeignKey("discovered_pages.id", ondelete="SET NULL"))
    url: Mapped[str] = mapped_column(Text)
    canonical_url: Mapped[str] = mapped_column(Text)
    referring_domain: Mapped[str] = mapped_column(String(255))
    provider: Mapped[str] = mapped_column(String(32))  # keenable | crawlee | verification
    priority: Mapped[int] = mapped_column(Integer, default=50, server_default="50")
    depth: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    # pending | leased | running | completed | failed | retry_wait | blocked | skipped
    status: Mapped[str] = mapped_column(String(12), default="pending", server_default="pending")
    retry_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    render_js: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    batch_id: Mapped[int | None] = mapped_column(ForeignKey("discovery_batches.id", ondelete="SET NULL"))
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_gen: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")  # fencing token, +1 per lease
    next_crawl_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_crawled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_http_status: Mapped[int | None] = mapped_column(Integer)
    last_error: Mapped[str | None] = mapped_column(Text)
    dead_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # consecutive definitive 404/410 answers (migration 0027)
    reverify_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # scheduled re-checks of a failed/blocked page
    lost_recheck_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # long-term re-checks of a page holding 'lost' backlinks (0028)
    first_discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class CrawlAttempt(Base):
    """One row per fetch attempt (history, separate from the queue row)."""

    __tablename__ = "crawl_attempts"
    __table_args__ = (Index("ix_attempt_queue", "queue_id", "started_at"),
                      Index("ix_attempt_business", "business_id", "started_at"))

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    queue_id: Mapped[int] = mapped_column(ForeignKey("crawl_queue.id", ondelete="CASCADE"))
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    worker_id: Mapped[str | None] = mapped_column(String(64))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    outcome: Mapped[str] = mapped_column(String(16))  # ok | http_error | timeout | blocked | error
    http_status: Mapped[int | None] = mapped_column(Integer)
    error: Mapped[str | None] = mapped_column(Text)
    links_found: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    backlinks_found: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    new_urls_queued: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    backlinks_inserted: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # genuinely new records
    # per-page audit: why a link was or was not found (page_state values: see crawl_service.page_state)
    page_state: Mapped[str | None] = mapped_column(String(28))
    failure_category: Mapped[str | None] = mapped_column(String(24))
    renderer: Mapped[str | None] = mapped_column(String(12))  # HTTP | PLAYWRIGHT
    final_url: Mapped[str | None] = mapped_column(Text)
    content_type: Mapped[str | None] = mapped_column(String(100))
    content_length: Mapped[int | None] = mapped_column(Integer)
    fetch_ms: Mapped[int | None] = mapped_column(Integer)
    anchors_extracted: Mapped[int | None] = mapped_column(Integer)
    target_links_matched: Mapped[int | None] = mapped_column(Integer)
    source_platform: Mapped[str | None] = mapped_column(String(32))
    redirect_chain: Mapped[list | None] = mapped_column(JSONB)


class BacklinkVerification(Base):
    """Result of checking a stored backlink against its live source page."""

    __tablename__ = "backlink_verifications"
    __table_args__ = (Index("ix_verification_backlink", "backlink_id", "verified_at"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    backlink_id: Mapped[int] = mapped_column(ForeignKey("backlink_records.id", ondelete="CASCADE"))
    attempt_id: Mapped[int | None] = mapped_column(ForeignKey("crawl_attempts.id", ondelete="SET NULL"))
    verified_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    result: Mapped[str] = mapped_column(String(10))  # present | absent | unknown
    http_status: Mapped[int | None] = mapped_column(Integer)


class PipelineRun(Base):
    """Job queue + history for the profile and search stages."""

    __tablename__ = "pipeline_runs"
    __table_args__ = (
        # At most one live job per business+stage: "start" is idempotent.
        Index("uq_pipeline_active", "business_id", "stage", unique=True,
              postgresql_where=text("status IN ('queued','running')")),
        Index("ix_pipeline_claim", "run_after", postgresql_where=text("status IN ('queued','running')")),
        Index("ix_pipeline_business", "business_id", text("id DESC")),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    stage: Mapped[str] = mapped_column(String(12))  # profile | search
    status: Mapped[str] = mapped_column(String(10), default="queued", server_default="queued")  # queued|running|done|failed
    run_after: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    detail: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))
    error: Mapped[str | None] = mapped_column(Text)


class DiscoveryBatch(Base):
    """One search query -> its Keenable results -> ALL crawling work descended from them."""

    __tablename__ = "discovery_batches"
    __table_args__ = (
        UniqueConstraint("business_id", "batch_number"),
        # At most one open batch per business: the next search never starts while one is still being worked.
        Index("uq_batch_open", "business_id", unique=True,
              postgresql_where=text("status IN ('SEARCH_PENDING','SEARCHING','SEARCH_COMPLETED','CRAWLING')")),
        Index("ix_batch_business", "business_id", text("batch_number DESC")),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    profile_id: Mapped[int | None] = mapped_column(ForeignKey("business_profiles.id", ondelete="SET NULL"))
    query_id: Mapped[int | None] = mapped_column(ForeignKey("business_search_queries.id", ondelete="SET NULL"))
    batch_number: Mapped[int] = mapped_column(Integer)
    provider: Mapped[str] = mapped_column(String(32), default="keenable", server_default="keenable")
    # SEARCH_PENDING | SEARCHING | SEARCH_COMPLETED | CRAWLING | COMPLETED | PARTIAL_FAILURE | FAILED
    status: Mapped[str] = mapped_column(String(20), default="SEARCH_PENDING", server_default="SEARCH_PENDING")
    results_received: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    duplicate_urls: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    unique_urls_discovered: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    crawl_jobs_created: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    crawl_jobs_completed: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    crawl_jobs_failed: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    backlinks_discovered: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    unique_backlinks_inserted: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # while SEARCHING
    error: Mapped[str | None] = mapped_column(Text)
    rejected: Mapped[list | None] = mapped_column(JSONB)  # search results not admitted to the queue, each with its reason
    page_budget: Mapped[int | None] = mapped_column(Integer)  # per-batch page budget in force when the batch was created
    budget_reached_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # first time admission hit the budget


class BusinessTargetDomain(Base):
    """Extra domains the business owner declared as theirs. Links to them count as backlinks. Never guessed or LLM-suggested."""

    __tablename__ = "business_target_domains"
    __table_args__ = (UniqueConstraint("business_id", "domain"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    domain: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class DomainThrottle(Base):
    """Cross-worker politeness state per registered domain: next allowed request slot, robots crawl-delay, 429 backoff."""

    __tablename__ = "domain_throttle"

    domain: Mapped[str] = mapped_column(String(255), primary_key=True)
    next_allowed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    crawl_delay_s: Mapped[float | None] = mapped_column(Float)  # from robots.txt
    robots_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    blocked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # 429 / Retry-After
    rate_limit_hits: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class PipelineState(Base):
    """Per-business control state of the continuous loop (survives restarts; the worker keeps nothing in memory)."""

    __tablename__ = "pipeline_states"

    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"), primary_key=True)
    status: Mapped[str] = mapped_column(String(12), default="RUNNING", server_default="RUNNING")  # RUNNING|PAUSED|EXHAUSTED|ERROR
    reason: Mapped[str | None] = mapped_column(Text)
    consecutive_empty_batches: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    consecutive_errors: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # error backoff
    last_batch_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class RobotsPolicyCache(Base):
    """Shared (all workers) robots.txt outcome per origin. Failed fetches are stored as such, never as 'allow all'."""

    __tablename__ = "robots_policy_cache"

    origin: Mapped[str] = mapped_column(String(300), primary_key=True)
    user_agent: Mapped[str] = mapped_column(String(200))
    robots_content: Mapped[str | None] = mapped_column(Text)
    fetch_status: Mapped[str] = mapped_column(String(24))
    http_status: Mapped[int | None] = mapped_column(Integer)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    crawl_delay_s: Mapped[float | None] = mapped_column(Float)
    fetch_error: Mapped[str | None] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

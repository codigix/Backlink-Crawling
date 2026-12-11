import os
import re
from functools import lru_cache

from dotenv import dotenv_values
from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.utils.url_filter import effective_excluded_paths, parse_additional_paths


_UNSET = object()


class Settings(BaseSettings):
    # extra=ignore: the shared .env holds many unrelated variables.
    # No populate_by_name: the DB URL is read ONLY from BF_DATABASE_URL, never from a generic
    # DATABASE_URL (the shared .env's DATABASE_URL points at a production tunnel).
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = Field(
        "postgresql+asyncpg://postgres:postgres@localhost:5432/backlink_finder",
        validation_alias="BF_DATABASE_URL",
    )
    db_pool_size: int = 10  # legacy shared default (alembic / tools); the API and the worker use their own pool settings below
    db_max_overflow: int = 10
    # --- Connection budget. PostgreSQL max_connections is shared by EVERY process, so each process type gets its own bounded pool:
    #   total = api_processes * (api_pool + api_overflow) + worker_processes * (worker_pool + worker_overflow) + admin
    # Defaults: 2 API procs * 12 + 6 workers * 5 + 10 admin = 64 of 100. Hard caps per role: scripts/db_roles.sql.
    api_database_url: str | None = Field(None, validation_alias="API_DATABASE_URL")  # role bf_api; REQUIRED by the API engine (no fallback)
    worker_database_url: str | None = Field(None, validation_alias="WORKER_DATABASE_URL")  # role bf_worker; REQUIRED by the worker engine (no fallback)
    bf_strict_roles: bool = Field(False, validation_alias="BF_STRICT_ROLES")  # True: role URLs required even for local *test* databases
    api_db_pool_size: int = Field(8, validation_alias="API_DB_POOL_SIZE")
    api_db_max_overflow: int = Field(4, validation_alias="API_DB_MAX_OVERFLOW")
    api_db_pool_timeout: float = Field(10.0, validation_alias="API_DB_POOL_TIMEOUT")  # seconds a request waits for a connection before failing
    worker_db_pool_size: int = Field(5, validation_alias="WORKER_DB_POOL_SIZE")
    worker_db_max_overflow: int = Field(0, validation_alias="WORKER_DB_MAX_OVERFLOW")
    # --- DB-pressure-aware dispatch (app/services/db_pressure.py) ---
    db_pressure_enabled: bool = Field(True, validation_alias="DB_PRESSURE_ENABLED")
    db_pressure_high_util: float = Field(0.70, validation_alias="DB_PRESSURE_HIGH_UTIL")  # connections / usable max_connections
    db_pressure_critical_util: float = Field(0.85, validation_alias="DB_PRESSURE_CRITICAL_UTIL")
    db_pressure_lock_waiters: int = Field(5, validation_alias="DB_PRESSURE_LOCK_WAITERS")  # HIGH at this many lock waits, CRITICAL at twice
    db_pressure_cache_seconds: float = Field(3.0, validation_alias="DB_PRESSURE_CACHE_SECONDS")
    worker_db_pool_timeout: float = Field(60.0, validation_alias="WORKER_DB_POOL_TIMEOUT")
    api_statement_timeout_ms: int = Field(15000, validation_alias="API_STATEMENT_TIMEOUT_MS")  # HTTP engine only; workers/ingestion are not limited

    refresh_interval_days: int = Field(18, validation_alias="BACKLINK_REFRESH_INTERVAL_DAYS")
    partial_retry_hours: int = 6  # next attempt after a partial sync
    failure_retry_minutes: int = 30  # cooldown after a fully failed sync
    sync_lock_timeout_minutes: int = 15  # a 'syncing' business older than this is reclaimable

    apibacklinks_api_key: SecretStr | None = Field(None, validation_alias="API_BACKLINKS_KEY")
    apibacklinks_base_url: str = "https://apibacklinks.com"
    openpagescore_base_url: str = "https://openpagescore.com"
    openpagescore_refresh_days: int = Field(90, validation_alias="OPENPAGESCORE_REFRESH_DAYS")
    keenable_api_key: SecretStr | None = Field(None, validation_alias="KEENABLE_API_KEY")
    keenable_base_url: str = "https://api.keenable.ai"

    # --- LLM (business understanding). Provider abstraction lives in app/integrations/llm.py ---
    llm_provider: str = Field("anthropic", validation_alias="LLM_PROVIDER")
    anthropic_api_key: SecretStr | None = Field(None, validation_alias="ANTHROPIC_API_KEY")
    claude_model: str = Field("claude-haiku-5-5", validation_alias="CLAUDE_MODEL")
    llm_timeout_seconds: float = Field(60.0, validation_alias="LLM_TIMEOUT_SECONDS")
    llm_max_tokens: int = 8000

    # --- discovery (profile -> queries -> Keenable) ---
    discovery_max_search_queries: int = Field(10, validation_alias="DISCOVERY_MAX_SEARCH_QUERIES")  # first LLM batch
    discovery_max_pages_to_extract: int = Field(8, validation_alias="DISCOVERY_MAX_PAGES_TO_EXTRACT")
    discovery_search_refresh_days: int = Field(30, validation_alias="DISCOVERY_SEARCH_REFRESH_DAYS")
    discovery_results_per_query: int = Field(50, validation_alias="DISCOVERY_RESULTS_PER_QUERY")  # results per batch
    discovery_max_queries_per_profile: int = Field(30, validation_alias="DISCOVERY_MAX_QUERIES_PER_PROFILE")  # hard cap per business/profile
    discovery_more_queries_per_call: int = Field(10, validation_alias="DISCOVERY_MORE_QUERIES_PER_CALL")  # follow-up batch size
    discovery_min_batch_yield: int = Field(3, validation_alias="DISCOVERY_MIN_BATCH_YIELD")  # new candidates a finished batch must yield to justify the next one
    discovery_llm_classify_max: int = Field(20, validation_alias="DISCOVERY_LLM_CLASSIFY_MAX")  # ambiguous results sent to the LLM per search (0 = never)
    # Observed with scripts/keenable_probe.py (2026-12-04): site:/-site: are honoured, "quoted phrases" are NOT enforced (semantic search).
    keenable_site_operator: bool = Field(True, validation_alias="KEENABLE_SITE_OPERATOR")
    keenable_quotes_enforced: bool = Field(False, validation_alias="KEENABLE_QUOTES_ENFORCED")
    discovery_max_empty_batches: int = Field(3, validation_alias="DISCOVERY_MAX_EMPTY_BATCHES")
    keenable_daily_request_limit: int = Field(200, validation_alias="KEENABLE_DAILY_REQUEST_LIMIT")
    search_backoff_base_minutes: int = Field(5, validation_alias="SEARCH_BACKOFF_BASE_MINUTES")
    search_backoff_max_minutes: int = Field(360, validation_alias="SEARCH_BACKOFF_MAX_MINUTES")
    search_lease_seconds: int = 300
    coordinator_businesses_per_tick: int = 20
    discovery_max_content_chars: int = 24000  # total website text sent to the LLM
    discovery_fetch_timeout_seconds: float = 15.0
    discovery_max_page_bytes: int = 2_000_000
    # Extra words appended to the rule-based fallback keyword list (used when the LLM fails). Comma separated.
    discovery_custom_keywords: str = Field("", validation_alias="DISCOVERY_CUSTOM_KEYWORDS")

    # --- Crawlee forward crawler ---
    crawlee_max_crawl_depth: int = Field(3, validation_alias="CRAWLEE_MAX_CRAWL_DEPTH")
    crawlee_max_pages_per_business: int = Field(500, validation_alias="CRAWLEE_MAX_PAGES_PER_BUSINESS")
    # Page budget of ONE discovery batch (search -> everything crawled from it). Not a lifetime cap: when it is reached the batch
    # drains, completes, and the next Keenable search starts. Unset = fall back to the legacy CRAWLEE_MAX_PAGES_PER_BUSINESS.
    crawlee_max_pages_per_batch: int | None = Field(None, validation_alias="CRAWLEE_MAX_PAGES_PER_BATCH")
    # A discovery batch completes (and the next Keenable search may start) once its jobs up to this depth are finished; deeper
    # descendants (measured yield ~0) keep crawling in the background under the same batch_id. 0 or more; set >= CRAWLEE_MAX_CRAWL_DEPTH to wait for all.
    discovery_batch_required_depth: int = Field(2, validation_alias="DISCOVERY_BATCH_REQUIRED_DEPTH")
    crawlee_max_queued_per_business: int = Field(3000, validation_alias="CRAWLEE_MAX_QUEUED_PER_BUSINESS")  # backpressure: open jobs
    discovery_query_cooldown_hours: float = Field(168.0, validation_alias="DISCOVERY_QUERY_COOLDOWN_HOURS")  # re-run a used query after
    crawlee_max_pages_per_domain: int = Field(50, validation_alias="CRAWLEE_MAX_PAGES_PER_DOMAIN")
    crawlee_max_requests_per_minute: float = Field(120.0, validation_alias="CRAWLEE_MAX_REQUESTS_PER_MINUTE")
    crawlee_max_concurrency: int = Field(10, validation_alias="CRAWLEE_MAX_CONCURRENCY")
    crawlee_max_retries: int = Field(3, validation_alias="CRAWLEE_MAX_RETRIES")
    crawlee_request_timeout: int = Field(30, validation_alias="CRAWLEE_REQUEST_TIMEOUT")
    crawlee_respect_robots_txt: bool = Field(True, validation_alias="CRAWLEE_RESPECT_ROBOTS_TXT")
    crawlee_max_links_per_page: int = Field(30, validation_alias="CRAWLEE_MAX_LINKS_PER_PAGE")
    crawlee_batch_size: int = Field(40, validation_alias="CRAWLEE_BATCH_SIZE")
    crawlee_per_domain_batch: int = Field(2, validation_alias="CRAWLEE_PER_DOMAIN_BATCH")  # per-host politeness
    crawlee_max_leased_per_business: int = Field(20, validation_alias="CRAWLEE_MAX_LEASED_PER_BUSINESS")
    crawlee_lease_seconds: int = Field(300, validation_alias="CRAWLEE_LEASE_SECONDS")
    crawlee_recrawl_days: int = Field(30, validation_alias="CRAWLEE_RECRAWL_DAYS")
    crawlee_retry_backoff_seconds: int = Field(120, validation_alias="CRAWLEE_RETRY_BACKOFF_SECONDS")
    crawlee_verify_seed_limit: int = Field(500, validation_alias="CRAWLEE_VERIFY_SEED_LIMIT")
    seed_priority: int = Field(100, validation_alias="SEED_PRIORITY")  # user-submitted seed pages outrank verification (90) and search results
    crawlee_sitewide_threshold: int = Field(3, validation_alias="CRAWLEE_SITEWIDE_THRESHOLD")
    crawlee_playwright_enabled: bool = Field(False, validation_alias="CRAWLEE_PLAYWRIGHT_ENABLED")
    crawlee_playwright_max_per_business: int = Field(50, validation_alias="CRAWLEE_PLAYWRIGHT_MAX_PER_BUSINESS")  # browser fallback budget
    crawlee_max_redirect_hops: int = Field(5, validation_alias="CRAWLEE_MAX_REDIRECT_HOPS")
    crawlee_redirect_timeout: float = Field(8.0, validation_alias="CRAWLEE_REDIRECT_TIMEOUT")
    crawlee_host_min_interval: float = Field(1.0, validation_alias="CRAWLEE_HOST_MIN_INTERVAL")  # seconds between requests to one domain, all workers
    crawlee_max_inline_wait: float = Field(10.0, validation_alias="CRAWLEE_MAX_INLINE_WAIT")  # longer waits defer the job instead of holding a slot
    crawlee_max_crawl_delay: float = Field(300.0, validation_alias="CRAWLEE_MAX_CRAWL_DELAY")
    # When True, a robots.txt that cannot be fetched at all (connection dropped, 5xx, garbage) no longer defers the page.
    # Explicit Disallow rules from a robots.txt that WAS read are still enforced. Default off.
    crawlee_robots_unreachable_fail_open: bool = Field(False, validation_alias="CRAWLEE_ROBOTS_UNREACHABLE_FAIL_OPEN")
    crawlee_robots_cache_hours: float = Field(24.0, validation_alias="CRAWLEE_ROBOTS_CACHE_HOURS")
    crawlee_retry_after_cap: float = Field(86400.0, validation_alias="CRAWLEE_RETRY_AFTER_CAP")
    # Phase 1 verification: a backlink turns 'lost' only after this many clean, content-validated misses, each at least this far apart
    crawlee_confirm_misses: int = Field(2, ge=2, validation_alias="CRAWLEE_CONFIRM_MISSES")
    crawlee_confirm_interval_hours: float = Field(24.0, ge=0, validation_alias="CRAWLEE_CONFIRM_INTERVAL_HOURS")
    # failed / blocked pages that still hold stored backlinks are re-queued this many times, first after N days, doubling each time
    crawlee_reverify_max: int = Field(3, ge=0, validation_alias="CRAWLEE_REVERIFY_MAX")
    crawlee_reverify_days: float = Field(7.0, gt=0, validation_alias="CRAWLEE_REVERIFY_DAYS")
    # long-term re-check of pages that hold 'lost' backlinks (a restored page / a link lost under the old single-miss rule): first after N days, doubling
    crawlee_lost_recheck_days: float = Field(30.0, gt=0, validation_alias="CRAWLEE_LOST_RECHECK_DAYS")
    crawlee_lost_recheck_max: int = Field(3, ge=0, validation_alias="CRAWLEE_LOST_RECHECK_MAX")
    crawlee_allow_private_hosts: bool = Field(False, validation_alias="CRAWLEE_ALLOW_PRIVATE_HOSTS")  # tests only
    # Extra URL path rules, ADDED to the four built-in ones (/tags /tagged /likes /comments). Comma separated, e.g. "/activity,/dashboard".
    crawler_additional_excluded_paths: str = Field("", validation_alias="CRAWLER_ADDITIONAL_EXCLUDED_PATHS")

    @field_validator("crawler_additional_excluded_paths")
    @classmethod
    def _check_excluded_paths(cls, v: str) -> str:
        parse_additional_paths(v)  # fail at startup with a clear message
        return v

    @property
    def excluded_paths(self) -> tuple[str, ...]:
        return effective_excluded_paths(parse_additional_paths(self.crawler_additional_excluded_paths))

    @property
    def page_budget(self) -> int:
        return self.crawlee_max_pages_per_batch or self.crawlee_max_pages_per_business

    # --- central scheduler (turns / priority / slots). Requires migration 0018. ---
    history_enabled: bool = Field(True, validation_alias="HISTORY_ENABLED")  # Wayback first_seen lookups (free, rate-limited); False = first_seen stays NULL
    history_batch: int = Field(5, validation_alias="HISTORY_BATCH")  # source URLs examined per worker tick
    scheduler_enabled: bool = Field(True, validation_alias="SCHEDULER_ENABLED")  # False = old behaviour: every business runs at once, no gating
    scheduler_max_active_businesses: int = Field(10, validation_alias="SCHEDULER_MAX_ACTIVE_BUSINESSES")  # businesses holding a turn at once
    scheduler_turn_seconds: float = Field(10800.0, validation_alias="SCHEDULER_TURN_SECONDS")  # 3 h of active time per turn
    scheduler_max_accrual_gap_seconds: float = 900.0  # one accounting step never charges more (downtime is not execution time)
    scheduler_drain_seconds: float = Field(120.0, gt=0, validation_alias="SCHEDULER_DRAIN_SECONDS")  # in-flight work of a yielding business may renew leases this long; then it is fenced
    scheduler_timezone: str = Field("UTC", validation_alias="SCHEDULER_TIMEZONE")  # for naive datetimes sent to the admin API
    auth_key: SecretStr | None = Field(None, validation_alias="AUTH_KEY")  # unset = API open (local/tests); set = every route needs header X-API-Key
    scheduler_admin_token: SecretStr | None = Field(None, validation_alias="SCHEDULER_ADMIN_TOKEN")  # unset = admin routes refuse everything

    worker_poll_seconds: float = Field(5.0, validation_alias="WORKER_POLL_SECONDS")
    job_lease_seconds: int = 900

    # --- competitor backlink module ---
    competitor_refresh_days: int = Field(18, validation_alias="COMPETITOR_BACKLINK_REFRESH_DAYS")
    competitor_sync_lease_seconds: int = 600  # a worker silent for this long loses the job; the checkpoint lets another resume
    competitor_retry_base_seconds: int = Field(300, validation_alias="COMPETITOR_RETRY_BASE_SECONDS")  # 5 min, doubling per failure
    competitor_retry_max_seconds: int = Field(21600, validation_alias="COMPETITOR_RETRY_MAX_SECONDS")  # capped at 6 h
    competitor_jobs_per_tick: int = 2
    gap_cache_seconds: float = Field(3600.0, validation_alias="GAP_CACHE_SECONDS")  # safety net: the worker rebuilds a snapshot older than this even without a change event; 0 disables
    gzip_level: int = Field(1, ge=0, le=9, validation_alias="GZIP_LEVEL")  # 0 = off; compresses responses >= 1 KB for clients that send Accept-Encoding: gzip (level 1: 440 KB -> 38 KB, no latency cost measured)
    gap_debounce_seconds: float = Field(30.0, validation_alias="GAP_DEBOUNCE_SECONDS")  # a rebuild waits this long after the last change (ingestion changes data on every page)
    gap_max_wait_seconds: float = Field(300.0, validation_alias="GAP_MAX_WAIT_SECONDS")  # ...but never longer than this after the first unbuilt change
    gap_lease_seconds: int = Field(900, validation_alias="GAP_LEASE_SECONDS")  # a worker silent this long loses the snapshot build; another retries
    competitor_max_per_request: int = 50

    max_records_per_provider: int = Field(5000,validation_alias="MAX_RECORDS_PER_PROVIDER")
    page_size: int = 500  # APIBacklinks documents 10-1000, but 1000 rows makes it drop the connection (RemoteProtocolError) on large domains; 800 and below worked
    http_timeout_seconds: float = 20.0
    http_max_attempts: int = 3
    http_backoff_base_seconds: float = 0.5
    http_backoff_max_seconds: float = 8.0

    log_level: str = "INFO"

    apibacklinks_numbered_keys: list[SecretStr] = Field(default_factory=list, exclude=True)
    keenable_numbered_keys: list[SecretStr] = Field(default_factory=list, exclude=True)

    def __init__(self, *args, _env_file=_UNSET, **kw):
        super().__init__(*args, **({} if _env_file is _UNSET else {"_env_file": _env_file}), **kw)
        env_file = self.model_config.get("env_file") if _env_file is _UNSET else _env_file
        self.apibacklinks_numbered_keys = _numbered_keys(env_file)
        self.keenable_numbered_keys = _numbered_keys(env_file, _KEENABLE_RE)

    def apibacklinks_keys(self) -> list[SecretStr]:
        """Failover order: API_BACKLINKS_KEY, then API_BACKLINKS_KEY1, KEY2, ... (duplicates removed)."""
        seen, out = set(), []
        for k in [self.apibacklinks_api_key, *self.apibacklinks_numbered_keys]:
            if k and k.get_secret_value() and k.get_secret_value() not in seen:
                seen.add(k.get_secret_value())
                out.append(k)
        return out

    def keenable_keys(self) -> list[SecretStr]:
        """Failover order: KEENABLE_API_KEY, then KEENABLE_API_KEY1, KEY2, ... (duplicates removed)."""
        seen, out = set(), []
        for k in [self.keenable_api_key, *self.keenable_numbered_keys]:
            if k and k.get_secret_value() and k.get_secret_value() not in seen:
                seen.add(k.get_secret_value())
                out.append(k)
        return out

    def secrets(self) -> list[str]:
        return [s.get_secret_value() for s in (*self.apibacklinks_keys(), *self.keenable_keys(), self.anthropic_api_key) if s]


_KEY_RE = re.compile(r"^API_BACKLINKS_KEY(\d+)$")


_KEENABLE_RE = re.compile(r"^KEENABLE_API_KEY(\d+)$")


def _numbered_keys(env_file, pattern=_KEY_RE) -> list[SecretStr]:
    values = {k.strip(): v for k, v in {**(dotenv_values(env_file) if env_file else {}), **os.environ}.items() if v}
    found = sorted((int(m.group(1)), v) for k, v in values.items() if (m := pattern.match(k)))
    return [SecretStr(v.strip().strip("\"'")) for _, v in found]


@lru_cache
def get_settings() -> Settings:
    return Settings()

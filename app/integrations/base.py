import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

import httpx

from app.core.config import Settings
from app.core.logging import log

logger = logging.getLogger(__name__)


class ProviderError(Exception):
    code = "provider_error"


class ProviderAuthError(ProviderError):
    code = "auth_failed"


class ProviderBalanceError(ProviderError):
    code = "insufficient_balance"


class ProviderTimeout(ProviderError):
    code = "timeout"


class ProviderRateLimited(ProviderError):
    code = "rate_limited"


class ProviderUnavailable(ProviderError):
    code = "unavailable"


@dataclass
class NormalizedBacklink:
    source_url: str
    destination_url: str
    anchor_text: str | None = None
    rel: str | None = None
    link_type: str = "href"
    is_nofollow: bool = False
    first_seen: datetime | None = None
    last_seen: datetime | None = None


@dataclass
class ProviderDomain:
    """Domain-level data about a referring domain."""

    domain: str
    domain_rating: float | None = None
    openpage_score: float | None = None
    backlinks_count: int | None = None
    dofollow_count: int | None = None
    last_seen: datetime | None = None


@dataclass
class ProviderResult:
    backlinks: list[NormalizedBacklink] = field(default_factory=list)
    domains: list[ProviderDomain] = field(default_factory=list)
    received: int = 0  # raw rows received (before normalization/dedup)
    metadata: dict[str, Any] = field(default_factory=dict)


class BacklinkProvider(Protocol):
    name: str
    refresh_days: int | None  # None = use the business refresh interval

    async def collect(self, domain: str, max_records: int) -> ProviderResult: ...


def _retry_after(resp: httpx.Response, default: float, cap: float) -> float:
    try:
        return min(float(resp.headers.get("Retry-After", default)), cap)
    except ValueError:
        return default


async def request_json(
    client: httpx.AsyncClient, settings: Settings, provider: str, method: str, url: str, *,
    classify, **kw,
) -> Any:
    """HTTP call with timeout, retry on transient errors (timeouts, connection errors, 429, 5xx)
    and exponential backoff. `classify(resp)` raises a non-retryable ProviderError for
    auth/balance/etc. Auth and balance errors are never retried."""
    last: ProviderError | None = None
    for attempt in range(1, settings.http_max_attempts + 1):
        delay = min(settings.http_backoff_base_seconds * 2 ** (attempt - 1), settings.http_backoff_max_seconds)
        try:
            resp = await client.request(method, url, timeout=settings.http_timeout_seconds, **kw)
        except httpx.TimeoutException:
            last = ProviderTimeout(f"{provider}: request timed out")
        except httpx.TransportError as e:
            last = ProviderUnavailable(f"{provider}: connection error ({type(e).__name__})")
        else:
            if resp.status_code == 429:
                last = ProviderRateLimited(f"{provider}: rate limited")
                delay = _retry_after(resp, delay, settings.http_backoff_max_seconds)
            elif resp.status_code >= 500:
                last = ProviderUnavailable(f"{provider}: server error {resp.status_code}")
            else:
                classify(resp)  # may raise
                try:
                    return resp.json()
                except ValueError as e:
                    raise ProviderError(f"{provider}: invalid JSON response") from e
        log(logger, "provider request failed", level=logging.WARNING, provider=provider, attempt=attempt, error=str(last))
        if attempt < settings.http_max_attempts:
            await asyncio.sleep(delay)
    assert last is not None
    raise last

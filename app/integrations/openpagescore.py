"""OpenPageScore client (free, no key). /api/v1/links?direction=in lists referring DOMAINS from the
Common Crawl web graph (not page-level links), so results feed referring_domains only.
Data changes quarterly, hence refresh_days=90 by default."""
from datetime import UTC, datetime

import httpx

from app.core.config import Settings
from app.integrations.base import ProviderDomain, ProviderError, ProviderResult, request_json


def _classify(resp: httpx.Response) -> None:
    if resp.status_code in (200, 404):  # 404 = domain not in the web graph
        return
    if resp.status_code < 400:
        return
    raise ProviderError(f"openpagescore: HTTP {resp.status_code}")


def _period(v: str | None) -> datetime | None:
    try:
        return datetime.strptime(v, "%Y-%m").replace(tzinfo=UTC) if v else None
    except ValueError:
        return None


class OpenPageScoreProvider:
    name = "openpagescore"

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None):
        self.settings, self._client = settings, client
        self.refresh_days = settings.openpagescore_refresh_days

    async def collect(self, domain: str, max_records: int) -> ProviderResult:
        client = self._client or httpx.AsyncClient()
        try:
            body = await request_json(
                client, self.settings, self.name, "GET", f"{self.settings.openpagescore_base_url}/api/v1/links",
                classify=_classify, params={"domain": domain, "direction": "in", "limit": min(max_records, 1000)},
            )
        finally:
            if self._client is None:
                await client.aclose()
        if not isinstance(body, dict) or body.get("error") == "not_found":
            return ProviderResult(metadata={"not_in_graph": True, "calls": 1})
        rows = body.get("domains") or []
        out = [ProviderDomain(domain=str(r["domain"]).lower(), openpage_score=r.get("openpage_score"),
                              last_seen=_period(r.get("last_seen")))
               for r in rows if isinstance(r, dict) and r.get("domain")]
        return ProviderResult(domains=out, received=len(rows),
                              metadata={"calls": 1, "total_available": body.get("total"), "kind": "referring_domains"})

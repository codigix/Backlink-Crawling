"""Keenable client for web search / page discovery (https://docs.keenable.ai/).

Search hits are CANDIDATES, never verified backlinks. A candidate becomes a backlink only after
its fetched content is checked (see `page_links_to`) or a backlink provider confirms it. Not wired
to a route yet; the crawler/verification phase will call it."""
import logging
import re
import time
from dataclasses import dataclass

import httpx

from app.core.config import Settings
from app.integrations.base import ProviderAuthError, ProviderBalanceError, ProviderError, request_json

logger = logging.getLogger(__name__)


@dataclass
class SearchHit:
    title: str
    url: str
    snippet: str | None = None
    published_at: str | None = None  # ISO-8601 when the page exposes it (Keenable field `published_at`)
    acquired_at: str | None = None  # when Keenable indexed the page
    verified: bool = False  # always False for raw search results


def _classify(resp: httpx.Response) -> None:
    if resp.status_code < 400:
        return
    if resp.status_code in (401, 403):
        raise ProviderAuthError("keenable: authentication failed")
    if resp.status_code == 402:
        raise ProviderBalanceError("keenable: insufficient credits")
    raise ProviderError(f"keenable: HTTP {resp.status_code}")


class KeenableClient:
    name = "keenable"

    KEY_COOLDOWN = 600  # seconds a key with no credits / rejected is skipped

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None):
        self.settings, self._client = settings, client
        self._parked: dict[int, float] = {}  # key slot -> monotonic time until which it is skipped
        self.key_slot_used: int | None = None

    async def _post(self, path: str, payload: dict) -> dict:
        """Tries keys in order (KEENABLE_API_KEY, _KEY1, _KEY2, ...). A key that is out of credits (402) or rejected
        (401/403) is parked for 10 minutes and the next key is used; all keys dead -> the last error is raised."""
        keys = self.settings.keenable_keys()
        if not keys:
            raise ProviderAuthError("keenable: API key not configured (KEENABLE_API_KEY)")
        now = time.monotonic()
        order = [i for i in range(len(keys)) if self._parked.get(i, 0) <= now] or list(range(len(keys)))  # all parked: retry anyway
        client = self._client or httpx.AsyncClient()
        last: ProviderError | None = None
        try:
            for slot in order:
                try:
                    body = await request_json(client, self.settings, self.name, "POST", f"{self.settings.keenable_base_url}{path}",
                                              classify=_classify, json=payload, headers={"X-API-Key": keys[slot].get_secret_value()})
                    self.key_slot_used = slot
                    return body
                except (ProviderAuthError, ProviderBalanceError) as e:
                    self._parked[slot] = time.monotonic() + self.KEY_COOLDOWN
                    last = e
                    logger.warning("keenable key slot %s unusable (%s); trying next key", slot, e.code)
            assert last is not None
            raise last
        finally:
            if self._client is None:
                await client.aclose()

    async def search(self, query: str, max_results: int = 10, exclude_domains: list[str] | None = None) -> list[SearchHit]:
        payload: dict = {"query": query, "max_results": max_results, "snippet_max_length": 300}
        if exclude_domains:
            payload["exclude_domains"] = exclude_domains
        body = await self._post("/v1/search", payload)
        if not isinstance(body, dict) or not isinstance(body.get("results"), list):  # {"results": []} is a valid empty search; anything else is not
            raise ProviderError("keenable: invalid response shape")
        hits = []
        for r in body["results"]:  # one malformed entry is skipped, never fatal
            if not isinstance(r, dict) or not isinstance(r.get("url"), str) or not r["url"].strip():
                continue
            txt = lambda k: r[k] if isinstance(r.get(k), str) else None  # noqa: E731
            hits.append(SearchHit(txt("title") or "", r["url"].strip(), txt("snippet") or None, txt("published_at"), txt("acquired_at")))
        return hits

    async def fetch(self, urls: list[str]) -> dict[str, str]:
        """url -> markdown content; pages that could not be read are omitted."""
        body = await self._post("/v1/fetch", {"urls": urls})
        return {p["url"]: p["content"] for p in body.get("results", []) if p.get("content") and not p.get("error")}

    async def discover_candidates(self, domain: str, max_results: int = 10) -> list[SearchHit]:
        hits = await self.search(f'"{domain}" -site:{domain}', max_results)
        return [h for h in hits if domain not in h.url]


def page_links_to(markdown: str, domain: str) -> bool:
    """True if fetched page content contains a link to `domain` (verification step)."""
    return re.search(rf"https?://(?:[\w-]+\.)*{re.escape(domain)}(?:[/\s)\"'?#]|$)", markdown, re.I) is not None

"""APIBacklinks client (https://apibacklinks.com/api-docs.php). Paid per call: backlinks and
refdomains cost $0.0002 per page. Rows come back as 'rows' with 'total'/'page'/'per'.

The docs do not list row field names, so parsing accepts several aliases; see ALIASES."""
import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx

from app.core.config import Settings
from app.core.logging import log
from app.integrations.base import (
    NormalizedBacklink, ProviderAuthError, ProviderBalanceError, ProviderDomain, ProviderError,
    ProviderResult, request_json,
)
from app.utils.fingerprint import clean_url

logger = logging.getLogger(__name__)

ALIASES = {
    "source": ("src_url", "source_url", "source", "url", "page", "from_url"),
    "target": ("target_url", "target", "dst_url", "dest_url", "destination_url", "to_url"),
    "anchor": ("anchor", "anchor_text"),
    "rel": ("rel",),
    "ltype": ("ltype", "link_type", "type"),
    "first": ("first_seen", "first_seen_date"),
    "last": ("last_seen", "last_seen_date", "seen_date"),
    "domain": ("src_domain", "domain", "referring_domain", "ref_domain"),
}
MAX_DEEP_PAGES = 50  # API caps deep pagination at 50,000 rows
KEY_COOLDOWN = 600  # seconds an exhausted/rejected key is skipped before being tried again


def _pick(row: dict, key: str) -> Any:
    for name in ALIASES[key]:
        if row.get(name) not in (None, ""):
            return row[name]
    return None


def _date(v: Any) -> datetime | None:
    if v in (None, ""):
        return None
    try:
        if isinstance(v, (int, float)):
            return datetime.fromtimestamp(v / 1000 if v > 1e11 else v, UTC)
        d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=UTC)
    except (ValueError, OverflowError, OSError):
        return None


def parse_backlink_row(row: dict, target_fallback: str) -> NormalizedBacklink | None:
    src = clean_url(str(_pick(row, "source") or ""))
    if not src:
        return None
    dst = clean_url(str(_pick(row, "target") or "")) or target_fallback
    rel = _pick(row, "rel")
    rel = " ".join(rel) if isinstance(rel, list) else (str(rel).lower() if rel else None)
    # Real rows carry `nofollow` (0/1). Other spellings kept as fallbacks.
    if row.get("nofollow") is not None:
        nofollow = str(row["nofollow"]).lower() in ("1", "true", "yes", "nofollow")
    elif row.get("follow", row.get("dofollow")) is not None:
        f = row.get("follow", row.get("dofollow"))
        nofollow = str(f).lower() in ("nofollow", "0", "false", "no")
    else:
        nofollow = "nofollow" in (rel or "")
    anchor = _pick(row, "anchor")
    return NormalizedBacklink(
        source_url=src, destination_url=dst, anchor_text=str(anchor).strip() if anchor else None,
        rel=rel, link_type=str(_pick(row, "ltype") or "href").lower(), is_nofollow=nofollow,
        first_seen=_date(_pick(row, "first")), last_seen=_date(_pick(row, "last")),
    )


def _classify(resp: httpx.Response) -> None:
    if resp.status_code < 400:
        return
    try:
        msg = str(resp.json().get("error") or "")[:200]
    except ValueError:
        msg = ""
    if resp.status_code in (401, 403):
        raise ProviderAuthError(f"apibacklinks: authentication failed ({msg or resp.status_code})")
    if resp.status_code == 402:
        raise ProviderBalanceError("apibacklinks: insufficient balance")
    raise ProviderError(f"apibacklinks: HTTP {resp.status_code} {msg}".strip())


class APIBacklinksProvider:
    name = "apibacklinks"
    refresh_days = None

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None):
        self.settings, self._client = settings, client
        self._parked: dict[int, float] = {}  # key slot -> monotonic time until which it is skipped
        self.key_slot_used: int | None = None

    async def _get(self, client: httpx.AsyncClient, action: str, **params) -> dict:
        """Tries keys in order. A key with no balance (402) or rejected (401/403) is parked for
        KEY_COOLDOWN seconds and the next key takes over, retrying the same request."""
        keys = self.settings.apibacklinks_keys()
        if not keys:
            raise ProviderAuthError("apibacklinks: no API key configured (API_BACKLINKS_KEY)")
        now, last = time.monotonic(), None
        for slot, key in enumerate(keys, 1):
            if self._parked.get(slot, 0) > now:
                continue
            try:
                body = await request_json(
                    client, self.settings, self.name, "GET", f"{self.settings.apibacklinks_base_url}/api/v1/{action}",
                    classify=_classify, params=params, headers={"X-API-Key": key.get_secret_value()})
            except (ProviderBalanceError, ProviderAuthError) as e:
                self._parked[slot] = time.monotonic() + KEY_COOLDOWN
                last = e
                log(logger, "api key unusable, trying next", level=logging.WARNING, key_slot=slot,
                    of=len(keys), error=e.code)
                continue
            self.key_slot_used = slot
            break
        else:
            raise last or ProviderBalanceError("apibacklinks: all API keys are exhausted or rejected")
        if not isinstance(body, dict) or body.get("ok") is False:
            err = str(body.get("error", "")) if isinstance(body, dict) else ""
            raise ProviderError(f"apibacklinks: {err or 'unexpected response'}"[:200])
        return body

    async def fetch_backlinks_page(self, domain: str, page: int, per: int) -> tuple[list[dict], int | None]:
        """One raw page of backlink rows (verbatim provider dicts) + the provider's total. Used by the competitor sync,
        which checkpoints after every page and so cannot use collect()."""
        client = self._client or httpx.AsyncClient()
        try:
            body = await self._get(client, "backlinks", q=domain, per=per, page=page, sort="last_seen", order="desc")
        finally:
            if self._client is None:
                await client.aclose()
        return list(body.get("rows") or []), body.get("total")

    async def collect(self, domain: str, max_records: int) -> ProviderResult:
        s = self.settings
        per = max(10, min(s.page_size, 1000, max_records))
        fallback = f"https://{domain}/"
        result = ProviderResult(metadata={"calls": 0})
        client = self._client or httpx.AsyncClient()
        try:
            page, total = 1, None
            while len(result.backlinks) < max_records and page <= MAX_DEEP_PAGES:
                body = await self._get(client, "backlinks", q=domain, per=per, page=page, sort="last_seen", order="desc")
                result.metadata["calls"] += 1
                rows = body.get("rows") or []
                total = body.get("total", total)
                result.received += len(rows)
                for row in rows:
                    nb = parse_backlink_row(row, fallback)
                    if nb:
                        result.backlinks.append(nb)
                if "_balance" in body:
                    result.metadata["balance_usd"] = (body["_balance"] or {}).get("usd")
                if not rows or len(rows) < per or (total is not None and page * per >= total):
                    break
                page += 1
            result.backlinks = result.backlinks[:max_records]
            result.metadata.update(total_available=total, pages=page, truncated=bool(total and total > result.received),
                                   key_slot=self.key_slot_used)
            result.metadata["skipped_rows"] = result.received - len(result.backlinks)
            try:  # DR / counts per referring domain; failure here must not discard the links
                body = await self._get(client, "refdomains", q=domain, per=100, page=1, sort="links", order="desc")
                result.metadata["calls"] += 1
                for r in body.get("rows") or []:
                    d = _pick(r, "domain")
                    if d:
                        result.domains.append(ProviderDomain(
                            domain=str(d).lower().removeprefix("www."), domain_rating=_num(r.get("dr")),
                            backlinks_count=_int(r.get("links")), dofollow_count=_int(r.get("dofollow")),
                            last_seen=_date(r.get("last_seen")),
                        ))
            except ProviderError as e:
                result.metadata["refdomains_warning"] = str(e)
                log(logger, "refdomains fetch failed", level=logging.WARNING, error=str(e))
        finally:
            if self._client is None:
                await client.aclose()
        return result


def _num(v: Any) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _int(v: Any) -> int | None:
    n = _num(v)
    return int(n) if n is not None else None

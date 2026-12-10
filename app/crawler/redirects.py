"""Controlled redirect resolution for shortened / wrapped links. Hop-by-hop (never httpx's automatic follow) so every
hop is SSRF-checked and recorded. Limited hops and timeout; anything unresolvable is reported as such, never guessed."""
from urllib.parse import urlsplit

import httpx

from app.utils.gmb import is_google_share_hop
from app.utils.target_match import is_target_business_link
from app.utils.url_filter import is_excluded_url

from app.core.config import Settings
from app.utils.netsafe import crawlable_url, host_resolves_public, url_is_well_formed

_REDIRECTS = (301, 302, 303, 307, 308)
UA = "Mozilla/5.0 (compatible; BacklinkFinderBot/1.0)"


async def resolve_redirects(url: str, settings: Settings, client: httpx.AsyncClient | None = None,
                            stop_domains: frozenset[str] = frozenset(), gate=None) -> tuple[list[dict], str | None, str]:
    """-> (chain, final_url, outcome). chain = [{"url","status"}...] including the last hop; outcome = resolved |
    unresolved:<reason> (final_url is None unless resolved). `gate(url)` (shared robots + throttle) runs before EVERY request,
    initial URL and each redirect destination; a non-None answer means the URL is not requested (unresolved:<answer>)."""
    own = client is None
    client = client or httpx.AsyncClient(timeout=settings.crawlee_redirect_timeout, headers={"User-Agent": UA})
    chain: list[dict] = []
    seen: set[str] = set()
    try:
        cur = url
        for _ in range(settings.crawlee_max_redirect_hops + 1):
            if cur in seen:
                return chain, None, "unresolved:loop"
            seen.add(cur)
            try:  # every hop is validated BEFORE it is requested: only well-formed http(s) URLs are ever fetched
                scheme = urlsplit(cur).scheme.lower()
                host = httpx.URL(cur).host
            except (ValueError, httpx.InvalidURL):
                chain.append({"url": cur[:200], "status": None})
                return chain, None, "unresolved:invalid_redirect"
            if scheme not in ("http", "https"):
                chain.append({"url": cur[:200], "status": None})
                return chain, None, "unresolved:unsupported_scheme"
            if not url_is_well_formed(cur):  # bad host / port / userinfo / encoding: never requested
                chain.append({"url": cur[:200], "status": None})
                return chain, None, "unresolved:invalid_host"
            if is_excluded_url(cur, settings.excluded_paths):  # hops are only reached after the target check below, so a target is never lost to this rule
                chain.append({"url": cur, "status": None})
                return chain, None, "unresolved:excluded_path"
            if not crawlable_url(cur) or not (settings.crawlee_allow_private_hosts or await host_resolves_public(host)):
                chain.append({"url": cur, "status": None})
                return chain, None, "unresolved:blocked_host"
            if gate is not None and (why := await gate(cur)):
                chain.append({"url": cur, "status": None, "blocked": why})
                return chain, None, f"unresolved:{why}"
            try:
                if is_google_share_hop(cur):
                    # Google answers HEAD 200 where GET gives the real 30x: one streamed GET, headers only (body never read)
                    async with client.stream("GET", cur, follow_redirects=False, headers={"Range": "bytes=0-0"}) as r:
                        status, loc, ra = r.status_code, r.headers.get("location"), r.headers.get("retry-after")
                else:
                    r = await client.head(cur, follow_redirects=False)
                    if r.status_code in (400, 403, 404, 405, 501):  # some hosts reject HEAD (second request: same URL, already gated)
                        r = await client.get(cur, follow_redirects=False, headers={"Range": "bytes=0-0"})
                    status, loc, ra = r.status_code, r.headers.get("location"), r.headers.get("retry-after")
            except httpx.InvalidURL:  # httpx builds the next request from Location itself: a malformed Location raises here
                chain.append({"url": cur, "status": None})
                return chain, None, "unresolved:invalid_redirect"
            except httpx.HTTPError as e:
                chain.append({"url": cur, "status": None})
                return chain, None, f"unresolved:{type(e).__name__}"
            chain.append({"url": cur, "status": status, **({"retry_after": ra} if status == 429 and ra else {})})  # raw header: seconds or an HTTP date
            if status not in _REDIRECTS or not loc:
                if status in (401, 403, 429, 451) or status >= 500:  # an access / rate-limit / server answer is not the destination: unresolved, never a verdict
                    return chain, None, f"unresolved:http_{status}"
                return chain, cur, "resolved"
            try:
                cur = str(httpx.URL(cur).join(loc))
            except (ValueError, httpx.InvalidURL):
                chain.append({"url": loc[:200], "status": None})
                return chain, None, "unresolved:invalid_redirect"
            if is_target_business_link(cur, stop_domains):  # reached the target: no need to request it
                chain.append({"url": cur, "status": None})
                return chain, cur, "resolved"
        return chain, None, "unresolved:too_many_hops"
    finally:
        if own:
            await client.aclose()

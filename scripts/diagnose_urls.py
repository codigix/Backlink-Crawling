"""Read-only live diagnostic: fetch URLs exactly as the worker would (same Crawlee client, robots, SSRF guard) and report
what the extractor sees.  python -m scripts.diagnose_urls codigix.co URL [URL...]   (no database writes)"""
from app.crawler import compat  # noqa: F401

import asyncio
import sys
import time

from crawlee import Request
from crawlee.crawlers import BeautifulSoupCrawler

from app.core.config import get_settings
from app.crawler.extractor import extract_page
from app.crawler.platforms import classify_platform
from app.crawler.runner import _common_kwargs, _make_http_client
from app.services.crawl_service import page_state


async def main(target: str, urls: list[str]) -> None:
    st = get_settings()
    rows: dict[str, dict] = {}

    async def handler(ctx) -> None:
        r = rows[ctx.request.url]
        sc = ctx.http_response.status_code
        r.update(fetched=True, status=sc, final=ctx.request.loaded_url or ctx.request.url, ms=int((time.monotonic() - r["t0"]) * 1000))
        if sc >= 400:
            r["state"] = page_state("http_error", sc, f"HTTP {sc}")[0]
            return
        ex = extract_page(ctx.soup, r["final"], target)
        r.update(anchors=ex.anchors_total, out=len(ex.outlinks), cand=len(ex.redirect_candidates), target_links=len(ex.backlinks),
                 text=ex.text_length, js=ex.needs_js, title=(ex.title or "")[:50],
                 state="JS_RENDER_REQUIRED" if ex.needs_js else page_state("ok", sc, found=len(ex.backlinks))[0])

    async def failed(ctx, err) -> None:
        r = rows[ctx.request.url]
        r["state"] = page_state("error", None, f"{type(err).__name__}: {err}")[0]
        r["err"] = f"{type(err).__name__}: {str(err)[:90]}"

    async def skipped(url: str, reason: str) -> None:
        rows[url].update(state="ROBOTS_DISALLOWED", err=str(reason))

    kw = _common_kwargs(st, 3)
    c = BeautifulSoupCrawler(http_client=_make_http_client(st), ignore_http_error_status_codes=list(range(400, 600)), **kw)
    c.router.default_handler(handler)
    c.failed_request_handler(failed)
    c.on_skipped_request(skipped)
    for u in urls:
        rows[u] = {"t0": time.monotonic(), "fetched": False, "platform": "/".join(str(x) for x in classify_platform(u) if x)}
    await c.run([Request.from_url(u, unique_key=f"diag-{i}-{time.time_ns()}") for i, u in enumerate(urls)])
    for u, r in rows.items():
        r.pop("t0", None)
        print(u, "\n   ", {k: v for k, v in r.items()})


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], sys.argv[2:]))

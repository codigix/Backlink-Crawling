"""Smoke test for the browser fallback: python -m scripts.diagnose_js URL   (no database writes)"""
from app.crawler import compat  # noqa: F401

import asyncio
import sys

from crawlee import Request
from crawlee.crawlers import PlaywrightCrawler

from app.core.config import get_settings
from app.crawler.runner import _common_kwargs


async def main(url: str) -> None:
    c = PlaywrightCrawler(browser_type="chromium", headless=True, **_common_kwargs(get_settings(), 1))

    async def h(ctx) -> None:
        html = await ctx.page.content()
        print("rendered", ctx.response.status if ctx.response else None, ctx.page.url, len(html), "bytes;",
              html.lower().count("<a "), "anchors")

    async def failed(ctx, err) -> None:
        print("FAILED", repr(err)[:400])

    c.router.default_handler(h)
    c.failed_request_handler(failed)
    await c.run([Request.from_url(url)])


asyncio.run(main(sys.argv[1]))

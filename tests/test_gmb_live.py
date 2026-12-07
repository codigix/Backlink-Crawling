"""Opt-in LIVE smoke test against real Google. Never runs in ordinary CI: set GMB_LIVE_TEST_URL to a genuine, PUBLIC
share.google Business Profile link you are allowed to request (read-only: HEAD/GET of the redirect chain, no body downloaded).
Prints the initial host, status codes and final destination category only (no query strings)."""
import os
from urllib.parse import urlsplit

import pytest

from app.crawler.redirects import resolve_redirects
from app.utils.gmb import is_gmb_destination
from tests.conftest import settings

URL = os.environ.get("GMB_LIVE_TEST_URL")
pytestmark = pytest.mark.skipif(not URL, reason="set GMB_LIVE_TEST_URL to a real public GMB share link to run the live check")


async def test_live_share_link_resolves_to_a_gmb_destination():
    chain, final, outcome = await resolve_redirects(URL, settings(CRAWLEE_RESPECT_ROBOTS_TXT=False), None, frozenset())
    print("\nLIVE initial:", urlsplit(URL).netloc, "| hops:", [(h["status"], urlsplit(h["url"]).netloc + urlsplit(h["url"]).path[:30]) for h in chain],
          "| outcome:", outcome, "| final category:", "GMB" if final and is_gmb_destination(final) else "not GMB")
    assert outcome == "resolved" and final and is_gmb_destination(final)

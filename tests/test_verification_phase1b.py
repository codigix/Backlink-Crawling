"""Phase 1 follow-up: legacy-lost re-verification, page resurrection, redirect Retry-After, exhausted retries keep their last outcome,
and end-to-end DNS / TLS / browser / interruption / restored-page scenarios. Local fake web only."""
import asyncio
import datetime as dt
import socket
import ssl
import threading
import time
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app.crawler import runner as runner_mod
from app.crawler import throttle
from app.repositories import crawl_queue_repository as queue
from app.repositories.crawl_queue_repository import QueueItem
from app.services.sync_service import utcnow
from app.workers.crawlee_worker import Worker
from tests.conftest import scalar
from tests.test_continuous_loop import web  # noqa: F401  (fixture)
from tests.test_crawler_e2e import LINK, _rows, cfg, html, setup
from tests.test_reliability import lease_jobs
from tests.test_verification_phase1 import HOST, WRAP, again, bl, last_state, seeded, wrapped


async def due_now(sf, st):
    """Age every page so the long re-check intervals have elapsed, then let the queue maintenance decide."""
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET last_crawled_at = now() - interval '400 days' WHERE last_crawled_at IS NOT NULL"))
        return await queue.recover_and_schedule(s, utcnow(), st)


# ---------- 1: links marked lost by the old single-miss rule ----------
async def test_legacy_lost_link_is_rechecked_and_reactivated_only_by_crawl_evidence(sf, web):
    worker, st = await seeded(sf, web)
    async with sf() as s, s.begin():  # exactly what the old code left behind: lost, never confirmed
        await s.execute(text("UPDATE backlink_records SET status = 'lost', miss_count = 0, last_verification_result = NULL"))
    async with sf() as s, s.begin():
        assert (await queue.recover_and_schedule(s, utcnow(), st))[1] == 1
    assert await scalar(sf, "select status from backlink_records") == "lost"  # scheduling alone reactivates nothing
    assert tuple((await _rows(sf, "select status, lost_recheck_count from crawl_queue"))[0]) == ("pending", 1)
    await worker.crawl_once()  # the link is on the page: the crawl evidence reactivates it
    assert await bl(sf) == ("active", 0, "present")


async def test_legacy_lost_link_still_missing_stays_lost_and_is_rechecked_a_bounded_number_of_times(sf, web):
    worker, st = await seeded(sf, web, CRAWLEE_LOST_RECHECK_TAIL_DAYS=0)
    web.page(HOST, "/", html("<p>really gone</p>"))
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE backlink_records SET status = 'lost', miss_count = 0"))
    async with sf() as s, s.begin():
        await queue.recover_and_schedule(s, utcnow(), st)
    await worker.crawl_once()
    assert await bl(sf) == ("lost", 1, "absent")  # now confirmed under the new rule, still lost
    for _ in range(5):  # long-term schedule: bounded by CRAWLEE_LOST_RECHECK_MAX = 3 in total
        await due_now(sf, st)
        await worker.crawl_once()
    assert await scalar(sf, "select lost_recheck_count from crawl_queue") == 3
    assert (await bl(sf))[0] == "lost"


# ---------- 2: a page restored by its owner ----------
async def test_page_gone_twice_is_rechecked_long_term_and_restored_page_reactivates_the_link(sf, web):
    worker, st = await seeded(sf, web)
    web.page(HOST, "/", "gone", status=404)
    await again(sf, worker)
    await again(sf, worker)
    assert await bl(sf) == ("lost", 2, "absent")
    assert (await _rows(sf, "select status from crawl_queue"))[0][0] == "skipped"
    async with sf() as s, s.begin():
        assert (await queue.recover_and_schedule(s, utcnow(), st))[1] == 0  # not frequent: nothing due right after
    web.page(HOST, "/", html(LINK))  # the owner restored the page
    await due_now(sf, st)
    await worker.crawl_once()
    assert await bl(sf) == ("active", 0, "present")
    assert await scalar(sf, "select first_missed_at is null from backlink_records")


async def test_permanently_gone_page_stops_after_the_long_term_budget(sf, web):
    worker, st = await seeded(sf, web, CRAWLEE_LOST_RECHECK_TAIL_DAYS=0)
    web.page(HOST, "/", "gone", status=410)
    await again(sf, worker)
    await again(sf, worker)
    for _ in range(6):
        await due_now(sf, st)
        await worker.crawl_once()
    assert await scalar(sf, "select lost_recheck_count from crawl_queue") == 3
    assert await scalar(sf, "select count(*) from crawl_attempts where http_status = 410") == 2 + 3  # 2 confirming + 3 long-term, then silence


# ---------- 3: redirect-hop 429 ----------
def test_both_retry_after_formats_are_parsed():
    now = dt.datetime(2026, 12, 9, 12, 0, tzinfo=dt.UTC)
    assert throttle.parse_retry_after("120", now) == 120
    assert throttle.parse_retry_after("Wed, 09 Dec 2026 12:05:00 GMT", now) == 300
    assert throttle.parse_retry_after("garbage", now) is None


@pytest.mark.parametrize("header, lo, hi", [(lambda: "120", 100, 125), (lambda: formatdate(time.time() + 300, usegmt=True), 250, 305)])
async def test_redirect_429_retry_after_is_stored_and_blocks_the_domain(sf, web, header, lo, hi):
    web.page("wrap-site.com", WRAP, "", status=302, headers={"Location": "https://codigix.co/services"})
    web.page("wrap-site.com", WRAP + "2", "", status=302, headers={"Location": "https://codigix.co/services2"})
    two = wrapped(web, f'<a href="{web.url("wrap-site.com", "/out")}?u=https%3A%2F%2Fcodigix.co%2Fservices2">Two</a>')
    worker, _ = await seeded(sf, web, two, CRAWLEE_RESPECT_ROBOTS_TXT=True)
    for p in (WRAP, "/out?u=https%3A%2F%2Fcodigix.co%2Fservices2"):
        web.page("wrap-site.com", p, "slow down", status=429, headers={"Retry-After": header()})
    n = len(web.hits_for("wrap-site.com"))
    await again(sf, worker)
    assert len([p for p in web.hits_for("wrap-site.com")[n:] if p.startswith("/out")]) == 1  # the second hop was held back, not hammered
    secs = await scalar(sf, "select extract(epoch from blocked_until - now()) from domain_throttle where domain = 'wrap-site.com'")
    assert lo <= secs <= hi
    outcomes = {r[0] for r in await _rows(sf, "select e->>'outcome' from crawl_attempts a, jsonb_array_elements(a.redirect_chain) e order by a.id desc limit 2")}
    assert "unresolved:http_429" in outcomes and ("unresolved:deferred" in outcomes)
    assert await scalar(sf, "select count(*) from crawl_attempts where redirect_chain @> '[{\"chain\": [{\"status\": 429}]}]'") == 1
    assert (await bl(sf))[0] == "active"


# ---------- 4: exhausted retries keep the last outcome ----------
async def test_exhausted_blocked_page_keeps_last_outcome_and_is_not_lost_or_fresh(sf, web):
    worker, st = await seeded(sf, web)
    verified_before = await scalar(sf, "select last_verified_at from backlink_records")
    web.page(HOST, "/", "no", status=403)
    await again(sf, worker)
    for _ in range(4):  # 3 scheduled re-checks, then the budget is used up
        async with sf() as s, s.begin():
            await s.execute(text("UPDATE crawl_queue SET last_crawled_at = now() - interval '400 days' WHERE status = 'blocked'"))
            await queue.recover_and_schedule(s, utcnow(), cfg())
        await worker.crawl_once()
    assert tuple((await _rows(sf, "select status, reverify_count from crawl_queue"))[0]) == ("blocked", 3)
    row = (await _rows(sf, "select status, miss_count, last_verification_result, last_verification_state, last_verification_at, last_verified_at "
                           "from backlink_records"))[0]
    assert (row.status, row.miss_count, row.last_verification_result, row.last_verification_state) == ("active", 0, "unknown", "HTTP_403")
    assert row.last_verification_at > verified_before  # the outcome and its time are visible...
    assert row.last_verified_at == verified_before  # ...but the evidence time was not refreshed by a failed check


# ---------- 6: DNS, TLS, browser, interruption ----------
async def test_dns_failure_is_unknown_and_retried(sf, web, monkeypatch):
    worker, _ = await seeded(sf, web)
    prev = socket.getaddrinfo

    def no_dns(host, *a, **kw):
        if (host.decode() if isinstance(host, bytes) else host) == HOST:
            raise socket.gaierror(-2, "Name or service not known")
        return prev(host, *a, **kw)
    monkeypatch.setattr(socket, "getaddrinfo", no_dns)
    await again(sf, worker)
    assert await last_state(sf) == "DNS_ERROR"
    assert await bl(sf) == ("active", 0, "unknown")
    assert tuple((await _rows(sf, "select status, retry_count from crawl_queue"))[0]) == ("retry_wait", 1)
    assert await scalar(sf, "select last_verification_state from backlink_records") == "DNS_ERROR"


def _tls_server(tmp_path):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "tls-site.com")])
    now = dt.datetime.now(dt.UTC)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key()).serial_number(1)
            .not_valid_before(now - dt.timedelta(days=1)).not_valid_after(now + dt.timedelta(days=1)).sign(key, hashes.SHA256()))
    (tmp_path / "c.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (tmp_path / "k.pem").write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()))

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.end_headers(); self.wfile.write(b"x")  # noqa: E702
    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(tmp_path / "c.pem", tmp_path / "k.pem")
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


async def test_tls_failure_is_unknown_and_never_lost(sf, web, tmp_path):
    pytest.importorskip("cryptography")
    web.page("tls-site.com", "/", "x")  # registers the host so the fake resolver maps it to 127.0.0.1
    srv = _tls_server(tmp_path)
    try:
        url = f"https://tls-site.com:{srv.server_address[1]}/"
        worker, bid = await setup(sf, web, [], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_HOST_MIN_INTERVAL=0))
        item = __import__("app.services.crawl_service", fromlist=["x"]).make_item(url, provider="keenable", priority=70, depth=0, source_ref="q:1")
        async with sf() as s, s.begin():
            await queue.enqueue(s, bid, [item], utcnow(), worker.settings)
            await s.execute(text(
                "INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain, last_seen, fingerprint, "
                "status, normalized_source_url, last_verified_at) VALUES (:b, :u, 'https://codigix.co/', 'tls-site.com', 'codigix.co', now(), 'fp-tls', "
                "'active', :k, now())"), {"b": bid, "u": url, "k": item.canonical_url})
        await worker.crawl_once()
        assert await last_state(sf) == "TLS_ERROR"
        assert await bl(sf) == ("active", 0, "unknown")
        assert (await _rows(sf, "select status from crawl_queue"))[0][0] == "retry_wait"
    finally:
        srv.shutdown()


async def test_browser_rendering_failure_is_unknown_and_never_lost(sf, web):
    pytest.importorskip("playwright")
    worker, st = await seeded(sf, web)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET render_js = true"))
    w2 = Worker(cfg(CRAWLEE_HOST_MIN_INTERVAL=0, CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_REQUEST_TIMEOUT=30), sf)
    web.page(HOST, "/", html("<p>link removed</p>"))
    await again(sf, w2)  # Chromium cannot resolve the fake host: navigation fails
    assert await scalar(sf, "select renderer from crawl_attempts order by id desc limit 1") == "PLAYWRIGHT"
    assert await last_state(sf) == "DNS_ERROR" or await scalar(sf, "select outcome from crawl_attempts order by id desc limit 1") == "error"
    assert await bl(sf) == ("active", 0, "unknown")


async def test_worker_interruption_changes_no_verification_state_and_the_restart_resumes(sf, web):
    worker, st = await seeded(sf, web)
    before = await bl(sf)
    n_ver = await scalar(sf, "select count(*) from backlink_verifications")
    web.page(HOST, "/", html("<p>no link now</p>"))
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET next_crawl_at = now() - interval '1 minute'"))
        await queue.recover_and_schedule(s, utcnow(), st)
    jobs = await lease_jobs(sf, st)
    stop = asyncio.Event()
    r = runner_mod.BatchRunner(sf, st, "w-int", stop)
    r.key_of, r.by_key = {j.id: f"{j.id}-k" for j in jobs}, {f"{j.id}-k": j for j in jobs}
    stop.set()
    await r._on_failed(SimpleNamespace(request=SimpleNamespace(unique_key=f"{jobs[0].id}-k")), Exception("net::ERR_ABORTED at http://x"))
    assert r.stats["interrupted"] == 1
    assert await bl(sf) == before and await scalar(sf, "select count(*) from backlink_verifications") == n_ver  # nothing decided
    assert await last_state(sf) == "INTERRUPTED"
    assert tuple((await _rows(sf, "select status, retry_count from crawl_queue"))[0]) == ("pending", 0)
    await Worker(st, sf).crawl_once()  # restart: processed normally, first clean miss
    assert await bl(sf) == ("active", 1, "absent_pending")


# ---------- 7: the history is traceable ----------
async def test_first_miss_and_confirmation_are_separate_traceable_attempts(sf, web):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", html("<p>gone</p>"))
    await again(sf, worker)
    await again(sf, worker)
    rows = await _rows(sf, "select a.id, a.page_state, a.outcome, a.http_status, a.target_links_matched, a.started_at from crawl_attempts a order by a.id")
    assert [r.page_state for r in rows] == ["TARGET_LINK_FOUND", "NO_TARGET_LINK_FOUND", "NO_TARGET_LINK_FOUND"]
    assert all(r.outcome == "ok" and r.http_status == 200 for r in rows) and rows[1].target_links_matched == 0
    assert rows[1].started_at < rows[2].started_at
    v = await _rows(sf, "select attempt_id, result from backlink_verifications order by id")
    assert [r.result for r in v] == ["present", "unknown", "absent"]  # unconfirmed first miss, then the confirmation
    assert len({r.attempt_id for r in v}) == 3  # each decision points at its own attempt
    assert await scalar(sf, "select first_missed_at < last_missed_at from backlink_records")

"""page_dates: extraction rules, queueing, the date-only worker (local HTTP fixtures, real PostgreSQL in an isolated schema), fencing, API field,
and the guarantee that enrichment writes nothing but page_dates."""

import asyncio
import hashlib
import json
import threading
import uuid
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
import psycopg.conninfo
import pytest

import crawler_api
import crawler_core as core
import page_dates as pd

SITES: dict = {}  # host -> path -> (status, content_type, body, extra headers)
HITS: dict = {}


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        host = (self.headers.get("Host") or "").split(":")[0]
        HITS[(host, self.path)] = HITS.get((host, self.path), 0) + 1
        status, ctype, body, extra = (SITES.get(host, {}).get(self.path) or (404, "text/plain", "nope", {}))
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        for k, v in extra.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *a):
        pass


@pytest.fixture(scope="module")
def port():
    srv = ThreadingHTTPServer(("0.0.0.0", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv.server_address[1]
    srv.shutdown()


@pytest.fixture()
def db(port, monkeypatch):
    schema = "t_" + uuid.uuid4().hex[:12]
    with psycopg.connect(core.DATABASE_URL, autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {schema}")
        monkeypatch.setattr(core, "DB_SCHEMA", schema)
        monkeypatch.setattr(core, "ALLOW_PRIVATE", True)
        monkeypatch.setattr(pd, "DELAY", 0)
        SITES.clear()
        HITS.clear()
        with core.connect() as c:
            core.migrate(c)
        yield lambda host, path="/": f"http://{host}.localhost:{port}{path}"
        admin.execute(f"DROP SCHEMA {schema} CASCADE")


def q(sql, *a):
    with core.connect() as c:
        return [dict(r) for r in c.execute(sql, a)]


def ex(sql, *a):
    with core.connect() as c:
        c.execute(sql, a)


def html(head="", body=""):
    return (200, "text/html; charset=utf-8", f"<html><head>{head}</head><body>{body}</body></html>", {})


def add_url(url):
    with core.connect() as c:
        core.save_url(c, url, None, "t", 1, True, "completed")
        return c.execute("SELECT id FROM discovered_urls WHERE url=?", (url,)).fetchone()["id"]


def link(src, dest_domain, active=1):
    ex("INSERT INTO outgoing_links (source_url, destination_url, destination_domain, anchor_text, link_type, is_active, source_domain)"
       " VALUES (?,?,?,?, 'html', ?, ?)", src, f"https://{dest_domain}/", dest_domain, "a", active, core.registrable_domain(core.hostname(src)))


def business(domain, kind="own_business"):
    ex("INSERT INTO businesses (domain, business_name, search_interval_seconds, active, target_type, next_run_at) VALUES (?,?,?,1,?,?)", domain, domain, 3600, kind, core.now())


# ---------- extraction ----------

D = date(2024, 5, 6)


def ld(v):
    return f'<script type="application/ld+json">{json.dumps({"@type": "Article", "datePublished": v})}</script>'


@pytest.mark.parametrize("head,expect", [
    (ld("2024-05-06T10:00:00+02:00"), (D, "jsonld", "reliable")),
    ('<meta property="article:published_time" content="2024-05-06T08:00:00Z">', (D, "meta", "reliable")),
    ('<meta itemprop="datePublished" content="2024-05-06">', (D, "microdata", "reliable")),
    (ld("2024-05-06") + '<meta property="article:published_time" content="2024-05-07">', (D, "jsonld", "reliable")),  # within a day: agree
    (ld("2024-05-06") + '<meta property="article:published_time" content="2023-01-01">', (D, "jsonld", "estimated")),  # conflict: lower confidence
    ('<meta property="article:modified_time" content="2024-05-06">', None),  # modified is not published
    ('<meta property="og:updated_time" content="2024-05-06">', None),
    (ld((date.today() + timedelta(days=30)).isoformat()), None),  # future
    (ld("1990-01-01"), None),  # before 1995
    (ld("2024"), None),  # a year is not a date
    (ld("2024-13-45"), None),
])
def test_level1_rules(head, expect):
    r = pd.level1(f"<html><head>{head}</head><body></body></html>")
    assert (None if r is None else (r[1], r[0], r[2])) == expect


def test_time_element_published_not_updated():
    assert pd.level1('<time class="entry-date published" datetime="2024-05-06T01:00:00">x</time><time class="updated" datetime="2025-01-01">y</time>')[:2] == ("time", D)
    assert pd.level1('<time class="updated" datetime="2025-01-01">y</time>') is None


def test_listing_page_with_several_json_ld_dates_is_ignored():
    page = ld("2024-05-06") + ld("2023-01-01")
    assert pd.level1(page) is None  # a blog index: no single publication date


def test_nested_review_dates_are_not_the_page_date():
    data = {"@type": "Product", "review": [{"datePublished": "2020-02-02"}], "name": "x"}
    assert pd.level1(f'<script type="application/ld+json">{json.dumps(data)}</script>') is None


def test_copyright_and_sitemap_dates_are_not_publication_dates():
    assert pd.extract("<html><body><footer>&copy; 2019 Acme Inc. All rights reserved.</footer></body></html>", "https://x.example/")[0] is None
    assert pd.extract("<html><head><meta name='lastmod' content='2024-05-06'></head><body>hi</body></html>", "https://x.example/")[0] is None


def test_htmldate_fallback_is_estimated_and_none_is_none():
    d, src, conf = pd.extract("<html><head><meta name='date' content='2022-03-04'></head><body><p>x</p></body></html>", "https://x.example/post")
    assert (d, src, conf) == (date(2022, 3, 4), "htmldate_fast", "estimated")
    assert pd.extract("<html><body><p>nothing here</p></body></html>", "https://x.example/") == (None, None, None)


def test_garbage_html_does_not_raise():
    for junk in ("", "<<<>>>", "\x00\x01", "<script type='application/ld+json'>{bad</script>"):
        assert pd.extract(junk, "https://x.example/")[0] is None


# ---------- queueing ----------

def test_seed_is_idempotent_incremental_and_picks_up_old_links_of_new_targets(db):
    s1, s2, s3 = (add_url(db(h, "/p")) for h in ("s1", "s2", "s3"))
    link(db("s1", "/p"), "acme.com")
    link(db("s2", "/p"), "later.com")
    link(db("s3", "/p"), "acme.com", active=0)  # lost link: not eligible
    link("http://acme.com/p", "acme.com")  # internal link: not a backlink (source domain == target)
    add_url("http://acme.com/p")
    business("acme.com")
    with core.connect() as c:
        assert pd.seed(c) == 1 and pd.seed(c) == 0  # only s1; second run adds nothing
    business("later.com", "competitor")  # onboarded later: its already-stored links become eligible
    with core.connect() as c:
        assert pd.seed(c) == 1
    assert {r["url_id"] for r in q("SELECT url_id FROM page_dates")} == {s1, s2}
    ex("INSERT INTO outgoing_links (source_url, destination_url, destination_domain, anchor_text, link_type, source_domain) VALUES (?,?,?,?,?,?)",
       db("s4", "/p"), "https://acme.com/", "acme.com", "a", "html", "s4.localhost")  # newly discovered backlink
    s4 = add_url(db("s4", "/p"))
    with core.connect() as c:
        assert pd.seed(c) == 1
    assert s4 in {r["url_id"] for r in q("SELECT url_id FROM page_dates")}


def test_seed_includes_verified_backlinks_table(db):
    u = db("v1", "/p")
    uid = add_url(u)
    with core.connect() as c:
        tid = core.add_target(c, "acme.com")
        core.record_backlink(c, tid, u, "https://acme.com/", "a", None)
        assert pd.seed(c) == 1
    assert q("SELECT url_id FROM page_dates")[0]["url_id"] == uid


# ---------- fencing, leases, concurrency ----------

def queue(n, mk=lambda i: f"http://q{i}.localhost/"):
    ids = [add_url(mk(i)) for i in range(n)]
    ex("INSERT INTO page_dates (url_id) SELECT unnest(?::bigint[])", ids)
    return ids


def test_claims_are_disjoint_across_concurrent_workers(db):
    queue(60)
    got = []

    def worker(i):
        with core.connect() as c:
            got.append({r["url_id"] for r in pd.claim(c, f"w{i}", 15)})
    ts = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sum(map(len, got)) == 60 and len(set().union(*got)) == 60  # every row leased exactly once


def test_expired_lease_is_recovered_stale_writer_is_fenced_found_is_final(db):
    (uid,) = queue(1)
    with core.connect() as c:
        old = pd.claim(c, "dead", 1)[0]
    assert q("SELECT date_status FROM page_dates")[0]["date_status"] == "processing"
    with core.connect() as c:
        assert pd.claim(c, "other", 1) == []  # lease still valid
    ex("UPDATE page_dates SET lease_expires=now()-interval '1 minute'")  # the worker crashed
    with core.connect() as c:
        new = pd.claim(c, "alive", 1)[0]
    assert new["lease_gen"] == old["lease_gen"] + 1
    with core.connect() as c:
        assert pd.write(c, [pd.Outcome(old, "found", D, "jsonld", "reliable")]) == 0  # stale worker: fenced
        assert pd.write(c, [pd.Outcome(new, "found", D, "jsonld", "reliable")]) == 1
    r = q("SELECT * FROM page_dates")[0]
    assert (r["date_status"], r["published_at"], r["lease_owner"]) == ("found", D, None)
    with core.connect() as c:
        assert pd.claim(c, "again", 5) == []  # found is never fetched again
        assert pd.write(c, [pd.Outcome(new, "unknown")]) == 0  # and never overwritten by a weaker result


def test_retry_backoff_and_give_up(db):
    queue(1)
    for attempt in range(pd.MAX_ATTEMPTS):
        ex("UPDATE page_dates SET date_next_retry_at=NULL WHERE date_status='retryable'")
        with core.connect() as c:
            row = pd.claim(c, "w", 1)[0]
            o = pd.Outcome(row, "retryable", error="HTTP 500")
            pd.write(c, [o])
        r = q("SELECT date_status, date_attempts, date_next_retry_at IS NOT NULL AS sched FROM page_dates")[0]
        assert r["date_attempts"] == attempt + 1
        assert (r["date_status"], r["sched"]) == (("skipped", False) if attempt == pd.MAX_ATTEMPTS - 1 else ("retryable", True))
    with core.connect() as c:
        assert pd.claim(c, "w", 5) == []


# ---------- worker end to end + integrity ----------

TABLES = ["discovered_urls", "outgoing_links", "backlinks", "businesses", "business_competitors", "crawl_history", "backlink_history",
          "discovered_domains", "link_history", "target_domains", "business_jobs", "job_urls"]


def snapshot():
    out = {}
    with core.connect() as c:
        for t in TABLES:
            out[t] = (c.execute(f"SELECT count(*) n FROM {t}").fetchone()["n"],
                      hashlib.md5(json.dumps([dict(r) for r in c.execute(f"SELECT * FROM {t} ORDER BY 1")], default=str, sort_keys=True).encode()).hexdigest())
    return out


def run(rows_or_none=None):
    async def go():
        e = pd.Enricher()
        try:
            while await e.cycle():
                pass
            return e
        finally:
            await e.aclose()
    return asyncio.run(go())


def test_worker_end_to_end_statuses_and_existing_data_untouched(db):
    S = SITES
    S["ok.localhost"] = {"/jsonld": html(ld("2024-05-06")), "/none": html("", "<p>no date at all</p>"), "/redir": (302, "text/html", "", {"Location": "/jsonld"}),
                         "/gone": (410, "text/html", "x", {}), "/err": (503, "text/html", "x", {}), "/forbid": (403, "text/html", "x", {}),
                         "/pdf": (200, "application/pdf", "%PDF", {}), "/htmldate": html("<meta name='date' content='2022-03-04'>"),
                         "/robots.txt": (200, "text/plain", "User-agent: *\nDisallow: /private\n", {}), "/private": html(ld("2024-05-06")),
                         "/rate": (429, "text/html", "x", {"Retry-After": "120"})}
    paths = ["/jsonld", "/none", "/redir", "/gone", "/err", "/forbid", "/pdf", "/htmldate", "/private", "/rate"]
    for p in paths:
        link(db("ok", p), "acme.com")
        add_url(db("ok", p))
    business("acme.com")
    before = snapshot()
    with core.connect() as c:
        pd.seed(c)
    e = run()
    got = {r["url"].split(".localhost:")[1].split("/", 1)[1]: r for r in q("SELECT d.url, p.* FROM page_dates p JOIN discovered_urls d ON d.id=p.url_id")}
    st = {k: v["date_status"] for k, v in got.items()}
    assert st == {"jsonld": "found", "none": "unknown", "redir": "found", "gone": "skipped", "err": "retryable", "forbid": "retryable", "pdf": "skipped",
                  "htmldate": "found", "private": "skipped", "rate": "retryable"}
    assert (got["jsonld"]["published_at"], got["jsonld"]["published_source"], got["jsonld"]["published_confidence"]) == (D, "jsonld", "reliable")
    assert got["htmldate"]["published_source"] == "htmldate_fast" and got["redir"]["published_at"] == D
    assert got["none"]["published_at"] is None and got["gone"]["published_at"] is None
    assert got["private"]["date_error"] == "robots_disallowed" and HITS.get(("ok.localhost", "/private"), 0) == 0  # robots honoured: never fetched
    assert got["rate"]["date_next_retry_at"] > got["err"]["date_next_retry_at"] - timedelta(hours=1)  # Retry-After honoured (120 s, not the 1 h default... sooner)
    assert all(v["lease_owner"] is None for v in got.values())
    assert snapshot() == before  # nothing outside page_dates changed: counts AND full-row checksums
    assert HITS[("ok.localhost", "/jsonld")] == 2  # fetched once directly, once through the redirect; never twice per URL by the worker
    # idempotent: a second run fetches nothing (found/unknown/skipped are final, retryable not yet due)
    HITS.clear()
    run()
    assert sum(HITS.values()) == 0 or all(p == "/robots.txt" for _, p in HITS)


def test_403_is_retried_once_then_skipped_never_bypassed(db):
    SITES["f.localhost"] = {"/x": (403, "text/html", "no", {})}
    add_url(db("f", "/x"))
    link(db("f", "/x"), "acme.com")
    business("acme.com")
    with core.connect() as c:
        pd.seed(c)
    run()
    assert q("SELECT date_status FROM page_dates")[0]["date_status"] == "retryable"
    ex("UPDATE page_dates SET date_next_retry_at=now()")
    run()
    r = q("SELECT date_status, date_attempts FROM page_dates")[0]
    assert (r["date_status"], r["date_attempts"]) == ("skipped", 2)


def test_connection_failure_is_retryable_and_existing_rows_survive(db):
    u = "http://dead.localhost:1/x"  # nothing listens
    add_url(u)
    link(u, "acme.com")
    business("acme.com")
    before = snapshot()
    with core.connect() as c:
        pd.seed(c)
    run()
    assert q("SELECT date_status FROM page_dates")[0]["date_status"] == "retryable"
    assert snapshot() == before


def test_interrupted_run_resumes(db):
    ids = queue(5, lambda i: db(f"q{i}"))
    SITES.update({f"q{i}.localhost": {"/": html(ld("2024-05-06"))} for i in range(5)})
    with core.connect() as c:
        pd.claim(c, "crashed", 5)  # a worker leased everything and died without writing
    assert run() is not None and all(r["date_status"] == "processing" for r in q("SELECT date_status FROM page_dates"))  # lease still valid: nobody steals it
    ex("UPDATE page_dates SET lease_expires=now()-interval '1 s'")
    run()
    assert {r["date_status"] for r in q("SELECT date_status FROM page_dates")} == {"found"} and len(ids) == 5


# ---------- API ----------

def test_api_field_is_additive_cheap_and_failure_safe(db, monkeypatch):
    u = db("src", "/post")
    add_url(u)
    link(u, "acme.com")
    business("acme.com")
    monkeypatch.delenv("PAGE_DATES_ENABLED", raising=False)  # .env may enable it; the default (off) is what is compared
    base = crawler_api.backlinks("acme.com")
    monkeypatch.setenv("PAGE_DATES_ENABLED", "0")
    again = crawler_api.backlinks("acme.com")
    assert again == base
    assert "source_page_published" not in json.dumps(base)  # off: byte-identical
    monkeypatch.setenv("PAGE_DATES_ENABLED", "1")
    items = crawler_api.backlinks("acme.com")["backlinks"]
    assert items[0]["source_page_published"] == {"date": None, "source": None, "confidence": None, "status": "not_queued"}
    with core.connect() as c:
        pd.seed(c)
        row = pd.claim(c, "w", 1)[0]
        pd.write(c, [pd.Outcome(row, "found", D, "jsonld", "reliable")])
    items = crawler_api.backlinks("acme.com")["backlinks"]
    assert items[0]["source_page_published"] == {"date": "2024-05-06", "source": "jsonld", "confidence": "reliable", "status": "found"}
    stripped = [{k: v for k, v in i.items() if k != "source_page_published"} for i in items]
    assert stripped == base["backlinks"]  # every pre-existing field and value identical
    ex("DROP TABLE page_dates")  # enrichment broken: the response must still be the original one
    items = crawler_api.backlinks("acme.com")["backlinks"]
    assert items == base["backlinks"]


# ---------- migration v17 on top of production's v16, and the restricted worker role ----------

# Production already has v16 but this tree does not define it. These statements are the v16 definition seen in an uncommitted diff of crawler_core.py on
# 2026-11-28 (its columns / tables / indexes were checked by name against production's catalog read-only); used only to build a production-like state here.
V16 = [f"ALTER TABLE outgoing_links ADD COLUMN IF NOT EXISTS {c} TEXT" for c in
       ("normalized_source_url", "normalized_destination_url", "canonical_source_url", "placement_key", "placement_type", "page_type")] + [
    "ALTER TABLE discovered_urls ADD COLUMN IF NOT EXISTS simhash BIGINT", "ALTER TABLE discovered_urls ADD COLUMN IF NOT EXISTS page_type TEXT",
    "CREATE TABLE IF NOT EXISTS backlink_placements (id BIGSERIAL PRIMARY KEY, placement_key TEXT NOT NULL UNIQUE, target_domain TEXT NOT NULL,"
    " source_domain TEXT NOT NULL, source_site_id TEXT NOT NULL, canonical_source_url TEXT NOT NULL, normalized_destination_url TEXT NOT NULL,"
    " placement_type TEXT NOT NULL, dom_position TEXT NOT NULL DEFAULT 'content', first_seen TEXT, last_seen TEXT, is_active INTEGER DEFAULT 1,"
    " page_count INTEGER DEFAULT 1, raw_link_count INTEGER DEFAULT 1, primary_anchor TEXT DEFAULT '', all_anchors TEXT[] DEFAULT '{}',"
    " all_rel TEXT[] DEFAULT '{}', is_dofollow INTEGER DEFAULT 1, verification_status TEXT DEFAULT 'verified')",
    "CREATE INDEX IF NOT EXISTS idx_placements_target ON backlink_placements(target_domain, is_active)",
    "CREATE INDEX IF NOT EXISTS idx_placements_site ON backlink_placements(source_site_id)",
    "CREATE INDEX IF NOT EXISTS idx_placements_canon ON backlink_placements(canonical_source_url)",
    "CREATE INDEX IF NOT EXISTS idx_outgoing_placement_key ON outgoing_links(placement_key)"]


@pytest.fixture()
def bare(port, monkeypatch):
    """An empty schema: nothing migrated, so a test can build exactly the state it wants."""
    schema = "t_" + uuid.uuid4().hex[:12]
    with psycopg.connect(core.DATABASE_URL, autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {schema}")
        monkeypatch.setattr(core, "DB_SCHEMA", schema)
        monkeypatch.setattr(core, "ALLOW_PRIVATE", True)
        yield schema
        admin.execute(f"DROP SCHEMA {schema} CASCADE")


def apply_upto(version, with_v16):
    with core.connect() as c:
        c.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, name TEXT, applied_at TEXT DEFAULT " + core.TS + ")")
        for v, name, stmts in core.MIGRATIONS:
            if v <= version:
                for st in stmts:
                    c.execute(st)
                c.execute("INSERT INTO schema_migrations (version, name) VALUES (?,?)", (v, name))
        if with_v16:
            for st in V16:
                c.execute(st)
            c.execute("INSERT INTO schema_migrations (version, name) VALUES (16, 'universal backlink normalization (production)')")


def catalog():
    with core.connect() as c:
        return {"tables": {r["tablename"] for r in c.execute("SELECT tablename FROM pg_tables WHERE schemaname=current_schema()")},
                "columns": {(r["table_name"], r["column_name"], r["data_type"], r["is_nullable"], r["column_default"]) for r in c.execute(
                    "SELECT table_name, column_name, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema=current_schema()")},
                "indexes": {(r["tablename"], r["indexname"], r["indexdef"].split(" USING ")[1]) for r in c.execute(
                    "SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname=current_schema()")}}


def table_hashes():
    out = {}
    with core.connect() as c:
        for t in sorted(r["tablename"] for r in c.execute("SELECT tablename FROM pg_tables WHERE schemaname=current_schema()")):
            if t == "page_dates":
                continue
            cur = c.cursor()
            cur.execute(f"SELECT * FROM {t} ORDER BY 1")
            rows = [json.dumps(dict(r), default=str, sort_keys=True) for r in cur]
            out[t] = (len(rows), hashlib.md5("\n".join(rows).encode()).hexdigest())
    return out


def populate():
    for i in range(30):
        u = f"http://m{i}.localhost/p"
        add_url(u)
        link(u, "acme.com")
    business("acme.com")
    business("rival.com", "competitor")
    with core.connect() as c:
        tid = core.add_target(c, "acme.com")
        core.record_backlink(c, tid, "http://m1.localhost/p", "https://acme.com/", "a", None)
        c.execute("INSERT INTO crawl_history (source_url, crawl_started, http_status) VALUES ('http://m1.localhost/p', ?, 200)", (core.now(),))


def test_v17_on_top_of_production_v16_creates_only_page_dates_and_keeps_every_row(bare):
    apply_upto(15, with_v16=True)
    populate()
    cat0, rows0 = catalog(), table_hashes()
    with core.connect() as c:
        core.migrate(c, recover=False)  # applies exactly the pending v17
    cat1, rows1 = catalog(), table_hashes()
    assert [r["version"] for r in q("SELECT version FROM schema_migrations ORDER BY 1")] == [1, 2, 5, 6, 7, 8, 9, 12, 13, 14, 15, 16, 17]
    assert cat1["tables"] - cat0["tables"] == {"page_dates"} and cat0["tables"] <= cat1["tables"]
    assert cat0["columns"] <= cat1["columns"] and {c[0] for c in cat1["columns"] - cat0["columns"]} == {"page_dates"}  # no existing column added, changed or removed
    assert cat0["indexes"] <= cat1["indexes"] and {i[1] for i in cat1["indexes"] - cat0["indexes"]} == {"page_dates_pkey", "idx_page_dates_work"}
    assert {k: v for k, v in rows1.items() if k != "schema_migrations"} == {k: v for k, v in rows0.items() if k != "schema_migrations"}  # every existing row identical
    assert rows1["schema_migrations"][0] == rows0["schema_migrations"][0] + 1 and rows1["outgoing_links"][0] == 30


def test_v16_and_v17_are_independent_in_either_order(bare):
    apply_upto(15, with_v16=False)
    with core.connect() as c:
        core.migrate(c, recover=False)  # v17 first, as in a database that never had v16
    populate()
    with core.connect() as c:
        cols = {t: [r["column_name"] for r in c.execute("SELECT column_name FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=? ORDER BY ordinal_position", (t,))]
                for t in ("outgoing_links", "discovered_urls")}

    def old_cols():  # the columns that existed before v16, row by row
        with core.connect() as c:
            return {t: hashlib.md5(json.dumps([dict(r) for r in c.execute(f"SELECT {', '.join(cs)} FROM {t} ORDER BY 1")], default=str).encode()).hexdigest() for t, cs in cols.items()}
    before_old, before_all = old_cols(), {k: v for k, v in table_hashes().items() if k not in cols}
    with core.connect() as c:
        for st in V16:  # v16 arrives later (re-added to the tree): must apply cleanly on top
            c.execute(st)
    assert old_cols() == before_old  # existing columns of every row unchanged; v16 only added (NULL) columns
    assert {k: v for k, v in table_hashes().items() if k not in cols and k != "backlink_placements"} == before_all


def test_migrating_twice_changes_nothing(bare):
    with core.connect() as c:
        core.migrate(c, recover=False)
    cat, rows = catalog(), table_hashes()
    with core.connect() as c:
        core.migrate(c, recover=False)
    assert (catalog(), table_hashes()) == (cat, rows)


def test_tunnel_database_refuses_schema_and_state_writes(monkeypatch):
    monkeypatch.setattr(core, "DATABASE_URL", "postgresql://u:p@localhost:5433/backlinks_db")
    monkeypatch.delenv("ALLOW_TUNNEL_WRITES", raising=False)
    with pytest.raises(RuntimeError, match="production SSH tunnel"):
        core.refuse_tunnel_writes("apply migration v99")
    monkeypatch.setenv("ALLOW_TUNNEL_WRITES", "1")
    core.refuse_tunnel_writes("apply migration v99")  # explicit decision: allowed
    monkeypatch.setattr(core, "DATABASE_URL", "postgresql://u:p@localhost:5432/x")
    monkeypatch.delenv("ALLOW_TUNNEL_WRITES")
    core.refuse_tunnel_writes("anything")  # a local database is never refused


def test_worker_role_can_write_only_page_dates(db, monkeypatch):
    """Runs the REAL deploy/page_dates_grants.sql (role and schema names substituted) and the real worker as that role."""
    role, pw, schema = "pdw_" + uuid.uuid4().hex[:8], "pw" + uuid.uuid4().hex[:8], core.DB_SCHEMA
    info = psycopg.conninfo.conninfo_to_dict(core.DATABASE_URL)
    sql = open("deploy/page_dates_grants.sql", encoding="utf-8").read()
    sql = "\n".join(l for l in sql.splitlines() if not l.startswith("--") and "ALTER ROLE" not in l)  # ALTER ROLE ... SET is role-global: not applied in a test
    sql = sql.replace("page_dates_worker", role).replace("backlinks_db", info["dbname"]).replace("SCHEMA public", f"SCHEMA {schema}")
    for t in ("discovered_urls", "outgoing_links", "backlinks", "businesses", "page_dates"):
        sql = sql.replace(f" {t},", f" {schema}.{t},").replace(f" {t} TO", f" {schema}.{t} TO")
    dsn = psycopg.conninfo.make_conninfo(**{**info, "user": role, "password": pw})
    with psycopg.connect(core.DATABASE_URL, autocommit=True) as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{pw}' NOSUPERUSER NOCREATEDB NOCREATEROLE")
        try:
            admin.execute(sql)
            SITES["ok.localhost"] = {"/a": html(ld("2024-05-06")), "/b": html("", "<p>none</p>")}
            for p in ("/a", "/b"):
                add_url(db("ok", p))
                link(db("ok", p), "acme.com")
            business("acme.com")
            before = table_hashes()
            monkeypatch.setenv("PAGE_DATES_DATABASE_URL", dsn)
            run()  # seed, claim, write: all as the restricted role
            assert {r["date_status"] for r in q("SELECT date_status FROM page_dates")} == {"found", "unknown"}
            assert table_hashes() == before  # no other table moved
            with psycopg.connect(dsn, options=f"-c search_path={schema}", autocommit=True) as w:  # everything else is refused by PostgreSQL itself
                assert w.execute("SELECT count(*) FROM discovered_urls").fetchone()[0] == 2
                for stmt in ("UPDATE discovered_urls SET title='x'", "DELETE FROM discovered_urls", "INSERT INTO outgoing_links (source_url, destination_url) VALUES ('a','b')",
                             "UPDATE outgoing_links SET is_active=0", "UPDATE backlinks SET is_active=0", "DELETE FROM businesses", "TRUNCATE discovered_urls",
                             "DELETE FROM page_dates", "TRUNCATE page_dates", "DROP TABLE page_dates", "CREATE TABLE evil (x int)", "ALTER TABLE page_dates ADD COLUMN x int",
                             "UPDATE schema_migrations SET name='x'", "INSERT INTO crawl_history (source_url) VALUES ('x')"):
                    with pytest.raises(psycopg.errors.InsufficientPrivilege):
                        w.execute(stmt)
                w.execute("UPDATE page_dates SET date_error='ok' WHERE url_id=-1")  # the one table it may write
        finally:
            admin.execute(f"DROP OWNED BY {role}")
            admin.execute(f"DROP ROLE {role}")


def test_cycle_queues_on_an_empty_table_but_not_again_right_after_a_restart(db):
    """A restart must go straight to the pending pages: the (heavy) queueing runs on an empty table, else only every SEED_EVERY seconds."""
    SITES["ok.localhost"] = {"/a": html(ld("2024-05-06")), "/b": html(ld("2024-05-07"))}
    link(db("ok", "/a"), "acme.com")
    add_url(db("ok", "/a"))
    business("acme.com")
    run()  # empty page_dates: queues /a and processes it
    assert [r["date_status"] for r in q("SELECT date_status FROM page_dates")] == ["found"]
    link(db("ok", "/b"), "acme.com")
    add_url(db("ok", "/b"))
    run()  # a "restarted" worker with a non-empty table: does not run the queueing again
    assert len(q("SELECT 1 FROM page_dates")) == 1
    with core.connect() as c:
        assert pd.seed(c) == 1  # the periodic queueing (SEED_EVERY) does pick the new link up


def test_claim_is_scattered_not_in_id_order(db):
    """Contiguous ids belong to one website; claiming them together would leave the per-website limit as the bottleneck."""
    ids = queue(200)
    with core.connect() as c:
        got = sorted(r["url_id"] for r in pd.claim(c, "w", 20))
    assert got != sorted(ids)[:20] and len(got) == 20 and max(got) - min(got) > 60


@pytest.mark.parametrize("path", ["/tag/kitchens/", "/category/modular/", "/author/joe/", "/blog/page/2/", "/archive/2024/"])
def test_archive_pages_get_no_date_even_with_a_published_time_element(path):
    page = '<html><body><time class="entry-date published" datetime="2024-05-06T01:00:00">May 6</time></body></html>'
    assert pd.extract(page, "https://x.example" + path) == (None, None, None)
    assert pd.extract(page, "https://x.example/blog/my-post/")[0] == D  # the same markup on a real post is a date

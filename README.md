# Backlink Finder & Checker (backend)

Database-first, multi-source backlink backend: FastAPI + async SQLAlchemy 2.0 + asyncpg + PostgreSQL.
`GET` routes read PostgreSQL only. `POST /discovery/onboard` is the only route that can call external providers.

## Setup (Windows / PowerShell)

```powershell
# 1. PostgreSQL (local). Create the databases
psql -U postgres -c "CREATE DATABASE backlink_finder;"
psql -U postgres -c "CREATE DATABASE backlink_finder_test;"   # tests TRUNCATE tables; name must contain 'test'

# 2. Dependencies
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

# 3. Config
copy .env.example .env      # then edit; .env is git-ignored

# 4. Migrations
.venv\Scripts\python.exe -m alembic upgrade head

# 5. Run  (Swagger: http://localhost:8000/docs)
.venv\Scripts\python.exe -m uvicorn app.main:app --reload --port 8000

# 6. Tests (mocked providers, no API credits)
.venv\Scripts\python.exe -m pytest -q
```

The database URL is read **only** from `BF_DATABASE_URL` (never a generic `DATABASE_URL`).
Tests use `BF_TEST_DATABASE_URL` (default `.../backlink_finder_test`) and refuse non-local hosts.

## Try it

```powershell
curl -X POST http://localhost:8000/discovery/onboard -H "content-type: application/json" -d '{"url":"https://codigix.co"}'
# Every GET takes only a domain or URL plus page / page_size, and reads PostgreSQL only.
curl "http://localhost:8000/backlinks/codigix.co?page=1&page_size=20"
curl "http://localhost:8000/backlinks/codigix.co/referring-domains"
```

## How sync works

- Onboard: normalize (public-suffix aware) -> get-or-create business (unique `normalized_domain`) ->
  atomic claim (`UPDATE ... WHERE due AND not syncing ... RETURNING`) -> providers called concurrently, no DB
  transaction open -> each provider's result persisted in its own transaction (bulk `INSERT .. ON CONFLICT`).
- Fresh data (`next_refresh_at` in the future): returned from PostgreSQL, zero provider calls.
- Due (default 18 days, `BACKLINK_REFRESH_INTERVAL_DAYS`): refresh; only new fingerprints are inserted,
  existing ones get `last_seen` and a new observation, missing links are **never** deleted.
- OpenPageScore is skipped on refresh until `OPENPAGESCORE_REFRESH_DAYS` (90) passed: its data is quarterly.
- All providers failed: HTTP 502, `status=failed`, `last_successful_sync_at` unchanged, 30 min cooldown.
  Some failed: `status=partial`, results kept, retry after 6 h.
- Link identity (fingerprint, unique in DB) = normalized source URL + destination URL + link type. Follow/anchor
  are not part of it (they vary by provider/time) and are tracked in `backlink_observations`.

## Layout

`app/api/routes` (HTTP) · `app/services` (logic) · `app/repositories` (SQL) · `app/integrations` (providers)
· `app/models` · `app/schemas` · `app/utils` · `alembic/` · `tests/`

## Phase 2: business intelligence -> Keenable -> Crawlee

```powershell
# 1. queue the work (HTTP 202, returns immediately)
curl -X POST http://localhost:8000/discovery/pipeline/codigix.co/start
# 2. run the worker in a second terminal (does all the slow work; Ctrl+C is safe, leases recover)
.venv\Scripts\python.exe -m app.workers.crawlee_worker
# 3. watch it (PostgreSQL only)
curl http://localhost:8000/discovery/pipeline/codigix.co/status
curl "http://localhost:8000/discovery/pipeline/codigix.co/urls?page=1&page_size=20"
curl http://localhost:8000/discovery/pipeline/codigix.co/jobs
curl "http://localhost:8000/backlinks/codigix.co"      # crawler results appear here, next to APIBacklinks results
```

Flow: read the site (homepage + about/services/products/industries/case studies via nav links + sitemaps, bounded)
-> LLM builds a versioned profile (evidence quotes are verified against the fetched text; if the LLM fails twice or no
key is set, a rule-based profile from built-in word lists + `DISCOVERY_CUSTOM_KEYWORDS` is used) -> LLM writes
<= `DISCOVERY_MAX_SEARCH_QUERIES` queries (templates top up) -> Keenable results become discovered pages -> persistent
crawl queue -> Crawlee fetches, extracts real hyperlinks to the business, follows links to `CRAWLEE_MAX_CRAWL_DEPTH`.

- Queue = PostgreSQL (`crawl_queue`, one row per business+canonical URL). Leasing is `UPDATE .. FOR UPDATE SKIP LOCKED`,
  fair across businesses, polite per domain. Expired leases are recovered (and count toward the retry limit).
  Newly found links go to this DB queue (not Crawlee's in-memory one) so they survive restarts.
- A found link merges into an existing APIBacklinks record when it is the same source page -> destination (same
  fingerprint); provider attribution (`backlink_sources`) and every observation are kept. Several *different* links from one
  page to the same destination get occurrence-specific fingerprints, and an existing record whose anchor cannot be matched
  is left alone (never marked lost) rather than merged blindly.
- Status: `new` (stored, never crawled) / `active` (seen on the live page) / `lost` (previously active, page loaded fine, link
  gone) / `unknown` (page could not be verified, or a never-confirmed link is absent). A provider omitting a link or Keenable not
  returning a page never changes status. `published_at` is the article date from page metadata (NULL if unknown); crawl
  discovery/verification times are separate columns.
- Safety: every request and redirect hop is DNS-checked and must be public (no localhost/private/link-local/metadata);
  robots.txt is respected; no anti-bot bypassing. Website text is treated as untrusted data in prompts.
- On this Windows machine Crawlee's `impit` DLL is blocked by Application Control; `app/crawler/compat.py` stubs it and
  Crawlee uses its httpx client (the stub is a no-op where `impit` loads).

### Continuous loop (batches)

The worker never stops after the first results. Per business, the **coordinator** (stateless; all state in PostgreSQL) does:
pick the next unused query (exact-name mentions first, then name+service, industry, secondary industries, resources,
directories, publications) -> **batch** N: Keenable (up to `DISCOVERY_RESULTS_PER_QUERY`=50) -> dedupe -> queue (every
URL carries `batch_id`, and so does everything crawled from it) -> Crawlee crawls to depth -> the batch completes only when no
job descended from it is pending/leased/running/retry_wait (checked under a row lock; `retry_wait` is *not* terminal) ->
next query. When the query list is used up the LLM writes new ones from the profile (told what was used and which
categories are thin; near-duplicates and off-profile queries are rejected; templates top up).

- Safeguards: unique query fingerprints per profile version, unique URLs/queue rows/backlinks, `DISCOVERY_MAX_QUERIES_PER_PROFILE`,
  `KEENABLE_DAILY_REQUEST_LIMIT`, `CRAWLEE_MAX_PAGES_PER_BUSINESS`, per-domain cap, provider-error backoff (5 min doubling to 6 h),
  auth/credit errors stop the loop (`ERROR`, fix then `POST .../resume`), and `DISCOVERY_MAX_EMPTY_BATCHES` consecutive batches
  with no new URL -> `EXHAUSTED` (business stays active; a new profile version, scheduled rediscovery, or `resume` restarts it).
- Control: `POST /discovery/pipeline/{d}/pause` (current batch finishes, no new search), `.../resume`, `GET .../batches`,
  `GET .../status` (batch counters, current query, `next_batch_status`).
- Restart: kill the worker any time; leases expire and are recovered, an open batch continues, batch numbers never restart.

Index benchmark (scratch DB, never production): `.venv\Scripts\python.exe scriptsenchmark_queries.py 500000`.

## Limitations

- Crawlee's own `enqueue_links` is not used: discovery goes through the DB queue (restartable, deduplicated, fair).
- JavaScript rendering (Playwright) is implemented behind `CRAWLEE_PLAYWRIGHT_ENABLED` and has not been run live.
- Redirect/shortener links (bit.ly -> your site) are not detected as backlinks; only direct hyperlinks are.
- Rediscovery with an unchanged profile re-runs old queries only after `DISCOVERY_SEARCH_REFRESH_DAYS`.
- Deep OFFSET pagination is still O(offset); keyset pagination was evaluated but not added (API format unchanged).
- Onboarding (APIBacklinks) is synchronous: the request waits for providers.
- Sitewide detection needs `CRAWLEE_SITEWIDE_THRESHOLD` (3) repeats of a header/footer/nav/sidebar link from one domain.
- Fingerprint note: link type `href`/`anchor`/`text` are treated as `a`, matching what APIBacklinks returns.

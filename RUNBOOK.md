# Backlink Finder: Runbook (run it locally or on a server)

This file explains how to start the whole system, run the workers and the API, and operate it day to day.
It is the operating manual. `README.md` explains how the code works.

Everything below was checked against the code in this repository (branch `5-web_search`). Two parts could not be
tested on a real Linux server from the machine this was written on: the systemd units and the nginx config in
section 10. They are standard templates; test them on a staging machine and run the checklist in 10.9 before relying on them.

---

## 1. What the system is

Two programs and one database. There is nothing else to install: no Redis, no Celery, no message broker.

| Piece | Command | What it does |
|---|---|---|
| **PostgreSQL** | (service) | Stores everything: businesses, backlinks, the crawl queue, scheduler state. It is also the job queue. |
| **API** | `python -m uvicorn app.main:app` | HTTP interface. Reads the database. Only *queues* work; never does slow work itself. |
| **Worker** | `python -m app.workers.crawlee_worker` | Does all the slow work in a loop: business profile (LLM), Keenable searches, Crawlee crawling, backlink extraction and verification, competitor sync, rediscovery. |

```
 you / frontend --HTTP--> API ----------> PostgreSQL <---------- Worker(s) --> Anthropic (LLM)
                                              ^                       |------> Keenable (search)
                                              |                       |------> the open web (Crawlee)
                       scheduler decides who may work (inside the worker's loop)
```

The worker is the engine. If the API is up but no worker runs, nothing is discovered or crawled.

**The central scheduler** lives inside the worker. A business may only do pipeline work (profile, search, crawl)
while it holds an *execution turn* (a 3-hour budget of active time). Capacity is limited by
`SCHEDULER_MAX_ACTIVE_BUSINESSES`. Admins can set priorities, slots, blocks and pause/hold businesses through the
`/admin/scheduler` API (section 8).

---

## 2. Requirements

- Python **3.12** (3.12.10 was used)
- PostgreSQL **14 or newer** (PostgreSQL 18 was used locally)
- Internet access from the worker (Anthropic, Keenable, and the websites it crawls)
- API keys (see section 4): Keenable, Anthropic, APIBacklinks
- Optional: Chromium for Playwright (only if `CRAWLEE_PLAYWRIGHT_ENABLED=true`)

---

## 3. Local setup (Windows / PowerShell)

Run all commands from the project folder, `C:\Users\User\Desktop\Backlink-Crawling`.

```powershell
# 1. Databases (the test database name must contain "test": tests TRUNCATE tables)
psql -U postgres -c "CREATE DATABASE backlink_finder;"
psql -U postgres -c "CREATE DATABASE backlink_finder_test;"

# 2. Python environment
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

# 3. Configuration
copy .env.example .env          # then edit .env (section 4). .env is git-ignored.

# 4. Create / update the tables
.venv\Scripts\python.exe -m alembic upgrade head

# 5. Start the API   (terminal 1)   docs: http://localhost:8000/docs
.venv\Scripts\python.exe -m uvicorn app.main:app --port 8000

# 6. Start the worker (terminal 2)  Ctrl+C stops it safely
.venv\Scripts\python.exe -m app.workers.crawlee_worker
```

Linux or macOS: the same, with `.venv/bin/python` instead of `.venv\Scripts\python.exe` and `cp` instead of `copy`.

Optional, only if you set `CRAWLEE_PLAYWRIGHT_ENABLED=true` (renders JavaScript-only pages):

```powershell
.venv\Scripts\python.exe -m playwright install chromium
```

On Windows, Crawlee's `impit` library can be blocked by Application Control. The project already handles this
(`app/crawler/compat.py` replaces it with a stub and Crawlee uses its httpx client), so you do nothing.

### Quick start: first business

```powershell
# Use curl.exe in PowerShell ("curl" is an alias for Invoke-WebRequest there)
curl.exe -X POST http://localhost:8000/discovery/pipeline/codigix.co/start
curl.exe http://localhost:8000/discovery/pipeline/codigix.co/status
curl.exe "http://localhost:8000/backlinks/codigix.co?page=1&page_size=20"
```

`/start` creates the business if needed and queues its profile job. The worker picks it up within a few seconds.

---

## 4. Configuration (`.env`)

Settings come from environment variables or the `.env` file in the working directory. Real environment variables
win over `.env`. Never commit `.env`.

### 4.1 Required

| Variable | Meaning |
|---|---|
| `BF_DATABASE_URL` | `postgresql+asyncpg://USER:PASSWORD@HOST:5432/backlink_finder`. Migration role (`bf_migrate`), used by Alembic only. A generic `DATABASE_URL` is deliberately ignored. |
| `API_DATABASE_URL` / `WORKER_DATABASE_URL` | Required. Roles `bf_api` / `bf_worker`. The API and worker exit with a clear error if missing, or if they point at `postgres` or the `BF_DATABASE_URL` role. Install monitoring functions once per DB: `psql -U postgres -d backlink_finder -f scripts/db_monitoring.sql`. |
| `KEENABLE_API_KEY` (and `KEENABLE_API_KEY1`, `2`, ...) | Web search. Keys are tried in order; a key without credits is skipped for 10 minutes. |
| `ANTHROPIC_API_KEY`, `CLAUDE_MODEL`, `LLM_PROVIDER=anthropic` | Business profiling and query generation. Without a key a rule-based fallback profile is used. |
| `API_BACKLINKS_KEY1`, `API_BACKLINKS_KEY2`, ... | APIBacklinks (paid per call). Used by `POST /discovery/onboard` and by competitor sync. |

### 4.2 Scheduler (new; **not yet in `.env.example`**, add these)

| Variable | Default | Meaning |
|---|---|---|
| `SCHEDULER_ENABLED` | `true` | `false` = old behaviour: every business runs at once, no turns. |
| `SCHEDULER_MAX_ACTIVE_BUSINESSES` | `10` | How many businesses may hold a turn at once. More businesses than this wait their turn. |
| `SCHEDULER_TURN_SECONDS` | `10800` | Active time per turn (3 hours). |
| `SCHEDULER_TIMEZONE` | `UTC` | How naive (no `Z`/offset) datetimes sent to the admin API are read. |
| `SCHEDULER_ADMIN_TOKEN` | unset | Secret for `/admin/scheduler/*`. **Unset = those routes return 403.** |

Generate a token:

```powershell
.venv\Scripts\python.exe -c "import secrets; print(secrets.token_urlsafe(32))"
```

Send it on every admin call as the header `X-Admin-Token: <value>`.

### 4.3 Useful tuning (all optional)

| Variable | Default | Meaning |
|---|---|---|
| `KEENABLE_DAILY_REQUEST_LIMIT` | 200 | Max Keenable searches started per UTC day (all businesses). |
| `DISCOVERY_RESULTS_PER_QUERY` | 50 | Results per search (a "batch"). |
| `CRAWLEE_MAX_PAGES_PER_BATCH` | unset (falls back to `CRAWLEE_MAX_PAGES_PER_BUSINESS`, 500) | Page budget of one batch. |
| `CRAWLEE_MAX_CONCURRENCY` | 10 | Parallel page fetches in one worker. |
| `CRAWLEE_MAX_REQUESTS_PER_MINUTE` | 120 | Crawl rate cap. |
| `CRAWLEE_RESPECT_ROBOTS_TXT` | true | Leave on. |
| `CRAWLEE_PLAYWRIGHT_ENABLED` | false | JS rendering fallback (needs Chromium). |
| `WORKER_POLL_SECONDS` | 5 | Worker sleep when idle. |
| `DB_POOL_SIZE` / `DB_MAX_OVERFLOW` | 10 / 10 | Database connections **per process** (see 10.5). |
| `BACKLINK_REFRESH_INTERVAL_DAYS` | 18 | APIBacklinks re-sync interval. |
| `CRAWLEE_RECRAWL_DAYS` | 30 | Re-crawl of finished pages. |
| `DISCOVERY_SEARCH_REFRESH_DAYS` | 30 | Profile re-read / rediscovery interval. |
| `DISCOVERY_QUERY_COOLDOWN_HOURS` | 168 | A used query may run again after this. |
| `CRAWLER_ADDITIONAL_EXCLUDED_PATHS` | empty | Extra URL path rules, comma separated, e.g. `/activity,/dashboard`. |
| `LOG_LEVEL` | INFO | |

`app/core/config.py` is the complete list.

---

## 5. Database migrations

```powershell
.venv\Scripts\python.exe -m alembic current          # which revision the DB is at
.venv\Scripts\python.exe -m alembic upgrade head     # apply everything new
.venv\Scripts\python.exe -m alembic downgrade 0017   # undo only the scheduler (0018)
```

Rules:

1. **Migrate before you start new code.** The worker and the API need migration `0018` (scheduler tables). Without
   it the worker crashes on its first tick and `/admin/scheduler` fails with `relation "execution_turns" does not exist`.
2. Stop the worker before migrating a database that has live data, take a backup first (10.7), then migrate, then start.
3. Migration `0018` only adds tables and fills `business_schedule` for existing businesses. It deletes nothing.
4. A brand-new empty database upgrades cleanly from `0001` to `0018`. If an upgrade ever fails halfway,
   do **not** just re-run it on the same database: migration `0016` commits part of its work early, so a re-run
   fails with `relation "business_gap_snapshots" already exists`. Restore the backup, or use a fresh database.

---

## 6. Starting and stopping

### 6.1 Start order

1. PostgreSQL
2. `alembic upgrade head`
3. API
4. One or more workers

### 6.2 API

```powershell
.venv\Scripts\python.exe -m uvicorn app.main:app --port 8000                     # local, one process
.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8010 --workers 2   # server, behind nginx
```

Do not use `--reload` on a server. There is no `/health` route; `GET /businesses?page_size=1` is a cheap liveness check.

### 6.3 Workers

```powershell
.venv\Scripts\python.exe -m app.workers.crawlee_worker
```

- **You can run several workers** (open another terminal and run the same command). All claims are atomic in
  PostgreSQL, so workers never take the same job. The scheduler uses a database lock, so two workers never
  over-allocate capacity.
- Total crawl speed grows with the worker count, but the Keenable daily limit and `SCHEDULER_MAX_ACTIVE_BUSINESSES`
  still apply to the whole system.
- At start the worker checks the Crawlee configuration and refuses to start on a version mismatch
  (`FATAL crawler configuration error`).
- It logs one JSON object per line to the console. Look for `"worker started"`.

### 6.4 Stopping

- Local: `Ctrl+C` in the worker terminal. In-flight pages go back to the queue; nothing is lost.
- Linux: `SIGTERM` does the same (systemd `stop` sends it).
- A hard kill is also safe: leases expire after 5 minutes (crawl) or 15 minutes (profile jobs) and are recovered
  automatically. Time the system was down is **not** charged to business turns.

### 6.5 Restart after code changes

Stop the worker, run migrations if the release has new ones, start the worker. The API can be restarted independently.

---

## 7. How to use it (API cheat sheet)

Base URL `http://localhost:8000`. Interactive docs at `/docs`. A "domain" can be `codigix.co` or `https://codigix.co`.
The admin API has **no** public frontend contract; the others are the product API.

### 7.1 Businesses

| Call | Meaning |
|---|---|
| `POST /discovery/onboard` body `{"url":"https://example.com"}` | Creates the business and pulls backlinks from APIBacklinks + OpenPageScore **inside the request** (can take several seconds, uses paid credits). Does **not** start crawling. |
| `POST /discovery/pipeline/{domain}/start` | Queues profile -> Keenable -> crawl for the business (HTTP 202). Idempotent. **This is what starts discovery.** |
| `GET /businesses` | All businesses, newest first. |
| `DELETE /businesses/{domain}` | **Destructive.** Deletes the business and all its data. No undo. |
| `POST /businesses/{domain}/target-domains` | Declare extra domains owned by the business (links to them count as backlinks). |
| `GET /businesses/{domain}/target-domains` | List them. |

Normal flow for a new business: `onboard` (optional, gets provider data) then `pipeline/{domain}/start`.

### 7.2 Watching a business

| Call | Meaning |
|---|---|
| `GET /discovery/pipeline/{domain}/status` | Progress, current batch, current query, pipeline state. |
| `GET /discovery/pipeline/{domain}/batches` | One row per search query and its results. |
| `GET /discovery/pipeline/{domain}/urls` | Discovered URLs and their crawl state. |
| `GET /discovery/pipeline/{domain}/jobs` | Profile job history. |
| `GET /backlinks/{domain}` | Stored backlinks (`page`, `page_size`). |
| `GET /backlinks/{domain}/referring-domains` | Referring domains. |

### 7.3 Controlling a business's discovery loop

| Call | Meaning |
|---|---|
| `POST /discovery/pipeline/{domain}/pause` | No new searches (current batch finishes). Stays paused until `/resume`. |
| `POST /discovery/pipeline/{domain}/resume` | Resume a paused / errored / exhausted loop. **Needed after a Keenable authentication or credit error** (state `ERROR`). |

### 7.4 Competitors and seeds

| Call | Meaning |
|---|---|
| `POST /businesses/{domain}/competitors` body `{"competitor_domains":["a.com","b.com"]}` | Adds competitors; their backlinks are fetched in the background by the worker (needs `API_BACKLINKS_KEY*`). |
| `GET /businesses/{domain}/competitors` | List. |
| `DELETE /businesses/{domain}/competitors/{competitor}` | Remove. |
| `GET /businesses/{domain}/backlink-gap` | Backlink gap versus competitors. |
| `GET /competitors/{competitor}/backlinks` and `/referring-domains` | Stored competitor data. |
| `POST /api/v1/backlinks/seed-urls` body `{"target_domain":"codigix.co","seed_urls":["https://site.com/page"]}` | Crawl these pages first for links to the target. |

---

## 8. Scheduler administration

Every call needs the header `X-Admin-Token: <SCHEDULER_ADMIN_TOKEN>`. Times are ISO-8601; use a `Z` suffix for UTC.
PowerShell examples (set once: `$h = @{"X-Admin-Token"="YOUR_TOKEN"}`):

```powershell
# What is running right now: capacity, turns, slots, blocks
Invoke-RestMethod http://localhost:8000/admin/scheduler -Headers $h

# Every business: priority, held, turn status, remaining seconds
Invoke-RestMethod http://localhost:8000/admin/scheduler/businesses -Headers $h

# History of one business (turns + events)
Invoke-RestMethod http://localhost:8000/admin/scheduler/businesses/codigix.co/turns -Headers $h

# Give a business priority (higher beats lower; null clears it)
Invoke-RestMethod -Method Post http://localhost:8000/admin/scheduler/businesses/codigix.co/priority -Headers $h -ContentType application/json -Body '{"priority":10}'

# Pause (hold) / resume a business
Invoke-RestMethod -Method Post http://localhost:8000/admin/scheduler/businesses/codigix.co/pause  -Headers $h
Invoke-RestMethod -Method Post http://localhost:8000/admin/scheduler/businesses/codigix.co/resume -Headers $h
```

| Endpoint | Purpose |
|---|---|
| `POST /admin/scheduler/slots` `{"starts_at","ends_at","capacity","note"}` | Create a time slot. |
| `PATCH /admin/scheduler/slots/{id}` | Change times / capacity / note. |
| `POST /admin/scheduler/slots/{id}/assign` `{"domains":["a.com"]}` | Assign businesses. A business with an assignment runs **only** inside its assigned, unblocked slots. |
| `DELETE /admin/scheduler/slots/{id}/assign/{domain}` | Remove an assignment (the business goes back to automatic 24/7). |
| `POST /admin/scheduler/blocks` `{"starts_at","ends_at","slot_id"?,"note"}` | Block a time range. No `slot_id` = nothing runs. With `slot_id` = that slot is blocked and its assignments move to the next free slot. |
| `DELETE /admin/scheduler/blocks/{id}` | Unblock. |

How it behaves:

- **No slots configured = automatic 24/7.** Nobody has to create a slot for the crawler to run.
- Each business gets up to 3 hours of *active* time per turn. Time spent waiting, paused, blocked or while no worker runs is not charged.
- A higher priority displaces only as many lower-priority businesses as it needs. Equal priority never interrupts.
- A business that yields finishes its in-flight requests first (up to a few minutes), saves its place, and later continues on the same turn with the remaining time.
- A business with nothing to do (waiting for a retry, in search backoff, or the Keenable daily limit is reached) gives its seat back.
- A held business (`/pause`) is never scheduled automatically. This is separate from the discovery `pause` in 7.3; if a business seems stuck, check both.

---

## 9. Day-to-day operations

### 9.1 Is it healthy?

```powershell
Invoke-RestMethod http://localhost:8000/admin/scheduler -Headers $h        # turns, capacity
curl.exe http://localhost:8000/discovery/pipeline/codigix.co/status
```

Or ask the database directly:

```sql
-- who holds a seat now
SELECT b.normalized_domain, t.status, t.reason, t.stage, round(t.used_s) used, round(t.budget_s - t.used_s) remaining
FROM execution_turns t JOIN businesses b ON b.id = t.business_id WHERE t.status IN ('active','draining','paused');
-- Keenable searches started today (compare with KEENABLE_DAILY_REQUEST_LIMIT)
SELECT count(*) FROM discovery_batches WHERE started_at >= date_trunc('day', now());
-- crawl queue by state
SELECT status, count(*) FROM crawl_queue GROUP BY 1;
-- businesses in a stuck pipeline state
SELECT b.normalized_domain, ps.status, ps.reason FROM pipeline_states ps JOIN businesses b ON b.id = ps.business_id WHERE ps.status <> 'RUNNING';
```

### 9.2 Common tasks

| Task | How |
|---|---|
| Add a business and start crawling | `POST /discovery/pipeline/{domain}/start` |
| Get provider backlinks for it too | `POST /discovery/onboard` (paid) |
| Make one business go first | `POST /admin/scheduler/businesses/{domain}/priority` `{"priority":10}` |
| Stop a business for now | `POST /admin/scheduler/businesses/{domain}/pause` (and `/resume` later) |
| Recover after Keenable key / credit problem | Fix the key in `.env`, restart workers, then `POST /discovery/pipeline/{domain}/resume` |
| Run more crawling in parallel | Start another worker process |
| Reduce load | Lower `CRAWLEE_MAX_CONCURRENCY` / `SCHEDULER_MAX_ACTIVE_BUSINESSES`, restart workers |
| Block crawling during a maintenance window | `POST /admin/scheduler/blocks` with no `slot_id` |
| Test without the scheduler | `SCHEDULER_ENABLED=false` (restart worker) |

### 9.3 Costs and limits to keep in mind

- Each Keenable search is one request against `KEENABLE_DAILY_REQUEST_LIMIT`. A busy business can use many per hour.
- Each new profile or rediscovery calls Anthropic.
- `POST /discovery/onboard` and competitor sync call APIBacklinks (paid per call). Do not let outside clients call
  onboard in a loop.
- The crawler respects `robots.txt`, blocks private/internal addresses, and throttles per domain. Do not bypass these.

### 9.4 Tests

```powershell
.venv\Scripts\python.exe -m pytest -q                         # full suite, about 10 minutes
.venv\Scripts\python.exe -m pytest tests\test_scheduler.py -q # scheduler only, about 20 seconds
```

Tests use the database named by `BF_TEST_DATABASE_URL` (default `backlink_finder_test` on localhost) and **drop and
rebuild its schema**. They refuse any non-local host or any name without "test". Never point that variable at real data.
Tests call no paid APIs. Do not run two test runs at the same time (they share the test database).

---

## 10. Running on a server (Linux)

These steps assume Ubuntu 22.04 or newer with root/sudo access. Adapt names to your server. **Check the
current state of your server first and take a backup before changing anything**; the existing server may run an
older version of this system.

### 10.1 Packages

```bash
sudo apt update
sudo apt install -y python3.12 python3.12-venv postgresql nginx git
```

If `python3.12` is not available on your release, install it from the deadsnakes PPA or use the version your
distribution ships only if it is 3.12.

### 10.2 Database

```bash
sudo -u postgres psql -c "CREATE USER bf WITH PASSWORD 'CHANGE_ME';"
sudo -u postgres psql -c "CREATE DATABASE backlink_finder OWNER bf;"
```

Use the password in `BF_DATABASE_URL`. Keep PostgreSQL listening on localhost unless you need remote access.

### 10.3 Code, environment and configuration

```bash
sudo useradd --system --create-home --shell /usr/sbin/nologin bf
sudo mkdir -p /opt/backlink-finder && sudo chown bf:bf /opt/backlink-finder
sudo -u bf git clone <YOUR_REPO_URL> /opt/backlink-finder
cd /opt/backlink-finder
sudo -u bf git checkout <BRANCH_OR_TAG>
sudo -u bf python3.12 -m venv .venv
sudo -u bf .venv/bin/pip install -r requirements.txt
sudo -u bf cp .env.example .env
sudo -u bf chmod 600 .env
sudo -u bf nano .env          # fill in section 4 values, including the scheduler variables
# optional (JavaScript rendering):
sudo -u bf .venv/bin/python -m playwright install chromium && sudo .venv/bin/python -m playwright install-deps
```

### 10.4 Migrate and smoke test

```bash
cd /opt/backlink-finder
sudo -u bf .venv/bin/python -m alembic upgrade head
sudo -u bf .venv/bin/python -m alembic current        # expect: 0018 (head)
```

### 10.5 systemd services

`/etc/systemd/system/bf-api.service`

```ini
[Unit]
Description=Backlink Finder API
After=network.target postgresql.service

[Service]
User=bf
WorkingDirectory=/opt/backlink-finder
ExecStart=/opt/backlink-finder/.venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8010 --workers 2
Restart=always
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

`/etc/systemd/system/bf-worker@.service` (a template: `@1`, `@2`, ... start several workers)

```ini
[Unit]
Description=Backlink Finder worker %i
After=network.target postgresql.service

[Service]
User=bf
WorkingDirectory=/opt/backlink-finder
ExecStart=/opt/backlink-finder/.venv/bin/python -m app.workers.crawlee_worker
Restart=always
RestartSec=10
TimeoutStopSec=90
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now bf-api
sudo systemctl enable --now bf-worker@1          # add bf-worker@2 for a second worker
sudo systemctl status bf-api bf-worker@1
journalctl -u bf-worker@1 -f                      # live worker log (JSON lines)
```

Sizing notes:

- Each process opens up to `DB_POOL_SIZE + DB_MAX_OVERFLOW` (default 20) database connections. With 2 API workers and
  2 worker processes that is about 80. PostgreSQL's default `max_connections` is 100, so lower the pool sizes or raise
  `max_connections` before adding more processes.
- `LimitNOFILE` matters: a crawler opens many sockets.
- A small server (2 CPU, 8 GB) is fine for 1 to 2 workers. Memory use grows with `CRAWLEE_MAX_CONCURRENCY` and
  Playwright.

### 10.6 nginx (HTTPS in front of the API)

`/etc/nginx/sites-available/bf`

```nginx
server {
    server_name api.example.com;
    location / {
        proxy_pass http://127.0.0.1:8010;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_read_timeout 120s;      # POST /discovery/onboard can take a while
    }
}
```

```bash
sudo ln -s /etc/nginx/sites-available/bf /etc/nginx/sites-enabled/bf
sudo nginx -t && sudo systemctl reload nginx
sudo apt install -y certbot python3-certbot-nginx && sudo certbot --nginx -d api.example.com
```

Important: **the product API has no login.** Anyone who can reach it can start, pause and delete businesses.
Keep it on `127.0.0.1`, put it behind your own application or VPN, or add authentication in nginx. The `/admin/scheduler`
routes have their own token (`SCHEDULER_ADMIN_TOKEN`), but the rest does not. Open only 80/443 in the firewall;
never expose 8010 or PostgreSQL to the internet.

### 10.7 Backups

There is no automatic backup. Set one up before you rely on this server.

```bash
# daily at 02:30, keep 14 days
sudo -u bf mkdir -p /opt/backups
echo '30 2 * * * bf pg_dump -Fc -h localhost -U bf backlink_finder > /opt/backups/bf_$(date +\%F).dump && find /opt/backups -name "bf_*.dump" -mtime +14 -delete' | sudo tee /etc/cron.d/bf-backup
```

Store the password in `~bf/.pgpass` (`localhost:5432:backlink_finder:bf:PASSWORD`, mode 600) so cron can connect.
Test a restore on another database at least once: `pg_restore -d some_test_db file.dump`.

### 10.8 Updating a running server

```bash
sudo systemctl stop bf-worker@1                       # stop every worker instance first
sudo -u bf pg_dump -Fc -h localhost -U bf backlink_finder > /opt/backups/pre_update.dump
cd /opt/backlink-finder && sudo -u bf git pull
sudo -u bf .venv/bin/pip install -r requirements.txt
sudo -u bf .venv/bin/python -m alembic upgrade head
sudo systemctl restart bf-api
sudo systemctl start bf-worker@1
journalctl -u bf-worker@1 -n 50 --no-pager
```

Roll back: stop the workers, `git checkout` the previous version, and if a migration must be undone use
`alembic downgrade <revision>` (for the scheduler: `0017`). If anything is unclear, restore `pre_update.dump` instead.

### 10.9 Checklist for a first server start

1. `alembic current` shows `0018 (head)`.
2. `curl -s http://127.0.0.1:8010/businesses?page_size=1` returns JSON.
3. `journalctl -u bf-worker@1` shows `crawler configuration ok` then `worker started`, no `FATAL`.
4. `SCHEDULER_ADMIN_TOKEN` is set and `GET /admin/scheduler` with the token returns capacity.
5. `POST /discovery/pipeline/<domain>/start`, then within a minute `GET /admin/scheduler` shows a turn for it.
6. A backup exists and has been test-restored.

---

## 11. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `relation "execution_turns" does not exist` (API or worker) | Migration `0018` is missing in the database this process uses. Run `alembic upgrade head` against the **same** `BF_DATABASE_URL`. |
| `GET /admin/scheduler` returns 403 | `SCHEDULER_ADMIN_TOKEN` is not set (or the API was not restarted after setting it). |
| `GET /admin/scheduler` returns 401 | Missing or wrong `X-Admin-Token` header. |
| Business is `RUNNING` but nothing happens | No worker is running, or the business has no turn (capacity full: check `/admin/scheduler`), or it is held (`/admin/scheduler/businesses`). |
| Pipeline status `ERROR` "keenable auth_failed / insufficient credits" | Fix the Keenable key or credits, restart workers, then `POST /discovery/pipeline/{domain}/resume`. |
| No new searches today | `KEENABLE_DAILY_REQUEST_LIMIT` reached (count in 9.1). It resets at UTC midnight. |
| Pipeline status `PAUSED` | Someone called `/pause`. Call `/resume`. This is separate from the scheduler hold. |
| Worker exits with `FATAL crawler configuration error` | Crawlee or Playwright version mismatch: reinstall with `pip install -r requirements.txt`. |
| Worker exits after `FATAL: repeated configuration/code error` | Read the line above it; usually a missing migration or bad `.env` value. |
| Playwright errors | Run `python -m playwright install chromium` (and `install-deps` on Linux), or set `CRAWLEE_PLAYWRIGHT_ENABLED=false`. |
| `too many connections` from PostgreSQL | Lower `DB_POOL_SIZE` / `DB_MAX_OVERFLOW` or raise `max_connections` (10.5). |
| `alembic upgrade` fails with `relation "business_gap_snapshots" already exists` | A previous upgrade failed halfway (section 5, rule 4). Restore the backup or use a fresh database. |
| Tests fail with an assertion about the database host/name | `BF_TEST_DATABASE_URL` must be localhost and contain "test". That guard protects real data. |
| Error lines for sites like `maps.google.com ... maximum retries` | Normal: a crawled third-party URL failed. Not a system fault. |
| API port already in use | Another API is running. Use a different `--port` or stop the other process. |

---

## 12. Safety rules

1. The database URL is read from `BF_DATABASE_URL` only. Check which database a process points to before you run
   anything that writes.
2. Never run tests, benchmarks or experiments against the production database. Test databases must be local and
   named with "test".
3. Back up before every migration on a database that holds real data.
4. `DELETE /businesses/{domain}` removes a business and all its data permanently.
5. Keep `.env` out of git and readable only by the service user. Never paste keys into logs, tickets or chats.
6. Do not change `CRAWLEE_RESPECT_ROBOTS_TXT` to false, and do not try to get around site protections.
7. Change one scheduler setting at a time and watch `/admin/scheduler` after each change.

---

## 13. Where things are in the code

| Path | What |
|---|---|
| `app/main.py` | FastAPI app and router registration |
| `app/api/routes/` | HTTP routes (`pipeline.py`, `discovery.py`, `businesses.py`, `competitors.py`, `seeds.py`, `scheduler_admin.py`) |
| `app/workers/crawlee_worker.py` | The worker loop (`tick()`) |
| `app/services/scheduler.py` | Central scheduler: turns, priority, slots, blocks |
| `app/services/coordinator.py` | Search batches: query -> Keenable -> queue -> next |
| `app/services/discovery_service.py` | Profile jobs, rediscovery scheduling |
| `app/repositories/crawl_queue_repository.py` | Crawl queue leasing, recovery, retries |
| `app/crawler/` | Crawlee runner, robots, SSRF guard, link extraction and classification |
| `app/integrations/` | Keenable, APIBacklinks, OpenPageScore, LLM clients |
| `app/models/` | Database tables |
| `alembic/versions/` | Migrations (latest `0018_central_scheduler.py`) |
| `scripts/` | Benchmarks and diagnostics (local scratch databases only) |
| `tests/` | Test suite |

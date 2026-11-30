# Publication dates: production runbook (manual; nothing here has been run on the server)

Server (from the 2026-11-24 read-only audit; confirm with `systemctl cat crawler-engine crawler-api`): app in `/opt/Backlink-Crawling`,
PostgreSQL 18 local, database `backlinks_db`, app user `backlink_user`, services `crawler-api`, `crawler-engine`.

## 0. Preconditions (stop if any fails)
1. Migration v16 is defined in the deployed code. Production already has v16 applied (2026-11-28 06:16 UTC) but the repository does not define it.
   v17 is independent of it (tested both orders) and `migrate()` skips versions already recorded, so v17 applies either way. Still recover the v16
   definition into the repository before the next release so a fresh database matches production.
2. `PAGE_DATES_ENABLED` is NOT set in the API/engine environment yet.
3. Disk: `df -h /var/lib/postgresql` shows room for a dump (database was 54 GB on 2026-11-28; `page_dates` itself adds roughly 100-200 MB at 427k rows).

## 1. Backup (there was no backup of any kind on 2026-11-24)
```bash
sudo -u postgres mkdir -p /var/backups/pg && cd /var/backups/pg
# Full logical dump, custom format, compressed. 54 GB database: run in a screen/tmux, expect a long run, low I/O priority.
sudo -u postgres nice -n 19 ionice -c3 pg_dump -Fc -Z 3 -d backlinks_db -f backlinks_db_$(date +%Y%m%d_%H%M).dump
sudo -u postgres pg_restore -l backlinks_db_*.dump | head      # the dump must list tables
sha256sum backlinks_db_*.dump > backlinks_db.sha256
```
Minimum if a full dump is not possible: the new migration only creates a table, so rollback never needs a restore (section 6).
Small tables worth dumping on their own regardless: `pg_dump -Fc -t schema_migrations -t businesses -t business_competitors -t backlinks -t target_domains backlinks_db`.

## 2. Code
Copy `page_dates.py`, `crawler_core.py`, `crawler_api.py` and the `deploy/` folder to `/opt/Backlink-Crawling` (file copy, not `git pull`).
The venv already has `htmldate`, `httpx`, `lxml` (verify: `/opt/Backlink-Crawling/.venv/bin/pip show htmldate`; if missing: `pip install htmldate==1.10.0`).
Do not restart anything yet.

## 3. Migration v17 (creates `page_dates` and one index; nothing else)
```bash
cd /opt/Backlink-Crawling
sudo -u postgres psql -d backlinks_db -c "SELECT version, name FROM schema_migrations ORDER BY 1 DESC LIMIT 3;"   # expect 16 on top
# Either let the engine/API apply it on next start (migrate() runs at start), or apply it now, explicitly and only v17:
sudo -u postgres psql -d backlinks_db -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
CREATE TABLE IF NOT EXISTS page_dates (
 url_id BIGINT PRIMARY KEY, published_at DATE, published_source TEXT, published_confidence TEXT,
 date_status TEXT NOT NULL DEFAULT 'pending' CHECK (date_status IN ('pending','processing','found','unknown','retryable','skipped')),
 date_checked_at TIMESTAMPTZ, date_attempts SMALLINT NOT NULL DEFAULT 0, date_next_retry_at TIMESTAMPTZ, date_error TEXT,
 lease_owner TEXT, lease_expires TIMESTAMPTZ, lease_gen INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS idx_page_dates_work ON page_dates(url_id) WHERE date_status IN ('pending','retryable','processing');
INSERT INTO schema_migrations (version, name) VALUES (17, 'page_dates: source page publication date per discovered URL (separate table, written only by page_dates.py)') ON CONFLICT DO NOTHING;
COMMIT;
SQL
sudo -u postgres psql -d backlinks_db -c "\d page_dates"
```
`CREATE TABLE` takes no lock on any existing table. The `INSERT INTO schema_migrations` keeps `migrate()` from trying v17 again (it is idempotent either way).

## 4. Restricted database role (the worker can write ONLY page_dates)
```bash
sudo -u postgres psql -d backlinks_db -c "CREATE ROLE page_dates_worker LOGIN PASSWORD '<paste-secret>' NOSUPERUSER NOCREATEDB NOCREATEROLE;"
sudo -u postgres psql -d backlinks_db -v ON_ERROR_STOP=1 -f /opt/Backlink-Crawling/deploy/page_dates_grants.sql
# prove it:
PGPASSWORD='<secret>' psql -h localhost -U page_dates_worker -d backlinks_db -c "UPDATE discovered_urls SET title=title WHERE false;"   # must say: permission denied
PGPASSWORD='<secret>' psql -h localhost -U page_dates_worker -d backlinks_db -c "SELECT count(*) FROM page_dates;"                      # must work
```
Secrets file for the service (not in git):
```bash
install -m 600 /dev/null /etc/page-dates-worker.env
echo 'PAGE_DATES_DATABASE_URL=postgresql://page_dates_worker:<secret>@localhost:5432/backlinks_db' >> /etc/page-dates-worker.env
```

## 5. Start, in this order
```bash
# 5a. standalone worker (own process: does not slow the crawler; measured +1%, in-process was -20%)
cp /opt/Backlink-Crawling/deploy/page-dates-worker.service /etc/systemd/system/    # set User= to the user crawler-engine runs as
systemctl daemon-reload
systemctl start page-dates-worker && journalctl -u page-dates-worker -f              # expect "page_dates: N source pages queued"
# watch the crawler for the first hour: engine log pages/s, `SELECT count(*) FROM pg_stat_activity;`, API latency (Server-Timing header)
# 5b. API field LAST, after some rows are found:
echo 'PAGE_DATES_ENABLED=1' >> /opt/Backlink-Crawling/.env   # then: systemctl restart crawler-api
curl -s 'http://127.0.0.1:8010/backlinks/<a-target>?limit=5' | python3 -m json.tool | grep -A5 source_page_published
```
Progress: `SELECT date_status, count(*) FROM page_dates GROUP BY 1;`   Errors: `SELECT date_error, count(*) FROM page_dates WHERE date_error IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 10;`
Expected: about half of pages `found`, the rest `unknown` (directories and business sites often have no date). Roughly 6.5k priority pages take on the order of 10-15 minutes.

## 6. Rollback (never deletes data)
```bash
# stop collecting and stop showing:
systemctl stop page-dates-worker && systemctl disable page-dates-worker
sed -i 's/^PAGE_DATES_ENABLED=.*/PAGE_DATES_ENABLED=0/' /opt/Backlink-Crawling/.env && systemctl restart crawler-api      # API stops returning the field at once
sudo -u postgres psql -d backlinks_db -v ON_ERROR_STOP=1 -f /opt/Backlink-Crawling/deploy/page_dates_revoke.sql           # worker role loses all access
```
`page_dates` and every date already collected stay in the database. If you ever want the table gone, export first:
`pg_dump -Fc -t page_dates backlinks_db > page_dates_export.dump` (then `DROP TABLE page_dates;` is yours to decide; it touches no other table).
Full restore (only if something unrelated broke): `pg_restore -d backlinks_db --clean --if-exists backlinks_db_<stamp>.dump` after stopping all services.

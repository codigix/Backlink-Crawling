#!/bin/bash
cd /c/Users/User/Desktop/Backlink-Crawling
export PGPASSWORD=postgres
psql -U postgres -h localhost -d bf_load_tpl -c "create index if not exists ix_backlink_business_status on backlink_records(business_id,status)" -c "create index if not exists ix_crawl_business_nonverify on crawl_queue(business_id) where provider <> 'verification'" -c "vacuum analyze" >/dev/null 2>&1
echo "=== after matrix ==="
bash scripts/load/run_matrix.sh after --api-env API_DATABASE_URL=postgresql+asyncpg://bf_api:change-me-api@localhost:5432/bf_load_run --worker-env WORKER_DATABASE_URL=postgresql+asyncpg://bf_worker:change-me-worker@localhost:5432/bf_load_run
echo ALLDONE

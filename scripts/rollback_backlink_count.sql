-- Rollback of Phase 3 counting semantics: businesses.backlink_count = every stored link (the pre-Phase-3 meaning).
-- Run AFTER the old code is deployed (or before: it is idempotent). Reverting source alone does NOT restore the column:
-- backlink_count is only rewritten by refresh_aggregates per business, so stale editorial values would stay until each
-- business is next crawled/synced. Rows in backlink_records are never touched, so links created after deployment are kept.
-- Usage: psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/rollback_backlink_count.sql
BEGIN;
UPDATE businesses b SET backlink_count = (SELECT count(*) FROM backlink_records r WHERE r.business_id = b.id)
WHERE backlink_count IS DISTINCT FROM (SELECT count(*) FROM backlink_records r WHERE r.business_id = b.id);
-- must return 0 rows
SELECT b.id, b.backlink_count, (SELECT count(*) FROM backlink_records r WHERE r.business_id = b.id) AS actual
FROM businesses b WHERE b.backlink_count <> (SELECT count(*) FROM backlink_records r WHERE r.business_id = b.id);
COMMIT;

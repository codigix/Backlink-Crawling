-- Read-only live-operation checks for the Phase 3 release. Run per database:  psql "$DATABASE_URL" -f scripts/monitoring_phase3.sql
-- Alert thresholds are in the comment on each query. Nothing here writes.

-- 1. Active business slots. ALERT if active_or_draining > 10 (SCHEDULER_MAX_ACTIVE_BUSINESSES).
SELECT count(*) FILTER (WHERE status = 'active') AS active, count(*) FILTER (WHERE status = 'draining') AS draining,
       count(*) AS active_or_draining FROM execution_turns WHERE status IN ('active', 'draining');

-- 2. Slot releases by cause, last 24 h (IDLE = no admissible work, e.g. every crawl row throttled or the Keenable budget used up).
SELECT detail->>'reason' AS reason, event, count(*) FROM scheduler_events
WHERE at > now() - interval '24 hours' AND event IN ('DRAIN_REQUESTED', 'TURN_COMPLETED') GROUP BY 1, 2 ORDER BY 3 DESC;

-- 3. Re-admission: turns started per business, last 24 h. ALERT if a business with pending crawl work has had no TURN_STARTED after an IDLE release for > 1 h.
SELECT b.normalized_domain, count(*) AS turns_started, max(e.at) AS last_started FROM scheduler_events e JOIN businesses b ON b.id = e.business_id
WHERE e.event = 'TURN_STARTED' AND e.at > now() - interval '24 hours' GROUP BY 1 ORDER BY 3 DESC;

-- 4. Keenable usage today (one batch = one request) against the daily limit, and error/retry state per business.
SELECT count(*) AS requests_today FROM discovery_batches WHERE started_at >= date_trunc('day', now());
SELECT b.normalized_domain, p.status, p.consecutive_errors, p.consecutive_empty_batches, p.next_attempt_at, p.reason
FROM pipeline_states p JOIN businesses b ON b.id = p.business_id WHERE p.status = 'ERROR' OR p.consecutive_errors > 0 OR p.next_attempt_at > now();
-- ALERT: any status = 'ERROR', or consecutive_errors >= 3.

-- 5. SEARCHING batches past their lease. ALERT on any row (a search that never finished; lease recovery should clear it).
SELECT d.id, b.normalized_domain, d.batch_number, d.started_at, d.lease_expires_at, now() - d.lease_expires_at AS overdue
FROM discovery_batches d JOIN businesses b ON b.id = d.business_id WHERE d.status = 'SEARCHING' AND d.lease_expires_at < now();

-- 6. Crawl queue size and growth. ALERT if pending keeps rising for an hour with no completed growth.
SELECT status, count(*) AS rows, count(*) FILTER (WHERE first_discovered_at > now() - interval '1 hour') AS added_last_hour FROM crawl_queue GROUP BY 1 ORDER BY 2 DESC;

-- 7. retry_wait rows. ALERT if oldest_due is more than 30 min in the past or max_retries >= 3.
SELECT count(*) AS retry_wait, min(next_crawl_at) AS oldest_due, max(retry_count) AS max_retries FROM crawl_queue WHERE status = 'retry_wait';
SELECT domain, blocked_until, rate_limit_hits FROM domain_throttle WHERE blocked_until > now() ORDER BY blocked_until DESC LIMIT 20;

-- 8. Backlink counts. mismatches must stay 0 rows (stored counter vs live editorial count; a refresh runs after each crawled page batch).
SELECT b.normalized_domain, b.backlink_count AS stored,
       count(*) FILTER (WHERE r.placement IN ('CONTENT','UNKNOWN') AND NOT r.is_sitewide) AS editorial, count(r.id) AS total,
       count(*) FILTER (WHERE r.placement IS NULL) AS unclassified
FROM businesses b LEFT JOIN backlink_records r ON r.business_id = b.id GROUP BY b.id HAVING b.backlink_count <> count(*) FILTER (WHERE r.placement IN ('CONTENT','UNKNOWN') AND NOT r.is_sitewide);
-- Daily trend: total links added per day, last 7 days.
SELECT date_trunc('day', first_seen) AS day, count(*) FROM backlink_records WHERE first_seen > now() - interval '7 days' GROUP BY 1 ORDER BY 1;

-- 9. Worker health. ALERT if expired_leases > 0 for more than one lease period, or no crawl attempt in the last 15 min while pending rows exist.
SELECT count(*) FILTER (WHERE status IN ('leased','running') AND lease_expires_at < now()) AS expired_leases,
       count(*) FILTER (WHERE status IN ('leased','running')) AS held_leases, count(DISTINCT lease_owner) AS workers_holding_leases FROM crawl_queue;
SELECT max(finished_at) AS last_attempt_finished, now() - max(finished_at) AS idle_for FROM crawl_attempts;
SELECT * FROM bf_db_pressure_stats();  -- connections vs usable max, lock waiters (bf_api / bf_worker only)

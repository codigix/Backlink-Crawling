-- Cluster-wide monitoring for bf_api / bf_worker WITHOUT giving them pg_read_all_stats or pg_monitor.
-- Without those privileges a normal role sees other roles' sessions with state / wait_event_type NULL (lock waits invisible).
-- These two SECURITY DEFINER functions run as the superuser that installs them, expose only counts and wait/state flags
-- (never the query text, client address or other applications' SQL), and are executable only by the roles named below.
-- Install once per database, as a superuser, idempotent:  psql -U postgres -d backlink_finder -f scripts/db_monitoring.sql
-- (re-run db_roles.sql first on a fresh cluster so the roles exist; missing roles are skipped).
DROP FUNCTION IF EXISTS public.bf_db_pressure_stats();
DROP FUNCTION IF EXISTS public.bf_admin_activity_summary();

CREATE FUNCTION public.bf_db_pressure_stats()
RETURNS TABLE(connections bigint, usable_max_connections integer, lock_waiters bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, public AS $$
    SELECT (SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type = 'client backend'),
           current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int
               - current_setting('reserved_connections')::int,
           (SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type = 'client backend' AND wait_event_type = 'Lock');
$$;

CREATE FUNCTION public.bf_admin_activity_summary()
RETURNS TABLE(usename name, datname name, application_name text, state text, lock_wait boolean, xact_s double precision)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, public AS $$
    SELECT usename, datname, application_name, state, (wait_event_type = 'Lock'),
           COALESCE(EXTRACT(epoch FROM now() - xact_start), 0.0)::double precision
    FROM pg_catalog.pg_stat_activity WHERE backend_type = 'client backend';
$$;

REVOKE ALL ON FUNCTION public.bf_db_pressure_stats(), public.bf_admin_activity_summary() FROM PUBLIC;
DO $$ DECLARE r text; BEGIN
  FOREACH r IN ARRAY ARRAY['bf_api', 'bf_worker'] LOOP
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('GRANT EXECUTE ON FUNCTION public.bf_db_pressure_stats() TO %I', r);
    END IF;
  END LOOP;
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'bf_api') THEN
    GRANT EXECUTE ON FUNCTION public.bf_admin_activity_summary() TO bf_api;
  END IF;
END $$;

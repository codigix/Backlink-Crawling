-- Separate PostgreSQL roles so crawler workers / migrations can never use the connections reserved for the API.
-- Run ONCE per cluster as a superuser, once per database (NEVER run on production without review):
--   psql -U postgres -d <db> -v api_pw=... -v worker_pw=... -v migrate_pw=... -f scripts/db_roles.sql
--   (passwords are required; there are no defaults)
--
-- Budget with max_connections = 100 and superuser_reserved_connections = 3  ->  97 usable slots:
--   bf_api     30  -> 2 uvicorn processes * (8 pool + 4 overflow) = 24, headroom 6
--   bf_worker  50  -> 10 worker processes * 5 (no overflow) = 50
--   bf_migrate  3  -> alembic uses 1; 2 spare
--   --------------
--   bf_* total 83.  Remaining 14 usable slots are for EVERY other login role on the cluster (admin, monitoring, other apps).
-- The API is only guaranteed its 30 if  worker + migrate + all other roles <= 97 - 30 = 67.  CONNECTION LIMIT is per role, so
-- every other login role must ALSO have a limit; check with:  python scripts/db_budget_check.py
-- Roles are NOT superusers. Limits are enforced by PostgreSQL itself: an 11th worker process fails to connect, the API is untouched.
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L CONNECTION LIMIT %s', r, pw, lim)
FROM (VALUES ('bf_api', :'api_pw', 30), ('bf_worker', :'worker_pw', 50), ('bf_migrate', :'migrate_pw', 3)) v(r, pw, lim)
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = v.r) \gexec
ALTER ROLE bf_api CONNECTION LIMIT 30;
ALTER ROLE bf_worker CONNECTION LIMIT 50;
ALTER ROLE bf_migrate CONNECTION LIMIT 3;
ALTER ROLE bf_api SET statement_timeout = '15s';          -- also set by the app; this covers any other client using the role
ALTER ROLE bf_api SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE bf_worker SET idle_in_transaction_session_timeout = '120s';
ALTER ROLE bf_migrate SET application_name = 'bf_migrate';
SELECT format('GRANT CONNECT ON DATABASE %I TO bf_api, bf_worker, bf_migrate', current_database()) \gexec
GRANT USAGE ON SCHEMA public TO bf_api, bf_worker;
-- bf_migrate owns the schema objects it creates (DDL); api/worker get DML only, via default privileges for objects bf_migrate creates.
GRANT ALL ON SCHEMA public TO bf_migrate;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO bf_api, bf_worker;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bf_api, bf_worker;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO bf_api, bf_worker;
ALTER DEFAULT PRIVILEGES FOR ROLE bf_migrate IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO bf_api, bf_worker;
ALTER DEFAULT PRIVILEGES FOR ROLE bf_migrate IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO bf_api, bf_worker;
ALTER DEFAULT PRIVILEGES FOR ROLE bf_migrate IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO bf_api, bf_worker;

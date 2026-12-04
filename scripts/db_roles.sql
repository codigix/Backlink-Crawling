-- Separate PostgreSQL roles so crawler workers can never use the connections reserved for the API.
-- Run ONCE per cluster as a superuser, then once per database:   psql -U postgres -d <db> -f scripts/db_roles.sql
-- CHANGE THE PASSWORDS. Then set API_DATABASE_URL (bf_api) and WORKER_DATABASE_URL (bf_worker).
--
-- Budget with max_connections = 100 (3 are superuser_reserved_connections):
--   bf_api    CONNECTION LIMIT 30  -> 2 uvicorn processes * (8 pool + 4 overflow) = 24, headroom 6
--   bf_worker CONNECTION LIMIT 50  -> 10 worker processes * 5 = 50
--   admin / alembic / psql / tests: the remaining ~17 (superuser or owner role)
-- The limits are enforced by PostgreSQL itself: a 11th worker process fails to connect, the API is untouched.
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bf_api') THEN
    CREATE ROLE bf_api LOGIN PASSWORD 'change-me-api' CONNECTION LIMIT 30;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bf_worker') THEN
    CREATE ROLE bf_worker LOGIN PASSWORD 'change-me-worker' CONNECTION LIMIT 50;
  END IF;
END $$;
ALTER ROLE bf_api SET statement_timeout = '15s';          -- also set by the app; this covers any other client using the role
ALTER ROLE bf_api SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE bf_worker SET idle_in_transaction_session_timeout = '120s';
DO $$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO bf_api, bf_worker', current_database()); END $$;
GRANT USAGE ON SCHEMA public TO bf_api, bf_worker;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO bf_api, bf_worker;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bf_api, bf_worker;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO bf_api, bf_worker;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO bf_api, bf_worker;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO bf_api, bf_worker;

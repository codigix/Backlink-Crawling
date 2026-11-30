-- Restricted role for the publication-date worker: it may READ the link graph and may only WRITE page_dates (no DELETE, no TRUNCATE, no DDL).
-- Run as a superuser, in the target database, AFTER migration v17 created page_dates. Create the role first (password from your secret store):
--   CREATE ROLE page_dates_worker LOGIN PASSWORD '<secret>' NOSUPERUSER NOCREATEDB NOCREATEROLE;
-- Idempotent. Rollback of these grants: deploy/page_dates_revoke.sql
GRANT CONNECT ON DATABASE backlinks_db TO page_dates_worker;
GRANT USAGE ON SCHEMA public TO page_dates_worker;
GRANT SELECT ON discovered_urls, outgoing_links, backlinks, businesses TO page_dates_worker;
GRANT SELECT, INSERT, UPDATE ON page_dates TO page_dates_worker;
ALTER ROLE page_dates_worker SET statement_timeout = '120s';
ALTER ROLE page_dates_worker SET idle_in_transaction_session_timeout = '60s';

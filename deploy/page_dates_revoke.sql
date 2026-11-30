-- Removes the worker's access (the role and page_dates, with every collected date, stay). Run as a superuser.
REVOKE ALL ON discovered_urls, outgoing_links, backlinks, businesses, page_dates FROM page_dates_worker;
REVOKE USAGE ON SCHEMA public FROM page_dates_worker;
REVOKE CONNECT ON DATABASE backlinks_db FROM page_dates_worker;

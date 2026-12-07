# Run the crawler worker as a non-root user (Chromium sandbox stays ON)

Nothing here has been run on Linux. Root cause (confirmed in the installed code): Crawlee 1.11.5
`PlaywrightBrowserPlugin` passes `chromium_sandbox = not config.disable_browser_sandbox` and
`CRAWLEE_DISABLE_BROWSER_SANDBOX` defaults to false, so the sandbox is ON; Chromium refuses to start as root with it.
(An earlier note here saying Crawlee has no such option was wrong.) Keep it unset; run as non-root instead.

## Deploy (as root, in a maintenance window)
```bash
useradd --system --home-dir /var/lib/backlink-crawler --shell /usr/sbin/nologin backlink-crawler
install -d -o backlink-crawler -g backlink-crawler -m 750 /var/lib/backlink-crawler/{browsers,tmp}
chgrp backlink-crawler /opt/Backlink-Crawling/.env && chmod 640 /opt/Backlink-Crawling/.env   # read-only for the worker
# .venv and code: readable by the worker (r-X), writable by nobody but the deployer
PLAYWRIGHT_BROWSERS_PATH=/var/lib/backlink-crawler/browsers /opt/Backlink-Crawling/.venv/bin/python -m playwright install chromium
chown -R backlink-crawler:backlink-crawler /var/lib/backlink-crawler
/opt/Backlink-Crawling/.venv/bin/python -m playwright install-deps chromium
cp /etc/systemd/system/crawler-worker.service /root/crawler-worker.service.bak
cp deploy/crawler-worker.service /etc/systemd/system/crawler-worker.service   # merge existing MemoryMax etc. first
systemctl daemon-reload
sudo -u backlink-crawler env PLAYWRIGHT_BROWSERS_PATH=/var/lib/backlink-crawler/browsers \
  /opt/Backlink-Crawling/.venv/bin/python -m scripts.browser_smoke      # must print OK before restart
systemctl restart crawler-worker
```

## Rollback
```bash
cp /root/crawler-worker.service.bak /etc/systemd/system/crawler-worker.service && systemctl daemon-reload && systemctl restart crawler-worker
```

## Fallback (only if the kernel blocks user namespaces and you cannot enable them)
The VM/container must itself isolate the worker. Then set `CRAWLEE_DISABLE_BROWSER_SANDBOX=true` in the worker's
environment, explicitly and only after that review. Not done here.

## Already-failed URLs
Browser-launch failures are now deferred by `CRAWLEE_RETRY_BACKOFF_SECONDS` (no retry consumed, resumable). Rows failed *before* this fix
have `last_error` containing `Running as root without --no-sandbox`. This was not checked against the DB (server is
read-only for me); use the app's existing re-queue path, not manual status edits.

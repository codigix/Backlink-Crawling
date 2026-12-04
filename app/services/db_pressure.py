"""Database pressure signal for the worker's dispatch loop. One cheap catalog query per tick (cached a few seconds).
NORMAL: everything runs.  HIGH: skip low-priority DB-heavy work (rediscovery, competitor sync, gap snapshots) and shrink the crawl batch.
CRITICAL: also skip crawl dispatch this tick. Onboarding work (profile jobs, searches, coordinator) always runs: it is light and has priority.
No retries and no extra workers: a throttled tick just returns idle and the loop sleeps WORKER_POLL_SECONDS, then looks again."""
import time
from dataclasses import dataclass

from sqlalchemy import text

from app.core.config import Settings

NORMAL, HIGH, CRITICAL = "normal", "high", "critical"


@dataclass(frozen=True)
class Stats:
    connections: int
    max_connections: int  # usable: max_connections - superuser_reserved_connections
    lock_waiters: int  # sessions waiting on a lock


def classify(st: Stats, settings: Settings) -> str:
    util = st.connections / max(st.max_connections, 1)
    if util >= settings.db_pressure_critical_util or st.lock_waiters >= settings.db_pressure_lock_waiters * 2:
        return CRITICAL
    if util >= settings.db_pressure_high_util or st.lock_waiters >= settings.db_pressure_lock_waiters:
        return HIGH
    return NORMAL


_cache: dict = {"t": 0.0, "level": NORMAL}


async def level(sf, settings: Settings) -> str:
    """Current pressure level. A failing probe never blocks the worker (returns NORMAL)."""
    if not settings.db_pressure_enabled:
        return NORMAL
    now = time.monotonic()
    if now - _cache["t"] < settings.db_pressure_cache_seconds:
        return _cache["level"]
    try:
        async with sf() as s:
            r = (await s.execute(text("""
                SELECT (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'),
                       current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int,
                       (SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock')"""))).one()
        lvl = classify(Stats(*r), settings)
    except Exception:  # noqa: BLE001 - the probe must never take the worker down
        lvl = NORMAL
    _cache.update(t=now, level=lvl)
    return lvl

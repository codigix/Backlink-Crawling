"""In-process API metrics (per uvicorn process): request latency percentiles, active requests, failures, DB pool wait, SQL time.
Bounded memory (fixed-size rings). Read by GET /admin/metrics; never required by any other route."""
import time
from collections import deque
from contextvars import ContextVar

_RING = 5000
_acc: ContextVar[list | None] = ContextVar("sql_acc", default=None)  # mutable cell: survives context copies


def pct(v, p):
    if not v:
        return None
    v = sorted(v)
    return round(v[min(len(v) - 1, int(len(v) * p / 100))], 2)


class Metrics:
    def __init__(self):
        self.started = time.time()
        self.lat, self.pool_wait, self.sql = deque(maxlen=_RING), deque(maxlen=_RING), deque(maxlen=_RING)
        self.active = self.failures = self.requests = 0

    def snapshot(self, engine=None) -> dict:
        d = {"uptime_s": round(time.time() - self.started), "requests": self.requests, "active_requests": self.active, "failures_5xx": self.failures,
             "latency_ms": {"p50": pct(self.lat, 50), "p95": pct(self.lat, 95), "p99": pct(self.lat, 99), "window": len(self.lat)},
             "pool_wait_ms": {"p50": pct(self.pool_wait, 50), "p99": pct(self.pool_wait, 99)},
             "request_sql_ms": {"p50": pct(self.sql, 50), "p99": pct(self.sql, 99)}}
        if engine is not None:
            p = engine.pool
            d["db_pool"] = {"size": p.size(), "checked_out": p.checkedout(), "overflow": p.overflow(), "max": p.size() + max(getattr(p, "_max_overflow", 0), 0)}
        return d


def install_sql_timer(engine) -> None:
    """Accumulates cursor execution time per request, so a request's SQL time is separable from pool wait and Python time."""
    from sqlalchemy import event
    sync = engine.sync_engine

    @event.listens_for(sync, "before_cursor_execute")
    def _b(conn, cur, st, par, ctx, many):
        ctx._bf_t = time.perf_counter()

    @event.listens_for(sync, "after_cursor_execute")
    def _a(conn, cur, st, par, ctx, many):
        cell = _acc.get()
        if cell is not None:
            cell[0] += (time.perf_counter() - ctx._bf_t) * 1000


class MetricsMiddleware:
    """Pure ASGI (no BaseHTTPMiddleware task hop, so the SQL cell is shared). /admin/metrics itself is counted too."""

    def __init__(self, app, metrics: Metrics):
        self.app, self.m = app, metrics

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        m, cell, status = self.m, [0.0], [500]
        _acc.set(cell)
        m.active += 1
        t = time.perf_counter()

        async def _send(msg):
            if msg["type"] == "http.response.start":
                status[0] = msg["status"]
            await send(msg)
        try:
            await self.app(scope, receive, _send)
        finally:
            m.active -= 1; m.requests += 1
            m.lat.append((time.perf_counter() - t) * 1000); m.sql.append(cell[0])
            if status[0] >= 500:
                m.failures += 1

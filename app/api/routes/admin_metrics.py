"""GET /admin/metrics: API latency / pool / SQL time (this process) + PostgreSQL connections by role / database (whole cluster), lock waits, long transactions,
queue depth, cumulative insert counters (diff two polls for throughput). Needs X-Admin-Token like the scheduler admin routes.
Reads PostgreSQL only; no worker, no Redis."""
from fastapi import APIRouter, Depends, Request
from sqlalchemy import text

from app.api.deps import Session
from app.api.routes.scheduler_admin import require_admin

router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin)])


@router.get("/metrics")
async def metrics(request: Request, s: Session) -> dict:
    out = request.app.state.metrics.snapshot(getattr(request.app.state, "engine", None))
    # cluster-wide (all databases / roles) through a SECURITY DEFINER function: bf_api itself cannot see other roles' state or lock waits
    rows = (await s.execute(text("SELECT usename, datname, state, lock_wait, xact_s FROM bf_admin_activity_summary()"))).all()
    by_role: dict = {}
    by_db: dict = {}
    for u, db, st, lw, xs in rows:
        r = by_role.setdefault(u, {"total": 0, "active": 0, "idle": 0, "idle_in_transaction": 0})
        r["total"] += 1
        r["active" if st == "active" else "idle_in_transaction" if st == "idle in transaction" else "idle"] += 1
        by_db[db] = by_db.get(db, 0) + 1
    cfg = (await s.execute(text("SELECT current_setting('max_connections')::int, current_setting('superuser_reserved_connections')::int, "
                                "current_setting('reserved_connections')::int"))).one()
    out["postgres"] = {"max_connections": cfg[0], "superuser_reserved": cfg[1], "reserved_connections": cfg[2],
                       "usable_connections": cfg[0] - cfg[1] - cfg[2], "connections_total": len(rows), "by_role": by_role, "by_database": by_db,
                       "lock_waiters": sum(1 for r in rows if r[3]), "longest_xact_s": round(max((float(r[4]) for r in rows), default=0), 1)}
    out["queue"] = {k: v for k, v in (await s.execute(text("SELECT status, count(*) FROM crawl_queue GROUP BY status"))).all()}
    out["cumulative_inserts"] = {k: v for k, v in (await s.execute(text(
        "SELECT relname, n_tup_ins FROM pg_stat_user_tables WHERE relname IN ('backlink_records','crawl_attempts','discovered_pages','backlink_verifications')"))).all()}
    return out

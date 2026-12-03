"""Which hostnames belong to which tracked business, read from the database (business domain + owner-declared aliases).
One query pair per refresh serves every business and every job of a worker, so resolving targets never costs a query per page.
The cache is per process and short-lived (TTL), so an alias added through the API reaches every worker within `TTL` seconds;
the API process also drops its own copy immediately via `invalidate()`."""
import time

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Business, BusinessTargetDomain
from app.utils.target_match import is_target_business_link, normalize_targets  # noqa: F401  (re-exported: the central matcher)

TTL = 30.0
_cache: tuple[float, dict[int, frozenset[str]]] | None = None


def invalidate() -> None:
    global _cache
    _cache = None


async def all_business_targets(s: AsyncSession) -> dict[int, frozenset[str]]:
    """{business_id: normalized target hostnames} for every tracked business."""
    global _cache
    if _cache and time.monotonic() - _cache[0] < TTL:
        return _cache[1]
    raw: dict[int, set[str]] = {}
    for bid, dom in (await s.execute(select(Business.id, Business.normalized_domain))).all():
        raw.setdefault(bid, set()).add(dom)
    for bid, dom in (await s.execute(select(BusinessTargetDomain.business_id, BusinessTargetDomain.domain))).all():
        raw.setdefault(bid, set()).add(dom)
    out = {bid: normalize_targets(v) for bid, v in raw.items()}
    _cache = (time.monotonic(), out)
    return out


async def get_business_target_domains(s: AsyncSession, business_id: int) -> frozenset[str]:
    return (await all_business_targets(s)).get(business_id, frozenset())

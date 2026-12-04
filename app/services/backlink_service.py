"""Read-only, database-first queries. Nothing here ever calls an external provider.
Totals come from counters precomputed at sync time, so no request runs COUNT(*) on big tables."""
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Business
from app.repositories import backlink_repository as bl_repo
from app.repositories import business_repository as biz_repo
from app.schemas.backlink import BacklinkOut, BacklinkPage
from app.schemas.business import Pagination
from app.schemas.referring_domain import ReferringDomainOut, ReferringDomainPage
from app.utils.domain_normalizer import normalize_domain


class BusinessNotFound(LookupError):
    pass


async def resolve_business(s: AsyncSession, target: str) -> Business:
    """`target` may be a bare domain or a full URL."""
    b = await biz_repo.get_by_domain(s, normalize_domain(target).registered_domain)
    if not b:
        raise BusinessNotFound(f"'{target}' has not been onboarded. POST /discovery/onboard first.")
    return b


async def backlinks(s: AsyncSession, target: str, *, page: int, page_size: int) -> BacklinkPage:
    b = await resolve_business(s, target)
    rows = await bl_repo.list_backlinks(s, b.id, page_size, (page - 1) * page_size)
    c = await bl_repo.link_counts(s, b.id)
    return BacklinkPage(target_domain=b.normalized_domain, pagination=Pagination.of(page, page_size, c["total_link_count"]), **c,
                        items=[BacklinkOut.model_validate(r) for r in rows])


async def referring_domains(s: AsyncSession, target: str, *, page: int, page_size: int) -> ReferringDomainPage:
    b = await resolve_business(s, target)
    rows = await bl_repo.list_referring_domains(s, b.id, page_size, (page - 1) * page_size)
    return ReferringDomainPage(target_domain=b.normalized_domain,
                               pagination=Pagination.of(page, page_size, b.referring_domain_count),
                               items=[ReferringDomainOut.model_validate(r) for r in rows])

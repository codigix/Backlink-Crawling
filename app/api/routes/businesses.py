import logging
import uuid
from datetime import timedelta
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import func, select

from app.api.deps import get_session_factory, get_settings
from app.api.deps import Page, PageSize, Session
from app.core.config import Settings
from app.models import Business
from app.schemas.business import BusinessOut, Pagination
from app.repositories import backlink_repository
from app.repositories import business_repository as biz_repo
from app.services import backlink_service
from app.services.sync_service import utcnow

router = APIRouter(prefix="/businesses", tags=["businesses"])


class DeleteResponse(BaseModel):
    deleted: str
    backlinks_deleted: int
    referring_domains_deleted: int
    task_id: str
    message: str


class BusinessItem(BusinessOut):
    backlink_count: int
    referring_domain_count: int


class BusinessPage(BaseModel):
    total_businesses: int
    pagination: Pagination
    items: list[BusinessItem]


@router.get("", response_model=BusinessPage, summary="How many businesses exist (plus a paginated list, newest first).")
async def list_businesses(session: Session, page: Page = 1, page_size: PageSize = 50):
    total = (await session.execute(select(func.count()).select_from(Business))).scalar_one()
    rows = (await session.execute(select(Business).order_by(Business.id.desc()).limit(page_size).offset((page - 1) * page_size))).scalars().all()
    return BusinessPage(total_businesses=total, pagination=Pagination.of(page, page_size, total),
                        items=[BusinessItem.model_validate(r, from_attributes=True) for r in rows])


_delete_tasks: dict[str, dict] = {}  # shortcut: in-memory, per process, lost on restart; an entry is dropped when its final status is read


async def _delete_in_background(sf, task_id: str, business_id: int, lock_timeout: timedelta) -> None:
    # the cascade over millions of rows outlives any HTTP timeout, so it runs after the response
    try:
        async with sf() as s, s.begin():
            gone = await biz_repo.delete_if_idle(s, business_id, utcnow(), lock_timeout)
        _delete_tasks[task_id].update(status="deleted" if gone else "failed", detail=None if gone else "a sync started; business not deleted")
    except Exception as e:  # noqa: BLE001
        logging.getLogger(__name__).exception("background business delete failed: business_id=%s", business_id)
        _delete_tasks[task_id].update(status="failed", detail=type(e).__name__)


class DeleteStatus(BaseModel):
    task_id: str
    status: str  # deleting | deleted | failed
    detail: str | None = None


@router.get("/delete-status/{task_id}", response_model=DeleteStatus, summary="Status of a background delete. A finished task is removed once read.",
            responses={404: {"description": "unknown or already-read task"}})
async def delete_status(task_id: str):
    t = _delete_tasks.get(task_id)
    if t is None:
        raise HTTPException(404, "unknown task id (already reported, or the API restarted)")
    if t["status"] != "deleting":
        del _delete_tasks[task_id]
    return DeleteStatus(task_id=task_id, status=t["status"], detail=t.get("detail"))


@router.delete("/{target_domain}", response_model=DeleteResponse, status_code=202,  # single segment: a ':path' here let DELETE /businesses/x/anything delete x
               summary="Delete a business and ALL its data (runs in the background). Input: the business domain (one path segment).",
               responses={404: {"description": "not onboarded"}, 409: {"description": "sync in progress"}})
async def delete_business(target_domain: str, background: BackgroundTasks, settings: Annotated[Settings, Depends(get_settings)],
                          sf=Depends(get_session_factory)):
    lock_timeout = timedelta(minutes=settings.sync_lock_timeout_minutes)
    async with sf() as s, s.begin():
        b = await backlink_service.resolve_business(s, target_domain)  # 422 invalid / 404 unknown
        total_links = (await backlink_repository.link_counts(s, b.id))["total_link_count"]
    if b.status == "syncing" and b.sync_started_at and b.sync_started_at >= utcnow() - lock_timeout:
        raise HTTPException(409, "A sync is running for this business. Try again when it finishes.")
    task_id = uuid.uuid4().hex
    _delete_tasks[task_id] = {"status": "deleting"}
    background.add_task(_delete_in_background, sf, task_id, b.id, lock_timeout)
    return DeleteResponse(deleted=b.normalized_domain, backlinks_deleted=total_links,
                          referring_domains_deleted=b.referring_domain_count, task_id=task_id,
                          message=f"Delete started in the background; poll GET /businesses/delete-status/{task_id}.")


class TargetDomainIn(BaseModel):
    domain: str


class TargetDomainsOut(BaseModel):
    business: str
    target_domains: list[str]


@router.get("/{target_domain:path}/target-domains", response_model=TargetDomainsOut,
            summary="Domains whose links count as backlinks: the business domain plus owner-verified aliases.")
async def list_target_domains(target_domain: str, session: Session):
    from app.models import BusinessTargetDomain
    b = await backlink_service.resolve_business(session, target_domain)
    extra = (await session.execute(select(BusinessTargetDomain.domain).where(BusinessTargetDomain.business_id == b.id)
                                   .order_by(BusinessTargetDomain.domain))).scalars().all()
    return TargetDomainsOut(business=b.normalized_domain, target_domains=[b.normalized_domain, *extra])


@router.post("/{target_domain:path}/target-domains", response_model=TargetDomainsOut, status_code=201,
             summary="Declare another domain as owned by this business (owner-verified; never guessed). Takes effect on the next crawl.")
async def add_target_domain(target_domain: str, body: TargetDomainIn, sf=Depends(get_session_factory)):
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    from app.models import BusinessTargetDomain
    from app.utils.domain_normalizer import normalize_domain
    try:
        alias = normalize_domain(body.domain).registered_domain
    except Exception as e:  # noqa: BLE001
        raise HTTPException(422, f"invalid domain: {body.domain}") from e
    async with sf() as s, s.begin():
        b = await backlink_service.resolve_business(s, target_domain)
        if alias != b.normalized_domain:
            await s.execute(pg_insert(BusinessTargetDomain).values(business_id=b.id, domain=alias).on_conflict_do_nothing())
        extra = (await s.execute(select(BusinessTargetDomain.domain).where(BusinessTargetDomain.business_id == b.id)
                                 .order_by(BusinessTargetDomain.domain))).scalars().all()
    from app.services import target_domain_resolver
    target_domain_resolver.invalidate()  # this process sees the new alias at once; workers within the resolver TTL
    return TargetDomainsOut(business=b.normalized_domain, target_domains=[b.normalized_domain, *extra])

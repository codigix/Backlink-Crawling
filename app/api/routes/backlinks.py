from fastapi import APIRouter

from app.api.deps import Page, PageSize, Session
from app.schemas.backlink import BacklinkPage
from app.services import backlink_service

router = APIRouter(prefix="/backlinks", tags=["backlinks"])


@router.get("/{target_domain:path}", response_model=BacklinkPage,
            summary="Backlinks stored for a business (PostgreSQL only). Input: domain or URL.")
async def list_backlinks(target_domain: str, session: Session, page: Page = 1, page_size: PageSize = 50):
    return await backlink_service.backlinks(session, target_domain, page=page, page_size=page_size)

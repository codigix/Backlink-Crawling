from fastapi import APIRouter

from app.api.deps import Page, PageSize, Session
from app.schemas.referring_domain import ReferringDomainPage
from app.services import backlink_service

router = APIRouter(prefix="/backlinks", tags=["referring-domains"])


@router.get("/{target_domain:path}/referring-domains", response_model=ReferringDomainPage,
            summary="Referring domains, most backlinks first. Input: domain or URL.")
async def referring_domains(target_domain: str, session: Session, page: Page = 1, page_size: PageSize = 50):
    return await backlink_service.referring_domains(session, target_domain, page=page, page_size=page_size)

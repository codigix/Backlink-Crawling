from fastapi import APIRouter, Depends

from app.api.deps import get_session_factory
from app.schemas.manual_backlink import ManualBacklinksRequest, ManualBacklinksResponse
from app.services import manual_backlink_service

router = APIRouter(prefix="/backlinks", tags=["backlinks"])


@router.post("/manual", response_model=ManualBacklinksResponse,
             summary="Submit backlinks by hand (for sources the crawler cannot reach). Only backlink_url is required; nothing is fetched.")
async def submit_manual_backlinks(body: ManualBacklinksRequest, sf=Depends(get_session_factory)):
    return await manual_backlink_service.submit(sf, body)

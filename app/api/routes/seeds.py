from typing import Annotated

from fastapi import APIRouter, Depends

from app.api.deps import get_session_factory, get_settings
from app.core.config import Settings
from app.schemas.seed import SeedUrlsRequest, SeedUrlsResponse
from app.services import seed_service

router = APIRouter(prefix="/api/v1/backlinks", tags=["seeds"])


@router.post("/seed-urls", response_model=SeedUrlsResponse, status_code=202,
             summary="Submit seed pages to crawl first for backlinks to a target, then continue normal discovery.")
async def seed_urls(body: SeedUrlsRequest, settings: Annotated[Settings, Depends(get_settings)], sf=Depends(get_session_factory)):
    return await seed_service.submit(sf, settings, body.target_domain, body.seed_urls)

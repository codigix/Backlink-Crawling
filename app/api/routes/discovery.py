from typing import Annotated

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from app.api.deps import get_providers, get_session_factory, get_settings
from app.core.config import Settings
from app.integrations.base import BacklinkProvider
from app.schemas.sync import OnboardRequest, OnboardResponse
from app.services import onboarding_service

router = APIRouter(prefix="/discovery", tags=["discovery"])

STATUS_CODES = {"in_progress": 202, "failed": 502}  # everything else: 200


@router.post("/onboard", response_model=OnboardResponse, summary="Onboard a business, or serve it from PostgreSQL",
             responses={202: {"model": OnboardResponse}, 502: {"model": OnboardResponse}})
async def onboard(
    body: OnboardRequest,
    settings: Annotated[Settings, Depends(get_settings)],
    providers: Annotated[list[BacklinkProvider], Depends(get_providers)],
    sf=Depends(get_session_factory),
):
    result = await onboarding_service.onboard(sf, settings, providers, body.url)
    code = STATUS_CODES.get(result.status, 200)
    if code == 200:
        return result
    return JSONResponse(status_code=code, content=result.model_dump(mode="json"))

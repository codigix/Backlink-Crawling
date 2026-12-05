"""Competitor module routes. Every GET reads PostgreSQL only; no route here can reach a provider.
Registered BEFORE the businesses router (its `/{target_domain:path}` routes are greedy).
Frontend inputs are deliberately minimal: domains in the path, `competitor_domains` in the POST body, page/page_size on lists."""
from typing import Annotated

from fastapi import Response, APIRouter, Depends, Query
from fastapi.responses import JSONResponse

from app.api.deps import Session, get_session_factory, get_settings
from app.core.config import Settings
from app.schemas.competitor import (AddCompetitorsOut, CompetitorBacklinksPage, CompetitorsIn, CompetitorsPage, GapPage,
                                    ReferringDomainsPage, RemoveCompetitorOut)
from app.services import competitor_service as svc

biz = APIRouter(prefix="/businesses", tags=["competitors"])
comp = APIRouter(prefix="/competitors", tags=["competitors"])
PageNo = Annotated[int, Query(ge=1, description="1-based page number")]
Size = Annotated[int, Query(ge=1, le=100, description="items per page (max 100)")]


@biz.post("/{business_domain}/competitors", response_model=AddCompetitorsOut, status_code=202,
          summary="Add competitors to a business",
          description="Returns at once. Backlink ingestion runs in the background, once per competitor domain, and is shared by every "
                      "business that tracks it. 202 when ingestion was queued, 200 when nothing new was queued.",
          responses={422: {"description": "invalid domain, or the business itself"}, 404: {"description": "business not onboarded"}})
async def add_competitors(business_domain: str, body: CompetitorsIn, sf=Depends(get_session_factory)):
    out = await svc.add_competitors(sf, business_domain, body.competitor_domains)
    return JSONResponse(out.model_dump(mode="json"), status_code=202 if out.jobs_created else 200)


@biz.get("/{business_domain}/competitors", response_model=CompetitorsPage, summary="List a business's competitors",
         description="Stored statistics and sync state, straight from PostgreSQL (maintained counters, no aggregation).")
async def list_competitors(business_domain: str, session: Session):
    return await svc.list_competitors(session, business_domain)


@biz.delete("/{business_domain}/competitors/{competitor_domain}", response_model=RemoveCompetitorOut,
            summary="Remove a competitor from a business",
            description="Removes only the business-to-competitor relationship. The shared backlink dataset is kept for other businesses.",
            responses={404: {"description": "business or relationship not found"}, 422: {"description": "invalid domain"}})
async def remove_competitor(business_domain: str, competitor_domain: str, sf=Depends(get_session_factory)):
    return await svc.remove_competitor(sf, business_domain, competitor_domain)


@biz.get("/{business_domain}/backlink-gap", response_model=GapPage, summary="Backlink gap between a business and its competitor(s)",
         description="Referring domains that link to the competitor but not to the business. With `competitor` the comparison is against "
                     "that one competitor (it must be registered for the business); without it, all the business's competitors are combined "
                     "and domains shared by several competitors come first. Domains the business already has are never returned. "
                     "`data_complete` is false while a compared competitor is still being ingested.",
         responses={404: {"description": "business not onboarded, or `competitor` is not one of its competitors"}})
async def backlink_gap(business_domain: str, session: Session, settings: Annotated[Settings, Depends(get_settings)],
                       competitor: Annotated[str | None, Query(description="competitor domain to compare against; omit for all competitors")] = None,
                       limit: Annotated[int, Query(ge=1, le=2000, description="results to return")] = 200,
                       offset: Annotated[int, Query(ge=0, description="results to skip")] = 0,
                       cursor: Annotated[str | None, Query(max_length=512, description="`pagination.next_cursor` of the previous page; "
                                                           "keyset pagination, fast at any depth. Takes the place of `offset`")] = None):
    page = await svc.backlink_gap(session, business_domain, competitor=competitor, limit=limit, offset=offset, cursor=cursor)
    # the page is already a validated GapPage: serialize it once with pydantic-core instead of validating + re-encoding it again in FastAPI
    return Response(page.model_dump_json(), media_type="application/json")


@comp.get("/{competitor_domain}/backlinks", response_model=CompetitorBacklinksPage, summary="Stored backlinks of a competitor",
          description="Newest provider observation first. Dates are kept apart: published_at, first_seen/last_seen (provider), "
                      "first_ingested_at/last_observed_at (ours). Fields the provider does not supply are null.")
async def competitor_backlinks(competitor_domain: str, session: Session, page: PageNo = 1, page_size: Size = 25):
    return await svc.list_backlinks(session, competitor_domain, page=page, page_size=page_size)


@comp.get("/{competitor_domain}/referring-domains", response_model=ReferringDomainsPage,
          summary="Referring domains of a competitor",
          description="Backlinks grouped by referring domain (most backlinks first), aggregated in PostgreSQL.")
async def competitor_referring_domains(competitor_domain: str, session: Session, page: PageNo = 1, page_size: Size = 25):
    return await svc.list_referring_domains(session, competitor_domain, page=page, page_size=page_size)

import secrets
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Request, Security
from fastapi.security import APIKeyHeader
from fastapi.responses import JSONResponse

from app.api.routes import admin_metrics, backlinks, businesses, competitors, discovery, manual_backlinks, pipeline, referring_domains, scheduler_admin, seeds
from app.core.config import Settings, get_settings
from app.core.database import make_api_engine, make_session_factory
from app.core.logging import setup_logging
from app.core.metrics import Metrics, MetricsMiddleware, install_sql_timer
from app.integrations.apibacklinks import APIBacklinksProvider
from app.integrations.base import BacklinkProvider
from app.integrations.openpagescore import OpenPageScoreProvider
from app.services.backlink_service import BusinessNotFound
from app.services.competitor_service import CompetitorNotFound
from app.utils.domain_normalizer import InvalidDomainError


def build_providers(settings: Settings) -> list[BacklinkProvider]:
    return [APIBacklinksProvider(settings), OpenPageScoreProvider(settings)]


def create_app(settings: Settings | None = None, providers: list[BacklinkProvider] | None = None,
               session_factory=None) -> FastAPI:
    """Dependencies are injectable so tests can supply a test DB and mocked providers."""
    settings = settings or get_settings()
    setup_logging(settings.log_level, settings.secrets())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        engine = None
        if session_factory is None:
            # own bounded pool + statement_timeout: a runaway read query is cancelled by PostgreSQL instead of holding a connection
            engine = make_api_engine(settings)
            install_sql_timer(engine)
            app.state.engine = engine
            app.state.session_factory = make_session_factory(engine)
        yield
        if engine:
            await engine.dispose()

    api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)  # also adds the Authorize button in /docs

    def require_api_key(key: str | None = Security(api_key_header)) -> None:
        expected = settings.auth_key.get_secret_value() if settings.auth_key else ""
        if expected and not (key and secrets.compare_digest(key, expected)):
            raise HTTPException(401, "bad or missing X-API-Key")

    app = FastAPI(title="Backlink Finder & Checker", version="0.1.0", lifespan=lifespan,
                  dependencies=[Depends(require_api_key)],
                  description="Database-first backlink intelligence. GET routes read PostgreSQL only; "
                              "POST /discovery/onboard is the only route that may call external providers.")
    app.state.settings = settings
    app.state.metrics = Metrics()
    app.add_middleware(MetricsMiddleware, metrics=app.state.metrics)
    if settings.gzip_level:
        from starlette.middleware.gzip import GZipMiddleware
        app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=settings.gzip_level)
    app.state.providers = providers if providers is not None else build_providers(settings)
    if session_factory is not None:
        app.state.session_factory = session_factory

    @app.exception_handler(InvalidDomainError)
    async def _invalid(_: Request, e: InvalidDomainError):
        return JSONResponse(status_code=422, content={"detail": f"Invalid URL or domain: {e}"})

    @app.exception_handler(CompetitorNotFound)
    async def _no_competitor(_: Request, e: CompetitorNotFound):
        return JSONResponse(status_code=404, content={"detail": str(e)})

    @app.exception_handler(BusinessNotFound)
    async def _missing(_: Request, e: BusinessNotFound):
        return JSONResponse(status_code=404, content={"detail": str(e)})

    # Order matters: suffix routes must be registered before the greedy /{target_domain:path} list route.
    for r in (discovery, pipeline, seeds, manual_backlinks, scheduler_admin, admin_metrics):
        app.include_router(r.router)
    app.include_router(competitors.biz)  # before `businesses`: its /{target_domain:path} routes would swallow /businesses/x/competitors/y
    app.include_router(competitors.comp)
    for r in (businesses, referring_domains, backlinks):
        app.include_router(r.router)
    return app


app = create_app()

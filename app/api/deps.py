import time
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Query, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.integrations.base import BacklinkProvider


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_providers(request: Request) -> list[BacklinkProvider]:
    return request.app.state.providers


def get_session_factory(request: Request):
    return request.app.state.session_factory


async def get_session(request: Request, response: Response) -> AsyncIterator[AsyncSession]:
    async with request.app.state.session_factory() as session:
        t = time.perf_counter()
        await session.connection()  # check a connection out now so the pool wait is measured (every route uses the DB anyway)
        ms = (time.perf_counter() - t) * 1000
        request.app.state.metrics.pool_wait.append(ms)
        response.headers["Server-Timing"] = f"pool;dur={ms:.2f}"
        yield session


Session = Annotated[AsyncSession, Depends(get_session)]
Page = Annotated[int, Query(ge=1)]
PageSize = Annotated[int, Query(ge=1, le=500)]
Order = Annotated[str, Query(pattern="^(asc|desc)$")]

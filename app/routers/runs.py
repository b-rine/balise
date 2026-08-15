from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import Run
from app.schemas import RunCreate, RunOut, RunSummaryOut, RunUpdate
from app.summary import build_run_summary

router = APIRouter()


@router.post("/runs", response_model=RunOut, status_code=201)
async def create_run(payload: RunCreate, session: AsyncSession = Depends(get_session)) -> Run:
    run = Run(**payload.model_dump())
    session.add(run)
    await session.commit()
    await session.refresh(run)
    return run


@router.patch("/runs/{run_id}", response_model=RunOut)
async def update_run(run_id: int, payload: RunUpdate, session: AsyncSession = Depends(get_session)) -> Run:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    update_data = payload.model_dump(exclude_unset=True, exclude={"mark_ended"})
    for field, value in update_data.items():
        setattr(run, field, value)
    if payload.mark_ended:
        run.ended_at = func.now()
    await session.commit()
    await session.refresh(run)
    return run


async def fetch_runs(
    session: AsyncSession,
    platform: str | None = None,
    source_type: str | None = None,
    after: int | None = None,
) -> list[Run]:
    """Shared query logic behind GET /runs -- also used by the UI's
    GET /ui/runs (app/routers/ui.py) so run listing/filtering isn't
    duplicated between the JSON API and the HTML views."""
    query = select(Run)
    if platform is not None:
        query = query.where(Run.platform == platform)
    if source_type is not None:
        query = query.where(Run.source_type == source_type)
    if after is not None:
        query = query.where(Run.id > after)
    result = await session.execute(query.order_by(Run.id))
    return list(result.scalars().all())


@router.get("/runs", response_model=list[RunOut])
async def list_runs(
    platform: str | None = None,
    source_type: str | None = None,
    after: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[Run]:
    return await fetch_runs(session, platform, source_type, after)


@router.get("/runs/{run_id}/summary", response_model=RunSummaryOut)
async def get_run_summary(run_id: int, session: AsyncSession = Depends(get_session)) -> RunSummaryOut:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    return await build_run_summary(session, run)

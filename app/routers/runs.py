from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import Run
from app.schemas import RunCreate, RunOut, RunUpdate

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
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(run, field, value)
    await session.commit()
    await session.refresh(run)
    return run

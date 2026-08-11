from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import Run, TtcEstimate
from app.schemas import TtcBatchCreate, TtcOut

router = APIRouter()


@router.post("/runs/{run_id}/ttc", status_code=202)
async def ingest_ttc(
    run_id: int, payload: TtcBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    accepted = await claim_batch(session, run_id, payload.batch_id, "ttc")
    if accepted:
        session.add_all(
            TtcEstimate(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )
    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}


@router.get("/runs/{run_id}/ttc", response_model=list[TtcOut])
async def get_ttc(run_id: int, t_start: float | None = None, t_end: float | None = None, session: AsyncSession = Depends(get_session)) -> list[TtcEstimate]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    query = select(TtcEstimate).where(TtcEstimate.run_id == run_id)
    if t_start is not None:
        query = query.where(TtcEstimate.t >= t_start)
    if t_end is not None:
        query = query.where(TtcEstimate.t <= t_end)
    result = await session.execute(query.order_by(TtcEstimate.t))
    return list(result.scalars().all())


@router.get("/ttc", response_model=list[TtcOut])
async def filter_ttc(
    ttc_seconds_lt: float,
    run_id: int | None = None,
    after: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[TtcEstimate]:
    query = select(TtcEstimate).where(TtcEstimate.ttc_seconds < ttc_seconds_lt)
    if run_id is not None:
        query = query.where(TtcEstimate.run_id == run_id)
    if after is not None:
        query = query.where(TtcEstimate.id > after)
    result = await session.execute(query.order_by(TtcEstimate.id))
    return list(result.scalars().all())

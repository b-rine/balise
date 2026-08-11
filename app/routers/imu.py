from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import ImuSample, Run
from app.schemas import ImuBatchCreate, ImuOut

router = APIRouter()


@router.post("/runs/{run_id}/imu", status_code=202)
async def ingest_imu(
    run_id: int, payload: ImuBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    accepted = await claim_batch(session, run_id, payload.batch_id, "imu")
    if accepted:
        session.add_all(
            ImuSample(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )
    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}


@router.get("/runs/{run_id}/imu", response_model=list[ImuOut])
async def get_imu(run_id: int, t_start: float | None = None, t_end: float | None = None, session: AsyncSession = Depends(get_session)) -> list[ImuSample]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    query = select(ImuSample).where(ImuSample.run_id == run_id)
    if t_start is not None:
        query = query.where(ImuSample.t >= t_start)
    if t_end is not None:
        query = query.where(ImuSample.t <= t_end)
    result = await session.execute(query.order_by(ImuSample.t))
    return list(result.scalars().all())

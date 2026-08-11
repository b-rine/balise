from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import FpgaMetric, Run
from app.schemas import FpgaMetricBatchCreate, FpgaMetricOut

router = APIRouter()


@router.post("/runs/{run_id}/fpga_metrics", status_code=202)
async def ingest_fpga_metrics(
    run_id: int, payload: FpgaMetricBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    accepted = await claim_batch(session, run_id, payload.batch_id, "fpga_metrics")
    if accepted:
        session.add_all(
            FpgaMetric(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )
    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}


@router.get("/runs/{run_id}/fpga_metrics", response_model=list[FpgaMetricOut])
async def get_fpga_metrics(run_id: int, t_start: float | None = None, t_end: float | None = None, session: AsyncSession = Depends(get_session)) -> list[FpgaMetric]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    query = select(FpgaMetric).where(FpgaMetric.run_id == run_id)
    if t_start is not None:
        query = query.where(FpgaMetric.t >= t_start)
    if t_end is not None:
        query = query.where(FpgaMetric.t <= t_end)
    result = await session.execute(query.order_by(FpgaMetric.t))
    return list(result.scalars().all())

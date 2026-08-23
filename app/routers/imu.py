from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.downsample import AGGREGATES, aggregate_query, decimate_query, raw_query, validate_params
from app.ingest import claim_batch
from app.params import RunId
from app.models import ImuSample, Run
from app.schemas import ImuBatchCreate, ImuBucketOut, ImuOut

router = APIRouter()


@router.post("/runs/{run_id}/imu", status_code=202)
async def ingest_imu(
    run_id: RunId, payload: ImuBatchCreate, session: AsyncSession = Depends(get_session)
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


@router.get("/runs/{run_id}/imu", response_model=None)
async def get_imu(
    run_id: RunId,
    t_start: float | None = None,
    t_end: float | None = None,
    bucket_seconds: float | None = None,
    agg: str | None = None,
    limit: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[ImuOut] | list[ImuBucketOut]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    validate_params("imu_samples", bucket_seconds, agg, limit)
    if bucket_seconds is None:
        result = await session.execute(raw_query(ImuSample, run_id, t_start, t_end, limit))
        return [ImuOut.model_validate(row) for row in result.scalars()]
    if agg in AGGREGATES:
        query = aggregate_query(
            ImuSample,
            [ImuSample.ax, ImuSample.ay, ImuSample.az, ImuSample.gx, ImuSample.gy, ImuSample.gz],
            [],
            run_id,
            bucket_seconds,
            agg,
            t_start,
            t_end,
            limit,
        )
        result = await session.execute(query)
        return [ImuBucketOut.model_validate(row) for row in result.mappings()]
    result = await session.execute(
        decimate_query(ImuSample, run_id, bucket_seconds, agg, t_start, t_end, limit)
    )
    return [ImuOut.model_validate(row) for row in result.scalars()]

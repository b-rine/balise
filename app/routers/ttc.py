from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.downsample import AGGREGATES, aggregate_query, decimate_query, raw_query, validate_params
from app.ingest import claim_batch
from app.params import Int32, Int64, RunId
from app.models import Run, TtcEstimate
from app.schemas import TtcBatchCreate, TtcBucketOut, TtcOut

router = APIRouter()


@router.post("/runs/{run_id}/ttc", status_code=202)
async def ingest_ttc(
    run_id: RunId, payload: TtcBatchCreate, session: AsyncSession = Depends(get_session)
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


@router.get("/runs/{run_id}/ttc", response_model=None)
async def get_ttc(
    run_id: RunId,
    t_start: float | None = None,
    t_end: float | None = None,
    bucket_seconds: float | None = None,
    agg: str | None = None,
    limit: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[TtcOut] | list[TtcBucketOut]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    validate_params("ttc_estimates", bucket_seconds, agg, limit)
    if bucket_seconds is None:
        result = await session.execute(raw_query(TtcEstimate, run_id, t_start, t_end, limit))
        return [TtcOut.model_validate(row) for row in result.scalars()]
    if agg in AGGREGATES:
        query = aggregate_query(
            TtcEstimate,
            [TtcEstimate.ttc_seconds],
            [TtcEstimate.object_id],
            run_id,
            bucket_seconds,
            agg,
            t_start,
            t_end,
            limit,
        )
        result = await session.execute(query)
        return [TtcBucketOut.model_validate(row) for row in result.mappings()]
    result = await session.execute(
        decimate_query(TtcEstimate, run_id, bucket_seconds, agg, t_start, t_end, limit)
    )
    return [TtcOut.model_validate(row) for row in result.scalars()]


@router.get("/ttc", response_model=list[TtcOut])
async def filter_ttc(
    ttc_seconds_lt: float,
    run_id: Int32 | None = None,
    after: Int64 | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[TtcEstimate]:
    query = select(TtcEstimate).where(TtcEstimate.ttc_seconds < ttc_seconds_lt)
    if run_id is not None:
        query = query.where(TtcEstimate.run_id == run_id)
    if after is not None:
        query = query.where(TtcEstimate.id > after)
    result = await session.execute(query.order_by(TtcEstimate.id))
    return list(result.scalars().all())

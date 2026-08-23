from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.downsample import AGGREGATES, aggregate_query, decimate_query, raw_query, validate_params
from app.ingest import claim_batch
from app.params import RunId
from app.models import FpgaMetric, Run
from app.schemas import FpgaMetricBatchCreate, FpgaMetricBucketOut, FpgaMetricOut

router = APIRouter()


@router.post("/runs/{run_id}/fpga_metrics", status_code=202)
async def ingest_fpga_metrics(
    run_id: RunId, payload: FpgaMetricBatchCreate, session: AsyncSession = Depends(get_session)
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


@router.get("/runs/{run_id}/fpga_metrics", response_model=None)
async def get_fpga_metrics(
    run_id: RunId,
    t_start: float | None = None,
    t_end: float | None = None,
    bucket_seconds: float | None = None,
    agg: str | None = None,
    limit: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[FpgaMetricOut] | list[FpgaMetricBucketOut]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    validate_params("fpga_metrics", bucket_seconds, agg, limit)
    if bucket_seconds is None:
        result = await session.execute(raw_query(FpgaMetric, run_id, t_start, t_end, limit))
        return [FpgaMetricOut.model_validate(row) for row in result.scalars()]
    if agg in AGGREGATES:
        query = aggregate_query(
            FpgaMetric,
            [FpgaMetric.latency_us, FpgaMetric.throughput_mbps],
            [FpgaMetric.stage],
            run_id,
            bucket_seconds,
            agg,
            t_start,
            t_end,
            limit,
        )
        result = await session.execute(query)
        return [FpgaMetricBucketOut.model_validate(row) for row in result.mappings()]
    result = await session.execute(
        decimate_query(FpgaMetric, run_id, bucket_seconds, agg, t_start, t_end, limit)
    )
    return [FpgaMetricOut.model_validate(row) for row in result.scalars()]

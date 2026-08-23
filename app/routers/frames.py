from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import any_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.downsample import decimate_query, raw_query, validate_params
from app.ingest import claim_batch
from app.params import RunId
from app.models import Blob, FrameMeta, Run
from app.schemas import FrameBatchCreate, FrameOut

router = APIRouter()


@router.post("/runs/{run_id}/frames", status_code=202)
async def ingest_frames(
    run_id: RunId, payload: FrameBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    accepted = await claim_batch(session, run_id, payload.batch_id, "frames")
    if not accepted:
        return {"status": "duplicate"}

    blob_refs = {record.blob_ref for record in payload.records}
    result = await session.execute(
        select(Blob.blob_ref).where(Blob.blob_ref == any_(list(blob_refs)))
    )
    existing_blob_refs = set(result.scalars())
    missing_blob_refs = sorted(blob_refs - existing_blob_refs)
    if missing_blob_refs:
        raise HTTPException(
            status_code=422,
            detail={"missing_blob_refs": missing_blob_refs},
        )

    session.add_all(
        FrameMeta(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
        for record in payload.records
    )
    await session.commit()
    return {"status": "accepted"}


@router.get("/runs/{run_id}/frames", response_model=None)
async def get_frames(
    run_id: RunId,
    t_start: float | None = None,
    t_end: float | None = None,
    bucket_seconds: float | None = None,
    agg: str | None = None,
    limit: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[FrameOut]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    validate_params("frame_meta", bucket_seconds, agg, limit)
    query = (
        raw_query(FrameMeta, run_id, t_start, t_end, limit)
        if bucket_seconds is None
        else decimate_query(FrameMeta, run_id, bucket_seconds, agg, t_start, t_end, limit)
    )
    result = await session.execute(query)
    return [FrameOut.model_validate(row) for row in result.scalars()]

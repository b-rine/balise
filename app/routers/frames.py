from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import any_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import Blob, FrameMeta, Run
from app.schemas import FrameBatchCreate, FrameOut

router = APIRouter()


@router.post("/runs/{run_id}/frames", status_code=202)
async def ingest_frames(
    run_id: int, payload: FrameBatchCreate, session: AsyncSession = Depends(get_session)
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


@router.get("/runs/{run_id}/frames", response_model=list[FrameOut])
async def get_frames(run_id: int, t_start: float | None = None, t_end: float | None = None, session: AsyncSession = Depends(get_session)) -> list[FrameMeta]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    query = select(FrameMeta).where(FrameMeta.run_id == run_id)
    if t_start is not None:
        query = query.where(FrameMeta.t >= t_start)
    if t_end is not None:
        query = query.where(FrameMeta.t <= t_end)
    result = await session.execute(query.order_by(FrameMeta.t))
    return list(result.scalars().all())

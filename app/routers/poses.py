from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.downsample import decimate_query, raw_query, validate_params
from app.ingest import claim_batch
from app.params import RunId
from app.models import Pose, Run
from app.schemas import PoseBatchCreate, PoseOut

router = APIRouter()


@router.post("/runs/{run_id}/poses", status_code=202)
async def ingest_poses(
    run_id: RunId, payload: PoseBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    accepted = await claim_batch(session, run_id, payload.batch_id, "poses")

    if accepted:
        session.add_all(
            Pose(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}


@router.get("/runs/{run_id}/poses", response_model=None)
async def get_poses(
    run_id: RunId,
    t_start: float | None = None,
    t_end: float | None = None,
    bucket_seconds: float | None = None,
    agg: str | None = None,
    limit: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[PoseOut]:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status_code=404, detail="run not found")
    validate_params("poses", bucket_seconds, agg, limit)
    query = (
        raw_query(Pose, run_id, t_start, t_end, limit)
        if bucket_seconds is None
        else decimate_query(Pose, run_id, bucket_seconds, agg, t_start, t_end, limit)
    )
    result = await session.execute(query)
    return [PoseOut.model_validate(row) for row in result.scalars()]

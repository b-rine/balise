from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import IngestBatch, Pose, Run
from app.schemas import PoseBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/poses", status_code=202)
async def ingest_poses(
    run_id: int, payload: PoseBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    gate = (
        pg_insert(IngestBatch)
        .values(batch_id=payload.batch_id, run_id=run_id, stream="poses")
        .on_conflict_do_nothing(index_elements=["run_id", "stream", "batch_id"])
        .returning(IngestBatch.batch_id)
    )
    result = await session.execute(gate)
    accepted = result.scalar_one_or_none() is not None

    if accepted:
        session.add_all(
            Pose(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}

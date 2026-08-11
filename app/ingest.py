from uuid import UUID

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import IngestBatch


async def claim_batch(session: AsyncSession, run_id: int, batch_id: UUID, stream: str) -> bool:
    """Idempotency gate for a stream-ingest batch.

    Returns True if this batch hasn't been processed before (caller should
    insert its records), False if it's a retry (caller should skip). Does
    not commit — caller controls the transaction so the gate insert and the
    record inserts land atomically together.
    """
    gate = (
        pg_insert(IngestBatch)
        .values(batch_id=batch_id, run_id=run_id, stream=stream)
        .on_conflict_do_nothing(index_elements=["run_id", "stream", "batch_id"])
        .returning(IngestBatch.batch_id)
    )
    result = await session.execute(gate)
    return result.scalar_one_or_none() is not None

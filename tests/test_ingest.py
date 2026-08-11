import uuid

import pytest
from sqlalchemy import select

from app.ingest import claim_batch
from app.models import IngestBatch, Run


async def _create_run(db_session) -> int:
    run = Run(platform="jetson-orin", source_type="real")
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)
    return run.id


@pytest.mark.asyncio
async def test_claim_batch_returns_true_for_new_batch(db_session):
    run_id = await _create_run(db_session)
    batch_id = uuid.uuid4()

    accepted = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()

    assert accepted is True
    row = await db_session.scalar(
        select(IngestBatch).where(
            IngestBatch.run_id == run_id,
            IngestBatch.stream == "poses",
            IngestBatch.batch_id == batch_id,
        )
    )
    assert row is not None


@pytest.mark.asyncio
async def test_claim_batch_returns_false_on_retry(db_session):
    run_id = await _create_run(db_session)
    batch_id = uuid.uuid4()

    first = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()
    second = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()

    assert first is True
    assert second is False


@pytest.mark.asyncio
async def test_claim_batch_same_batch_id_different_stream_is_new_claim(db_session):
    run_id = await _create_run(db_session)
    batch_id = uuid.uuid4()

    poses_claim = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()
    imu_claim = await claim_batch(db_session, run_id, batch_id, "imu")
    await db_session.commit()

    assert poses_claim is True
    assert imu_claim is True

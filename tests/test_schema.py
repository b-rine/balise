import pytest
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings

EXPECTED_TABLES = {
    "runs", "ingest_batches", "poses", "imu_samples",
    "frame_meta", "ttc_estimates", "fpga_metrics",
}


@pytest.mark.asyncio
async def test_all_tables_exist():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        table_names = await conn.run_sync(lambda c: set(inspect(c).get_table_names()))
    await engine.dispose()
    assert EXPECTED_TABLES.issubset(table_names)


@pytest.mark.asyncio
async def test_ingest_batches_primary_key_is_batch_id():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        pk_cols = await conn.run_sync(
            lambda c: inspect(c).get_pk_constraint("ingest_batches")["constrained_columns"]
        )
    await engine.dispose()
    assert pk_cols == ["batch_id"]


@pytest.mark.asyncio
async def test_poses_primary_key_includes_received_at():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        pk_cols = await conn.run_sync(
            lambda c: set(inspect(c).get_pk_constraint("poses")["constrained_columns"])
        )
    await engine.dispose()
    assert pk_cols == {"id", "received_at"}

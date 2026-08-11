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
async def test_ingest_batches_primary_key_is_composite():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        pk_cols = await conn.run_sync(
            lambda c: set(inspect(c).get_pk_constraint("ingest_batches")["constrained_columns"])
        )
    await engine.dispose()
    assert pk_cols == {"run_id", "stream", "batch_id"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "table", ["poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics"]
)
async def test_stream_table_primary_key_includes_received_at(table):
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        pk_cols = await conn.run_sync(
            lambda c: set(inspect(c).get_pk_constraint(table)["constrained_columns"])
        )
    await engine.dispose()
    assert pk_cols == {"id", "received_at"}

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings

STREAM_TABLES = {"poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics"}


async def _hypertable_names() -> set[str]:
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT hypertable_name FROM timescaledb_information.hypertables"))
        names = {row[0] for row in result}
    await engine.dispose()
    return names


@pytest.mark.asyncio
async def test_all_stream_tables_are_hypertables():
    assert STREAM_TABLES.issubset(await _hypertable_names())


@pytest.mark.asyncio
async def test_runs_and_ingest_batches_are_not_hypertables():
    names = await _hypertable_names()
    assert "runs" not in names
    assert "ingest_batches" not in names


@pytest.mark.asyncio
@pytest.mark.parametrize("table", sorted(STREAM_TABLES))
async def test_stream_table_partitions_on_received_at(table):
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT column_name FROM timescaledb_information.dimensions "
                "WHERE hypertable_name = :table"
            ),
            {"table": table},
        )
        column_names = [row[0] for row in result]
    await engine.dispose()
    assert column_names == ["received_at"]

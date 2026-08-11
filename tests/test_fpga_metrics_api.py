import uuid

import pytest
from sqlalchemy import func, select

from app.models import FpgaMetric


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _fpga_batch(batch_id: str) -> dict:
    return {"batch_id": batch_id, "records": [
        {"seq": 0, "t": 0.0, "stage": "preprocess", "latency_us": 120.5, "throughput_mbps": 850.0},
        {"seq": 1, "t": 0.01, "stage": "inference", "latency_us": 3400.2, "throughput_mbps": 200.0},
    ]}


@pytest.mark.asyncio
async def test_fpga_metrics_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/fpga_metrics", json=_fpga_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
    count = await db_session.scalar(select(func.count()).select_from(FpgaMetric).where(FpgaMetric.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_fpga_metrics_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _fpga_batch(str(uuid.uuid4()))
    first = await client.post(f"/runs/{run_id}/fpga_metrics", json=batch)
    second = await client.post(f"/runs/{run_id}/fpga_metrics", json=batch)
    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"
    count = await db_session.scalar(select(func.count()).select_from(FpgaMetric).where(FpgaMetric.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_fpga_metrics_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/fpga_metrics", json=_fpga_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_fpga_metrics_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/fpga_metrics", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422

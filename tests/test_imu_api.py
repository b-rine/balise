import uuid

import pytest
from sqlalchemy import func, select

from app.models import ImuSample


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _imu_batch(batch_id: str) -> dict:
    return {"batch_id": batch_id, "records": [
        {"seq": 0, "t": 0.0, "ax": 0.1, "ay": 0.2, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.01},
        {"seq": 1, "t": 0.01, "ax": 0.1, "ay": 0.2, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.01},
    ]}


@pytest.mark.asyncio
async def test_imu_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/imu", json=_imu_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
    count = await db_session.scalar(select(func.count()).select_from(ImuSample).where(ImuSample.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_imu_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _imu_batch(str(uuid.uuid4()))
    first = await client.post(f"/runs/{run_id}/imu", json=batch)
    second = await client.post(f"/runs/{run_id}/imu", json=batch)
    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"
    count = await db_session.scalar(select(func.count()).select_from(ImuSample).where(ImuSample.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_imu_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/imu", json=_imu_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_imu_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/imu", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422

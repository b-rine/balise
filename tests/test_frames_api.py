import uuid

import pytest
from sqlalchemy import func, select

from app.models import FrameMeta


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _frame_batch(batch_id: str) -> dict:
    return {"batch_id": batch_id, "records": [
        {"seq": 0, "t": 0.0, "frame_path": "/data/frames/000000.jpg", "blob_ref": "frames/run-1/000000.jpg", "width": 1920, "height": 1080, "exposure_ms": 8.3},
        {"seq": 1, "t": 0.033, "frame_path": None, "blob_ref": "frames/run-1/000001.jpg", "width": 1920, "height": 1080, "exposure_ms": None},
    ]}


@pytest.mark.asyncio
async def test_frame_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/frames", json=_frame_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
    count = await db_session.scalar(select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_frame_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _frame_batch(str(uuid.uuid4()))
    first = await client.post(f"/runs/{run_id}/frames", json=batch)
    second = await client.post(f"/runs/{run_id}/frames", json=batch)
    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"
    count = await db_session.scalar(select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_frame_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/frames", json=_frame_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_frame_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/frames", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_frame_batch_missing_blob_ref_returns_422(client):
    run_id = await _create_run(client)
    bad_batch = {"batch_id": str(uuid.uuid4()), "records": [{"seq": 0, "t": 0.0, "width": 1920, "height": 1080}]}
    response = await client.post(f"/runs/{run_id}/frames", json=bad_batch)
    assert response.status_code == 422

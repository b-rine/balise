import uuid

import pytest
from sqlalchemy import func, select

from app.models import Pose


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _pose_batch(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "records": [
            {"seq": 0, "t": 0.0, "x": 1.0, "y": 2.0, "z": 3.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
            {"seq": 1, "t": 0.1, "x": 1.1, "y": 2.1, "z": 3.1, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
        ],
    }


@pytest.mark.asyncio
async def test_pose_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    batch = _pose_batch(str(uuid.uuid4()))

    response = await client.post(f"/runs/{run_id}/poses", json=batch)
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

    count = await db_session.scalar(select(func.count()).select_from(Pose).where(Pose.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _pose_batch(str(uuid.uuid4()))

    first = await client.post(f"/runs/{run_id}/poses", json=batch)
    second = await client.post(f"/runs/{run_id}/poses", json=batch)

    assert first.status_code == 202
    assert second.status_code == 202
    assert second.json()["status"] == "duplicate"

    count = await db_session.scalar(select(func.count()).select_from(Pose).where(Pose.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_pose_batch_for_unknown_run_returns_404(client):
    response = await client.post(f"/runs/999999/poses", json=_pose_batch(str(uuid.uuid4())))
    assert response.status_code == 404

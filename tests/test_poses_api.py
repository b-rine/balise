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
    response = await client.post("/runs/999999/poses", json=_pose_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_same_batch_id_different_run_is_not_treated_as_duplicate(client, db_session):
    run_id_a = await _create_run(client)
    run_id_b = await _create_run(client)
    shared_batch_id = str(uuid.uuid4())

    first = await client.post(f"/runs/{run_id_a}/poses", json=_pose_batch(shared_batch_id))
    second = await client.post(f"/runs/{run_id_b}/poses", json=_pose_batch(shared_batch_id))

    assert first.status_code == 202
    assert first.json()["status"] == "accepted"
    assert second.status_code == 202
    assert second.json()["status"] == "accepted"

    count_a = await db_session.scalar(select(func.count()).select_from(Pose).where(Pose.run_id == run_id_a))
    count_b = await db_session.scalar(select(func.count()).select_from(Pose).where(Pose.run_id == run_id_b))
    assert count_a == 2
    assert count_b == 2


@pytest.mark.asyncio
async def test_empty_records_batch_returns_422(client):
    run_id = await _create_run(client)
    batch = {"batch_id": str(uuid.uuid4()), "records": []}

    response = await client.post(f"/runs/{run_id}/poses", json=batch)
    assert response.status_code == 422


async def _post_pose_batch(client, run_id: int, batch_id: str, records: list[dict]) -> None:
    await client.post(f"/runs/{run_id}/poses", json={"batch_id": batch_id, "records": records})


@pytest.mark.asyncio
async def test_get_poses_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    records = [{"seq": i, "t": float(i), "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0} for i in range(5)]
    await _post_pose_batch(client, run_id, str(uuid.uuid4()), records)
    response = await client.get(f"/runs/{run_id}/poses", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [1.0, 2.0, 3.0]


@pytest.mark.asyncio
async def test_get_poses_without_bounds_returns_all(client):
    run_id = await _create_run(client)
    records = [{"seq": i, "t": float(i), "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0} for i in range(3)]
    await _post_pose_batch(client, run_id, str(uuid.uuid4()), records)
    response = await client.get(f"/runs/{run_id}/poses")
    assert response.status_code == 200
    assert len(response.json()) == 3


@pytest.mark.asyncio
async def test_get_poses_for_unknown_run_returns_404(client):
    response = await client.get("/runs/999999/poses")
    assert response.status_code == 404

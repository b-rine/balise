import uuid

import pytest
from sqlalchemy import update

from app.models import Run


async def _create_run(client, **overrides) -> dict:
    payload = {"platform": "jetson-orin", "source_type": "real"}
    payload.update(overrides)
    response = await client.post("/runs", json=payload)
    return response.json()


@pytest.mark.asyncio
async def test_summary_for_unknown_run_returns_404(client):
    response = await client.get("/runs/999999/summary")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_summary_reports_sample_counts_and_mean_hz(client):
    run = await _create_run(client)
    run_id = run["id"]

    records = [
        {"seq": i, "t": i * 0.1, "x": float(i), "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
        for i in range(5)
    ]
    await client.post(f"/runs/{run_id}/poses", json={"batch_id": str(uuid.uuid4()), "records": records})

    response = await client.get(f"/runs/{run_id}/summary")
    assert response.status_code == 200
    body = response.json()
    assert body["run_id"] == run_id
    assert body["sample_counts"]["poses"] == 5
    assert body["sample_counts"]["imu"] == 0
    assert body["mean_hz"]["poses"] == pytest.approx(5 / 0.4)
    assert body["mean_hz"]["imu"] is None


@pytest.mark.asyncio
async def test_summary_path_length_from_poses(client):
    run = await _create_run(client)
    run_id = run["id"]

    records = [
        {"seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
        {"seq": 1, "t": 1.0, "x": 3.0, "y": 4.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
    ]
    await client.post(f"/runs/{run_id}/poses", json={"batch_id": str(uuid.uuid4()), "records": records})

    response = await client.get(f"/runs/{run_id}/summary")
    assert response.json()["path_length_m"] == pytest.approx(5.0)


@pytest.mark.asyncio
async def test_summary_duration_null_when_run_not_ended(client):
    run = await _create_run(client)
    response = await client.get(f"/runs/{run['id']}/summary")
    assert response.json()["duration_seconds"] is None


@pytest.mark.asyncio
async def test_summary_duration_computed_when_run_ended(client):
    run = await _create_run(client)
    await client.patch(f"/runs/{run['id']}", json={"mark_ended": True})

    response = await client.get(f"/runs/{run['id']}/summary")
    duration = response.json()["duration_seconds"]
    assert duration is not None
    assert duration >= 0.0


@pytest.mark.asyncio
async def test_summary_drift_not_computed_without_ground_truth(client):
    run = await _create_run(client)
    response = await client.get(f"/runs/{run['id']}/summary")
    body = response.json()
    assert body["drift_meters"] is None
    assert body["drift_note"] == "not computed (no ground truth declared)"


@pytest.mark.asyncio
async def test_summary_drift_not_computed_without_poses(client):
    run = await _create_run(client)
    await client.patch(
        f"/runs/{run['id']}", json={"ground_truth_end_pose_json": {"x": 1.0, "y": 2.0, "z": 3.0}}
    )

    response = await client.get(f"/runs/{run['id']}/summary")
    body = response.json()
    assert body["drift_meters"] is None
    assert body["drift_note"] == "not computed (no poses recorded for this run)"


@pytest.mark.asyncio
async def test_summary_drift_not_computed_with_stored_malformed_ground_truth(client, db_session):
    run = await _create_run(client)
    run_id = run["id"]
    await client.post(
        f"/runs/{run_id}/poses",
        json={
            "batch_id": str(uuid.uuid4()),
            "records": [
                {
                    "seq": 0,
                    "t": 0.0,
                    "x": 0.0,
                    "y": 0.0,
                    "z": 0.0,
                    "qw": 1.0,
                    "qx": 0.0,
                    "qy": 0.0,
                    "qz": 0.0,
                }
            ],
        },
    )
    await db_session.execute(
        update(Run).where(Run.id == run_id).values(ground_truth_end_pose_json={"x": 1.0})
    )
    await db_session.commit()

    response = await client.get(f"/runs/{run_id}/summary")
    assert response.status_code == 200
    body = response.json()
    assert body["drift_meters"] is None
    assert body["drift_note"] == "not computed (ground truth is malformed)"


@pytest.mark.asyncio
async def test_summary_drift_computed_with_ground_truth_and_poses(client):
    run = await _create_run(client)
    run_id = run["id"]

    await client.post(
        f"/runs/{run_id}/poses",
        json={
            "batch_id": str(uuid.uuid4()),
            "records": [
                {"seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
                {"seq": 1, "t": 1.0, "x": 3.0, "y": 4.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
            ],
        },
    )
    await client.patch(
        f"/runs/{run_id}", json={"ground_truth_end_pose_json": {"x": 0.0, "y": 0.0, "z": 0.0}}
    )

    response = await client.get(f"/runs/{run_id}/summary")
    body = response.json()
    assert body["drift_meters"] == pytest.approx(5.0)
    assert body["drift_note"] is None

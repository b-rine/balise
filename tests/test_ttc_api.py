import uuid

import pytest
from sqlalchemy import func, select

from app.models import TtcEstimate


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _ttc_batch(batch_id: str) -> dict:
    return {"batch_id": batch_id, "records": [
        {"seq": 0, "t": 0.0, "object_id": "obj-1", "ttc_seconds": 3.2, "bbox_json": {"x": 1, "y": 2}},
        {"seq": 1, "t": 0.1, "object_id": "obj-1", "ttc_seconds": 1.8, "bbox_json": None},
    ]}


@pytest.mark.asyncio
async def test_ttc_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/ttc", json=_ttc_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
    count = await db_session.scalar(select(func.count()).select_from(TtcEstimate).where(TtcEstimate.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_ttc_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _ttc_batch(str(uuid.uuid4()))
    first = await client.post(f"/runs/{run_id}/ttc", json=batch)
    second = await client.post(f"/runs/{run_id}/ttc", json=batch)
    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"
    count = await db_session.scalar(select(func.count()).select_from(TtcEstimate).where(TtcEstimate.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_ttc_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/ttc", json=_ttc_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_ttc_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/ttc", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422


async def _post_ttc_batch(client, run_id: int, batch_id: str, records: list[dict]) -> None:
    await client.post(f"/runs/{run_id}/ttc", json={"batch_id": batch_id, "records": records})


@pytest.mark.asyncio
async def test_cross_run_ttc_filter_finds_matches_across_runs(client):
    run_a = await _create_run(client)
    run_b = await _create_run(client)
    await _post_ttc_batch(client, run_a, str(uuid.uuid4()), [{"seq": 0, "t": 0.0, "object_id": "obj-a", "ttc_seconds": 1.5, "bbox_json": None}])
    await _post_ttc_batch(client, run_b, str(uuid.uuid4()), [{"seq": 0, "t": 0.0, "object_id": "obj-b", "ttc_seconds": 1.2, "bbox_json": None}])
    await _post_ttc_batch(client, run_b, str(uuid.uuid4()), [{"seq": 0, "t": 1.0, "object_id": "obj-c", "ttc_seconds": 4.0, "bbox_json": None}])
    response = await client.get("/ttc", params={"ttc_seconds_lt": 2.0})
    assert response.status_code == 200
    assert {row["object_id"] for row in response.json()} == {"obj-a", "obj-b"}


@pytest.mark.asyncio
async def test_cross_run_ttc_filter_scoped_to_run_id(client):
    run_a = await _create_run(client)
    run_b = await _create_run(client)
    await _post_ttc_batch(client, run_a, str(uuid.uuid4()), [{"seq": 0, "t": 0.0, "object_id": "obj-a", "ttc_seconds": 1.0, "bbox_json": None}])
    await _post_ttc_batch(client, run_b, str(uuid.uuid4()), [{"seq": 0, "t": 0.0, "object_id": "obj-b", "ttc_seconds": 1.0, "bbox_json": None}])
    response = await client.get("/ttc", params={"ttc_seconds_lt": 2.0, "run_id": run_a})
    assert response.status_code == 200
    assert {row["object_id"] for row in response.json()} == {"obj-a"}


@pytest.mark.asyncio
async def test_cross_run_ttc_filter_after_cursor_paginates(client):
    run_id = await _create_run(client)
    await _post_ttc_batch(client, run_id, str(uuid.uuid4()), [
        {"seq": 0, "t": 0.0, "object_id": "obj-1", "ttc_seconds": 1.0, "bbox_json": None},
        {"seq": 1, "t": 0.1, "object_id": "obj-2", "ttc_seconds": 1.0, "bbox_json": None},
    ])
    first_page = await client.get("/ttc", params={"ttc_seconds_lt": 2.0})
    assert first_page.status_code == 200
    rows = first_page.json()
    assert len(rows) == 2
    first_id = rows[0]["id"]
    second_page = await client.get("/ttc", params={"ttc_seconds_lt": 2.0, "after": first_id})
    assert second_page.status_code == 200
    assert first_id not in {row["id"] for row in second_page.json()}

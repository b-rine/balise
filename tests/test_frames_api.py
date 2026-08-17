import hashlib
import uuid

import pytest
from sqlalchemy import delete, func, select

from app.models import Blob, FrameMeta, IngestBatch


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _blob_ref(body: bytes) -> str:
    return f"sha256:{hashlib.sha256(body).hexdigest()}"


async def _upload_blob(client, body: bytes) -> str:
    ref = _blob_ref(body)
    response = await client.put(f"/blobs/{ref}", content=body, headers={"Content-Type": "image/jpeg"})
    assert response.status_code == 204
    return ref


def _frame_batch(batch_id: str, blob_refs: list[str]) -> dict:
    return {"batch_id": batch_id, "records": [
        {"seq": 0, "t": 0.0, "frame_path": "/data/frames/000000.jpg", "blob_ref": blob_refs[0], "width": 1920, "height": 1080, "exposure_ms": 8.3},
        {"seq": 1, "t": 0.033, "frame_path": None, "blob_ref": blob_refs[-1], "width": 1920, "height": 1080, "exposure_ms": None},
    ]}


@pytest.mark.asyncio
async def test_frame_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    refs = [await _upload_blob(client, b"frame zero"), await _upload_blob(client, b"frame one")]
    response = await client.post(f"/runs/{run_id}/frames", json=_frame_batch(str(uuid.uuid4()), refs))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
    count = await db_session.scalar(select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_frame_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    refs = [await _upload_blob(client, b"frame zero"), await _upload_blob(client, b"frame one")]
    batch = _frame_batch(str(uuid.uuid4()), refs)
    first = await client.post(f"/runs/{run_id}/frames", json=batch)
    second = await client.post(f"/runs/{run_id}/frames", json=batch)
    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"
    count = await db_session.scalar(select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_frame_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/frames", json=_frame_batch(str(uuid.uuid4()), [_blob_ref(b"unused")]))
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


@pytest.mark.asyncio
async def test_frame_batch_referencing_uploaded_blob_is_accepted(client, db_session):
    run_id = await _create_run(client)
    ref = await _upload_blob(client, b"uploaded frame")
    response = await client.post(
        f"/runs/{run_id}/frames", json=_frame_batch(str(uuid.uuid4()), [ref])
    )
    assert response.status_code == 202
    assert response.json() == {"status": "accepted"}
    assert await db_session.scalar(
        select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id)
    ) == 2


@pytest.mark.asyncio
async def test_frame_batch_referencing_missing_blob_rolls_back_entire_batch(client, db_session):
    run_id = await _create_run(client)
    batch_id = uuid.uuid4()
    missing_ref = _blob_ref(b"missing frame")
    response = await client.post(
        f"/runs/{run_id}/frames", json=_frame_batch(str(batch_id), [missing_ref])
    )
    assert response.status_code == 422
    assert missing_ref in response.text
    assert await db_session.scalar(
        select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id)
    ) == 0
    assert await db_session.scalar(
        select(func.count()).select_from(IngestBatch).where(
            IngestBatch.run_id == run_id,
            IngestBatch.stream == "frames",
            IngestBatch.batch_id == batch_id,
        )
    ) == 0


@pytest.mark.asyncio
async def test_rejected_frame_batch_can_retry_same_id_after_blob_upload(client, db_session):
    run_id = await _create_run(client)
    batch_id = uuid.uuid4()
    body = b"eventually uploaded frame"
    ref = _blob_ref(body)
    batch = _frame_batch(str(batch_id), [ref])
    assert (await client.post(f"/runs/{run_id}/frames", json=batch)).status_code == 422
    assert await _upload_blob(client, body) == ref

    response = await client.post(f"/runs/{run_id}/frames", json=batch)
    assert response.status_code == 202
    assert response.json() == {"status": "accepted"}
    assert await db_session.scalar(
        select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id)
    ) == 2


@pytest.mark.asyncio
async def test_committed_frame_batch_is_duplicate_after_blob_row_deleted(client, db_session):
    run_id = await _create_run(client)
    body = b"committed frame"
    ref = await _upload_blob(client, body)
    batch = _frame_batch(str(uuid.uuid4()), [ref])
    first = await client.post(f"/runs/{run_id}/frames", json=batch)
    assert first.status_code == 202
    assert first.json() == {"status": "accepted"}

    await db_session.execute(delete(Blob).where(Blob.blob_ref == ref))
    await db_session.commit()
    retry = await client.post(f"/runs/{run_id}/frames", json=batch)
    assert retry.status_code == 202
    assert retry.json() == {"status": "duplicate"}

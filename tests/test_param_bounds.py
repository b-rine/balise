"""Caller-supplied integers must not reach a narrower Postgres column.

`runs.id`, `run_id`, `seq`, `width`, and `height` are `integer`; the stream `id`
cursors are `bigint`. Handing asyncpg a wider value raises DataError, which
surfaces as a 500 instead of the 4xx the request deserves. A run id wider than
its column names no run, so it gets the same 404 as any other absent run.
"""
import hashlib
import uuid

import pytest

INT32_OVERFLOW = 2**31
INT64_OVERFLOW = 2**63

STREAMS = ["poses", "imu", "ttc", "fpga_metrics", "frames"]


async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]


def _pose_records(**overrides):
    record = {"seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
    return [record | overrides]


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", STREAMS)
async def test_out_of_range_run_id_on_stream_read_is_not_found(client, stream):
    response = await client.get(f"/runs/{INT32_OVERFLOW}/{stream}")
    assert response.status_code == 404, response.text


@pytest.mark.asyncio
async def test_out_of_range_run_id_on_summary_is_not_found(client):
    response = await client.get(f"/runs/{INT32_OVERFLOW}/summary")
    assert response.status_code == 404, response.text


@pytest.mark.asyncio
async def test_out_of_range_run_id_on_the_ui_detail_page_is_not_found(ui_client):
    response = await ui_client.get(f"/ui/runs/{INT32_OVERFLOW}")
    assert response.status_code == 404, response.text


@pytest.mark.asyncio
async def test_out_of_range_run_id_on_patch_is_not_found(client):
    response = await client.patch(f"/runs/{INT32_OVERFLOW}", json={"mark_ended": True})
    assert response.status_code == 404, response.text


@pytest.mark.asyncio
async def test_out_of_range_run_id_on_ingest_is_not_found(client):
    """The body is valid here, so only the run id can be what is rejected."""
    response = await client.post(
        f"/runs/{INT32_OVERFLOW}/poses",
        json={"batch_id": str(uuid.uuid4()), "records": _pose_records()},
    )
    assert response.status_code == 404, response.text


@pytest.mark.asyncio
async def test_out_of_range_cursors_and_filters_are_rejected(client):
    assert (await client.get(f"/runs?after={INT32_OVERFLOW}")).status_code == 422
    assert (await client.get(f"/ttc?ttc_seconds_lt=2&run_id={INT32_OVERFLOW}")).status_code == 422
    assert (await client.get(f"/ttc?ttc_seconds_lt=2&after={INT64_OVERFLOW}")).status_code == 422


@pytest.mark.asyncio
async def test_out_of_range_seq_is_rejected(client):
    run_id = await _create_run(client)
    response = await client.post(
        f"/runs/{run_id}/poses",
        json={"batch_id": str(uuid.uuid4()), "records": _pose_records(seq=INT32_OVERFLOW)},
    )
    assert response.status_code == 422, response.text
    assert (await client.get(f"/runs/{run_id}/poses")).json() == []


@pytest.mark.asyncio
async def test_out_of_range_frame_dimensions_are_rejected(client):
    run_id = await _create_run(client)
    body = b"param-bounds frame"
    blob_ref = f"sha256:{hashlib.sha256(body).hexdigest()}"
    assert (await client.put(f"/blobs/{blob_ref}", content=body)).status_code == 204

    response = await client.post(
        f"/runs/{run_id}/frames",
        json={
            "batch_id": str(uuid.uuid4()),
            "records": [{"seq": 0, "t": 0.0, "blob_ref": blob_ref, "width": INT32_OVERFLOW, "height": 480}],
        },
    )
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_in_range_values_keep_their_existing_behaviour(client):
    """The bounds must not turn a legitimately-absent run, or a representable
    id, into an error."""
    assert (await client.get("/runs/999999/poses")).status_code == 404
    assert (await client.patch("/runs/999999", json={"mark_ended": True})).status_code == 404
    assert (await client.get("/ttc?ttc_seconds_lt=2&after=999999")).status_code == 200

    run_id = await _create_run(client)
    accepted = await client.post(
        f"/runs/{run_id}/poses",
        json={"batch_id": str(uuid.uuid4()), "records": _pose_records(seq=2**31 - 1)},
    )
    assert accepted.status_code == 202, accepted.text

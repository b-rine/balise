"""`t` is not the only field whose non-finite value breaks JSON.

A stored `NaN`/`Infinity` in any float column serialises to a bare token that
`json.dumps` refuses to emit, so the record is accepted and then makes every
read of that run's stream a 500. Non-finite numbers inside the JSON columns are
rejected by `jsonb` itself, which without validation surfaces as a 500 too.
"""
import hashlib
import json
import uuid

import pytest

NON_FINITE = ["NaN", "Infinity", "-Infinity", "1e999"]
NUMERIC_FIELDS = {
    "poses": ["x", "y", "z", "qw", "qx", "qy", "qz"],
    "imu": ["ax", "ay", "az", "gx", "gy", "gz"],
    "ttc": ["ttc_seconds"],
    "fpga_metrics": ["latency_us", "throughput_mbps"],
    "frames": ["exposure_ms"],
}
STREAM_FIELDS = [(stream, field) for stream, fields in NUMERIC_FIELDS.items() for field in fields]


async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]


async def _blob_ref(client):
    body = b"finite-fields frame"
    ref = f"sha256:{hashlib.sha256(body).hexdigest()}"
    assert (await client.put(f"/blobs/{ref}", content=body)).status_code == 204
    return ref


async def _record(client, stream):
    base = {"seq": 0, "t": 0.0}
    if stream == "poses":
        return base | {"x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
    if stream == "imu":
        return base | {"ax": 0.0, "ay": 0.0, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.0}
    if stream == "ttc":
        return base | {"object_id": "car", "ttc_seconds": 2.0}
    if stream == "fpga_metrics":
        return base | {"stage": "warp", "latency_us": 10.0, "throughput_mbps": 100.0}
    return base | {"blob_ref": await _blob_ref(client), "width": 640, "height": 480, "exposure_ms": 5.0}


async def _post_raw(client, path, payload, placeholder, token):
    body = json.dumps(payload)
    assert f'"{placeholder}"' in body
    return await client.post(
        path, content=body.replace(f'"{placeholder}"', token), headers={"Content-Type": "application/json"}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("stream,field", STREAM_FIELDS)
@pytest.mark.parametrize("token", NON_FINITE)
async def test_non_finite_measurement_is_rejected_and_the_stream_stays_readable(
    client, stream, field, token
):
    record = await _record(client, stream) | {field: "__V__"}
    run_id = await _create_run(client)
    response = await _post_raw(
        client, f"/runs/{run_id}/{stream}", {"batch_id": str(uuid.uuid4()), "records": [record]}, "__V__", token
    )
    assert response.status_code == 422, response.text

    stored = await client.get(f"/runs/{run_id}/{stream}")
    assert stored.status_code == 200
    assert stored.json() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("token", NON_FINITE)
async def test_non_finite_ground_truth_pose_is_rejected(client, token):
    run_id = await _create_run(client)
    body = json.dumps({"ground_truth_end_pose_json": {"x": "__V__", "y": 0.0, "z": 0.0}})
    response = await client.patch(
        f"/runs/{run_id}", content=body.replace('"__V__"', token), headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 422, response.text

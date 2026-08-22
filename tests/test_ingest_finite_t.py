import hashlib
import json
import uuid

import pytest

STREAMS = ["poses", "imu", "ttc", "fpga_metrics", "frames"]
# Raw JSON tokens: httpx refuses to encode these from Python floats, but the
# server's json.loads accepts every one, so they are reachable from any client.
NON_FINITE = ["NaN", "Infinity", "-Infinity", "1e999"]


async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]


async def _blob_ref(client):
    body = b"finite-t frame"
    ref = f"sha256:{hashlib.sha256(body).hexdigest()}"
    assert (await client.put(f"/blobs/{ref}", content=body)).status_code == 204
    return ref


async def _record(client, stream, t):
    base = {"seq": 0, "t": t}
    if stream == "poses":
        return base | {"x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
    if stream == "imu":
        return base | {"ax": 0.0, "ay": 0.0, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.0}
    if stream == "ttc":
        return base | {"object_id": "car", "ttc_seconds": 2.0}
    if stream == "fpga_metrics":
        return base | {"stage": "warp", "latency_us": 10.0, "throughput_mbps": 100.0}
    return base | {"blob_ref": await _blob_ref(client), "width": 640, "height": 480}


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", STREAMS)
@pytest.mark.parametrize("token", NON_FINITE)
async def test_non_finite_t_is_rejected_and_nothing_is_stored(client, stream, token):
    record = await _record(client, stream, "__T__")
    run_id = await _create_run(client)
    body = json.dumps({"batch_id": str(uuid.uuid4()), "records": [record]})
    assert '"__T__"' in body
    body = body.replace('"__T__"', token)
    response = await client.post(
        f"/runs/{run_id}/{stream}",
        content=body,
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 422, response.text

    stored = await client.get(f"/runs/{run_id}/{stream}")
    assert stored.status_code == 200
    assert stored.json() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", STREAMS)
async def test_negative_t_is_still_accepted(client, stream):
    """Only non-finite values are rejected: a negative offset is legitimate and
    buckets downward (D4a in docs/DOWNSAMPLING_PLAN.md)."""
    run_id = await _create_run(client)
    response = await client.post(
        f"/runs/{run_id}/{stream}",
        json={"batch_id": str(uuid.uuid4()), "records": [await _record(client, stream, -0.05)]},
    )
    assert response.status_code == 202, response.text

    stored = await client.get(f"/runs/{run_id}/{stream}")
    assert [row["t"] for row in stored.json()] == [-0.05]

"""A caller-supplied JSON object reaches `jsonb`, which has no NaN or Infinity.

Without validation the bare token `json.dumps` emits for one is an unparseable
write and the request 500s.
"""
import json
import uuid

import pytest

NON_FINITE = ["NaN", "Infinity", "-Infinity", "1e999"]


async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]


async def _post_raw(client, path, payload, token):
    body = json.dumps(payload)
    assert '"__V__"' in body
    return await client.post(
        path, content=body.replace('"__V__"', token), headers={"Content-Type": "application/json"}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("token", NON_FINITE)
async def test_non_finite_nested_in_cov_json_is_rejected(client, token):
    run_id = await _create_run(client)
    record = {
        "seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0,
        "cov_json": {"diag": [1.0, "__V__"]},
    }
    response = await _post_raw(
        client, f"/runs/{run_id}/poses", {"batch_id": str(uuid.uuid4()), "records": [record]}, token
    )
    assert response.status_code == 422, response.text
    assert (await client.get(f"/runs/{run_id}/poses")).json() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("token", NON_FINITE)
async def test_non_finite_in_bbox_json_is_rejected(client, token):
    run_id = await _create_run(client)
    record = {"seq": 0, "t": 0.0, "object_id": "car", "ttc_seconds": 2.0, "bbox_json": {"x": "__V__"}}
    response = await _post_raw(
        client, f"/runs/{run_id}/ttc", {"batch_id": str(uuid.uuid4()), "records": [record]}, token
    )
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
@pytest.mark.parametrize("token", NON_FINITE)
async def test_non_finite_in_run_config_json_is_rejected(client, token):
    response = await _post_raw(
        client, "/runs", {"platform": "jetson-orin", "source_type": "real", "config_json": {"gain": "__V__"}}, token
    )
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_finite_json_payloads_are_still_stored_and_returned(client):
    run_id = await _create_run(client)
    record = {
        "seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0,
        "cov_json": {"diag": [1.0, 2.0], "nested": {"k": 3}},
    }
    response = await client.post(
        f"/runs/{run_id}/poses", json={"batch_id": str(uuid.uuid4()), "records": [record]}
    )
    assert response.status_code == 202, response.text
    assert (await client.get(f"/runs/{run_id}/poses")).json()[0]["cov_json"] == record["cov_json"]

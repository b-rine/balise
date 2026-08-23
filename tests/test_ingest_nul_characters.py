"""JSON can encode a NUL as `\\u0000`; Postgres text and `jsonb` cannot store one.

Every caller-supplied string that reaches a column has to refuse it, or the
insert fails and the request 500s.
"""
import json
import uuid

import pytest

NUL = "with-" + chr(0) + "-nul"


async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["platform", "git_commit"])
async def test_nul_in_run_text_fields_is_rejected(client, field):
    payload = {"platform": "jetson-orin", "source_type": "real"} | {field: NUL}
    response = await client.post("/runs", json=payload)
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_nul_in_ttc_object_id_is_rejected(client):
    run_id = await _create_run(client)
    record = {"seq": 0, "t": 0.0, "object_id": NUL, "ttc_seconds": 2.0}
    response = await client.post(
        f"/runs/{run_id}/ttc", json={"batch_id": str(uuid.uuid4()), "records": [record]}
    )
    assert response.status_code == 422, response.text
    assert (await client.get(f"/runs/{run_id}/ttc")).json() == []


@pytest.mark.asyncio
async def test_nul_in_fpga_stage_is_rejected(client):
    run_id = await _create_run(client)
    record = {"seq": 0, "t": 0.0, "stage": NUL, "latency_us": 1.0, "throughput_mbps": 2.0}
    response = await client.post(
        f"/runs/{run_id}/fpga_metrics", json={"batch_id": str(uuid.uuid4()), "records": [record]}
    )
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{"k": NUL}, {NUL: "v"}, {"nested": [{"k": NUL}]}])
async def test_nul_anywhere_in_a_json_payload_is_rejected(client, payload):
    response = await client.post(
        "/runs", json={"platform": "jetson-orin", "source_type": "real", "config_json": payload}
    )
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_nul_reaches_the_api_as_a_legal_json_escape(client):
    """Not a Python-only construction: it is on the wire as `\\u0000`."""
    body = json.dumps({"platform": "jetson-orin", "source_type": "real", "git_commit": NUL})
    assert "\\u0000" in body
    response = await client.post("/runs", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_ordinary_text_is_still_accepted(client):
    response = await client.post(
        "/runs",
        json={
            "platform": "jetson-orin",
            "source_type": "real",
            "git_commit": "abc123",
            "config_json": {"k": "v"},
        },
    )
    assert response.status_code == 201, response.text

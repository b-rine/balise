import hashlib
import uuid
import pytest

async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]

@pytest.mark.asyncio
async def test_get_frames_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    refs = []
    for i in range(5):
        body = f"frame {i}".encode()
        ref = f"sha256:{hashlib.sha256(body).hexdigest()}"
        assert (await client.put(f"/blobs/{ref}", content=body)).status_code == 204
        refs.append(ref)
    records = [{"seq": i, "t": float(i), "blob_ref": refs[i], "width": 1920, "height": 1080} for i in range(5)]
    await client.post(f"/runs/{run_id}/frames", json={"batch_id": str(uuid.uuid4()), "records": records})
    response = await client.get(f"/runs/{run_id}/frames", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [1.0, 2.0, 3.0]

@pytest.mark.asyncio
async def test_get_frames_for_unknown_run_returns_404(client):
    assert (await client.get("/runs/999999/frames")).status_code == 404

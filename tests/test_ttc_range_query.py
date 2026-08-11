import uuid
import pytest

async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]

@pytest.mark.asyncio
async def test_get_ttc_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    records = [{"seq": i, "t": float(i), "object_id": f"obj-{i}", "ttc_seconds": 3.2} for i in range(5)]
    await client.post(f"/runs/{run_id}/ttc", json={"batch_id": str(uuid.uuid4()), "records": records})
    response = await client.get(f"/runs/{run_id}/ttc", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [1.0, 2.0, 3.0]

@pytest.mark.asyncio
async def test_get_ttc_for_unknown_run_returns_404(client):
    assert (await client.get("/runs/999999/ttc")).status_code == 404

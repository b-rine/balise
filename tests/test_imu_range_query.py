import uuid
import pytest

async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]

@pytest.mark.asyncio
async def test_get_imu_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    records = [{"seq": i, "t": float(i), "ax": 0.0, "ay": 0.0, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.0} for i in range(5)]
    await client.post(f"/runs/{run_id}/imu", json={"batch_id": str(uuid.uuid4()), "records": records})
    response = await client.get(f"/runs/{run_id}/imu", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [1.0, 2.0, 3.0]

@pytest.mark.asyncio
async def test_get_imu_for_unknown_run_returns_404(client):
    assert (await client.get("/runs/999999/imu")).status_code == 404

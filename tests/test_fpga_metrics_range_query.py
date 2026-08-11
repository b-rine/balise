import uuid
import pytest

async def _create_run(client):
    return (await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})).json()["id"]

@pytest.mark.asyncio
async def test_get_fpga_metrics_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    records = [{"seq": i, "t": float(i), "stage": "inference", "latency_us": 100.0, "throughput_mbps": 200.0} for i in range(5)]
    await client.post(f"/runs/{run_id}/fpga_metrics", json={"batch_id": str(uuid.uuid4()), "records": records})
    response = await client.get(f"/runs/{run_id}/fpga_metrics", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [1.0, 2.0, 3.0]

@pytest.mark.asyncio
async def test_get_fpga_metrics_for_unknown_run_returns_404(client):
    assert (await client.get("/runs/999999/fpga_metrics")).status_code == 404

import pytest


@pytest.mark.asyncio
async def test_create_run_returns_201_with_run_id(client):
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    assert response.status_code == 201
    body = response.json()
    assert "id" in body
    assert body["platform"] == "jetson-orin"
    assert body["source_type"] == "real"
    assert body["ended_at"] is None


@pytest.mark.asyncio
async def test_patch_run_sets_ended_at(client):
    create_response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    run_id = create_response.json()["id"]

    patch_response = await client.patch(f"/runs/{run_id}", json={"ended_at": "2026-08-10T12:00:00Z"})
    assert patch_response.status_code == 200
    assert patch_response.json()["ended_at"] is not None


@pytest.mark.asyncio
async def test_patch_unknown_run_returns_404(client):
    response = await client.patch("/runs/999999", json={"ended_at": "2026-08-10T12:00:00Z"})
    assert response.status_code == 404

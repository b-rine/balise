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

    patch_response = await client.patch(f"/runs/{run_id}", json={"mark_ended": True})
    assert patch_response.status_code == 200
    assert patch_response.json()["ended_at"] is not None


@pytest.mark.asyncio
async def test_patch_unknown_run_returns_404(client):
    response = await client.patch("/runs/999999", json={"ended_at": "2026-08-10T12:00:00Z"})
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_list_runs_without_filters_returns_all(client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    await client.post("/runs", json={"platform": "jetson-nano", "source_type": "sim"})

    response = await client.get("/runs")
    assert response.status_code == 200
    assert len(response.json()) == 2


@pytest.mark.asyncio
async def test_list_runs_filters_by_platform(client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    await client.post("/runs", json={"platform": "jetson-nano", "source_type": "real"})

    response = await client.get("/runs", params={"platform": "jetson-orin"})
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["platform"] == "jetson-orin"


@pytest.mark.asyncio
async def test_list_runs_filters_by_source_type(client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "sim"})

    response = await client.get("/runs", params={"source_type": "sim"})
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["source_type"] == "sim"


@pytest.mark.asyncio
async def test_list_runs_after_cursor_paginates(client):
    first = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    second = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    first_id = first.json()["id"]
    second_id = second.json()["id"]

    response = await client.get("/runs", params={"after": first_id})
    assert response.status_code == 200
    ids = {row["id"] for row in response.json()}
    assert first_id not in ids
    assert second_id in ids

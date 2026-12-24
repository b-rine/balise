import pytest


@pytest.mark.asyncio
async def test_health_does_not_require_an_api_key(unauthenticated_client):
    response = await unauthenticated_client.get("/health")
    assert response.status_code == 200


@pytest.mark.asyncio
async def test_request_without_api_key_is_rejected(unauthenticated_client):
    response = await unauthenticated_client.post(
        "/runs", json={"platform": "jetson-orin", "source_type": "real"}
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_request_with_wrong_api_key_is_rejected(unauthenticated_client):
    unauthenticated_client.headers["X-API-Key"] = "wrong-key"
    response = await unauthenticated_client.post(
        "/runs", json={"platform": "jetson-orin", "source_type": "real"}
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_request_with_correct_api_key_succeeds(client):
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    assert response.status_code == 201


@pytest.mark.asyncio
async def test_non_ascii_api_key_is_rejected(unauthenticated_client):
    response = await unauthenticated_client.get("/runs", headers={b"X-API-Key": b"wrong-\xff"})
    assert response.status_code == 401

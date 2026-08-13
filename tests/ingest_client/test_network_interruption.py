import asyncio

import httpx
import pytest

from app.config import settings
from balise_client.buffer import SqliteBatchBuffer
from balise_client.client import IngestClient


class FlakyTransport(httpx.BaseTransport):
    """Fail the first requests, then delegate to a real HTTP transport."""

    def __init__(self, real_transport: httpx.BaseTransport, fail_first_n: int) -> None:
        self._real_transport = real_transport
        self._remaining_failures = fail_first_n

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise httpx.ConnectError("simulated network outage", request=request)
        return self._real_transport.handle_request(request)


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


@pytest.mark.asyncio
async def test_buffered_records_flush_with_no_gaps_or_duplicates_after_network_recovers(
    client, live_server_base_url, tmp_path
):
    run_id = await _create_run(client)

    flaky_transport = FlakyTransport(httpx.HTTPTransport(), fail_first_n=3)
    http_client = httpx.Client(
        transport=flaky_transport,
        base_url=live_server_base_url,
        timeout=5.0,
        headers={"X-API-Key": settings.api_key},
    )

    ingest_client = IngestClient(
        run_id=run_id,
        http_client=http_client,
        buffer_path=str(tmp_path / "buffer.sqlite"),
        batch_size=1,
        flush_interval_s=0.05,
    )
    ingest_client.start()
    for i in range(5):
        ingest_client.record_pose(t=i * 0.1, x=float(i), y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    async def all_poses_landed() -> bool:
        response = await client.get(f"/runs/{run_id}/poses")
        return len(response.json()) == 5

    deadline = asyncio.get_event_loop().time() + 5.0
    while not await all_poses_landed():
        assert asyncio.get_event_loop().time() < deadline, "buffered poses did not flush after recovery"
        await asyncio.sleep(0.05)

    ingest_client.stop(timeout=10.0)

    response = await client.get(f"/runs/{run_id}/poses")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 5
    assert sorted(row["t"] for row in body) == pytest.approx([0.0, 0.1, 0.2, 0.3, 0.4])


@pytest.mark.asyncio
async def test_a_failed_batch_keeps_its_original_batch_id_on_retry(
    client, live_server_base_url, tmp_path
):
    run_id = await _create_run(client)
    buffer_path = str(tmp_path / "buffer.sqlite")

    always_fails = FlakyTransport(httpx.HTTPTransport(), fail_first_n=10_000)
    http_client = httpx.Client(
        transport=always_fails,
        base_url=live_server_base_url,
        timeout=5.0,
        headers={"X-API-Key": settings.api_key},
    )

    ingest_client = IngestClient(
        run_id=run_id,
        http_client=http_client,
        buffer_path=buffer_path,
        batch_size=1,
        flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    await asyncio.sleep(0.3)

    inspector = SqliteBatchBuffer(buffer_path)
    pending = inspector.pending()
    assert len(pending) == 1
    first_seen_batch_id = pending[0][0]

    await asyncio.sleep(0.3)

    pending_again = inspector.pending()
    assert len(pending_again) == 1
    assert pending_again[0][0] == first_seen_batch_id
    inspector.close()

    ingest_client.stop(timeout=2.0)

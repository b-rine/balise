import hashlib

import httpx
import pytest

from app.config import settings
from balise_client.client import IngestClient


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


@pytest.mark.asyncio
async def test_record_pose_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    for i in range(3):
        ingest_client.record_pose(t=i * 0.1, x=float(i), y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/poses")
    assert response.status_code == 200
    assert len(response.json()) == 3


@pytest.mark.asyncio
async def test_record_imu_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_imu(t=0.0, ax=0.1, ay=0.2, az=9.8, gx=0.0, gy=0.0, gz=0.01)
    ingest_client.record_imu(t=0.01, ax=0.1, ay=0.2, az=9.8, gx=0.0, gy=0.0, gz=0.01)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/imu")
    assert len(response.json()) == 2


@pytest.mark.asyncio
async def test_record_ttc_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_ttc(t=0.0, object_id="obj-1", ttc_seconds=3.2, bbox_json={"x": 1, "y": 2})
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/ttc")
    body = response.json()
    assert len(body) == 1
    assert body[0]["object_id"] == "obj-1"


@pytest.mark.asyncio
async def test_record_fpga_metric_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_fpga_metric(t=0.0, stage="inference", latency_us=3400.2, throughput_mbps=200.0)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/fpga_metrics")
    body = response.json()
    assert len(body) == 1
    assert body[0]["stage"] == "inference"


@pytest.mark.asyncio
async def test_record_frame_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)
    body = b"live server frame"
    blob_ref = f"sha256:{hashlib.sha256(body).hexdigest()}"
    async with httpx.AsyncClient(
        base_url=live_server_base_url, headers={"X-API-Key": settings.api_key}
    ) as live_client:
        upload = await live_client.put(
            f"/blobs/{blob_ref}", content=body, headers={"Content-Type": "image/jpeg"}
        )
    assert upload.status_code == 204

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_frame(t=0.0, blob_ref=blob_ref, width=1920, height=1080)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/frames")
    body = response.json()
    assert len(body) == 1
    assert body[0]["blob_ref"] == blob_ref


@pytest.mark.asyncio
async def test_size_threshold_sends_without_waiting_for_the_timer(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"),
        batch_size=2, flush_interval_s=60.0,
    )
    ingest_client.start()
    ingest_client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)
    ingest_client.record_pose(t=0.1, x=1.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    async def two_poses_landed() -> bool:
        response = await client.get(f"/runs/{run_id}/poses")
        return len(response.json()) == 2

    import asyncio
    deadline = asyncio.get_event_loop().time() + 5.0
    while not await two_poses_landed():
        assert asyncio.get_event_loop().time() < deadline, "size-threshold batch was not sent promptly"
        await asyncio.sleep(0.05)

    ingest_client.stop(timeout=5.0)

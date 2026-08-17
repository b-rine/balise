import asyncio
import hashlib
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from app.blobs import BlobStat, BlobStore, LocalBlobStore, S3BlobStore


async def exercise_blob_store(
    store: BlobStore, spool_root: Path, *, source_remains: bool
) -> str:
    body = bytes(range(256)) * (9 * 1024 * 1024 // 256 + 1)
    digest = hashlib.sha256(body).hexdigest()
    blob_ref = f"sha256:{digest}"
    missing_ref = f"sha256:{'0' * 64}"
    tmp_path = spool_root / "spool-conformance"
    tmp_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path.write_bytes(body)

    await store.put_from_path(tmp_path, blob_ref, "application/octet-stream")

    assert tmp_path.exists() is source_remains
    if source_remains:
        await asyncio.to_thread(tmp_path.unlink)
    chunks = [chunk async for chunk in store.get_stream(blob_ref)]
    assert b"".join(chunks) == body
    assert len(chunks) > 1
    assert all(len(chunk) <= 64 * 1024 for chunk in chunks)
    assert await store.exists(blob_ref) is True
    assert await store.exists(missing_ref) is False
    assert await store.stat(blob_ref) == BlobStat(size_bytes=len(body))
    assert await store.stat(missing_ref) is None
    with pytest.raises(FileNotFoundError):
        async for _ in store.get_stream(missing_ref):
            pass
    return blob_ref


@pytest.mark.parametrize("backend", ["local", "s3"])
async def test_blob_store_conformance(tmp_path: Path, backend: str) -> None:
    if backend == "local":
        store: BlobStore = LocalBlobStore(tmp_path / "blobs")
        await exercise_blob_store(store, tmp_path / "spool", source_remains=False)
        return

    with mock_aws():
        client = boto3.client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        client.create_bucket(Bucket="balise-test")
        store = S3BlobStore(
            endpoint_url="https://s3.amazonaws.com",
            bucket="balise-test",
            region="us-east-1",
            access_key_id="test",
            secret_access_key="test",
        )
        blob_ref = await exercise_blob_store(
            store, tmp_path / "spool", source_remains=True
        )
        digest = blob_ref.removeprefix("sha256:")
        response = client.head_object(
            Bucket="balise-test", Key=f"{digest[:2]}/{digest[2:4]}/{digest}"
        )
        assert response["ContentType"] == "application/octet-stream"

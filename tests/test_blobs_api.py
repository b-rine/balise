import asyncio
import hashlib
from pathlib import Path

import boto3
import pytest
from moto import mock_aws
from sqlalchemy import delete, func, select

from app.blobs import S3BlobStore, get_blob_store
from app.config import settings
from app.main import app
from app.models import Blob


def blob_ref(body: bytes) -> str:
    return f"sha256:{hashlib.sha256(body).hexdigest()}"


@pytest.fixture(autouse=True)
def create_spool_root():
    Path(settings.blob_spool_root).mkdir(parents=True)
    yield
    assert list(Path(settings.blob_spool_root).glob("spool-*")) == []


async def test_upload_then_retrieve(client):
    body = b"identical bytes\x00\xff"
    ref = blob_ref(body)
    response = await client.put(f"/blobs/{ref}", content=body, headers={"Content-Type": "image/jpeg"})
    assert response.status_code == 204
    response = await client.get(f"/blobs/{ref}")
    assert response.status_code == 200
    assert response.content == body
    assert response.headers["content-type"] == "image/jpeg"


async def test_digest_mismatch_stores_nothing(client, db_session):
    ref = blob_ref(b"expected")
    assert (await client.put(f"/blobs/{ref}", content=b"wrong")).status_code == 400
    assert (await client.get(f"/blobs/{ref}")).status_code == 404
    assert await db_session.scalar(select(func.count()).select_from(Blob)) == 0


async def test_malformed_ref(client):
    assert (await client.put("/blobs/sha256:ABC", content=b"x")).status_code == 422


async def test_reupload_preserves_object_and_first_content_type(client, db_session):
    body = b"immutable"
    ref = blob_ref(body)
    assert (await client.put(f"/blobs/{ref}", content=body, headers={"Content-Type": "image/png"})).status_code == 204
    assert (await client.put(f"/blobs/{ref}", content=body, headers={"Content-Type": "text/plain"})).status_code == 204
    assert await db_session.scalar(select(func.count()).select_from(Blob).where(Blob.blob_ref == ref)) == 1
    row = await db_session.scalar(select(Blob).where(Blob.blob_ref == ref))
    assert row.content_type == "image/png"
    response = await client.get(f"/blobs/{ref}")
    assert response.content == body
    assert response.headers["content-type"] == "image/png"


async def test_head_missing_then_existing(client):
    body = b"head"
    ref = blob_ref(body)
    assert (await client.head(f"/blobs/{ref}")).status_code == 404
    await client.put(f"/blobs/{ref}", content=body)
    response = await client.head(f"/blobs/{ref}")
    assert response.status_code == 200
    assert response.headers["content-length"] == str(len(body))


async def test_get_missing(client):
    assert (await client.get(f"/blobs/{blob_ref(b'missing')}")).status_code == 404


@pytest.mark.parametrize("method", ["put", "get", "head"])
async def test_unauthenticated_on_each_route(unauthenticated_client, method):
    request = getattr(unauthenticated_client, method)
    if method == "put":
        response = await request(f"/blobs/{blob_ref(b'auth')}", content=b"auth")
    else:
        response = await request(f"/blobs/{blob_ref(b'auth')}")
    assert response.status_code == 401


@pytest.mark.parametrize("content_length", ["accurate", "absent", "understated"])
async def test_oversized_body_stores_nothing(client, db_session, monkeypatch, content_length):
    monkeypatch.setattr(settings, "max_blob_bytes", 4)
    body = b"12345"
    headers = {}
    content = body
    if content_length == "absent":
        async def stream():
            yield body
        content = stream()
    elif content_length == "understated":
        headers["Content-Length"] = "1"
    response = await client.put(f"/blobs/{blob_ref(body)}", content=content, headers=headers)
    assert response.status_code == 413
    assert await db_session.scalar(select(func.count()).select_from(Blob)) == 0
    assert not Path(settings.blob_local_root).exists()


async def test_local_sharding(client):
    first = b"first shard"
    second = next(body for i in range(10000) if (body := f"second{i}".encode()) and hashlib.sha256(body).digest()[0] != hashlib.sha256(first).digest()[0])
    refs = [blob_ref(first), blob_ref(second)]
    await client.put(f"/blobs/{refs[0]}", content=first)
    await client.put(f"/blobs/{refs[1]}", content=second)
    paths = [Path(settings.blob_local_root) / ref[7:9] / ref[9:11] / ref[7:] for ref in refs]
    assert all(path.is_file() for path in paths)
    assert paths[0].parent.parent != paths[1].parent.parent


async def test_concurrent_puts_same_digest(client, db_session):
    body = b"race"
    ref = blob_ref(body)
    responses = await asyncio.gather(
        client.put(f"/blobs/{ref}", content=body),
        client.put(f"/blobs/{ref}", content=body),
    )
    assert [response.status_code for response in responses] == [204, 204]
    assert await db_session.scalar(select(func.count()).select_from(Blob).where(Blob.blob_ref == ref)) == 1


async def test_successful_upload_leaves_no_spool_file_on_a_copying_backend(client):
    """Every other test here runs against LocalBlobStore, whose os.replace CONSUMES
    the spool file — so they pass whether or not the router cleans up on success.
    S3's upload_fileobj copies it, and the unconditional finally is the only thing
    between that and one leaked spool file per upload on the default backend."""
    with mock_aws():
        boto3.client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        ).create_bucket(Bucket="balise-test")
        store = S3BlobStore(
            endpoint_url="https://s3.amazonaws.com",
            bucket="balise-test",
            region="us-east-1",
            access_key_id="test",
            secret_access_key="test",
        )
        app.dependency_overrides[get_blob_store] = lambda: store
        try:
            body = b"copied, not moved"
            ref = blob_ref(body)
            assert (await client.put(f"/blobs/{ref}", content=body)).status_code == 204
            assert list(Path(settings.blob_spool_root).glob("spool-*")) == []
            assert (await client.get(f"/blobs/{ref}")).content == body
        finally:
            app.dependency_overrides.pop(get_blob_store, None)


async def test_object_without_row_gets_and_put_heals(client, db_session):
    body = b"healing"
    ref = blob_ref(body)
    await client.put(f"/blobs/{ref}", content=body, headers={"Content-Type": "image/png"})
    await db_session.execute(delete(Blob).where(Blob.blob_ref == ref))
    await db_session.commit()

    response = await client.get(f"/blobs/{ref}")
    assert response.status_code == 200
    assert response.content == body
    assert response.headers["content-type"] == "application/octet-stream"

    assert (await client.put(f"/blobs/{ref}", content=body, headers={"Content-Type": "image/webp"})).status_code == 204
    assert await db_session.scalar(select(func.count()).select_from(Blob).where(Blob.blob_ref == ref)) == 1
    assert (await client.get(f"/blobs/{ref}")).content == body

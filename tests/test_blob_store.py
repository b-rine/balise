import hashlib
from pathlib import Path

import pytest

from app.blobs import BlobStat, BlobStore, get_blob_store


async def exercise_blob_store(store: BlobStore, spool_root: Path) -> None:
    body = bytes(range(256)) * 513
    digest = hashlib.sha256(body).hexdigest()
    blob_ref = f"sha256:{digest}"
    missing_ref = f"sha256:{'0' * 64}"
    tmp_path = spool_root / "spool-conformance"
    tmp_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path.write_bytes(body)

    await store.put_from_path(tmp_path, blob_ref, "application/octet-stream")

    assert not tmp_path.exists()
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


async def test_blob_store_conformance_local(tmp_path: Path) -> None:
    store: BlobStore = get_blob_store()
    await exercise_blob_store(store, tmp_path / "spool")

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Protocol

from app.config import settings


_CHUNK_SIZE = 64 * 1024


@dataclass(frozen=True)
class BlobStat:
    size_bytes: int


class BlobStore(Protocol):
    async def put_from_path(
        self, tmp_path: Path, blob_ref: str, content_type: str
    ) -> None: ...

    async def get_stream(self, blob_ref: str) -> AsyncIterator[bytes]:
        if False:
            yield b""

    async def exists(self, blob_ref: str) -> bool: ...

    async def stat(self, blob_ref: str) -> BlobStat | None: ...


class LocalBlobStore:
    def __init__(self, root: Path) -> None:
        self._root = Path(root)

    def _object_path(self, blob_ref: str) -> Path:
        digest = blob_ref.removeprefix("sha256:")
        return self._root / digest[:2] / digest[2:4] / digest

    async def put_from_path(
        self, tmp_path: Path, blob_ref: str, content_type: str
    ) -> None:
        # Kept for backend parity; local storage intentionally does not persist it.
        del content_type
        object_path = self._object_path(blob_ref)

        def publish() -> None:
            object_path.parent.mkdir(parents=True, exist_ok=True)
            os.replace(tmp_path, object_path)

        await asyncio.to_thread(publish)

    async def get_stream(self, blob_ref: str) -> AsyncIterator[bytes]:
        object_path = self._object_path(blob_ref)
        file = await asyncio.to_thread(object_path.open, "rb")
        try:
            while chunk := await asyncio.to_thread(file.read, _CHUNK_SIZE):
                yield chunk
        finally:
            await asyncio.to_thread(file.close)

    async def exists(self, blob_ref: str) -> bool:
        object_path = self._object_path(blob_ref)
        return await asyncio.to_thread(object_path.is_file)

    async def stat(self, blob_ref: str) -> BlobStat | None:
        object_path = self._object_path(blob_ref)

        def read_stat() -> BlobStat | None:
            try:
                size_bytes = object_path.stat().st_size
            except FileNotFoundError:
                return None
            return BlobStat(size_bytes=size_bytes)

        return await asyncio.to_thread(read_stat)


@lru_cache
def get_blob_store() -> BlobStore:
    if settings.blob_backend == "local":
        if settings.blob_local_root is None:
            raise RuntimeError("blob_local_root is required for the local blob backend")
        return LocalBlobStore(settings.blob_local_root)
    if settings.blob_backend == "s3":
        raise RuntimeError("S3 blob storage is not implemented yet")
    raise RuntimeError(f"unsupported blob backend: {settings.blob_backend!r}")

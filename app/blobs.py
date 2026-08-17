import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Protocol

import boto3
from botocore.exceptions import ClientError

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


class S3BlobStore:
    def __init__(
        self,
        endpoint_url: str,
        bucket: str,
        region: str,
        access_key_id: str,
        secret_access_key: str,
    ) -> None:
        self._endpoint_url = endpoint_url
        self._bucket = bucket
        self._region = region
        self._access_key_id = access_key_id
        self._secret_access_key = secret_access_key
        self._client: Any | None = None
        self._client_lock = asyncio.Lock()

    def _object_key(self, blob_ref: str) -> str:
        digest = blob_ref.removeprefix("sha256:")
        return f"{digest[:2]}/{digest[2:4]}/{digest}"

    async def _get_client(self) -> Any:
        if self._client is None:
            async with self._client_lock:
                if self._client is None:
                    self._client = await asyncio.to_thread(
                        boto3.client,
                        "s3",
                        endpoint_url=self._endpoint_url,
                        region_name=self._region,
                        aws_access_key_id=self._access_key_id,
                        aws_secret_access_key=self._secret_access_key,
                    )
        return self._client

    async def put_from_path(
        self, tmp_path: Path, blob_ref: str, content_type: str
    ) -> None:
        client = await self._get_client()
        object_key = self._object_key(blob_ref)

        def upload() -> None:
            with tmp_path.open("rb") as file:
                client.upload_fileobj(
                    file,
                    self._bucket,
                    object_key,
                    ExtraArgs={"ContentType": content_type},
                )

        await asyncio.to_thread(upload)

    async def get_stream(self, blob_ref: str) -> AsyncIterator[bytes]:
        client = await self._get_client()
        object_key = self._object_key(blob_ref)
        try:
            response = await asyncio.to_thread(
                client.get_object, Bucket=self._bucket, Key=object_key
            )
        except ClientError as exc:
            if _is_missing_key(exc):
                raise FileNotFoundError(blob_ref) from exc
            raise

        body = response["Body"]
        try:
            while chunk := await asyncio.to_thread(body.read, _CHUNK_SIZE):
                yield chunk
        finally:
            await asyncio.to_thread(body.close)

    async def exists(self, blob_ref: str) -> bool:
        return await self.stat(blob_ref) is not None

    async def stat(self, blob_ref: str) -> BlobStat | None:
        client = await self._get_client()
        try:
            response = await asyncio.to_thread(
                client.head_object,
                Bucket=self._bucket,
                Key=self._object_key(blob_ref),
            )
        except ClientError as exc:
            if _is_missing_key(exc):
                return None
            raise
        return BlobStat(size_bytes=response["ContentLength"])


def _is_missing_key(exc: ClientError) -> bool:
    return exc.response.get("Error", {}).get("Code") in {
        "404",
        "NoSuchKey",
        "NotFound",
    }


@lru_cache
def get_blob_store() -> BlobStore:
    if settings.blob_backend == "local":
        if settings.blob_local_root is None:
            raise RuntimeError("blob_local_root is required for the local blob backend")
        return LocalBlobStore(settings.blob_local_root)
    if settings.blob_backend == "s3":
        required = (
            settings.blob_s3_endpoint_url,
            settings.blob_s3_bucket,
            settings.blob_s3_region,
            settings.blob_s3_access_key_id,
            settings.blob_s3_secret_access_key,
        )
        if any(value is None for value in required):
            raise RuntimeError("all blob_s3 settings are required for the S3 backend")
        return S3BlobStore(
            endpoint_url=settings.blob_s3_endpoint_url,
            bucket=settings.blob_s3_bucket,
            region=settings.blob_s3_region,
            access_key_id=settings.blob_s3_access_key_id,
            secret_access_key=settings.blob_s3_secret_access_key,
        )
    raise RuntimeError(f"unsupported blob backend: {settings.blob_backend!r}")

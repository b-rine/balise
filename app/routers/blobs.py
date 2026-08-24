import asyncio
import hashlib
import logging
import re
import uuid
from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.blobs import BlobStore, get_blob_store
from app.config import settings
from app.db import get_session
from app.models import Blob


router = APIRouter(prefix="/blobs", tags=["blobs"])
logger = logging.getLogger(__name__)
_BLOB_REF_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")
_DEFAULT_CONTENT_TYPE = "application/octet-stream"


def _validate_blob_ref(blob_ref: str) -> str:
    if _BLOB_REF_RE.fullmatch(blob_ref) is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail="invalid blob_ref"
        )
    return blob_ref


@router.put("/{blob_ref}", status_code=status.HTTP_204_NO_CONTENT)
async def put_blob(
    blob_ref: str,
    request: Request,
    session: AsyncSession = Depends(get_session),
    store: BlobStore = Depends(get_blob_store),
) -> Response:
    _validate_blob_ref(blob_ref)
    spool_path = Path(settings.blob_spool_root) / f"spool-{uuid.uuid4()}"
    spool_file = None

    try:
        spool_file = await asyncio.to_thread(spool_path.open, "xb")
        digest = hashlib.sha256()
        size_bytes = 0
        async for chunk in request.stream():
            size_bytes += len(chunk)
            if size_bytes > settings.max_blob_bytes:
                raise HTTPException(
                    status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                    detail="blob exceeds maximum size",
                )
            digest.update(chunk)
            await asyncio.to_thread(spool_file.write, chunk)

        await asyncio.to_thread(spool_file.close)
        if digest.hexdigest() != blob_ref.removeprefix("sha256:"):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="blob digest mismatch")

        content_type = request.headers.get("content-type") or _DEFAULT_CONTENT_TYPE
        await store.put_from_path(spool_path, blob_ref, content_type)
        statement = insert(Blob).values(
            blob_ref=blob_ref,
            size_bytes=size_bytes,
            content_type=content_type,
        ).on_conflict_do_nothing(index_elements=[Blob.blob_ref])
        await session.execute(statement)
        await session.commit()
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    finally:
        if spool_file is not None and not spool_file.closed:
            await asyncio.to_thread(spool_file.close)
        await asyncio.to_thread(spool_path.unlink, missing_ok=True)


async def _published_stat(blob_ref: str, session: AsyncSession, store: BlobStore) -> tuple[str, int]:
    """The committed `blobs` row is what "exists" means (D15) — it is the last
    step of a publish, so every reader flips at the same instant. The row is
    necessary but not sufficient: a stale row whose object is gone still 404s
    (D6), and only the log distinguishes that from an unknown ref."""
    content_type = await session.scalar(select(Blob.content_type).where(Blob.blob_ref == blob_ref))
    if content_type is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="blob not found")
    blob_stat = await store.stat(blob_ref)
    if blob_stat is None:
        logger.warning("blobs row %s names an object the store does not hold", blob_ref)
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="blob not found")
    return content_type, blob_stat.size_bytes


@router.get("/{blob_ref}")
async def get_blob(
    blob_ref: str,
    session: AsyncSession = Depends(get_session),
    store: BlobStore = Depends(get_blob_store),
) -> StreamingResponse:
    _validate_blob_ref(blob_ref)
    content_type, size_bytes = await _published_stat(blob_ref, session, store)
    return StreamingResponse(
        store.get_stream(blob_ref),
        media_type=content_type,
        headers={"Content-Length": str(size_bytes)},
    )


@router.head("/{blob_ref}")
async def head_blob(
    blob_ref: str,
    session: AsyncSession = Depends(get_session),
    store: BlobStore = Depends(get_blob_store),
) -> Response:
    _validate_blob_ref(blob_ref)
    _, size_bytes = await _published_stat(blob_ref, session, store)
    return Response(headers={"Content-Length": str(size_bytes)})

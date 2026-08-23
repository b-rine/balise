import os
import time
from contextlib import asynccontextmanager
from math import isfinite
from pathlib import Path
from typing import AsyncIterator

from fastapi import Depends, FastAPI, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.middleware.sessions import SessionMiddleware

from app.auth import require_api_key
from app.config import settings
from app.routers import blobs, fpga_metrics, frames, imu, poses, runs, ttc, ui
from app.ui_auth import NotAuthenticated


_S3_SETTINGS = (
    "blob_s3_endpoint_url",
    "blob_s3_bucket",
    "blob_s3_region",
    "blob_s3_access_key_id",
    "blob_s3_secret_access_key",
)
_STALE_SPOOL_SECONDS = 60 * 60


def _prepare_blob_storage() -> None:
    if settings.blob_backend not in {"s3", "local"}:
        raise RuntimeError("blob_backend must be 's3' or 'local'")

    if settings.blob_backend == "s3":
        missing = [name for name in _S3_SETTINGS if not getattr(settings, name)]
        if missing:
            raise RuntimeError(f"missing required S3 blob settings: {', '.join(missing)}")

    if settings.blob_spool_root is None:
        raise RuntimeError("blob_spool_root is required for every blob backend")

    spool_root = Path(settings.blob_spool_root)
    spool_root.mkdir(parents=True, exist_ok=True)
    if not os.access(spool_root, os.W_OK):
        raise RuntimeError(f"blob_spool_root is not writable: {spool_root}")

    if settings.blob_backend == "local":
        if settings.blob_local_root is None:
            raise RuntimeError("blob_local_root is required for the local blob backend")
        local_root = Path(settings.blob_local_root)
        local_root.mkdir(parents=True, exist_ok=True)
        if not os.access(local_root, os.W_OK):
            raise RuntimeError(f"blob_local_root is not writable: {local_root}")
        if os.stat(spool_root).st_dev != os.stat(local_root).st_dev:
            raise RuntimeError("blob_spool_root and blob_local_root must be on the same filesystem")

    cutoff = time.time() - _STALE_SPOOL_SECONDS
    for path in spool_root.glob("spool-*"):
        if path.is_file() and path.stat().st_mtime < cutoff:
            path.unlink()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    _prepare_blob_storage()
    yield


app = FastAPI(title="Balise", lifespan=lifespan)
app.add_middleware(
    SessionMiddleware, secret_key=settings.session_secret, https_only=settings.session_https_only
)
app.include_router(runs.router, dependencies=[Depends(require_api_key)])
app.include_router(poses.router, dependencies=[Depends(require_api_key)])
app.include_router(imu.router, dependencies=[Depends(require_api_key)])
app.include_router(ttc.router, dependencies=[Depends(require_api_key)])
app.include_router(fpga_metrics.router, dependencies=[Depends(require_api_key)])
app.include_router(frames.router, dependencies=[Depends(require_api_key)])
app.include_router(blobs.router, dependencies=[Depends(require_api_key)])
app.include_router(ui.router)


@app.exception_handler(RequestValidationError)
async def _validation_error_handler(request: Request, exc: RequestValidationError) -> Response:
    """A validation error echoes the value it rejected, and `json.dumps` refuses
    to emit `inf`/`nan` — so rejecting a non-finite `t` would render as a 500
    instead of the 422 it is. Stringify those floats and nothing else."""
    encoder = {float: lambda value: value if isfinite(value) else repr(value)}
    return JSONResponse(
        status_code=422,
        content={"detail": jsonable_encoder(exc.errors(), custom_encoder=encoder)},
    )


@app.exception_handler(NotAuthenticated)
async def _not_authenticated_handler(request: Request, exc: NotAuthenticated) -> Response:
    if request.headers.get("HX-Request"):
        return Response(status_code=200, headers={"HX-Redirect": "/ui/login"})
    return RedirectResponse(url="/ui/login", status_code=303)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}

import sys
from pathlib import Path

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.config import settings
from app.main import app

TABLES = ["ingest_batches", "poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics", "blobs", "runs"]


@pytest.fixture(autouse=True)
def isolated_blob_storage(tmp_path, monkeypatch, request):
    spool_root = tmp_path / "spool"
    local_root = tmp_path / "blobs"
    monkeypatch.setattr(settings, "blob_backend", "local")
    monkeypatch.setattr(settings, "blob_spool_root", spool_root)
    monkeypatch.setattr(settings, "blob_local_root", local_root)
    manages_spool_root = request.node.path.name != "test_blobs_api.py"
    if manages_spool_root:
        spool_root.mkdir(parents=True)

    get_blob_store = None
    blobs_module = sys.modules.get("app.blobs")
    if blobs_module is not None:
        get_blob_store = getattr(blobs_module, "get_blob_store", None)
    if get_blob_store is not None and hasattr(get_blob_store, "cache_clear"):
        get_blob_store.cache_clear()
    yield

    if manages_spool_root:
        assert list(Path(settings.blob_spool_root).glob("spool-*")) == []

    blobs_module = sys.modules.get("app.blobs")
    get_blob_store = getattr(blobs_module, "get_blob_store", None) if blobs_module else None
    if get_blob_store is not None and hasattr(get_blob_store, "cache_clear"):
        get_blob_store.cache_clear()


@pytest_asyncio.fixture(autouse=True)
async def clean_tables():
    yield
    engine = create_async_engine(settings.database_url)
    async with engine.begin() as conn:
        for table in TABLES:
            await conn.execute(text(f"TRUNCATE TABLE {table} CASCADE"))
    await engine.dispose()


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport, base_url="http://test", headers={"X-API-Key": settings.api_key}
    ) as ac:
        yield ac


@pytest_asyncio.fixture
async def unauthenticated_client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest_asyncio.fixture
async def ui_client():
    """An AsyncClient with a real logged-in session cookie already set."""
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        login = await ac.post("/ui/login", data={"api_key": settings.api_key})
        assert login.status_code == 303 and "session" in login.cookies, "fixture login failed"
        yield ac


@pytest_asyncio.fixture
async def db_session():
    engine = create_async_engine(settings.database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    async with session_factory() as session:
        yield session
    await engine.dispose()

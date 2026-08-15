import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.config import settings
from app.main import app

TABLES = ["ingest_batches", "poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics", "runs"]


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
    """An httpx AsyncClient that has already completed the /ui/login flow --
    its cookie jar carries a real session cookie, same as a logged-in
    browser. Use `unauthenticated_client` directly instead for tests that
    need to exercise the logged-out path itself."""
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        login = await ac.post("/ui/login", data={"api_key": settings.api_key})
        assert login.status_code == 303 and "session" in login.cookies, (
            f"ui_client fixture's own login failed (status={login.status_code}); "
            "every test using this fixture would otherwise fail downstream with a "
            "confusing redirect instead of this clear signal"
        )
        yield ac


@pytest_asyncio.fixture
async def db_session():
    engine = create_async_engine(settings.database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    async with session_factory() as session:
        yield session
    await engine.dispose()

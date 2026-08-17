import threading
import time

import pytest
import uvicorn
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.db import get_session
from app.main import app as fastapi_app


@pytest.fixture
def live_server_base_url(tmp_path):
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async def get_live_server_session():
        async with session_factory() as session:
            yield session

    fastapi_app.dependency_overrides[get_session] = get_live_server_session
    config = uvicorn.Config(fastapi_app, host="127.0.0.1", port=0, log_level="warning")
    server = uvicorn.Server(config)
    server.install_signal_handlers = lambda: None

    settings.blob_backend = "local"
    settings.blob_spool_root = tmp_path / "spool"
    settings.blob_local_root = tmp_path / "blobs"

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    deadline = time.monotonic() + 5.0
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.01)
    assert server.started, "uvicorn server did not start within 5s"

    port = server.servers[0].sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}"

    server.should_exit = True
    thread.join(timeout=5.0)
    fastapi_app.dependency_overrides.pop(get_session, None)

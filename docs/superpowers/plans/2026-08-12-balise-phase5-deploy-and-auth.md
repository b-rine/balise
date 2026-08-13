# Balise Phase 5 — Deploy and Polish — Implementation Plan

> **For agentic workers:** This plan is executed by Codex (via the codex:rescue skill), not the superpowers subagent-driven-development / executing-plans flow used for Phase 1. Steps still use checkbox (`- [ ]`) syntax so progress is trackable regardless of executor.

**Goal:** Implement `BALISE_OVERVIEW.md` roadmap steps 19 and 22: API key authentication on every route except `/health`, the deployment artifacts (Dockerfile, `docker-compose.yml` app service, a deploy runbook) needed to run Balise on the DigitalOcean droplet, and a README covering the data flow, timestamp policy, and idempotency design.

**Architecture:** Two small, independent additions to the existing FastAPI app, plus documentation:
- **Auth** (`app/auth.py`): a single FastAPI dependency, `require_api_key`, checked via constant-time comparison against `settings.api_key`. Applied at `include_router(..., dependencies=[Depends(require_api_key)])` for every router except the `/health` route, which stays defined directly on `app` with no dependency — matching `BALISE_OVERVIEW.md`'s Stack section ("single API key required on every route except `GET /health`... so external uptime monitors can hit it"). `balise_client.client.IngestClient` gains a matching `api_key` parameter so the Jetson can actually talk to an authenticated deployment.
- **Deployment**: a `Dockerfile` that installs the package and runs `alembic upgrade head` before starting `uvicorn`, and a `docker-compose.yml` `app` service alongside the existing `db` service. `alembic`'s `migrations/env.py` already reads `settings.database_url` (itself sourced from the `DATABASE_URL` env var), so no new migration-running code is needed — just wiring the container to invoke it.
- **Docs**: `README.md` at the repo root, `DEPLOY.md` for the droplet runbook.

**Tech Stack:** No new Python dependencies — `secrets.compare_digest` (stdlib) for the auth check, `httpx` (already a dependency) for the client-side header. Docker + Docker Compose for deployment (already assumed by the existing `docker-compose.yml`).

## Global Constraints

- Single static API key, loaded from `settings.api_key` (env var `API_KEY`, defaulting to `"balise-dev-key"` for local dev) — no per-user auth, no key rotation, no database-backed key table. This is a deliberate v1 scope limit per `BALISE_OVERVIEW.md`'s own Non-Goals ("Multi-tenant auth — single API key is sufficient... this is your own data, not a shared service, don't over-invest here").
- `GET /health` must remain reachable with **no** API key, on every router-inclusion change in this plan — this is a named requirement (external uptime monitors), not an oversight to fix later.
- Compare API keys with `secrets.compare_digest`, not `==` — cheap to do correctly, avoids a timing side-channel on a security-relevant comparison.
- This plan produces the deployment *artifacts* (Dockerfile, compose service, runbook). It does **not** itself provision a DigitalOcean droplet, run `docker compose up` against real cloud infrastructure, or re-run the network-interruption test against a real deployed instance (`BALISE_OVERVIEW.md` roadmap steps 20–21) — this workspace has no DigitalOcean credentials or droplet access, and Docker itself isn't reachable from this sandbox (confirmed: `docker compose up` fails with "Docker Desktop WSL integration not enabled" in this environment). Those two steps are manual/operational, documented as a runbook in `DEPLOY.md` for you to run yourself once a droplet exists — see the "Manual Follow-Up" section at the end of this plan.
- No TLS/reverse proxy, no key rotation, no rate limiting — out of scope for v1, matching the "don't over-invest" framing above.

## File Structure

```
balise/
  app/
    auth.py                # NEW — require_api_key dependency
    config.py                # MODIFIED — add api_key setting
    main.py                    # MODIFIED — wire require_api_key into every router except /health
  balise_client/
    client.py                    # MODIFIED — IngestClient accepts api_key, sends X-API-Key header
  tests/
    conftest.py                    # MODIFIED — client fixture sends X-API-Key; new unauthenticated_client fixture
    test_auth.py                     # NEW
    ingest_client/
      test_client_flush.py             # MODIFIED — pass api_key through
      test_network_interruption.py       # MODIFIED — pass api_key through
    test_deployment_artifacts.py         # NEW
  Dockerfile                             # NEW
  docker-compose.yml                       # MODIFIED — add app service
  DEPLOY.md                                  # NEW
  README.md                                    # NEW
  .env.example                                   # MODIFIED — add API_KEY
```

---

### Task 1: API key authentication (server + client)

**Files:**
- Create: `app/auth.py`
- Modify: `app/config.py`, `app/main.py`, `.env.example`
- Modify: `tests/conftest.py`
- Create: `tests/test_auth.py`
- Modify: `balise_client/client.py`
- Modify: `tests/ingest_client/test_client_flush.py`, `tests/ingest_client/test_network_interruption.py`

**Interfaces:**
- Consumes: `app.config.settings` (existing); `balise_client.client.IngestClient.__init__` signature from Phase 4.
- Produces: `app.auth.require_api_key` — a FastAPI dependency (`async def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None`) that raises `HTTPException(401)` on a missing or incorrect key. `settings.api_key: str` (default `"balise-dev-key"`). `IngestClient.__init__` gains `api_key: str | None = None` — when the client builds its own internal `httpx.Client` (i.e. `http_client` was not supplied), it sets `X-API-Key: {api_key}` as a default header on that client. Callers who pass their own `http_client` are responsible for setting the header themselves, matching the existing pattern where a caller-supplied `http_client` already bypasses `base_url` too.

Server and client land in one task/commit because they're interdependent: `tests/ingest_client/*` exercise `IngestClient` against the real live-server fixture, so once the server enforces auth, those tests fail until the client is updated to send the key. Splitting this into two commits would leave the suite red in between.

- [ ] **Step 1: Update `tests/conftest.py` — fixtures for both authenticated and unauthenticated clients**

```python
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
async def db_session():
    engine = create_async_engine(settings.database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    async with session_factory() as session:
        yield session
    await engine.dispose()
```

(Only the `client` fixture gained the `headers=` kwarg and the new `unauthenticated_client` fixture was added. `clean_tables` and `db_session` are unchanged from the current file. Because `client` now always sends a valid key, every existing test file that uses it — `test_runs_api.py`, `test_poses_api.py`, etc. — keeps working with no per-file changes.)

- [ ] **Step 2: Write the failing tests `tests/test_auth.py`**

```python
import pytest


@pytest.mark.asyncio
async def test_health_does_not_require_an_api_key(unauthenticated_client):
    response = await unauthenticated_client.get("/health")
    assert response.status_code == 200


@pytest.mark.asyncio
async def test_request_without_api_key_is_rejected(unauthenticated_client):
    response = await unauthenticated_client.post(
        "/runs", json={"platform": "jetson-orin", "source_type": "real"}
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_request_with_wrong_api_key_is_rejected(unauthenticated_client):
    unauthenticated_client.headers["X-API-Key"] = "wrong-key"
    response = await unauthenticated_client.post(
        "/runs", json={"platform": "jetson-orin", "source_type": "real"}
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_request_with_correct_api_key_succeeds(client):
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    assert response.status_code == 201
```

- [ ] **Step 3: Run the new tests to verify the failure mode is the expected one**

Run: `pytest tests/test_auth.py -v`
Expected: `test_health_does_not_require_an_api_key` and `test_request_with_correct_api_key_succeeds` PASS already (the app has no auth yet, so both succeed regardless). `test_request_without_api_key_is_rejected` and `test_request_with_wrong_api_key_is_rejected` FAIL — the app currently returns 201, not 401, for both.

- [ ] **Step 4: Add `api_key` to settings**

```python
# app/config.py
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")
    database_url: str = "postgresql+asyncpg://balise:balise@localhost:5432/balise"
    api_key: str = "balise-dev-key"


settings = Settings()
```

- [ ] **Step 5: Write `app/auth.py`**

```python
import secrets

from fastapi import Header, HTTPException

from app.config import settings


async def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None:
    if x_api_key is None or not secrets.compare_digest(x_api_key, settings.api_key):
        raise HTTPException(status_code=401, detail="missing or invalid API key")
```

- [ ] **Step 6: Wire the dependency into every router except `/health`**

```python
# app/main.py
from fastapi import Depends, FastAPI

from app.auth import require_api_key
from app.routers import fpga_metrics, frames, imu, poses, runs, ttc

app = FastAPI(title="Balise")
app.include_router(runs.router, dependencies=[Depends(require_api_key)])
app.include_router(poses.router, dependencies=[Depends(require_api_key)])
app.include_router(imu.router, dependencies=[Depends(require_api_key)])
app.include_router(ttc.router, dependencies=[Depends(require_api_key)])
app.include_router(fpga_metrics.router, dependencies=[Depends(require_api_key)])
app.include_router(frames.router, dependencies=[Depends(require_api_key)])


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

- [ ] **Step 7: Run `tests/test_auth.py` again to verify all four pass**

Run: `pytest tests/test_auth.py -v`
Expected: PASS (4 tests)

- [ ] **Step 8: Add `api_key` support to `IngestClient`**

```python
# balise_client/client.py
import threading
import uuid

import httpx

from balise_client.buffer import SqliteBatchBuffer
from balise_client.transport import TransportError, post_batch

STREAM_NAMES = ("poses", "imu", "ttc", "fpga_metrics", "frames")


class IngestClient:
    """Batches records per stream, buffers to local SQLite, and sends them to
    the Balise API in the background — designed to run on the Jetson.

    record_*() never blocks on network I/O: it only appends to an in-memory
    list and, at most, does one local SQLite insert (when a stream hits
    batch_size). All HTTP sending happens on the background flush thread,
    which wakes immediately when a size-threshold stage happens and
    otherwise polls every flush_interval_s.
    """

    def __init__(
        self,
        run_id: int,
        base_url: str | None = None,
        http_client: httpx.Client | None = None,
        api_key: str | None = None,
        buffer_path: str = "balise_buffer.sqlite",
        batch_size: int = 200,
        flush_interval_s: float = 1.0,
    ) -> None:
        if http_client is None:
            if base_url is None:
                raise ValueError("Provide either base_url or http_client")
            headers = {"X-API-Key": api_key} if api_key is not None else {}
            http_client = httpx.Client(base_url=base_url, timeout=5.0, headers=headers)
        self._http_client = http_client
        self._run_id = run_id
        self._batch_size = batch_size
        self._flush_interval_s = flush_interval_s
        self._buffer = SqliteBatchBuffer(buffer_path)
        self._pending_records: dict[str, list[dict]] = {stream: [] for stream in STREAM_NAMES}
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._flush_thread: threading.Thread | None = None

    def start(self) -> None:
        self._flush_thread = threading.Thread(target=self._flush_loop, daemon=True)
        self._flush_thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stage_all_streams()
        self._stop_event.set()
        self._wake_event.set()
        if self._flush_thread is not None:
            self._flush_thread.join(timeout=timeout)
        self._send_pending()
        self._buffer.close()

    def record_pose(
        self,
        t: float,
        x: float,
        y: float,
        z: float,
        qw: float,
        qx: float,
        qy: float,
        qz: float,
        cov_json: dict | None = None,
    ) -> None:
        self._record(
            "poses",
            {"t": t, "x": x, "y": y, "z": z, "qw": qw, "qx": qx, "qy": qy, "qz": qz, "cov_json": cov_json},
        )

    def record_imu(self, t: float, ax: float, ay: float, az: float, gx: float, gy: float, gz: float) -> None:
        self._record("imu", {"t": t, "ax": ax, "ay": ay, "az": az, "gx": gx, "gy": gy, "gz": gz})

    def record_ttc(self, t: float, object_id: str, ttc_seconds: float, bbox_json: dict | None = None) -> None:
        self._record(
            "ttc", {"t": t, "object_id": object_id, "ttc_seconds": ttc_seconds, "bbox_json": bbox_json}
        )

    def record_fpga_metric(self, t: float, stage: str, latency_us: float, throughput_mbps: float) -> None:
        self._record(
            "fpga_metrics",
            {"t": t, "stage": stage, "latency_us": latency_us, "throughput_mbps": throughput_mbps},
        )

    def record_frame(
        self,
        t: float,
        blob_ref: str,
        width: int,
        height: int,
        frame_path: str | None = None,
        exposure_ms: float | None = None,
    ) -> None:
        self._record(
            "frames",
            {
                "t": t,
                "blob_ref": blob_ref,
                "width": width,
                "height": height,
                "frame_path": frame_path,
                "exposure_ms": exposure_ms,
            },
        )

    def _record(self, stream: str, fields: dict) -> None:
        with self._lock:
            seq = len(self._pending_records[stream])
            self._pending_records[stream].append({"seq": seq, **fields})
            should_flush = len(self._pending_records[stream]) >= self._batch_size
        if should_flush:
            self._stage_batch(stream)
            self._wake_event.set()

    def _stage_batch(self, stream: str) -> None:
        with self._lock:
            records = self._pending_records[stream]
            if not records:
                return
            self._pending_records[stream] = []
        self._buffer.enqueue(uuid.uuid4(), self._run_id, stream, records)

    def _stage_all_streams(self) -> None:
        for stream in STREAM_NAMES:
            self._stage_batch(stream)

    def _flush_loop(self) -> None:
        while not self._stop_event.is_set():
            self._stage_all_streams()
            self._send_pending()
            self._wake_event.clear()
            self._wake_event.wait(self._flush_interval_s)

    def _send_pending(self) -> None:
        for batch_id, run_id, stream, records in self._buffer.pending():
            try:
                post_batch(self._http_client, run_id, stream, batch_id, records)
            except TransportError:
                continue
            self._buffer.mark_sent(uuid.UUID(batch_id))
```

(Only `__init__`'s signature and body changed — everything from `start()` onward is unchanged from Phase 4.)

- [ ] **Step 9: Update `tests/ingest_client/test_client_flush.py` to pass the key through**

Add `from app.config import settings` to the imports, and pass `api_key=settings.api_key` to every `IngestClient(...)` construction that uses `base_url=` (all six in this file):

```python
import pytest

from app.config import settings
from balise_client.client import IngestClient


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


@pytest.mark.asyncio
async def test_record_pose_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    for i in range(3):
        ingest_client.record_pose(t=i * 0.1, x=float(i), y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/poses")
    assert response.status_code == 200
    assert len(response.json()) == 3


@pytest.mark.asyncio
async def test_record_imu_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_imu(t=0.0, ax=0.1, ay=0.2, az=9.8, gx=0.0, gy=0.0, gz=0.01)
    ingest_client.record_imu(t=0.01, ax=0.1, ay=0.2, az=9.8, gx=0.0, gy=0.0, gz=0.01)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/imu")
    assert len(response.json()) == 2


@pytest.mark.asyncio
async def test_record_ttc_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_ttc(t=0.0, object_id="obj-1", ttc_seconds=3.2, bbox_json={"x": 1, "y": 2})
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/ttc")
    body = response.json()
    assert len(body) == 1
    assert body[0]["object_id"] == "obj-1"


@pytest.mark.asyncio
async def test_record_fpga_metric_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_fpga_metric(t=0.0, stage="inference", latency_us=3400.2, throughput_mbps=200.0)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/fpga_metrics")
    body = response.json()
    assert len(body) == 1
    assert body[0]["stage"] == "inference"


@pytest.mark.asyncio
async def test_record_frame_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"), flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_frame(t=0.0, blob_ref="frames/run-1/000000.jpg", width=1920, height=1080)
    ingest_client.stop(timeout=5.0)

    response = await client.get(f"/runs/{run_id}/frames")
    body = response.json()
    assert len(body) == 1
    assert body[0]["blob_ref"] == "frames/run-1/000000.jpg"


@pytest.mark.asyncio
async def test_size_threshold_sends_without_waiting_for_the_timer(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url, api_key=settings.api_key,
        buffer_path=str(tmp_path / "buffer.sqlite"),
        batch_size=2, flush_interval_s=60.0,
    )
    ingest_client.start()
    ingest_client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)
    ingest_client.record_pose(t=0.1, x=1.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    async def two_poses_landed() -> bool:
        response = await client.get(f"/runs/{run_id}/poses")
        return len(response.json()) == 2

    import asyncio
    deadline = asyncio.get_event_loop().time() + 5.0
    while not await two_poses_landed():
        assert asyncio.get_event_loop().time() < deadline, "size-threshold batch was not sent promptly"
        await asyncio.sleep(0.05)

    ingest_client.stop(timeout=5.0)
```

- [ ] **Step 10: Update `tests/ingest_client/test_network_interruption.py` to pass the key through**

Both tests in this file build their own `http_client` (to inject `FlakyTransport`), so the key goes on that client's `headers=` directly rather than via `IngestClient`'s `api_key=` param:

```python
import asyncio

import httpx
import pytest

from app.config import settings
from balise_client.buffer import SqliteBatchBuffer
from balise_client.client import IngestClient


class FlakyTransport(httpx.BaseTransport):
    """Fail the first requests, then delegate to a real HTTP transport."""

    def __init__(self, real_transport: httpx.BaseTransport, fail_first_n: int) -> None:
        self._real_transport = real_transport
        self._remaining_failures = fail_first_n

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        if self._remaining_failures > 0:
            self._remaining_failures -= 1
            raise httpx.ConnectError("simulated network outage", request=request)
        return self._real_transport.handle_request(request)


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


@pytest.mark.asyncio
async def test_buffered_records_flush_with_no_gaps_or_duplicates_after_network_recovers(
    client, live_server_base_url, tmp_path
):
    run_id = await _create_run(client)

    flaky_transport = FlakyTransport(httpx.HTTPTransport(), fail_first_n=3)
    http_client = httpx.Client(
        transport=flaky_transport,
        base_url=live_server_base_url,
        timeout=5.0,
        headers={"X-API-Key": settings.api_key},
    )

    ingest_client = IngestClient(
        run_id=run_id,
        http_client=http_client,
        buffer_path=str(tmp_path / "buffer.sqlite"),
        batch_size=1,
        flush_interval_s=0.05,
    )
    ingest_client.start()
    for i in range(5):
        ingest_client.record_pose(t=i * 0.1, x=float(i), y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    async def all_poses_landed() -> bool:
        response = await client.get(f"/runs/{run_id}/poses")
        return len(response.json()) == 5

    deadline = asyncio.get_event_loop().time() + 5.0
    while not await all_poses_landed():
        assert asyncio.get_event_loop().time() < deadline, "buffered poses did not flush after recovery"
        await asyncio.sleep(0.05)

    ingest_client.stop(timeout=10.0)

    response = await client.get(f"/runs/{run_id}/poses")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 5
    assert sorted(row["t"] for row in body) == pytest.approx([0.0, 0.1, 0.2, 0.3, 0.4])


@pytest.mark.asyncio
async def test_a_failed_batch_keeps_its_original_batch_id_on_retry(
    client, live_server_base_url, tmp_path
):
    run_id = await _create_run(client)
    buffer_path = str(tmp_path / "buffer.sqlite")

    always_fails = FlakyTransport(httpx.HTTPTransport(), fail_first_n=10_000)
    http_client = httpx.Client(
        transport=always_fails,
        base_url=live_server_base_url,
        timeout=5.0,
        headers={"X-API-Key": settings.api_key},
    )

    ingest_client = IngestClient(
        run_id=run_id,
        http_client=http_client,
        buffer_path=buffer_path,
        batch_size=1,
        flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    await asyncio.sleep(0.3)

    inspector = SqliteBatchBuffer(buffer_path)
    pending = inspector.pending()
    assert len(pending) == 1
    first_seen_batch_id = pending[0][0]

    await asyncio.sleep(0.3)

    pending_again = inspector.pending()
    assert len(pending_again) == 1
    assert pending_again[0][0] == first_seen_batch_id
    inspector.close()

    ingest_client.stop(timeout=2.0)
```

- [ ] **Step 11: Run the ingest client suite to verify it's green again end-to-end**

Run: `pytest tests/ingest_client/ -v`
Expected: PASS (16 tests) — this is the checkpoint that proves the client actually authenticates correctly against a real (now-authenticated) server, not just that the header is set somewhere.

- [ ] **Step 12: Add `API_KEY` to `.env.example`**

```
DATABASE_URL=postgresql+asyncpg://balise:balise@localhost:5432/balise
API_KEY=balise-dev-key
```

- [ ] **Step 13: Run the full suite**

Run: `pytest -v`
Expected: all 94 pre-existing tests plus the 4 new `test_auth.py` tests pass (98 total). The 16 `tests/ingest_client/` tests are part of that 94 and are included, not additional.

- [ ] **Step 14: Commit**

```bash
git add app/auth.py app/config.py app/main.py .env.example tests/conftest.py tests/test_auth.py balise_client/client.py tests/ingest_client/test_client_flush.py tests/ingest_client/test_network_interruption.py
git commit -m "Add API key authentication: every route requires X-API-Key except /health"
```

---

### Task 2: Deployment artifacts (Dockerfile, compose service, runbook)

**Files:**
- Create: `Dockerfile`, `DEPLOY.md`
- Modify: `docker-compose.yml`
- Create: `tests/test_deployment_artifacts.py`

**Interfaces:**
- Consumes: nothing from Task 1 at the code level (the artifacts reference `API_KEY`/`DATABASE_URL` as env var *names*, not by importing any Python).
- Produces: an `app` service in `docker-compose.yml` buildable from the new `Dockerfile`; `DEPLOY.md` documents the manual steps for provisioning the real droplet (see "Manual Follow-Up" at the end of this plan — those steps are not executed by this task).

Docker itself is not reachable from this sandbox (confirmed while scoping this plan — `docker compose` fails with a WSL-integration error), so this task cannot `docker build`/`docker compose up` to verify the artifacts. The two tests below are a substitute: static checks on file content that would catch the most likely authoring mistakes (service missing, migrations run after the server starts instead of before) without needing a Docker daemon.

- [ ] **Step 1: Write the failing tests `tests/test_deployment_artifacts.py`**

```python
from pathlib import Path


def test_docker_compose_defines_db_and_app_services():
    content = Path("docker-compose.yml").read_text()
    assert "\n  db:\n" in content
    assert "\n  app:\n" in content
    assert "build: ." in content


def test_dockerfile_runs_migrations_before_starting_uvicorn():
    content = Path("Dockerfile").read_text()
    migrate_index = content.index("alembic upgrade head")
    uvicorn_index = content.index("uvicorn")
    assert migrate_index < uvicorn_index
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_deployment_artifacts.py -v`
Expected: FAIL — `Dockerfile` doesn't exist yet (`FileNotFoundError`), and `docker-compose.yml` doesn't have an `app:` service yet.

- [ ] **Step 3: Write `Dockerfile`**

```dockerfile
FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml ./
COPY app ./app
COPY balise_client ./balise_client
COPY migrations ./migrations
COPY alembic.ini ./

RUN pip install --no-cache-dir .

EXPOSE 8000

CMD ["sh", "-c", "alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port 8000"]
```

(Migrations run as part of container startup, immediately before the server binds — this is what makes `alembic upgrade head` precede `uvicorn` in the same `CMD`, which is exactly what Step 1's second test checks. `migrations/env.py` already reads `settings.database_url`, itself sourced from the `DATABASE_URL` env var — no migration code changes needed, just making sure the container actually runs the command.)

- [ ] **Step 4: Add the `app` service to `docker-compose.yml`**

```yaml
services:
  db:
    image: timescale/timescaledb:latest-pg16
    environment:
      POSTGRES_USER: balise
      POSTGRES_PASSWORD: balise
      POSTGRES_DB: balise
    ports:
      - "5432:5432"
    volumes:
      - balise_pg_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U balise"]
      interval: 5s
      timeout: 5s
      retries: 5

  app:
    build: .
    environment:
      DATABASE_URL: postgresql+asyncpg://balise:balise@db:5432/balise
      API_KEY: ${API_KEY:-balise-dev-key}
    ports:
      - "8000:8000"
    depends_on:
      db:
        condition: service_healthy

volumes:
  balise_pg_data:
```

(`DATABASE_URL` here points at the compose network hostname `db`, not `localhost` — inside the compose network, the app container reaches Postgres by service name. `API_KEY` reads from the host's `API_KEY` env var if set, falling back to the same `balise-dev-key` default as `app/config.py` — set a real `API_KEY` in the shell or an `.env` file next to `docker-compose.yml` before deploying anywhere that isn't a local throwaway environment.)

- [ ] **Step 5: Run the tests to verify they pass**

Run: `pytest tests/test_deployment_artifacts.py -v`
Expected: PASS (2 tests)

- [ ] **Step 6: Write `DEPLOY.md`**

```markdown
# Deploying Balise

These steps assume a fresh Ubuntu DigitalOcean droplet and are run manually — they are not automated by anything in this repo, since deploying requires real cloud credentials and droplet access that no automated tool in this project has.

## 1. Provision the droplet

Create an Ubuntu 24.04 droplet (the cheapest tier is enough — this is a single-user telemetry API, not a public service). Note its public IP.

## 2. Install Docker

SSH in, then:

```bash
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER
```

Log out and back in for the group change to take effect.

## 3. Clone the repo and set a real API key

```bash
git clone <this repo's URL> balise
cd balise
echo "API_KEY=$(openssl rand -hex 32)" > .env
```

Do **not** deploy with the `balise-dev-key` default — that default exists only so local development and tests don't require a `.env` file.

## 4. Start it

```bash
docker compose up -d --build
```

This builds the `app` image, starts Postgres/TimescaleDB, waits for the DB healthcheck, then starts the API — which runs `alembic upgrade head` on every container start before binding to port 8000 (safe to run repeatedly; Alembic no-ops once a migration has already been applied).

## 5. Verify

```bash
curl http://<droplet-ip>:8000/health
```

Expected: `{"status":"ok"}` — this route requires no API key by design.

```bash
curl -H "X-API-Key: <the key from step 3>" http://<droplet-ip>:8000/runs
```

Expected: `[]` (or existing runs, if any) — confirms the auth-gated routes work with the real key.

## 6. Point the Jetson client at the deployed instance

```python
from balise_client.client import IngestClient

client = IngestClient(
    run_id=run_id,
    base_url="http://<droplet-ip>:8000",
    api_key="<the key from step 3>",
)
```

## 7. Re-run the network-interruption scenario against the real deployment

`tests/ingest_client/test_network_interruption.py` proves this works against a local server with a *simulated* outage (`FlakyTransport`). Once real deployment exists, repeat it for real: start a capture pointed at the droplet, disable the Jetson's wifi/network interface partway through, confirm records queue locally (check the SQLite buffer file), re-enable networking, confirm the run's data on the server ends up complete with no gaps or duplicates. This deliberately exercises failure modes a simulated transport can't (DNS resolution failing, TCP-level connection refusal, real latency) — worth doing once, by hand, against the real deployment rather than trusting the simulated test alone.

## Firewall note

Port 8000 is open to the internet once this is running — the only protection is the API key. That's an accepted v1 tradeoff (see `BALISE_OVERVIEW.md`'s Non-Goals: single API key, not multi-tenant auth, "this is your own data, not a shared service"). Putting this behind a reverse proxy with TLS is a reasonable future improvement, not required for v1.
```

- [ ] **Step 7: Run the full suite**

Run: `pytest -v`
Expected: all 98 pre-existing tests plus the 2 new `test_deployment_artifacts.py` tests pass (100 total).

- [ ] **Step 8: Commit**

```bash
git add Dockerfile docker-compose.yml DEPLOY.md tests/test_deployment_artifacts.py
git commit -m "Add Dockerfile, app compose service, and a deploy runbook for the DigitalOcean droplet"
```

---

### Task 3: README

**Files:**
- Create: `README.md`

**Interfaces:**
- Consumes: nothing (documentation only).
- Produces: nothing consumed by other tasks — this is the last task in the plan.

- [ ] **Step 1: Write `README.md`**

```markdown
# Balise

Balise ingests every sensor/pose/estimator stream a robot platform produces — VIO pose, IMU, camera frame metadata, TTC estimates, FPGA stage latency/throughput — and makes it queryable through an API. Every capture session (a real Jetson run, or a later simulated run) is a first-class "run" record.

Full design rationale: [`BALISE_OVERVIEW.md`](./BALISE_OVERVIEW.md).

## Data flow

```
Jetson ingest client (balise_client.IngestClient)
     │  buffers to local SQLite if the network is down
     ▼
POST /runs/{id}/{stream}   (batched, idempotent via batch_id + seq)
     │
     ▼
Balise API ──► Postgres/TimescaleDB
     │              t = monotonic offset from runs.started_at
     ▼
GET /runs/{id}/{stream}?t_start=&t_end=      (per-run range queries)
GET /{stream}?filter=&run_id=&after=          (cross-run queries)
GET /runs/{id}/summary                        (stats; drift gated on declared ground truth)
```

## Two decisions worth understanding

**Timestamp policy.** Every record's `t` field is a *monotonic offset in seconds since the run started* (the Jetson's own clock, `time.monotonic()`) — never a wall-clock timestamp. `runs.started_at` holds the one wall-clock timestamp for the whole run; any consumer that needs wall-clock time computes `started_at + t`. This sidesteps clock skew between the Jetson and the server entirely, since nothing ever compares the two clocks' wall-clock readings directly. A separate `received_at` column (set server-side, at insert time) exists purely as the TimescaleDB hypertable partitioning column — it has to increase monotonically across the *whole* table, which `t` can't do (`t` resets to ~0 at the start of every run). `t` and `received_at` are solving two different problems and are never interchangeable.

**Idempotent batched writes.** Every ingest batch carries a client-generated `batch_id` (UUID), assigned once and never regenerated on retry. A small `ingest_batches` ledger table (not a per-row constraint on the stream tables — TimescaleDB hypertable unique constraints must include the partitioning column, which `batch_id` doesn't) enforces the actual idempotency: `INSERT INTO ingest_batches (...) ON CONFLICT (run_id, stream, batch_id) DO NOTHING RETURNING batch_id`. A returned row means this is a new batch and its records get inserted; no returned row means the batch was already processed, so the API skips inserting anything and still returns success. This is what makes it safe for the ingest client to buffer a batch locally on a network drop and blindly resend it once connectivity returns — the server silently no-ops the duplicate instead of double-inserting.

## Running locally

```bash
docker compose up -d
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
alembic upgrade head
uvicorn app.main:app --reload
```

`GET http://localhost:8000/health` should return `{"status":"ok"}` with no API key. Every other route requires an `X-API-Key` header matching `API_KEY` in `.env` (see `.env.example`; defaults to `balise-dev-key` for local dev only).

## Running the tests

```bash
docker compose up -d db
source .venv/bin/activate
pytest -v
```

## Deploying

See [`DEPLOY.md`](./DEPLOY.md) for provisioning a droplet, wiring up a real API key, and pointing the Jetson client at the deployed instance.

## API surface

```
POST /runs                          # {platform, source_type, config_json, git_commit} → run_id
PATCH /runs/{id}                    # mark ended_at, optionally set ground_truth_end_pose_json
GET  /runs?platform=&source_type=&after=
GET  /runs/{id}/summary              # stats always; drift only if ground truth declared

POST /runs/{id}/poses               # {batch_id, records: [...]}
POST /runs/{id}/imu
POST /runs/{id}/frames
POST /runs/{id}/ttc
POST /runs/{id}/fpga_metrics

GET  /runs/{id}/poses?t_start=&t_end=
GET  /runs/{id}/imu?t_start=&t_end=
GET  /runs/{id}/frames?t_start=&t_end=
GET  /runs/{id}/ttc?t_start=&t_end=
GET  /runs/{id}/fpga_metrics?t_start=&t_end=
GET  /ttc?ttc_seconds_lt=&run_id=&after=     # cross-run filter

GET  /health                         # no API key required
```
```

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "Add README covering data flow, timestamp policy, and idempotency design"
```

---

## Self-Review

**Spec coverage** (against `BALISE_OVERVIEW.md` Phase 5, roadmap steps 19–22):
- Step 19 (API key auth + `GET /health`) → Task 1. `/health` already existed from Phase 1 (`app/main.py`); this plan's change is making sure every *other* route gains the dependency while `/health`'s route definition is never touched.
- Step 20 (deploy to the droplet, point the Jetson client at the deployed URL) → artifacts produced in Task 2 (`Dockerfile`, compose `app` service) and documented as a runbook in `DEPLOY.md`; the actual execution against a real droplet is manual — see "Manual Follow-Up" below and the Global Constraints note on why (no cloud credentials or Docker daemon reachable from this sandbox).
- Step 21 (re-run the network-interruption test against the real deployed instance) → documented as `DEPLOY.md` section 7; not automated, for the same reason as step 20 — this is inherently a test against real infrastructure this workspace doesn't have.
- Step 22 (README with data flow diagram, timestamp policy, idempotency design) → Task 3, verbatim content specified.

**Placeholder scan:** no `TODO`/stub code. `DEPLOY.md` and `README.md` are both full text, not outlines. All test code in Tasks 1–2 is complete, not "add tests for the above."

**Type consistency:** `IngestClient.__init__`'s new `api_key: str | None = None` parameter and its use (`headers = {"X-API-Key": api_key} if api_key is not None else {}`, passed to the internally-constructed `httpx.Client`) matches how both modified test files call it — either via `api_key=settings.api_key` (tests using `base_url=`) or via an explicitly-constructed `http_client` with its own `headers=` (tests that need a custom transport). `require_api_key`'s `Header(alias="X-API-Key")` matches the header name every test and the client both use. `settings.api_key` (added in Task 1) is the single source of truth read by `app/auth.py`, `tests/conftest.py`, and both modified ingest-client test files.

## Manual Follow-Up (not executed by this plan)

`BALISE_OVERVIEW.md` roadmap steps 20 and 21 require a real DigitalOcean droplet and Docker itself, neither of which this sandbox has (no cloud credentials; `docker compose up` fails here with a WSL-integration error, confirmed while scoping this plan). Once you have a droplet:
1. Follow `DEPLOY.md` end to end.
2. Re-run the network-interruption scenario against the real deployment by hand (section 7 of `DEPLOY.md`), not just the simulated `FlakyTransport` version in the test suite.

Both are one-time operational steps, not ongoing engineering work — happy to walk through either live in a future session if you want a second pair of eyes while you do them.

## Non-Goals for This Plan

- Key rotation, multi-tenant auth, per-key scoping — single static key, matching `BALISE_OVERVIEW.md`'s own stated Non-Goal.
- TLS / reverse proxy / rate limiting — not required for a single-user personal API; a reasonable future improvement, not v1 scope.
- Automated provisioning (Terraform/Ansible/etc.) for the droplet — `DEPLOY.md` is a manual runbook by design, matching the project's "don't over-invest" framing for a single personal droplet.
- Phase 6 (Mirage/Étiquette/Escadrille integration checkpoints) — explicitly gated on those other projects existing first, per `BALISE_OVERVIEW.md`.

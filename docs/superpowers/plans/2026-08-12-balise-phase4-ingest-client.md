# Balise Phase 4 — Ingest Client and Edge Reliability — Implementation Plan

> **For agentic workers:** This plan is executed by Codex (via the codex:rescue skill), not the superpowers subagent-driven-development / executing-plans flow used for Phase 1. Steps still use checkbox (`- [ ]`) syntax so progress is trackable regardless of executor.

**Goal:** Build the Python ingest client that runs on the Jetson (`BALISE_OVERVIEW.md` roadmap steps 15–18): batches records on a timer/size threshold, buffers to local SQLite when the network is down, and flushes the backlog once connectivity returns — with no gaps and no duplicates, relying on the server-side idempotency ledger already built in Phases 1–2.

**Architecture:** A new top-level package, `balise_client/`, separate from the FastAPI server (`app/`) since it runs on a different machine with a different dependency footprint (sync HTTP, no FastAPI/SQLAlchemy/asyncpg needed). Three layers, each independently testable:
- `balise_client/buffer.py` — a thread-safe SQLite-backed durable queue of pending batches. Pure local I/O, no network.
- `balise_client/transport.py` — a thin `post_batch()` wrapper around an injected `httpx.Client`, translating any failure (network error, timeout, non-2xx) into one `TransportError`.
- `balise_client/client.py` — `IngestClient`: five `record_*()` methods (one per stream) called from application code (the VIO pipeline), an in-memory per-stream accumulator that stages a batch to the SQLite buffer when a size threshold is hit, and a background thread that periodically (and whenever a size-threshold stage happens) attempts to send everything pending.

The calling thread (`record_pose()`, etc.) never blocks on network I/O — it only ever touches an in-memory list and, at most, a local SQLite insert. All HTTP sending happens exclusively on the background thread, matching the "buffers to local disk... rather than dropping data" requirement without adding latency to the hot path a VIO pipeline calls into per estimate.

**Tech Stack:** `httpx` (already a dependency, promoted from dev-only to a core runtime dependency), stdlib `sqlite3` and `threading` — no new dependencies. Tests for the client use a real `uvicorn` server (already a dependency) running the existing FastAPI app in-process over real loopback HTTP, since the server is async (ASGI) and the ingest client's background thread is a plain sync `httpx.Client` — `httpx.ASGITransport` only supports `httpx.AsyncClient`, so a mock ASGI transport can't stand in for the real thing here.

## Global Constraints

- Every batch's `batch_id` is generated exactly once, at the moment its records are staged into the local SQLite buffer, and is never regenerated on retry — a retried batch resends the *same* `batch_id` and `seq` values it was first assigned (`BALISE_OVERVIEW.md` Component 5). This is what lets the server's existing idempotency ledger (Phases 1–2) silently no-op a retry instead of inserting duplicate rows; the client does not need — and must not build — its own "did this already succeed" tracking beyond "is it still in my local pending queue."
- `seq` is assigned by the client itself (0-indexed, reset per batch) — the calling application code (the VIO pipeline) never supplies it, matching roadmap step 17's framing of the caller just pushing per-estimate records.
- A batch is considered delivered, and removed from the local buffer, on any response with `status_code < 400` — both `{"status": "accepted"}` and `{"status": "duplicate"}` are treated identically as success, by design (that symmetry is exactly what makes retries safe).
- Every failure — connection error, timeout, or any `status_code >= 400` — is treated as retryable and leaves the batch in the local buffer for the next attempt. Distinguishing permanent failures (e.g. a malformed batch that will 422 forever) from transient ones (network drop) is explicitly out of scope for v1 — see Non-Goals; this matches `BALISE_OVERVIEW.md`'s own stated Non-Goal of not building "delivery guarantees beyond batch-level idempotency... for arbitrary distributed-systems failure classes."
- The client does not attempt to persist or reapply a monotonic clock offset across a crashed/restarted process. Per Component 2's stated tradeoff, this plan adopts the simpler of the two documented options: a client process's monotonic clock always starts fresh at `t≈0` on startup, and resuming a run after a client crash is the caller's responsibility (open a new run) — not something `IngestClient` does automatically.
- No DigitalOcean Spaces / S3 upload integration in this phase (explicit product decision — see Non-Goals). `record_frame()` accepts an already-known `blob_ref` string, matching the API's existing contract exactly; actually uploading frame bytes to Spaces is a separate follow-up once a bucket and credentials exist.
- No auth (Phase 5). No deployment (Phase 5). No exponential backoff/jitter — a fixed `flush_interval_s` polling interval is sufficient for the network-drop scenario this project targets.

## File Structure

```
balise/
  pyproject.toml              # MODIFIED — add balise_client to packages, promote httpx to core deps
  balise_client/
    __init__.py                # NEW — empty
    buffer.py                   # NEW — SqliteBatchBuffer
    transport.py                  # NEW — post_batch(), TransportError
    client.py                      # NEW — IngestClient
  tests/
    ingest_client/
      conftest.py                  # NEW — live_server_base_url fixture (real uvicorn instance)
      test_buffer.py                # NEW
      test_transport.py              # NEW
      test_client_flush.py            # NEW
      test_network_interruption.py     # NEW — roadmap step 18's capstone test
```

---

### Task 1: `SqliteBatchBuffer` — durable local pending-batch queue

**Files:**
- Modify: `pyproject.toml`
- Create: `balise_client/__init__.py`, `balise_client/buffer.py`
- Test: `tests/ingest_client/test_buffer.py`

**Interfaces:**
- Produces: `balise_client.buffer.SqliteBatchBuffer(db_path: str | Path)` with methods `enqueue(batch_id: UUID, run_id: int, stream: str, records: list[dict]) -> None`, `pending() -> list[tuple[str, int, str, list[dict]]]` (returns `(batch_id_str, run_id, stream, records)` tuples ordered by insertion order), `mark_sent(batch_id: UUID) -> None`, `close() -> None`. Every method is safe to call from multiple threads.

- [ ] **Step 1: Update `pyproject.toml` and reinstall**

```toml
[project]
name = "balise"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "fastapi>=0.115",
    "uvicorn[standard]>=0.32",
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.30",
    "alembic>=1.13",
    "pydantic-settings>=2.6",
    "httpx>=0.27",
]

[project.optional-dependencies]
dev = ["pytest>=8.3", "pytest-asyncio>=1.0"]

[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.build_meta"

[tool.setuptools]
packages = ["app", "app.routers", "balise_client"]

[tool.pytest.ini_options]
addopts = "--strict-config"
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "session"
asyncio_default_test_loop_scope = "session"
```

(Only the `dependencies` list gained `httpx>=0.27`, `dev` lost it, and `[tool.setuptools] packages` gained `"balise_client"`. Everything else is unchanged from the current file.)

```bash
source .venv/bin/activate
pip install -e ".[dev]"
```

- [ ] **Step 2: Write the failing test `tests/ingest_client/test_buffer.py`**

```python
import uuid

from balise_client.buffer import SqliteBatchBuffer


def test_enqueue_then_pending_returns_the_batch(tmp_path):
    buffer = SqliteBatchBuffer(tmp_path / "buffer.sqlite")
    batch_id = uuid.uuid4()
    records = [{"seq": 0, "t": 0.0, "x": 1.0}]

    buffer.enqueue(batch_id, run_id=1, stream="poses", records=records)

    pending = buffer.pending()
    assert len(pending) == 1
    got_batch_id, got_run_id, got_stream, got_records = pending[0]
    assert got_batch_id == str(batch_id)
    assert got_run_id == 1
    assert got_stream == "poses"
    assert got_records == records
    buffer.close()


def test_mark_sent_removes_the_batch_from_pending(tmp_path):
    buffer = SqliteBatchBuffer(tmp_path / "buffer.sqlite")
    batch_id = uuid.uuid4()
    buffer.enqueue(batch_id, run_id=1, stream="poses", records=[{"seq": 0, "t": 0.0}])

    buffer.mark_sent(batch_id)

    assert buffer.pending() == []
    buffer.close()


def test_pending_survives_reopening_the_same_file(tmp_path):
    db_path = tmp_path / "buffer.sqlite"
    batch_id = uuid.uuid4()

    buffer = SqliteBatchBuffer(db_path)
    buffer.enqueue(batch_id, run_id=1, stream="poses", records=[{"seq": 0, "t": 0.0}])
    buffer.close()

    reopened = SqliteBatchBuffer(db_path)
    pending = reopened.pending()
    assert len(pending) == 1
    assert pending[0][0] == str(batch_id)
    reopened.close()


def test_pending_is_ordered_by_insertion_order(tmp_path):
    buffer = SqliteBatchBuffer(tmp_path / "buffer.sqlite")
    first_id, second_id = uuid.uuid4(), uuid.uuid4()
    buffer.enqueue(first_id, run_id=1, stream="poses", records=[])
    buffer.enqueue(second_id, run_id=1, stream="imu", records=[])

    pending = buffer.pending()

    assert [row[0] for row in pending] == [str(first_id), str(second_id)]
    buffer.close()
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `pytest tests/ingest_client/test_buffer.py -v`
Expected: FAIL — `balise_client` doesn't exist yet (`ModuleNotFoundError`).

- [ ] **Step 4: Write `balise_client/__init__.py` (empty) and `balise_client/buffer.py`**

```python
# balise_client/buffer.py
import json
import sqlite3
import threading
from pathlib import Path
from uuid import UUID


class SqliteBatchBuffer:
    """Durable local queue of ingest batches pending delivery to the Balise API.

    Safe to call from multiple threads: every method acquires an internal
    lock before touching the underlying sqlite3 connection.
    """

    def __init__(self, db_path: str | Path) -> None:
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        with self._lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_batches (
                    batch_id TEXT PRIMARY KEY,
                    run_id INTEGER NOT NULL,
                    stream TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT (datetime('now'))
                )
                """
            )
            self._conn.commit()

    def enqueue(self, batch_id: UUID, run_id: int, stream: str, records: list[dict]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO pending_batches (batch_id, run_id, stream, payload_json) VALUES (?, ?, ?, ?)",
                (str(batch_id), run_id, stream, json.dumps(records)),
            )
            self._conn.commit()

    def pending(self) -> list[tuple[str, int, str, list[dict]]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_id, run_id, stream, payload_json FROM pending_batches ORDER BY rowid"
            ).fetchall()
        return [(batch_id, run_id, stream, json.loads(payload)) for batch_id, run_id, stream, payload in rows]

    def mark_sent(self, batch_id: UUID) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM pending_batches WHERE batch_id = ?", (str(batch_id),))
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()
```

(`ORDER BY rowid` rather than `ORDER BY created_at`: `created_at` has only second-level resolution by default, so two `enqueue()` calls within the same test can tie: `rowid` is SQLite's own monotonically-assigned insertion counter and is never ambiguous.)

- [ ] **Step 5: Run the tests to verify they pass**

Run: `pytest tests/ingest_client/test_buffer.py -v`
Expected: PASS (4 tests)

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml balise_client/__init__.py balise_client/buffer.py tests/ingest_client/test_buffer.py
git commit -m "Add SqliteBatchBuffer, a thread-safe local durable queue for pending ingest batches"
```

---

### Task 2: `post_batch()` — HTTP transport wrapper

**Files:**
- Create: `balise_client/transport.py`
- Test: `tests/ingest_client/test_transport.py`

**Interfaces:**
- Consumes: nothing from Task 1.
- Produces: `balise_client.transport.TransportError` (exception); `balise_client.transport.post_batch(client: httpx.Client, run_id: int, stream: str, batch_id: str, records: list[dict]) -> None` — raises `TransportError` on any connection error, timeout, or `status_code >= 400`; returns `None` on success.

- [ ] **Step 1: Write the failing test `tests/ingest_client/test_transport.py`**

```python
import httpx
import pytest

from balise_client.transport import TransportError, post_batch


def test_post_batch_succeeds_on_2xx():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/runs/1/poses"
        return httpx.Response(202, json={"status": "accepted"})

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_post_batch_raises_transport_error_on_connect_failure():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("simulated network outage", request=request)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_post_batch_raises_transport_error_on_5xx():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_post_batch_raises_transport_error_on_404():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/ingest_client/test_transport.py -v`
Expected: FAIL — `balise_client.transport` doesn't exist yet.

- [ ] **Step 3: Write `balise_client/transport.py`**

```python
import httpx


class TransportError(Exception):
    """Raised when a batch POST fails for any reason — network error, timeout,
    or a non-2xx response. The caller (IngestClient) treats every TransportError
    as retryable and leaves the batch in the local buffer for the next attempt.
    """


def post_batch(
    client: httpx.Client, run_id: int, stream: str, batch_id: str, records: list[dict]
) -> None:
    try:
        response = client.post(
            f"/runs/{run_id}/{stream}", json={"batch_id": batch_id, "records": records}
        )
    except httpx.HTTPError as exc:
        raise TransportError(str(exc)) from exc
    if response.status_code >= 400:
        raise TransportError(f"unexpected status {response.status_code}: {response.text}")
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `pytest tests/ingest_client/test_transport.py -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add balise_client/transport.py tests/ingest_client/test_transport.py
git commit -m "Add post_batch() HTTP transport wrapper with a single TransportError for all retryable failures"
```

---

### Task 3: `IngestClient` — batching, staging, and background flush

**Files:**
- Create: `balise_client/client.py`
- Create: `tests/ingest_client/conftest.py`
- Test: `tests/ingest_client/test_client_flush.py`

**Interfaces:**
- Consumes: `balise_client.buffer.SqliteBatchBuffer`, `balise_client.transport.{post_batch, TransportError}` from Tasks 1–2.
- Produces: `balise_client.client.IngestClient(run_id: int, base_url: str | None = None, http_client: httpx.Client | None = None, buffer_path: str = "balise_buffer.sqlite", batch_size: int = 200, flush_interval_s: float = 1.0)` with `start() -> None`, `stop(timeout: float = 5.0) -> None`, and `record_pose(...)`, `record_imu(...)`, `record_ttc(...)`, `record_fpga_metric(...)`, `record_frame(...)`.

- [ ] **Step 1: Write `tests/ingest_client/conftest.py` — a real live server fixture**

The server is async (ASGI); `httpx.ASGITransport` only works with `httpx.AsyncClient`, but `IngestClient`'s background thread is a plain sync `httpx.Client` (matching how it would actually run on a Jetson, in a background thread with no event loop). So these tests run a real `uvicorn` instance in-process, bound to an OS-assigned loopback port, and point `IngestClient` at real HTTP.

```python
import threading
import time

import pytest
import uvicorn

from app.main import app as fastapi_app


@pytest.fixture
def live_server_base_url():
    config = uvicorn.Config(fastapi_app, host="127.0.0.1", port=0, log_level="warning")
    server = uvicorn.Server(config)
    server.install_signal_handlers = lambda: None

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
```

- [ ] **Step 2: Write the failing tests `tests/ingest_client/test_client_flush.py`**

```python
import pytest

from balise_client.client import IngestClient


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


@pytest.mark.asyncio
async def test_record_pose_flushes_to_the_real_server(client, live_server_base_url, tmp_path):
    run_id = await _create_run(client)

    ingest_client = IngestClient(
        run_id=run_id, base_url=live_server_base_url,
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
        run_id=run_id, base_url=live_server_base_url,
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
        run_id=run_id, base_url=live_server_base_url,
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
        run_id=run_id, base_url=live_server_base_url,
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
        run_id=run_id, base_url=live_server_base_url,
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
        run_id=run_id, base_url=live_server_base_url,
        buffer_path=str(tmp_path / "buffer.sqlite"),
        batch_size=2, flush_interval_s=60.0,  # timer alone would never fire within this test
    )
    ingest_client.start()
    ingest_client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)
    ingest_client.record_pose(t=0.1, x=1.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)  # hits batch_size=2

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

(`test_size_threshold_sends_without_waiting_for_the_timer` sets `flush_interval_s=60.0` specifically so the assertion can only pass if hitting `batch_size` wakes the background thread immediately — if staging only happened on the timer, this test would time out.)

- [ ] **Step 3: Run the tests to verify they fail**

Run: `pytest tests/ingest_client/test_client_flush.py -v`
Expected: FAIL — `balise_client.client` doesn't exist yet.

- [ ] **Step 4: Write `balise_client/client.py`**

```python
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
        buffer_path: str = "balise_buffer.sqlite",
        batch_size: int = 200,
        flush_interval_s: float = 1.0,
    ) -> None:
        if http_client is None:
            if base_url is None:
                raise ValueError("Provide either base_url or http_client")
            http_client = httpx.Client(base_url=base_url, timeout=5.0)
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

- [ ] **Step 5: Run the tests to verify they pass, then the full suite**

Run: `pytest tests/ingest_client/ -v`
Expected: PASS (4 buffer + 4 transport + 6 client_flush = 14 tests)

Run: `pytest -v`
Expected: all 76 pre-existing tests plus these 14 pass (90 total).

- [ ] **Step 6: Commit**

```bash
git add balise_client/client.py tests/ingest_client/conftest.py tests/ingest_client/test_client_flush.py
git commit -m "Add IngestClient: per-stream batching, SQLite staging, and background flush thread"
```

---

### Task 4: Network-interruption capstone test

**Files:**
- Test: `tests/ingest_client/test_network_interruption.py`

**Interfaces:**
- Consumes: `balise_client.client.IngestClient` from Task 3; `tests/ingest_client/conftest.py`'s `live_server_base_url` fixture.
- Produces: no new production code — this task proves roadmap step 18's requirement end-to-end.

- [ ] **Step 1: Write `tests/ingest_client/test_network_interruption.py`**

```python
import asyncio

import httpx
import pytest

from balise_client.buffer import SqliteBatchBuffer
from balise_client.client import IngestClient


class FlakyTransport(httpx.BaseTransport):
    """Wraps a real transport but raises a connection error for the first
    `fail_first_n` requests across the whole client, then delegates to the
    real transport for every request after that — simulating a network
    outage that later recovers, without touching real network interfaces.
    """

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

    # 3 failures is small and deterministic relative to how many send attempts
    # the background thread gets: flush_interval_s=0.05 with a 10s join timeout
    # in stop() gives on the order of 100+ retry cycles, each of which attempts
    # every currently-pending batch — vastly more headroom than needed to
    # exhaust 3 failures, so this test is not a timing coin flip.
    flaky_transport = FlakyTransport(httpx.HTTPTransport(), fail_first_n=3)
    http_client = httpx.Client(transport=flaky_transport, base_url=live_server_base_url, timeout=5.0)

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
    http_client = httpx.Client(transport=always_fails, base_url=live_server_base_url, timeout=5.0)

    ingest_client = IngestClient(
        run_id=run_id,
        http_client=http_client,
        buffer_path=buffer_path,
        batch_size=1,
        flush_interval_s=0.05,
    )
    ingest_client.start()
    ingest_client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    await asyncio.sleep(0.3)  # let the background thread retry a few times while every attempt fails

    inspector = SqliteBatchBuffer(buffer_path)
    pending = inspector.pending()
    assert len(pending) == 1
    first_seen_batch_id = pending[0][0]

    await asyncio.sleep(0.3)  # more retries — the batch_id must not have changed

    pending_again = inspector.pending()
    assert len(pending_again) == 1
    assert pending_again[0][0] == first_seen_batch_id
    inspector.close()

    ingest_client.stop(timeout=2.0)
```

- [ ] **Step 2: Run the tests**

Run: `pytest tests/ingest_client/test_network_interruption.py -v`
Expected: PASS (2 tests) — no new production code is needed; this task exercises Task 3's `IngestClient` as already written. If either test fails, the bug is in Task 3's implementation, not a missing piece of this task.

- [ ] **Step 3: Run the full suite**

Run: `pytest -v`
Expected: all prior 90 tests plus these 2 pass (92 total).

- [ ] **Step 4: Commit**

```bash
git add tests/ingest_client/test_network_interruption.py
git commit -m "Add network-interruption capstone test: buffered records survive an outage with no gaps or duplicates"
```

---

## Self-Review

**Spec coverage** (against `BALISE_OVERVIEW.md` Phase 4, roadmap steps 15–18):
- Step 15 (batches on timer/size threshold, generates batch_ids, POSTs) → Task 3's `IngestClient._record`/`_stage_batch`/`_flush_loop`.
- Step 16 (SQLite buffering on failed POST; background flush loop retries once reachable) → Task 1 (`SqliteBatchBuffer`) + Task 3 (`_send_pending`, `_flush_loop`).
- Step 17 (wire into the VIO pipeline; pose/IMU pushed per estimate) — the VIO pipeline itself lives in a different codebase/project entirely (per `BALISE_OVERVIEW.md`'s Context section, VIO work runs on the Jetson in parallel with Balise, not inside this repo). This plan delivers the client's call surface (`record_pose()`, `record_imu()`, non-blocking, safe to call per-estimate) that satisfies step 17's precondition; the actual wiring is a follow-up action outside this repository once that pipeline exists, not a task here.
- Step 18 (kill connectivity mid-capture, confirm buffering, confirm the backlog flushes with no gaps/duplicates once connectivity returns) → Task 4, deterministically via `FlakyTransport` rather than manipulating a real network interface (matching how Phase 3's roadmap step 14 — which needed real hardware — was flagged as a follow-up rather than force-fit into an automated test; here, simulating a network outage at the transport layer is both faithful to the scenario and fully automatable, so it is included as a real task).

**Placeholder scan:** no `TODO`/`pass`-as-stub/elided code. No task defers implementation to "follows the same pattern as X" without full code — all five `record_*()` methods are written out in full in Task 3, and both Task 4 tests are fully specified.

**Type consistency:** `SqliteBatchBuffer.enqueue(batch_id: UUID, run_id: int, stream: str, records: list[dict])` / `.pending() -> list[tuple[str, int, str, list[dict]]]` / `.mark_sent(batch_id: UUID)` match their use in `IngestClient._stage_batch`/`_send_pending` exactly (note `pending()` returns `batch_id` as `str`, and `mark_sent()` takes a `UUID` — `IngestClient._send_pending` correctly converts via `uuid.UUID(batch_id)` before calling `mark_sent`). `post_batch(client: httpx.Client, run_id: int, stream: str, batch_id: str, records: list[dict])`'s signature matches its call site in `_send_pending`. `record_pose`/`record_imu`/`record_ttc`/`record_fpga_metric`/`record_frame`'s field names match `PoseRecord`/`ImuRecord`/`TtcRecord`/`FpgaMetricRecord`/`FrameRecord` in `app/schemas.py` exactly, verified by reading that file directly (not assumed from memory).

## Non-Goals for This Plan

Naming these explicitly so scope doesn't quietly creep, matching `BALISE_OVERVIEW.md`'s own Non-Goals framing:
- **DigitalOcean Spaces / S3 upload for frame bytes** — explicit product decision (no bucket/credentials provisioned yet). `record_frame()` takes `blob_ref` as given; a follow-up task adds the actual upload once Spaces exists.
- **Distinguishing permanent (4xx) failures from transient ones** — every failure is retried indefinitely in v1. A malformed batch would retry forever rather than surfacing distinctly; this matches `BALISE_OVERVIEW.md`'s own stated Non-Goal about not building delivery guarantees "beyond the batch-level idempotency... for arbitrary distributed-systems failure classes."
- **Exponential backoff/jitter on retry** — a fixed `flush_interval_s` poll is sufficient for the network-drop scenario this project targets.
- **Persisting/reapplying a monotonic clock offset across a crashed client process** — the simpler of Component 2's two documented options is adopted: a client restart starts fresh at `t≈0`, and resuming versus starting a new run is the caller's decision, not the client's.
- **Packaging `balise_client` as a separately-installable, minimal-dependency wheel** — for v1, `pip install -e .` on the Jetson pulling in the full repo (including FastAPI/SQLAlchemy, unused by the client) is an accepted simplification, not a build/packaging concern this plan addresses.
- Auth (Phase 5). Deployment (Phase 5). Integration checkpoints with Mirage/Étiquette/Escadrille (Phase 6, once those projects exist).

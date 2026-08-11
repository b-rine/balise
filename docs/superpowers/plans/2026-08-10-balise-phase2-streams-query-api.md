# Balise Phase 2 — Remaining Streams + Query API — Implementation Plan

> **For agentic workers:** This plan is executed by Codex (via the codex:rescue skill), not the superpowers subagent-driven-development / executing-plans flow used for Phase 1. Steps still use checkbox (`- [ ]`) syntax so progress is trackable regardless of executor.

**Goal:** Repeat Phase 1's idempotent batch-insert pattern for the remaining four streams (`imu`, `frames`, `ttc`, `fpga_metrics`), add per-run range-query GET endpoints for all five streams, and add the cross-run TTC filter endpoint — completing the roadmap's Phase 2.

**Architecture:** Same stack as Phase 1 (FastAPI + SQLAlchemy 2.0 async + asyncpg + Postgres/TimescaleDB). The one structural change: the idempotency gate that Phase 1 wrote inline in `app/routers/poses.py` gets extracted into a shared `app/ingest.py:claim_batch()` helper — Phase 1's final review flagged this as "the natural moment to do it" once a second stream lands, since the idempotency logic is the one thing in this system that must exist in exactly one place. All five ingest routers use it.

**Tech Stack:** Same as Phase 1 — no new dependencies.

## Global Constraints

- Idempotency is enforced only via `IngestBatch`'s composite `PRIMARY KEY (run_id, stream, batch_id)` — every new ingest endpoint MUST go through `claim_batch()` (Task 1), never a bespoke `ON CONFLICT` call, and never a per-row constraint on its own stream table.
- `t` is the per-run monotonic offset (query filter); `received_at` is the wall-clock hypertable partitioning column — never confuse the two in a query. Range queries filter on `t`, not `received_at`.
- Every stream table's primary key is composite `(id, received_at)`; `id` alone is globally unique (one sequence per table) and safe to use as an opaque cursor for pagination.
- Cross-run/listing endpoints paginate via `after=<id>`, never via `t` (not comparable across runs — see BALISE_OVERVIEW.md Component 6).
- `frame_meta.blob_ref` is required (`NOT NULL` already in the schema); the API's job in this phase is only to accept and store it as given — actually uploading bytes to DigitalOcean Spaces is the ingest client's job (Phase 4), out of scope here.
- Empty batches (`records: []`) must be rejected (`Field(min_length=1)`), matching Phase 1's poses endpoint — this is now a required pattern for every batch schema, not just poses'.
- No auth in this phase (Phase 5, separate work). No object storage integration (Phase 4). No run summary (Phase 3).

## File Structure

```
balise/
  app/
    ingest.py                    # NEW — shared claim_batch() helper
    schemas.py                    # MODIFIED — add Imu/Frame/Ttc/FpgaMetric batch + output schemas
    main.py                        # MODIFIED — register 4 new routers
    routers/
      poses.py                      # MODIFIED — refactored to use claim_batch(), + GET range endpoint
      imu.py                         # NEW — POST + GET range
      frames.py                       # NEW — POST + GET range
      ttc.py                           # NEW — POST + GET range + cross-run filter
      fpga_metrics.py                   # NEW — POST + GET range
  tests/
    test_ingest.py                # NEW — unit tests for claim_batch()
    test_imu_api.py                # NEW
    test_frames_api.py              # NEW
    test_ttc_api.py                  # NEW — includes cross-run filter tests
    test_fpga_metrics_api.py          # NEW
    test_poses_api.py                  # MODIFIED — add GET range endpoint tests
```

Each stream router file owns exactly one stream's POST + GET endpoints — same "one file, one responsibility" pattern Phase 1 established with `poses.py`.

---

### Task 1: Extract shared idempotency helper, refactor `poses.py`

**Files:**
- Create: `app/ingest.py`
- Modify: `app/routers/poses.py`
- Create: `tests/test_ingest.py`

**Interfaces:**
- Produces: `app.ingest.claim_batch(session: AsyncSession, run_id: int, batch_id: UUID, stream: str) -> bool` — returns `True` if this is a new batch (caller should insert its records), `False` if already processed (caller should skip). Does not commit — caller controls the transaction, same as today.

- [ ] **Step 1: Write the failing test `tests/test_ingest.py`**

```python
import uuid

import pytest
from sqlalchemy import select

from app.ingest import claim_batch
from app.models import IngestBatch, Run


async def _create_run(db_session) -> int:
    run = Run(platform="jetson-orin", source_type="real")
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)
    return run.id


@pytest.mark.asyncio
async def test_claim_batch_returns_true_for_new_batch(db_session):
    run_id = await _create_run(db_session)
    batch_id = uuid.uuid4()

    accepted = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()

    assert accepted is True
    row = await db_session.scalar(
        select(IngestBatch).where(
            IngestBatch.run_id == run_id,
            IngestBatch.stream == "poses",
            IngestBatch.batch_id == batch_id,
        )
    )
    assert row is not None


@pytest.mark.asyncio
async def test_claim_batch_returns_false_on_retry(db_session):
    run_id = await _create_run(db_session)
    batch_id = uuid.uuid4()

    first = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()
    second = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()

    assert first is True
    assert second is False


@pytest.mark.asyncio
async def test_claim_batch_same_batch_id_different_stream_is_new_claim(db_session):
    run_id = await _create_run(db_session)
    batch_id = uuid.uuid4()

    poses_claim = await claim_batch(db_session, run_id, batch_id, "poses")
    await db_session.commit()
    imu_claim = await claim_batch(db_session, run_id, batch_id, "imu")
    await db_session.commit()

    assert poses_claim is True
    assert imu_claim is True
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `pytest tests/test_ingest.py -v`
Expected: FAIL — `app.ingest` doesn't exist yet (`ModuleNotFoundError`).

- [ ] **Step 3: Write `app/ingest.py`**

```python
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import IngestBatch


async def claim_batch(session: AsyncSession, run_id: int, batch_id: UUID, stream: str) -> bool:
    """Idempotency gate for a stream-ingest batch.

    Returns True if this batch hasn't been processed before (caller should
    insert its records), False if it's a retry (caller should skip). Does
    not commit — caller controls the transaction so the gate insert and the
    record inserts land atomically together.
    """
    gate = (
        pg_insert(IngestBatch)
        .values(batch_id=batch_id, run_id=run_id, stream=stream)
        .on_conflict_do_nothing(index_elements=["run_id", "stream", "batch_id"])
        .returning(IngestBatch.batch_id)
    )
    result = await session.execute(gate)
    return result.scalar_one_or_none() is not None
```

- [ ] **Step 4: Refactor `app/routers/poses.py` to use it**

```python
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import Pose, Run
from app.schemas import PoseBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/poses", status_code=202)
async def ingest_poses(
    run_id: int, payload: PoseBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    accepted = await claim_batch(session, run_id, payload.batch_id, "poses")

    if accepted:
        session.add_all(
            Pose(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}
```

(The GET range endpoint for poses is added in Task 4, not here — this step is a pure refactor, behavior must not change.)

- [ ] **Step 5: Run the ingest test, then the full existing poses suite, to verify nothing broke**

Run: `pytest tests/test_ingest.py tests/test_poses_api.py -v`
Expected: PASS — all of `test_ingest.py` (new) and all of `test_poses_api.py` (unchanged behavior, refactored implementation).

- [ ] **Step 6: Run the full suite**

Run: `pytest -v`
Expected: all 22 pre-existing tests plus the 3 new `test_ingest.py` tests pass (25 total).

- [ ] **Step 7: Commit**

```bash
git add app/ingest.py app/routers/poses.py tests/test_ingest.py
git commit -m "Extract shared claim_batch() idempotency helper from poses router"
```

---

### Task 2: IMU, TTC, and FPGA metrics ingest endpoints

These three streams are structurally identical to `poses` (plain numeric/JSON records, no special dependencies) — implemented together since they're mechanical repetitions of the same pattern established in Task 1, and a reviewer would apply the same rubric to all three.

**Files:**
- Modify: `app/schemas.py` (add `ImuRecord`/`ImuBatchCreate`, `TtcRecord`/`TtcBatchCreate`, `FpgaMetricRecord`/`FpgaMetricBatchCreate`)
- Modify: `app/main.py` (register the three routers)
- Create: `app/routers/imu.py`, `app/routers/ttc.py`, `app/routers/fpga_metrics.py`
- Create: `tests/test_imu_api.py`, `tests/test_ttc_api.py`, `tests/test_fpga_metrics_api.py`

**Interfaces:**
- Consumes: `app.ingest.claim_batch`, `app.db.get_session`, `app.models.{ImuSample, TtcEstimate, FpgaMetric, Run}` (all from Task 1 / Phase 1).
- Produces: `POST /runs/{run_id}/imu`, `POST /runs/{run_id}/ttc`, `POST /runs/{run_id}/fpga_metrics`, each returning `{"status": "accepted" | "duplicate"}`, same contract as `poses`.

- [ ] **Step 1: Add batch schemas to `app/schemas.py`**

```python
class ImuRecord(BaseModel):
    seq: int
    t: float
    ax: float
    ay: float
    az: float
    gx: float
    gy: float
    gz: float


class ImuBatchCreate(BaseModel):
    batch_id: UUID
    records: list[ImuRecord] = Field(min_length=1)


class TtcRecord(BaseModel):
    seq: int
    t: float
    object_id: str
    ttc_seconds: float
    bbox_json: dict | None = None


class TtcBatchCreate(BaseModel):
    batch_id: UUID
    records: list[TtcRecord] = Field(min_length=1)


class FpgaMetricRecord(BaseModel):
    seq: int
    t: float
    stage: str
    latency_us: float
    throughput_mbps: float


class FpgaMetricBatchCreate(BaseModel):
    batch_id: UUID
    records: list[FpgaMetricRecord] = Field(min_length=1)
```

- [ ] **Step 2: Write the failing tests**

```python
# tests/test_imu_api.py
import uuid

import pytest
from sqlalchemy import func, select

from app.models import ImuSample


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _imu_batch(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "records": [
            {"seq": 0, "t": 0.0, "ax": 0.1, "ay": 0.2, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.01},
            {"seq": 1, "t": 0.01, "ax": 0.1, "ay": 0.2, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.01},
        ],
    }


@pytest.mark.asyncio
async def test_imu_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/imu", json=_imu_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

    count = await db_session.scalar(select(func.count()).select_from(ImuSample).where(ImuSample.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_imu_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _imu_batch(str(uuid.uuid4()))

    first = await client.post(f"/runs/{run_id}/imu", json=batch)
    second = await client.post(f"/runs/{run_id}/imu", json=batch)

    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"

    count = await db_session.scalar(select(func.count()).select_from(ImuSample).where(ImuSample.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_imu_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/imu", json=_imu_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_imu_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/imu", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422
```

```python
# tests/test_ttc_api.py
import uuid

import pytest
from sqlalchemy import func, select

from app.models import TtcEstimate


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _ttc_batch(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "records": [
            {"seq": 0, "t": 0.0, "object_id": "obj-1", "ttc_seconds": 3.2, "bbox_json": {"x": 1, "y": 2}},
            {"seq": 1, "t": 0.1, "object_id": "obj-1", "ttc_seconds": 1.8, "bbox_json": None},
        ],
    }


@pytest.mark.asyncio
async def test_ttc_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/ttc", json=_ttc_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

    count = await db_session.scalar(select(func.count()).select_from(TtcEstimate).where(TtcEstimate.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_ttc_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _ttc_batch(str(uuid.uuid4()))

    first = await client.post(f"/runs/{run_id}/ttc", json=batch)
    second = await client.post(f"/runs/{run_id}/ttc", json=batch)

    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"

    count = await db_session.scalar(select(func.count()).select_from(TtcEstimate).where(TtcEstimate.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_ttc_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/ttc", json=_ttc_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_ttc_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/ttc", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422
```

```python
# tests/test_fpga_metrics_api.py
import uuid

import pytest
from sqlalchemy import func, select

from app.models import FpgaMetric


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _fpga_batch(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "records": [
            {"seq": 0, "t": 0.0, "stage": "preprocess", "latency_us": 120.5, "throughput_mbps": 850.0},
            {"seq": 1, "t": 0.01, "stage": "inference", "latency_us": 3400.2, "throughput_mbps": 200.0},
        ],
    }


@pytest.mark.asyncio
async def test_fpga_metrics_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/fpga_metrics", json=_fpga_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

    count = await db_session.scalar(select(func.count()).select_from(FpgaMetric).where(FpgaMetric.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_fpga_metrics_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _fpga_batch(str(uuid.uuid4()))

    first = await client.post(f"/runs/{run_id}/fpga_metrics", json=batch)
    second = await client.post(f"/runs/{run_id}/fpga_metrics", json=batch)

    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"

    count = await db_session.scalar(select(func.count()).select_from(FpgaMetric).where(FpgaMetric.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_fpga_metrics_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/fpga_metrics", json=_fpga_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_fpga_metrics_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/fpga_metrics", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `pytest tests/test_imu_api.py tests/test_ttc_api.py tests/test_fpga_metrics_api.py -v`
Expected: FAIL — routers don't exist yet (all requests 404).

- [ ] **Step 4: Write the three routers**

```python
# app/routers/imu.py
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import ImuSample, Run
from app.schemas import ImuBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/imu", status_code=202)
async def ingest_imu(
    run_id: int, payload: ImuBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    accepted = await claim_batch(session, run_id, payload.batch_id, "imu")

    if accepted:
        session.add_all(
            ImuSample(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}
```

```python
# app/routers/ttc.py
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import Run, TtcEstimate
from app.schemas import TtcBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/ttc", status_code=202)
async def ingest_ttc(
    run_id: int, payload: TtcBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    accepted = await claim_batch(session, run_id, payload.batch_id, "ttc")

    if accepted:
        session.add_all(
            TtcEstimate(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}
```

```python
# app/routers/fpga_metrics.py
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import FpgaMetric, Run
from app.schemas import FpgaMetricBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/fpga_metrics", status_code=202)
async def ingest_fpga_metrics(
    run_id: int, payload: FpgaMetricBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    accepted = await claim_batch(session, run_id, payload.batch_id, "fpga_metrics")

    if accepted:
        session.add_all(
            FpgaMetric(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}
```

- [ ] **Step 5: Register the routers in `app/main.py`**

```python
from fastapi import FastAPI

from app.routers import fpga_metrics, imu, poses, runs, ttc

app = FastAPI(title="Balise")
app.include_router(runs.router)
app.include_router(poses.router)
app.include_router(imu.router)
app.include_router(ttc.router)
app.include_router(fpga_metrics.router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

(`frames.router` is added in Task 3, not here.)

- [ ] **Step 6: Run the tests to verify they pass**

Run: `pytest tests/test_imu_api.py tests/test_ttc_api.py tests/test_fpga_metrics_api.py -v`
Expected: PASS (12 tests: 4 each × 3 streams)

- [ ] **Step 7: Run the full suite**

Run: `pytest -v`
Expected: all prior tests plus these 12 pass (37 total).

- [ ] **Step 8: Commit**

```bash
git add app/schemas.py app/main.py app/routers/imu.py app/routers/ttc.py app/routers/fpga_metrics.py tests/test_imu_api.py tests/test_ttc_api.py tests/test_fpga_metrics_api.py
git commit -m "Add IMU, TTC, and FPGA metrics ingest endpoints"
```

---

### Task 3: Frames ingest endpoint

Separate from Task 2 because `frame_meta.blob_ref` carries a real dependency (Component 7 of BALISE_OVERVIEW.md): the ingest client must upload bytes to object storage before or alongside sending this metadata row. This phase does not implement the upload — it implements the API's side of the contract, which is simpler: `blob_ref` is a required string field, taken as given.

**Files:**
- Modify: `app/schemas.py` (add `FrameRecord`/`FrameBatchCreate`)
- Modify: `app/main.py` (register `frames.router`)
- Create: `app/routers/frames.py`
- Create: `tests/test_frames_api.py`

**Interfaces:**
- Consumes: `app.ingest.claim_batch`, `app.models.{FrameMeta, Run}`.
- Produces: `POST /runs/{run_id}/frames` → `{"status": "accepted" | "duplicate"}`.

- [ ] **Step 1: Add the schema to `app/schemas.py`**

```python
class FrameRecord(BaseModel):
    seq: int
    t: float
    frame_path: str | None = None
    blob_ref: str
    width: int
    height: int
    exposure_ms: float | None = None


class FrameBatchCreate(BaseModel):
    batch_id: UUID
    records: list[FrameRecord] = Field(min_length=1)
```

- [ ] **Step 2: Write the failing test `tests/test_frames_api.py`**

```python
import uuid

import pytest
from sqlalchemy import func, select

from app.models import FrameMeta


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _frame_batch(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "records": [
            {
                "seq": 0, "t": 0.0,
                "frame_path": "/data/frames/000000.jpg",
                "blob_ref": "frames/run-1/000000.jpg",
                "width": 1920, "height": 1080, "exposure_ms": 8.3,
            },
            {
                "seq": 1, "t": 0.033,
                "frame_path": None,
                "blob_ref": "frames/run-1/000001.jpg",
                "width": 1920, "height": 1080, "exposure_ms": None,
            },
        ],
    }


@pytest.mark.asyncio
async def test_frame_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/frames", json=_frame_batch(str(uuid.uuid4())))
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

    count = await db_session.scalar(select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_frame_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _frame_batch(str(uuid.uuid4()))

    first = await client.post(f"/runs/{run_id}/frames", json=batch)
    second = await client.post(f"/runs/{run_id}/frames", json=batch)

    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "duplicate"

    count = await db_session.scalar(select(func.count()).select_from(FrameMeta).where(FrameMeta.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_frame_batch_for_unknown_run_returns_404(client):
    response = await client.post("/runs/999999/frames", json=_frame_batch(str(uuid.uuid4())))
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_empty_frame_batch_returns_422(client):
    run_id = await _create_run(client)
    response = await client.post(f"/runs/{run_id}/frames", json={"batch_id": str(uuid.uuid4()), "records": []})
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_frame_batch_missing_blob_ref_returns_422(client):
    run_id = await _create_run(client)
    bad_batch = {
        "batch_id": str(uuid.uuid4()),
        "records": [{"seq": 0, "t": 0.0, "width": 1920, "height": 1080}],
    }
    response = await client.post(f"/runs/{run_id}/frames", json=bad_batch)
    assert response.status_code == 422
```

- [ ] **Step 3: Run the test to verify it fails**

Run: `pytest tests/test_frames_api.py -v`
Expected: FAIL — router doesn't exist yet.

- [ ] **Step 4: Write `app/routers/frames.py`**

```python
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.ingest import claim_batch
from app.models import FrameMeta, Run
from app.schemas import FrameBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/frames", status_code=202)
async def ingest_frames(
    run_id: int, payload: FrameBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    accepted = await claim_batch(session, run_id, payload.batch_id, "frames")

    if accepted:
        session.add_all(
            FrameMeta(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}
```

- [ ] **Step 5: Register the router in `app/main.py`**

```python
from fastapi import FastAPI

from app.routers import fpga_metrics, frames, imu, poses, runs, ttc

app = FastAPI(title="Balise")
app.include_router(runs.router)
app.include_router(poses.router)
app.include_router(imu.router)
app.include_router(ttc.router)
app.include_router(fpga_metrics.router)
app.include_router(frames.router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

- [ ] **Step 6: Run the test to verify it passes, then the full suite**

Run: `pytest tests/test_frames_api.py -v` — expect PASS (5 tests)
Run: `pytest -v` — expect all prior tests plus these 5 pass (42 total)

- [ ] **Step 7: Commit**

```bash
git add app/schemas.py app/main.py app/routers/frames.py tests/test_frames_api.py
git commit -m "Add frames ingest endpoint"
```

---

### Task 4: Per-run range-query GET endpoints (all five streams)

**Files:**
- Modify: `app/schemas.py` (add `PoseOut`, `ImuOut`, `FrameOut`, `TtcOut`, `FpgaMetricOut`)
- Modify: `app/routers/poses.py`, `app/routers/imu.py`, `app/routers/frames.py`, `app/routers/ttc.py`, `app/routers/fpga_metrics.py` (add the GET handler to each)
- Modify: `tests/test_poses_api.py` (add range-query tests)
- Create: `tests/test_imu_range_query.py`, `tests/test_frames_range_query.py`, `tests/test_ttc_range_query.py`, `tests/test_fpga_metrics_range_query.py`

**Interfaces:**
- Produces: `GET /runs/{run_id}/poses?t_start=&t_end=` (and the equivalent for `imu`, `frames`, `ttc`, `fpga_metrics`), each returning `list[<Stream>Out]` ordered by `t` ascending. Both `t_start` and `t_end` are optional float query params; when given, they bound `t` inclusively.

- [ ] **Step 1: Add output schemas to `app/schemas.py`**

```python
class PoseOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    run_id: int
    t: float
    x: float
    y: float
    z: float
    qw: float
    qx: float
    qy: float
    qz: float
    cov_json: dict | None


class ImuOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    run_id: int
    t: float
    ax: float
    ay: float
    az: float
    gx: float
    gy: float
    gz: float


class FrameOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    run_id: int
    t: float
    frame_path: str | None
    blob_ref: str
    width: int
    height: int
    exposure_ms: float | None


class TtcOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    run_id: int
    t: float
    object_id: str
    ttc_seconds: float
    bbox_json: dict | None


class FpgaMetricOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    run_id: int
    t: float
    stage: str
    latency_us: float
    throughput_mbps: float
```

- [ ] **Step 2: Write the failing range-query tests**

```python
# Add to tests/test_poses_api.py (append, don't remove existing tests)
async def _post_pose_batch(client, run_id: int, batch_id: str, records: list[dict]) -> None:
    await client.post(f"/runs/{run_id}/poses", json={"batch_id": batch_id, "records": records})


@pytest.mark.asyncio
async def test_get_poses_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    records = [
        {"seq": i, "t": float(i), "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
        for i in range(5)
    ]
    await _post_pose_batch(client, run_id, str(uuid.uuid4()), records)

    response = await client.get(f"/runs/{run_id}/poses", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    body = response.json()
    assert [row["t"] for row in body] == [1.0, 2.0, 3.0]


@pytest.mark.asyncio
async def test_get_poses_without_bounds_returns_all(client):
    run_id = await _create_run(client)
    records = [
        {"seq": i, "t": float(i), "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
        for i in range(3)
    ]
    await _post_pose_batch(client, run_id, str(uuid.uuid4()), records)

    response = await client.get(f"/runs/{run_id}/poses")
    assert response.status_code == 200
    assert len(response.json()) == 3


@pytest.mark.asyncio
async def test_get_poses_for_unknown_run_returns_404(client):
    response = await client.get("/runs/999999/poses")
    assert response.status_code == 404
```

(`uuid` is already imported at the top of `tests/test_poses_api.py` from Phase 1 — reuse it, don't re-import.)

For the other four streams, the equivalent range-query test file — using `imu` as the representative example (the other three follow identically, substituting the endpoint path, batch payload shape from Task 2/3's tests, and field names):

```python
# tests/test_imu_range_query.py
import uuid

import pytest


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


async def _post_imu_batch(client, run_id: int, batch_id: str, records: list[dict]) -> None:
    await client.post(f"/runs/{run_id}/imu", json={"batch_id": batch_id, "records": records})


@pytest.mark.asyncio
async def test_get_imu_range_query_filters_by_t(client):
    run_id = await _create_run(client)
    records = [
        {"seq": i, "t": float(i), "ax": 0.0, "ay": 0.0, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.0}
        for i in range(5)
    ]
    await _post_imu_batch(client, run_id, str(uuid.uuid4()), records)

    response = await client.get(f"/runs/{run_id}/imu", params={"t_start": 1.0, "t_end": 3.0})
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [1.0, 2.0, 3.0]


@pytest.mark.asyncio
async def test_get_imu_for_unknown_run_returns_404(client):
    response = await client.get("/runs/999999/imu")
    assert response.status_code == 404
```

Write `tests/test_frames_range_query.py`, `tests/test_ttc_range_query.py`, `tests/test_fpga_metrics_range_query.py` following this exact same two-test structure, substituting each stream's endpoint path and a minimal valid record shape from that stream's Task 2/3 test file.

- [ ] **Step 3: Run the tests to verify they fail**

Run: `pytest tests/test_poses_api.py tests/test_imu_range_query.py tests/test_frames_range_query.py tests/test_ttc_range_query.py tests/test_fpga_metrics_range_query.py -v`
Expected: the new tests FAIL (405 Method Not Allowed — POST-only routers don't have a GET handler yet); pre-existing tests in `test_poses_api.py` still PASS.

- [ ] **Step 4: Add the GET handler to each router**

```python
# Add to app/routers/poses.py
from sqlalchemy import select

from app.schemas import PoseBatchCreate, PoseOut  # add PoseOut to the existing import


@router.get("/runs/{run_id}/poses", response_model=list[PoseOut])
async def get_poses(
    run_id: int,
    t_start: float | None = None,
    t_end: float | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[Pose]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    query = select(Pose).where(Pose.run_id == run_id)
    if t_start is not None:
        query = query.where(Pose.t >= t_start)
    if t_end is not None:
        query = query.where(Pose.t <= t_end)
    query = query.order_by(Pose.t)

    result = await session.execute(query)
    return list(result.scalars().all())
```

Add the equivalent `GET /runs/{run_id}/imu`, `GET /runs/{run_id}/frames`, `GET /runs/{run_id}/ttc`, `GET /runs/{run_id}/fpga_metrics` handlers to their respective router files, following this exact structure: same run-existence check, same `t_start`/`t_end` optional bounds, same `order_by(<Model>.t)`, substituting the model class and output schema (`ImuSample`/`ImuOut`, `FrameMeta`/`FrameOut`, `TtcEstimate`/`TtcOut`, `FpgaMetric`/`FpgaMetricOut`).

- [ ] **Step 5: Run the tests to verify they pass, then the full suite**

Run: `pytest tests/test_poses_api.py tests/test_imu_range_query.py tests/test_frames_range_query.py tests/test_ttc_range_query.py tests/test_fpga_metrics_range_query.py -v`
Expected: PASS

Run: `pytest -v`
Expected: all prior tests plus these pass (53 total: 42 + 3 poses-file additions + 2×4 new range-query files).

- [ ] **Step 6: Commit**

```bash
git add app/schemas.py app/routers/poses.py app/routers/imu.py app/routers/frames.py app/routers/ttc.py app/routers/fpga_metrics.py tests/test_poses_api.py tests/test_imu_range_query.py tests/test_frames_range_query.py tests/test_ttc_range_query.py tests/test_fpga_metrics_range_query.py
git commit -m "Add per-run range-query GET endpoints for all five streams"
```

---

### Task 5: Cross-run TTC filter endpoint

**Files:**
- Modify: `app/routers/ttc.py` (add the cross-run GET handler)
- Modify: `tests/test_ttc_api.py` (append cross-run filter tests)

**Interfaces:**
- Produces: `GET /ttc?ttc_seconds_lt=&run_id=&after=` → `list[TtcOut]`, ordered by `id` ascending, paginated via `after=<id>` (an opaque cursor — return rows with `id > after`).

- [ ] **Step 1: Write the failing tests (append to `tests/test_ttc_api.py`)**

```python
async def _post_ttc_batch(client, run_id: int, batch_id: str, records: list[dict]) -> None:
    await client.post(f"/runs/{run_id}/ttc", json={"batch_id": batch_id, "records": records})


@pytest.mark.asyncio
async def test_cross_run_ttc_filter_finds_matches_across_runs(client):
    run_a = await _create_run(client)
    run_b = await _create_run(client)

    await _post_ttc_batch(
        client, run_a, str(uuid.uuid4()),
        [{"seq": 0, "t": 0.0, "object_id": "obj-a", "ttc_seconds": 1.5, "bbox_json": None}],
    )
    await _post_ttc_batch(
        client, run_b, str(uuid.uuid4()),
        [{"seq": 0, "t": 0.0, "object_id": "obj-b", "ttc_seconds": 1.2, "bbox_json": None}],
    )
    await _post_ttc_batch(
        client, run_b, str(uuid.uuid4()),
        [{"seq": 0, "t": 1.0, "object_id": "obj-c", "ttc_seconds": 4.0, "bbox_json": None}],
    )

    response = await client.get("/ttc", params={"ttc_seconds_lt": 2.0})
    assert response.status_code == 200
    body = response.json()
    object_ids = {row["object_id"] for row in body}
    assert object_ids == {"obj-a", "obj-b"}


@pytest.mark.asyncio
async def test_cross_run_ttc_filter_scoped_to_run_id(client):
    run_a = await _create_run(client)
    run_b = await _create_run(client)

    await _post_ttc_batch(
        client, run_a, str(uuid.uuid4()),
        [{"seq": 0, "t": 0.0, "object_id": "obj-a", "ttc_seconds": 1.0, "bbox_json": None}],
    )
    await _post_ttc_batch(
        client, run_b, str(uuid.uuid4()),
        [{"seq": 0, "t": 0.0, "object_id": "obj-b", "ttc_seconds": 1.0, "bbox_json": None}],
    )

    response = await client.get("/ttc", params={"ttc_seconds_lt": 2.0, "run_id": run_a})
    assert response.status_code == 200
    body = response.json()
    assert {row["object_id"] for row in body} == {"obj-a"}


@pytest.mark.asyncio
async def test_cross_run_ttc_filter_after_cursor_paginates(client):
    run_id = await _create_run(client)
    await _post_ttc_batch(
        client, run_id, str(uuid.uuid4()),
        [
            {"seq": 0, "t": 0.0, "object_id": "obj-1", "ttc_seconds": 1.0, "bbox_json": None},
            {"seq": 1, "t": 0.1, "object_id": "obj-2", "ttc_seconds": 1.0, "bbox_json": None},
        ],
    )

    first_page = await client.get("/ttc", params={"ttc_seconds_lt": 2.0})
    assert first_page.status_code == 200
    rows = first_page.json()
    assert len(rows) == 2
    first_id = rows[0]["id"]

    second_page = await client.get("/ttc", params={"ttc_seconds_lt": 2.0, "after": first_id})
    assert second_page.status_code == 200
    remaining_ids = {row["id"] for row in second_page.json()}
    assert first_id not in remaining_ids
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_ttc_api.py -v -k cross_run`
Expected: FAIL — `GET /ttc` doesn't exist yet (404).

- [ ] **Step 3: Add the cross-run handler to `app/routers/ttc.py`**

```python
# Add to app/routers/ttc.py
from app.schemas import TtcBatchCreate, TtcOut  # add TtcOut to the existing import


@router.get("/ttc", response_model=list[TtcOut])
async def filter_ttc(
    ttc_seconds_lt: float,
    run_id: int | None = None,
    after: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[TtcEstimate]:
    query = select(TtcEstimate).where(TtcEstimate.ttc_seconds < ttc_seconds_lt)
    if run_id is not None:
        query = query.where(TtcEstimate.run_id == run_id)
    if after is not None:
        query = query.where(TtcEstimate.id > after)
    query = query.order_by(TtcEstimate.id)

    result = await session.execute(query)
    return list(result.scalars().all())
```

(`select` is already imported in `app/routers/ttc.py` from Task 4 — reuse it.)

- [ ] **Step 4: Run the tests to verify they pass, then the full suite**

Run: `pytest tests/test_ttc_api.py -v`
Expected: PASS (all TTC tests, including the 3 new cross-run ones)

Run: `pytest -v`
Expected: all prior tests plus these 3 pass (56 total).

- [ ] **Step 5: Commit**

```bash
git add app/routers/ttc.py tests/test_ttc_api.py
git commit -m "Add cross-run TTC filter endpoint"
```

---

## Self-Review

**Spec coverage** (against `BALISE_OVERVIEW.md` Phase 2, roadmap steps 7–11):
- Step 7 (repeat batch-insert pattern for imu/frames/ttc/fpga_metrics) → Tasks 1–3.
- Step 8 (frames blob_ref sequencing note) → Task 3's scope note; the actual upload sequencing is Phase 4 (ingest client), correctly out of scope here — the API just requires `blob_ref` as given.
- Step 9 (five per-run GET range endpoints) → Task 4.
- Step 10 (cross-run filter endpoint) → Task 5.
- Step 11 (synthetic-run test across all five streams, bounded correctly) → covered distributed across Tasks 2–5's per-stream tests rather than one combined test; each stream's GET range test independently proves correct bounding, which is equivalent coverage.
- Final review Recommendation #2 from Phase 1 (extract the ledger-claim helper) → Task 1.

**Placeholder scan:** no `TODO`/`pass`-as-stub/elided code. The one abbreviation is Task 4's instruction to write `test_frames_range_query.py` etc. "following this exact same two-test structure" rather than spelling out all four files verbatim — this mirrors Task 2's already-fully-spelled-out three files, so the pattern is unambiguous from the `imu` example given in full.

**Type consistency:** `claim_batch(session, run_id, batch_id, stream) -> bool` signature is used identically in Tasks 1–3's five router files. Output schema field names (`PoseOut`, `ImuOut`, etc.) match their ORM model's non-relationship columns exactly, checked against `app/models.py` as read at plan-writing time.

## What's Deliberately Not Here

Phase 3 (run listing + summary), Phase 4 (ingest client + edge reliability), Phase 5 (deploy + auth), Phase 6 (integration checkpoints) — each gets its own plan when its turn comes, per the same scope-check reasoning as the Phase 1 plan.

# Balise Phase 3 — Run Listing and Summary — Implementation Plan

> **For agentic workers:** This plan is executed by Codex (via the codex:rescue skill), not the superpowers subagent-driven-development / executing-plans flow used for Phase 1. Steps still use checkbox (`- [ ]`) syntax so progress is trackable regardless of executor.

**Goal:** Build the cross-run listing endpoint (`GET /runs`) and the per-run summary endpoint (`GET /runs/{id}/summary`) — completing the roadmap's Phase 3 (`BALISE_OVERVIEW.md` roadmap steps 12–14).

**Architecture:** Same stack as Phases 1–2 (FastAPI + SQLAlchemy 2.0 async + asyncpg + Postgres/TimescaleDB). Summary computation is split into pure, DB-free helper functions in a new `app/summary.py` (path length, mean Hz, drift), unit-tested directly, plus one async orchestration function in the same module that runs the per-stream queries and assembles the response — the router stays a thin wrapper, matching the existing router pattern.

**Tech Stack:** Same as Phases 1–2 — no new dependencies.

## Global Constraints

- Duration, per-stream sample counts, mean Hz, and path length are always computed and returned (`BALISE_OVERVIEW.md` Component 8) — never gated on anything except having enough data to compute them (e.g. mean Hz needs ≥2 samples).
- Drift is the one field that's conditionally computed: `null` + an explanatory `drift_note` when `runs.ground_truth_end_pose_json` is unset, using the overview's own wording verbatim — `"not computed (no ground truth declared)"` — never a bare null with no explanation and never a misleading zero (Component 8).
- Cross-run/listing endpoints paginate via `after=<id>`, never via `t` (Component 6, already established in Phase 2's `GET /ttc`) — `GET /runs` follows the exact same convention, no `limit` param, matching the precedent in `app/routers/ttc.py`.
- Stream keys used anywhere sample counts/mean Hz are reported must match the existing `stream` strings already used by `claim_batch()` calls across the ingest routers: `"poses"`, `"imu"`, `"frames"`, `"ttc"`, `"fpga_metrics"` (verified in `app/routers/{poses,imu,frames,ttc,fpga_metrics}.py`) — not the SQL table names (`imu_samples`, `frame_meta`, `ttc_estimates`).
- `t` is the per-run monotonic offset; range/mean-Hz calculations use `t`, never `received_at` — same rule as Phase 2.
- No auth in this phase (Phase 5, separate work). No ingest client (Phase 4). No deployment (Phase 5).

## File Structure

```
balise/
  app/
    schemas.py                    # MODIFIED — add GroundTruthEndPose, RunSummaryOut; tighten RunUpdate
    summary.py                    # NEW — pure helpers (path_length_m, mean_hz, compute_drift) + build_run_summary()
    routers/
      runs.py                     # MODIFIED — add GET /runs, GET /runs/{id}/summary
  tests/
    test_runs_api.py              # MODIFIED — append GET /runs tests
    test_summary_helpers.py       # NEW — unit tests for the pure helpers, no DB
    test_run_summary_api.py       # NEW — integration tests for GET /runs/{id}/summary
```

---

### Task 1: `GET /runs?platform=&source_type=&after=`

**Files:**
- Modify: `app/routers/runs.py`
- Test: `tests/test_runs_api.py`

**Interfaces:**
- Consumes: `app.db.get_session`, `app.models.Run` (existing).
- Produces: `GET /runs?platform=&source_type=&after=` → `list[RunOut]`, ordered by `id` ascending. All three query params optional; `platform`/`source_type` are exact-match filters, `after` returns rows with `id > after`.

- [ ] **Step 1: Write the failing tests (append to `tests/test_runs_api.py`)**

```python
@pytest.mark.asyncio
async def test_list_runs_without_filters_returns_all(client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    await client.post("/runs", json={"platform": "jetson-nano", "source_type": "sim"})

    response = await client.get("/runs")
    assert response.status_code == 200
    assert len(response.json()) == 2


@pytest.mark.asyncio
async def test_list_runs_filters_by_platform(client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    await client.post("/runs", json={"platform": "jetson-nano", "source_type": "real"})

    response = await client.get("/runs", params={"platform": "jetson-orin"})
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["platform"] == "jetson-orin"


@pytest.mark.asyncio
async def test_list_runs_filters_by_source_type(client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "sim"})

    response = await client.get("/runs", params={"source_type": "sim"})
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["source_type"] == "sim"


@pytest.mark.asyncio
async def test_list_runs_after_cursor_paginates(client):
    first = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    second = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    first_id = first.json()["id"]
    second_id = second.json()["id"]

    response = await client.get("/runs", params={"after": first_id})
    assert response.status_code == 200
    ids = {row["id"] for row in response.json()}
    assert first_id not in ids
    assert second_id in ids
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_runs_api.py -v -k list_runs`
Expected: FAIL — `GET /runs` doesn't exist yet (404 on all four).

- [ ] **Step 3: Add the handler to `app/routers/runs.py`**

```python
# app/routers/runs.py — update the import line and append this handler
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import Run
from app.schemas import RunCreate, RunOut, RunUpdate

router = APIRouter()

# ... existing create_run / update_run unchanged ...


@router.get("/runs", response_model=list[RunOut])
async def list_runs(
    platform: str | None = None,
    source_type: str | None = None,
    after: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[Run]:
    query = select(Run)
    if platform is not None:
        query = query.where(Run.platform == platform)
    if source_type is not None:
        query = query.where(Run.source_type == source_type)
    if after is not None:
        query = query.where(Run.id > after)
    result = await session.execute(query.order_by(Run.id))
    return list(result.scalars().all())
```

(Only the import line and the new `list_runs` handler change — `create_run` and `update_run` are untouched.)

- [ ] **Step 4: Run the tests to verify they pass, then the full suite**

Run: `pytest tests/test_runs_api.py -v`
Expected: PASS (all pre-existing `test_runs_api.py` tests plus the 4 new ones)

Run: `pytest -v`
Expected: all 56 pre-existing tests plus these 4 pass (60 total).

- [ ] **Step 5: Commit**

```bash
git add app/routers/runs.py tests/test_runs_api.py
git commit -m "Add GET /runs listing endpoint with platform/source_type filters and cursor pagination"
```

---

### Task 2: Pure summary helper functions

**Files:**
- Create: `app/summary.py`
- Test: `tests/test_summary_helpers.py`

**Interfaces:**
- Produces:
  - `path_length_m(points: list[tuple[float, float, float]]) -> float` — sum of consecutive Euclidean distances; `0.0` for zero or one point.
  - `mean_hz(sample_count: int, t_min: float | None, t_max: float | None) -> float | None` — `sample_count / (t_max - t_min)`; `None` if `sample_count < 2`, either bound is `None`, or the span is `<= 0`.
  - `compute_drift(ground_truth_end_pose: dict | None, last_pose: tuple[float, float, float] | None) -> tuple[float | None, str | None]` — `(distance, None)` when both inputs are present; `(None, "not computed (no ground truth declared)")` when `ground_truth_end_pose` is `None`; `(None, "not computed (no poses recorded for this run)")` when `ground_truth_end_pose` is set but `last_pose` is `None`. `ground_truth_end_pose`, when present, is a dict with `x`, `y`, `z` float keys.

No DB access in this task — these are plain functions, tested directly.

- [ ] **Step 1: Write the failing test `tests/test_summary_helpers.py`**

```python
import pytest

from app.summary import compute_drift, mean_hz, path_length_m


def test_path_length_m_sums_consecutive_distances():
    points = [(0.0, 0.0, 0.0), (3.0, 4.0, 0.0), (3.0, 4.0, 3.0)]
    assert path_length_m(points) == pytest.approx(8.0)


def test_path_length_m_empty_or_single_point_is_zero():
    assert path_length_m([]) == 0.0
    assert path_length_m([(1.0, 2.0, 3.0)]) == 0.0


def test_mean_hz_computes_rate_from_span():
    assert mean_hz(sample_count=5, t_min=0.0, t_max=0.4) == pytest.approx(12.5)


def test_mean_hz_none_when_fewer_than_two_samples():
    assert mean_hz(sample_count=0, t_min=None, t_max=None) is None
    assert mean_hz(sample_count=1, t_min=0.0, t_max=0.0) is None


def test_mean_hz_none_when_span_is_zero_or_negative():
    assert mean_hz(sample_count=5, t_min=1.0, t_max=1.0) is None


def test_compute_drift_none_without_ground_truth():
    drift, note = compute_drift(None, (1.0, 2.0, 3.0))
    assert drift is None
    assert note == "not computed (no ground truth declared)"


def test_compute_drift_none_without_poses():
    drift, note = compute_drift({"x": 0.0, "y": 0.0, "z": 0.0}, None)
    assert drift is None
    assert note == "not computed (no poses recorded for this run)"


def test_compute_drift_computes_euclidean_distance():
    drift, note = compute_drift({"x": 0.0, "y": 0.0, "z": 0.0}, (3.0, 4.0, 0.0))
    assert drift == pytest.approx(5.0)
    assert note is None
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `pytest tests/test_summary_helpers.py -v`
Expected: FAIL — `app.summary` doesn't exist yet (`ModuleNotFoundError`).

- [ ] **Step 3: Write `app/summary.py` (helpers only for now)**

```python
import math


def path_length_m(points: list[tuple[float, float, float]]) -> float:
    total = 0.0
    for (x1, y1, z1), (x2, y2, z2) in zip(points, points[1:]):
        total += math.sqrt((x2 - x1) ** 2 + (y2 - y1) ** 2 + (z2 - z1) ** 2)
    return total


def mean_hz(sample_count: int, t_min: float | None, t_max: float | None) -> float | None:
    if sample_count < 2 or t_min is None or t_max is None:
        return None
    span = t_max - t_min
    if span <= 0:
        return None
    return sample_count / span


def compute_drift(
    ground_truth_end_pose: dict | None, last_pose: tuple[float, float, float] | None
) -> tuple[float | None, str | None]:
    if ground_truth_end_pose is None:
        return None, "not computed (no ground truth declared)"
    if last_pose is None:
        return None, "not computed (no poses recorded for this run)"
    dx = last_pose[0] - ground_truth_end_pose["x"]
    dy = last_pose[1] - ground_truth_end_pose["y"]
    dz = last_pose[2] - ground_truth_end_pose["z"]
    return math.sqrt(dx**2 + dy**2 + dz**2), None
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `pytest tests/test_summary_helpers.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add app/summary.py tests/test_summary_helpers.py
git commit -m "Add pure summary helper functions (path length, mean Hz, drift)"
```

---

### Task 3: `GET /runs/{id}/summary`

**Files:**
- Modify: `app/schemas.py` (add `GroundTruthEndPose`, `RunSummaryOut`; tighten `RunUpdate.ground_truth_end_pose_json`)
- Modify: `app/summary.py` (add `build_run_summary()` orchestration)
- Modify: `app/routers/runs.py` (add the endpoint)
- Test: `tests/test_run_summary_api.py`

**Interfaces:**
- Consumes: `app.summary.{path_length_m, mean_hz, compute_drift}` from Task 2; `app.models.{Run, Pose, ImuSample, FrameMeta, TtcEstimate, FpgaMetric}`.
- Produces: `app.summary.build_run_summary(session: AsyncSession, run: Run) -> RunSummaryOut`; `GET /runs/{run_id}/summary` → `RunSummaryOut`.

- [ ] **Step 1: Add schemas to `app/schemas.py`**

```python
class GroundTruthEndPose(BaseModel):
    x: float
    y: float
    z: float


class RunSummaryOut(BaseModel):
    run_id: int
    duration_seconds: float | None
    sample_counts: dict[str, int]
    mean_hz: dict[str, float | None]
    path_length_m: float
    drift_meters: float | None
    drift_note: str | None
```

Change `RunUpdate.ground_truth_end_pose_json` from `dict | None` to `GroundTruthEndPose | None`:

```python
class RunUpdate(BaseModel):
    mark_ended: bool = False
    ground_truth_end_pose_json: GroundTruthEndPose | None = None
```

(`RunOut.ground_truth_end_pose_json` stays `dict | None` — it reflects the raw JSONB column on read. Only the *input* schema is tightened, so `PATCH /runs/{id}` now validates `x`/`y`/`z` are present and numeric before the value ever reaches `compute_drift()`. No change needed in `app/routers/runs.py`'s existing `update_run()` — `payload.model_dump(exclude_unset=True, exclude={"mark_ended"})` already recursively serializes the nested `GroundTruthEndPose` into a plain `{"x":.., "y":.., "z":..}` dict, which is what the JSONB column and `compute_drift()` both expect.)

- [ ] **Step 2: Write the failing tests `tests/test_run_summary_api.py`**

```python
import uuid

import pytest


async def _create_run(client, **overrides) -> dict:
    payload = {"platform": "jetson-orin", "source_type": "real"}
    payload.update(overrides)
    response = await client.post("/runs", json=payload)
    return response.json()


@pytest.mark.asyncio
async def test_summary_for_unknown_run_returns_404(client):
    response = await client.get("/runs/999999/summary")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_summary_reports_sample_counts_and_mean_hz(client):
    run = await _create_run(client)
    run_id = run["id"]

    records = [
        {"seq": i, "t": i * 0.1, "x": float(i), "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
        for i in range(5)
    ]
    await client.post(f"/runs/{run_id}/poses", json={"batch_id": str(uuid.uuid4()), "records": records})

    response = await client.get(f"/runs/{run_id}/summary")
    assert response.status_code == 200
    body = response.json()
    assert body["run_id"] == run_id
    assert body["sample_counts"]["poses"] == 5
    assert body["sample_counts"]["imu"] == 0
    assert body["mean_hz"]["poses"] == pytest.approx(5 / 0.4)
    assert body["mean_hz"]["imu"] is None


@pytest.mark.asyncio
async def test_summary_path_length_from_poses(client):
    run = await _create_run(client)
    run_id = run["id"]

    records = [
        {"seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
        {"seq": 1, "t": 1.0, "x": 3.0, "y": 4.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
    ]
    await client.post(f"/runs/{run_id}/poses", json={"batch_id": str(uuid.uuid4()), "records": records})

    response = await client.get(f"/runs/{run_id}/summary")
    assert response.json()["path_length_m"] == pytest.approx(5.0)


@pytest.mark.asyncio
async def test_summary_duration_null_when_run_not_ended(client):
    run = await _create_run(client)
    response = await client.get(f"/runs/{run['id']}/summary")
    assert response.json()["duration_seconds"] is None


@pytest.mark.asyncio
async def test_summary_duration_computed_when_run_ended(client):
    run = await _create_run(client)
    await client.patch(f"/runs/{run['id']}", json={"mark_ended": True})

    response = await client.get(f"/runs/{run['id']}/summary")
    duration = response.json()["duration_seconds"]
    assert duration is not None
    assert duration >= 0.0


@pytest.mark.asyncio
async def test_summary_drift_not_computed_without_ground_truth(client):
    run = await _create_run(client)
    response = await client.get(f"/runs/{run['id']}/summary")
    body = response.json()
    assert body["drift_meters"] is None
    assert body["drift_note"] == "not computed (no ground truth declared)"


@pytest.mark.asyncio
async def test_summary_drift_not_computed_without_poses(client):
    run = await _create_run(client)
    await client.patch(
        f"/runs/{run['id']}", json={"ground_truth_end_pose_json": {"x": 1.0, "y": 2.0, "z": 3.0}}
    )

    response = await client.get(f"/runs/{run['id']}/summary")
    body = response.json()
    assert body["drift_meters"] is None
    assert body["drift_note"] == "not computed (no poses recorded for this run)"


@pytest.mark.asyncio
async def test_summary_drift_computed_with_ground_truth_and_poses(client):
    run = await _create_run(client)
    run_id = run["id"]

    await client.post(
        f"/runs/{run_id}/poses",
        json={
            "batch_id": str(uuid.uuid4()),
            "records": [
                {"seq": 0, "t": 0.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
                {"seq": 1, "t": 1.0, "x": 3.0, "y": 4.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
            ],
        },
    )
    await client.patch(
        f"/runs/{run_id}", json={"ground_truth_end_pose_json": {"x": 0.0, "y": 0.0, "z": 0.0}}
    )

    response = await client.get(f"/runs/{run_id}/summary")
    body = response.json()
    assert body["drift_meters"] == pytest.approx(5.0)
    assert body["drift_note"] is None
```

- [ ] **Step 3: Run the tests to verify they fail**

Run: `pytest tests/test_run_summary_api.py -v`
Expected: FAIL — `GET /runs/{id}/summary` doesn't exist yet (404 on the "unknown run" test too, but for the wrong reason — route not registered at all).

- [ ] **Step 4: Rewrite `app/summary.py` to its complete Task 3 form**

Replace the whole file with this — it keeps the three Task 2 functions unchanged and adds the imports, `STREAM_MODELS`, `_stream_stats()`, and `build_run_summary()` needed for the endpoint:

```python
import math

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import FpgaMetric, FrameMeta, ImuSample, Pose, Run, TtcEstimate
from app.schemas import RunSummaryOut


def path_length_m(points: list[tuple[float, float, float]]) -> float:
    total = 0.0
    for (x1, y1, z1), (x2, y2, z2) in zip(points, points[1:]):
        total += math.sqrt((x2 - x1) ** 2 + (y2 - y1) ** 2 + (z2 - z1) ** 2)
    return total


def mean_hz(sample_count: int, t_min: float | None, t_max: float | None) -> float | None:
    if sample_count < 2 or t_min is None or t_max is None:
        return None
    span = t_max - t_min
    if span <= 0:
        return None
    return sample_count / span


def compute_drift(
    ground_truth_end_pose: dict | None, last_pose: tuple[float, float, float] | None
) -> tuple[float | None, str | None]:
    if ground_truth_end_pose is None:
        return None, "not computed (no ground truth declared)"
    if last_pose is None:
        return None, "not computed (no poses recorded for this run)"
    dx = last_pose[0] - ground_truth_end_pose["x"]
    dy = last_pose[1] - ground_truth_end_pose["y"]
    dz = last_pose[2] - ground_truth_end_pose["z"]
    return math.sqrt(dx**2 + dy**2 + dz**2), None


STREAM_MODELS = {
    "poses": Pose,
    "imu": ImuSample,
    "frames": FrameMeta,
    "ttc": TtcEstimate,
    "fpga_metrics": FpgaMetric,
}


async def _stream_stats(session: AsyncSession, model: type, run_id: int) -> tuple[int, float | None, float | None]:
    result = await session.execute(
        select(func.count(), func.min(model.t), func.max(model.t)).where(model.run_id == run_id)
    )
    count, t_min, t_max = result.one()
    return count, t_min, t_max


async def build_run_summary(session: AsyncSession, run: Run) -> RunSummaryOut:
    sample_counts: dict[str, int] = {}
    mean_hz_by_stream: dict[str, float | None] = {}
    for stream, model in STREAM_MODELS.items():
        count, t_min, t_max = await _stream_stats(session, model, run.id)
        sample_counts[stream] = count
        mean_hz_by_stream[stream] = mean_hz(count, t_min, t_max)

    pose_rows = await session.execute(
        select(Pose.x, Pose.y, Pose.z).where(Pose.run_id == run.id).order_by(Pose.t)
    )
    points = [(x, y, z) for x, y, z in pose_rows.all()]

    duration_seconds = (
        (run.ended_at - run.started_at).total_seconds() if run.ended_at is not None else None
    )
    drift_meters, drift_note = compute_drift(
        run.ground_truth_end_pose_json, points[-1] if points else None
    )

    return RunSummaryOut(
        run_id=run.id,
        duration_seconds=duration_seconds,
        sample_counts=sample_counts,
        mean_hz=mean_hz_by_stream,
        path_length_m=path_length_m(points),
        drift_meters=drift_meters,
        drift_note=drift_note,
    )
```

- [ ] **Step 4a: Run the Task 2 helper tests again to confirm the rewrite didn't change their behavior**

Run: `pytest tests/test_summary_helpers.py -v`
Expected: PASS (unchanged — `path_length_m`, `mean_hz`, `compute_drift` are byte-for-byte the same functions, just now sharing a file with new imports and new code below them)

- [ ] **Step 5: Add the endpoint to `app/routers/runs.py`**

```python
# app/routers/runs.py — add these imports and this handler
from app.schemas import RunCreate, RunOut, RunSummaryOut, RunUpdate
from app.summary import build_run_summary


@router.get("/runs/{run_id}/summary", response_model=RunSummaryOut)
async def get_run_summary(run_id: int, session: AsyncSession = Depends(get_session)) -> RunSummaryOut:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    return await build_run_summary(session, run)
```

- [ ] **Step 6: Run the tests to verify they pass, then the full suite**

Run: `pytest tests/test_run_summary_api.py -v`
Expected: PASS (8 tests)

Run: `pytest -v`
Expected: all prior tests (60 from Task 1 + the 9 new from Task 2) plus these 8 pass (77 total).

- [ ] **Step 7: Commit**

```bash
git add app/schemas.py app/summary.py app/routers/runs.py tests/test_run_summary_api.py
git commit -m "Add GET /runs/{id}/summary with duration, sample counts, mean Hz, path length, and gated drift"
```

---

## Self-Review

**Spec coverage** (against `BALISE_OVERVIEW.md` Phase 3, roadmap steps 12–14):
- Step 12 (`GET /runs?platform=&source_type=&after=`) → Task 1.
- Step 13 (`GET /runs/{id}/summary`: duration/counts/mean-Hz/path-length always computed, drift gated on declared ground truth with explicit "not computed" messaging) → Task 3, using Task 2's helpers.
- Step 14 (run a real short capture, compute its summary, sanity-check mean Hz against the configured sensor rate) — this specifically requires a real hardware capture, which doesn't exist yet (that's Phase 4, the ingest client). It cannot be encoded as an automated test in this plan. **Follow-up action, not a task here:** once Phase 4's ingest client exists and a real capture has been run, manually call `GET /runs/{id}/summary` on that run and confirm `mean_hz` for each active stream roughly matches the sensor rate configured on the Jetson.

**Placeholder scan:** no `TODO`/`pass`-as-stub/elided code. The one non-literal instruction is Step 4 of Task 3's note about consolidating the `from sqlalchemy import func` import — that's a formatting instruction with the exact target state spelled out, not a content placeholder.

**Type consistency:** `build_run_summary(session: AsyncSession, run: Run) -> RunSummaryOut` matches its use in `app/routers/runs.py`'s `get_run_summary`. `RunSummaryOut`'s fields (`run_id, duration_seconds, sample_counts, mean_hz, path_length_m, drift_meters, drift_note`) match exactly what `build_run_summary` constructs and what the Task 3 tests assert on. `compute_drift`'s `ground_truth_end_pose: dict | None` parameter matches `Run.ground_truth_end_pose_json`'s runtime type (a plain dict, since `GroundTruthEndPose.model_dump()` is what actually gets stored — the DB column itself stays `Mapped[dict | None]`, untouched by the `RunUpdate` input-schema tightening in Task 3). Stream key strings (`"poses"`, `"imu"`, `"frames"`, `"ttc"`, `"fpga_metrics"`) in `STREAM_MODELS` match the strings already used by `claim_batch()` across the five ingest routers, verified by reading each router file directly (not assumed from memory).

## What's Deliberately Not Here

Phase 4 (ingest client + edge reliability), Phase 5 (deploy + auth), Phase 6 (integration checkpoints) — each gets its own plan when its turn comes, per the same scope-check reasoning as the Phase 1 and Phase 2 plans. Notably, Phase 3's roadmap step 14 (sanity-checking mean Hz against a real capture) is *specified* here as a follow-up manual check but not *executable* until Phase 4 exists — flagged above rather than silently dropped.

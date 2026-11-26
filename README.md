# Balise

Telemetry ingestion and query API for robot platforms, on TimescaleDB with content-addressed blob storage

## Overview

See [`BALISE_OVERVIEW.md`](./BALISE_OVERVIEW.md) for the design rationale.

### Why this exists

Experiment-specific CSVs make it hard to compare estimator drift across firmware revisions or find frames with a low time-to-collision (TTC) estimate. Balise groups each real or simulated capture into a run and stores poses, IMU samples, frame metadata, TTC estimates, and FPGA metrics. It gives the streams a shared run-relative time base, supports retries of staged batches, and serves range queries and per-run summaries.

Balise is designed for individual engineers or small teams collecting Jetson-scale telemetry. It runs without a GPU, and Grafana provides visualization.

### Where it fits

Balise is the telemetry backbone of a set of sibling services:

| Project                                                                                      | Relationship                                                                                                                                                                                        |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`etiquette`](https://github.com/b-rine/etiquette)                                           | Reads `frame_meta.blob_ref` and fetches frame bytes through `GET /blobs/{ref}` to auto-label them. Its sealed-snapshot reproducibility depends on Balise never reusing or overwriting a `blob_ref`. |
| [`escadrille`](https://github.com/b-rine/escadrille)                                         | Fleet agents carry a `balise_run_id` on ack/complete, so a mission's execution is tied to the telemetry it produced.                                                                                |
| [`forge`](https://github.com/b-rine/forge), [`entrepot`](https://github.com/b-rine/entrepot) | Siblings in the same portfolio rather than runtime dependencies — the same scheduler/feature-store muscle applied to a synthetic domain.                                                            |
| [`phare`](https://github.com/b-rine/phare)                                                   | A Go implementation of the same ingest contract that passes Mirage's conformance suite.                                                                                                             |
| [`reprise`](https://github.com/b-rine/reprise)                                               | Related telemetry replay project.                                                                                                                                                                   |

Sibling services depend on stable run IDs and content-addressed blob references.

### Data flow

```
Jetson ingest client (balise_client.IngestClient)
     │  upload_blob(data, content_type) computes sha256 and PUTs /blobs/{blob_ref}
     │  then record_frame(...) queues metadata referencing that blob
     │  stages metadata batches in local SQLite before sending
     ▼
POST /runs/{id}/{stream}   (batched, idempotent via run_id + stream + batch_id)
     │
     ▼
Balise API ─┬─► Postgres/TimescaleDB (metadata)
            └─► blob store (frame bytes)
     │          t = monotonic offset from runs.started_at
     ▼
GET /runs/{id}/{stream}?t_start=&t_end=&bucket_seconds=&agg=&limit=
                                                  (range queries and downsampling)
GET /ttc?ttc_seconds_lt=&run_id=&after=          (cross-run queries)
GET /runs/{id}/summary                        (stats; drift gated on declared ground truth)
```

### Two decisions worth understanding

**Timestamp policy.** Every record's `t` field is a _monotonic offset in seconds since the run started_ (the Jetson's own clock, `time.monotonic()`) — never a wall-clock timestamp. `runs.started_at` holds the one wall-clock timestamp for the whole run; any consumer that needs wall-clock time computes `started_at + t`. This sidesteps clock skew between the Jetson and the server entirely, since nothing ever compares the two clocks' wall-clock readings directly. A separate `received_at` column (set server-side, at insert time) is the TimescaleDB hypertable partitioning column. The run-relative `t` restarts with each run.

Every ingested timestamp and measurement must be finite. A negative `t` is legal (a record may legitimately predate the instant `started_at` was stamped), but `NaN`, `±Infinity`, and out-of-range literals like `1e999` are rejected with `422`, including inside `cov_json`, `bbox_json`, and `config_json`. They are refused at ingest rather than on read because a stored non-finite value serialises to a bare `NaN` token, which is not valid JSON: the record would be accepted and then break every query that returned it. For the same reason — the value cannot survive the round trip — text fields reject the NUL character, and integers outside the range of the column they fill (`seq`, `width`, `height`, and the `after` cursors) are rejected rather than handed to the driver.

**Idempotent batched writes.** Every ingest batch carries a client-generated `batch_id` (UUID), assigned once and never regenerated on retry. A small `ingest_batches` ledger table (not a per-row constraint on the stream tables — TimescaleDB hypertable unique constraints must include the partitioning column, which `batch_id` doesn't) enforces the actual idempotency: `INSERT INTO ingest_batches (...) ON CONFLICT (run_id, stream, batch_id) DO NOTHING RETURNING batch_id`. A returned row means this is a new batch and its records get inserted; no returned row means the batch was already processed, so the API skips inserting anything and still returns success. This lets the ingest client retry a queued batch after a network drop without inserting duplicate records.

### Status and scope

The content-addressed blob store is described in [`docs/BLOB_STORAGE_PLAN.md`](./docs/BLOB_STORAGE_PLAN.md). Current limits include the following.

- **Real DigitalOcean Spaces verification.** The S3 backend is exercised against `moto`; the one check that proves a `blob_ref` survives a real deploy needs a paid Spaces account and is documented as a manual step in [`DEPLOY.md`](./DEPLOY.md).
- **Blob retention is operational, not enforced.** Content-addressing constrains naming, not durability — credentials with delete permission can remove an object, which is why the never-overwrite guarantee is stated as an operational invariant rather than implied by the scheme.
- **No orphan sweep.** Uploaded blobs without committed frame metadata are left in place; deleting them safely would need a generous age threshold.
- **No image validation.** Balise stores bytes and a caller-supplied media type; it does not check that they decode.

## Tech stack

- Python, FastAPI, and Uvicorn for the API.
- PostgreSQL with TimescaleDB, SQLAlchemy, asyncpg, and Alembic for storage and migrations.
- Local files or S3-compatible storage for frame bytes, and SQLite for the capture client's batch queue.
- Jinja2 for the web UI and Grafana for dashboards.

## Getting started

### Running locally

Install Python 3.12 or later, uv, and Docker with the Compose plugin. From the repository root, start the database, install the locked dependencies (including test dependencies), and apply the migrations.

```bash
docker compose up -d --wait db
uv sync --locked --extra dev
uv run --no-sync alembic upgrade head
```

For local development, run the app with the local blob backend. Choose two writable directories on the same filesystem and replace the path placeholders below.

```bash
BLOB_BACKEND=local \
BLOB_SPOOL_ROOT='<spool-directory>' \
BLOB_LOCAL_ROOT='<blob-directory>' \
uv run --no-sync uvicorn app.main:app --reload
```

`GET http://localhost:8000/health` returns `{"status":"ok"}` without credentials.

### Deploying

See [`DEPLOY.md`](./DEPLOY.md) for provisioning a droplet, wiring up a real API key, and pointing the Jetson client at the deployed instance.

`docker compose up -d` starts the database, app, and Grafana services. The app service defaults to the S3 backend and requires the S3 settings listed under [Configuration](#configuration) to start with that backend.

## Usage

### From the capture device

The example assumes your capture loop supplies `capturing()` and the sensor samples. Replace `<your-key>` in the examples with the configured API key.

`balise_client.IngestClient` is the supported way to write. It batches records in memory, flushes on a background thread, and stages batches in SQLite before sending them. Batches stay queued after a transient delivery failure.

```python
import time
import httpx
from balise_client import IngestClient

BASE_URL, API_KEY = "http://localhost:8000", "<your-key>"
http = httpx.Client(base_url=BASE_URL, headers={"X-API-Key": API_KEY}, timeout=5.0)

run = http.post("/runs", json={"platform": "jetson-orin-nano", "source_type": "real"})
run.raise_for_status()
run_id = run.json()["id"]

client = IngestClient(run_id=run_id, base_url=BASE_URL, api_key=API_KEY)
client.start()

t0 = time.monotonic()
try:
    while capturing():
        t = time.monotonic() - t0            # the run-relative time base, always

        client.record_pose(t=t, x=x, y=y, z=z, qw=qw, qx=qx, qy=qy, qz=qz)
        client.record_imu(t=t, ax=ax, ay=ay, az=az, gx=gx, gy=gy, gz=gz)

        blob_ref = client.upload_blob(jpeg_bytes, content_type="image/jpeg")
        client.record_frame(t=t, blob_ref=blob_ref, width=1280, height=720)

        client.record_ttc(t=t, object_id="lead-vehicle", ttc_seconds=1.8)
        client.record_fpga_metric(t=t, stage="rectify", latency_us=820.0, throughput_mbps=310.0)
finally:
    client.stop()  # stages remaining records and attempts a final send

http.patch(f"/runs/{run_id}", json={
    "mark_ended": True,
    "ground_truth_end_pose_json": {"x": 12.0, "y": 0.5, "z": 0.0},   # optional; unlocks drift
})
```

`upload_blob` is a _synchronous_ call that returns only once the bytes are stored, and `record_frame` rejects any `blob_ref` that is not `sha256:<64 hex>`. Call `record_frame` after a successful upload so the queued metadata references a published blob.

Uploading blobs without the client is a plain `PUT`, since the key _is_ the digest:

```bash
REF="sha256:$(sha256sum frame.jpg | cut -d' ' -f1)"
curl -X PUT "http://localhost:8000/blobs/$REF" \
  -H "X-API-Key: <your-key>" -H "Content-Type: image/jpeg" \
  --data-binary @frame.jpg          # 204 stored; 400 digest mismatch; 413 too large
```

### Writing without the client

Any HTTP client can post batches directly. Create a run with `POST /runs` first and replace the example run ID with the returned ID. For idempotent writes, generate `batch_id` once per batch and reuse it verbatim on every retry.

```bash
curl -X POST http://localhost:8000/runs/1/poses \
  -H "X-API-Key: <your-key>" -H "Content-Type: application/json" \
  -d '{
        "batch_id": "3f0f0a5e-2b31-4e6a-9a0f-9a0f3f0f0a5e",
        "records": [
          {"seq": 0, "t": 0.00, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1, "qx": 0, "qy": 0, "qz": 0},
          {"seq": 1, "t": 0.05, "x": 0.1, "y": 0.0, "z": 0.0, "qw": 1, "qx": 0, "qy": 0, "qz": 0}
        ]
      }'
```

Replaying that exact request is a no-op that still returns success.

### Reading it back

```bash
# One run, one stream, a time window inside it
curl -H "X-API-Key: <your-key>" \
  "http://localhost:8000/runs/1/poses?t_start=0&t_end=30"

# Across runs, find time-to-collision estimates below two seconds
curl -H "X-API-Key: <your-key>" \
  "http://localhost:8000/ttc?ttc_seconds_lt=2.0"

# Per-run statistics; drift is reported only if ground truth was declared
curl -H "X-API-Key: <your-key>" \
  "http://localhost:8000/runs/1/summary"
```

`GET /runs/{id}/summary` returns duration, per-stream sample counts and mean rates, path length, and — only when the run declared `ground_truth_end_pose_json` — the estimator's end-point drift. Drift is gated rather than defaulted so a summary can never report a confident-looking `0.0` for a run that never had ground truth.

Per-run stream queries can downsample on run-relative `t`. Supply both
`bucket_seconds` and `agg`; `first` and `last` return unchanged source rows,
while `mean`, `min`, and `max` return bucket rows for IMU, TTC, and FPGA
metrics — one row per `(bucket, object_id)` for TTC and per `(bucket, stage)`
for FPGA metrics, since a mean across objects or stages describes nothing. Pose
and frame streams support decimation only. For example:

```text
GET /runs/42/imu?t_start=0&t_end=60&bucket_seconds=0.1&agg=mean&limit=1000
```

`GET /blobs/{blob_ref}` streams bytes and `HEAD /blobs/{blob_ref}` checks existence without transferring them. Both return `404` before the blob row commits. Frame ingest returns `422` for a missing blob reference.

### Web UI

A read-only browser UI lives at `http://localhost:8000/ui/login` — log in with the API key to browse runs and view a trajectory chart per run. Session-cookie auth, separate from the API's `X-API-Key` header.

### Grafana

`docker compose up -d grafana` starts a Grafana instance at `http://localhost:3000`, pre-provisioned with a read-only datasource and a "Balise Overview" dashboard (runs over time, pose trajectory, sample rates, TTC timeline).

### API surface

```
POST /runs                          # {platform, source_type, config_json, git_commit} → response includes id
PATCH /runs/{id}                    # mark_ended sets ended_at, optionally set ground_truth_end_pose_json
GET  /runs?platform=&source_type=&after=
GET  /runs/{id}/summary              # stats always; drift only if ground truth declared

POST /runs/{id}/poses               # {batch_id, records: [...]}
POST /runs/{id}/imu
POST /runs/{id}/frames
POST /runs/{id}/ttc
POST /runs/{id}/fpga_metrics

GET  /runs/{id}/poses?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/imu?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/frames?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/ttc?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/fpga_metrics?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /ttc?ttc_seconds_lt=&run_id=&after=     # cross-run filter

PUT  /blobs/{blob_ref}               # 204; 400 digest mismatch; 413 too large; 422 malformed ref
GET  /blobs/{blob_ref}               # 200; 404 if unavailable; 422 malformed ref
HEAD /blobs/{blob_ref}               # 200; 404 if unavailable; 422 malformed ref

GET  /health                         # no API key required
```

## Configuration

The app reads settings from `.env` and the environment. See [`.env.example`](.env.example) for the app settings. Grafana's settings come from Compose and the database role migration.

| Variable                                                                                                         | Purpose                                                                                        |
| ---------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `DATABASE_URL`                                                                                                   | PostgreSQL/TimescaleDB connection.                                                             |
| `API_KEY`                                                                                                        | Authenticates API requests and UI sign-ins.                                                    |
| `SESSION_SECRET`                                                                                                 | Signs UI session cookies. Set a deployment-specific secret.                                    |
| `SESSION_HTTPS_ONLY`                                                                                             | Controls the Secure flag on UI session cookies. Enable it behind TLS.                          |
| `BLOB_BACKEND`                                                                                                   | Selects local storage or S3-compatible storage.                                                |
| `BLOB_SPOOL_ROOT`                                                                                                | Writable staging directory required by both backends.                                          |
| `BLOB_LOCAL_ROOT`                                                                                                | Writable local blob directory on the same filesystem as the spool. Required for local storage. |
| `BLOB_S3_ENDPOINT_URL`, `BLOB_S3_BUCKET`, `BLOB_S3_REGION`, `BLOB_S3_ACCESS_KEY_ID`, `BLOB_S3_SECRET_ACCESS_KEY` | Required for S3-compatible storage and checked at startup.                                     |
| `MAX_BLOB_BYTES`                                                                                                 | Upload limit in bytes. Oversized uploads return `413` and the spool file is removed.           |
| `GRAFANA_DB_PASSWORD`                                                                                            | Password for the read-only PostgreSQL role used by Grafana.                                    |
| `GRAFANA_ADMIN_PASSWORD`                                                                                         | Grafana administrator password in Compose.                                                     |

### Security

Data API routes require an `X-API-Key` header. The web UI uses a session cookie. Health and the FastAPI schema routes (`/openapi.json`, `/docs`, and `/redoc`) are public.

## Testing

### Running the tests

Complete the database startup, dependency installation, and migration steps under [Running locally](#running-locally), then run:

```bash
uv run --no-sync pytest -q
```

The suite runs against the Compose database and truncates between tests, so it needs exclusive use of it — concurrent suites can truncate each other's data. It covers the API, the ingest client's buffering and retry behaviour, both blob backends (S3 via `moto`), an Alembic up/down/up cycle on a throwaway database, and the internal consistency of the deployment and Grafana provisioning files.

### Soak testing

The standalone harness at `scripts/soak.py` checks simultaneous retries of one batch ID, concurrent uploads of identical bytes, and reads during writes. Run it separately from the CI test suite.

It creates its own scratch database and blob roots, starts a real
`uvicorn app.main:app` against them, drives it over real HTTP from many
concurrent workers, and repeatedly checks system invariants — reading database state for each check pass inside a single read-only `REPEATABLE READ` snapshot,
so that ordinary in-flight commits cannot masquerade as corruption. A normal run exits nonzero when it reports violations, including server errors, and cleans up the scratch database and directories by default.

```bash
docker compose up -d --wait db
uv run --no-sync python scripts/soak.py --duration-seconds 300 --concurrency 24
```

Useful flags: `--runs`, `--sealed-runs`, `--retry-rate` (fraction of batches
deliberately re-sent with the same `batch_id`, concurrently), `--dup-blob-rate`
(fraction of blob PUTs re-uploaded as simultaneous identical bytes),
`--abort-rate` (fraction of PUTs disconnected mid-body), `--seed`, `--fail-fast`.

Run these controls to verify that the harness detects planted violations.

```bash
uv run --no-sync python scripts/soak.py --self-test              # planted violations, in memory
uv run --no-sync python scripts/soak.py --duration-seconds 10 \
    --inject-fault corrupt-blob                            # negative control, real stack
```

`--self-test` feeds every checker a hand-built violation and a clean control, and
fails if any planted violation goes uncaught. The negative control exits successfully when it detects the expected fault. `--inject-fault` damages the
scratch database or blob root after the load phase and requires the specific
named check to report it — `dup-records`, `truncate-batch`, `mutate-record`,
`orphan-ledger`, `orphan-records`, `dup-seq`, `nan-t`, `corrupt-blob`,
`shrink-blob`, `delete-blob-file`, `spool-leak`, `dangling-frame-ref`.

The invariants, why each one is checkable without racing the check, and the
independent review the design went through are in
[`docs/SOAK_PLAN.md`](./docs/SOAK_PLAN.md).

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

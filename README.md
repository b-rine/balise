# Balise

Balise ingests every sensor/pose/estimator stream a robot platform produces — VIO pose, IMU, camera frame metadata, TTC estimates, FPGA stage latency/throughput — and makes it queryable through an API. Every capture session (a real Jetson run, or a later simulated run) is a first-class "run" record.

Full design rationale: [`BALISE_OVERVIEW.md`](./BALISE_OVERVIEW.md).

## Why this exists

The default way a robotics project collects telemetry is a pile of per-experiment CSVs, each written by a one-off script, each with its own column names and its own idea of what a timestamp means. That works until you want to answer a question that spans runs — *did the estimator's drift get worse after that firmware change?*, *which frames had a TTC under two seconds?* — at which point there is nothing to query and no shared notion of what a "run" was.

Balise is the storage and API layer that makes those questions answerable. Its job is narrow and deliberately unglamorous:

- **Accept telemetry from an unreliable edge device** without losing records to a dropped link or double-counting them on retry.
- **Give every stream one consistent time base**, so records from different streams in the same run can be lined up without anybody reasoning about clock skew.
- **Store frame bytes durably and immutably**, addressed by content hash, so a downstream labeling pipeline can still fetch the exact pixels months later.
- **Serve range and cross-run queries** over all of it, plus per-run summary statistics.

**Who it's for.** One engineer (or a small team) running a handful of robot platforms who wants their capture data to be a queryable asset rather than a directory of files. It is sized for one-Jetson-scale capture, not for a fleet telemetry firehose.

**What it is not.** Not a visualization tool (Grafana is wired up for that), not a training pipeline, not a general-purpose time-series database — it is an opinionated schema and API on top of one. It requires no GPU: this is storage, API design, and edge-reliability engineering.

## Where it fits

Balise is the telemetry backbone of a set of sibling services:

| Project | Relationship |
| --- | --- |
| [`etiquette`](https://github.com/b-rine/etiquette) | Reads `frame_meta.blob_ref` and fetches frame bytes through `GET /blobs/{ref}` to auto-label them. Its sealed-snapshot reproducibility depends on Balise never reusing or overwriting a `blob_ref`. |
| [`escadrille`](https://github.com/b-rine/escadrille) | Fleet agents carry a `balise_run_id` on ack/complete, so a mission's execution is tied to the telemetry it produced. |
| [`forge`](https://github.com/b-rine/forge), [`entrepot`](https://github.com/b-rine/entrepot) | Siblings in the same portfolio rather than runtime dependencies — the same scheduler/feature-store muscle applied to a synthetic domain. |
| [`phare`](https://github.com/b-rine/phare) | A Go second implementation of the same ingest contract, conformance-proven by mirage's suite. |
| [`reprise`](https://github.com/b-rine/reprise) | Replays stored Balise runs as live Kafka streams, leaning on `t`'s monotonic-offset design. |

Nothing here calls out to those services; the coupling runs the other way, which is why the blob contract (content-addressed, never overwritten) is treated as a hard interface rather than an implementation detail.

## Data flow

```
Jetson ingest client (balise_client.IngestClient)
     │  upload_blob(bytes) computes sha256 and PUTs /blobs/{blob_ref}
     │  then record_frame(...) queues metadata referencing that blob
     │  metadata batches buffer to local SQLite if delivery fails
     ▼
POST /runs/{id}/{stream}   (batched, idempotent via batch_id + seq)
     │
     ▼
Balise API ─┬─► Postgres/TimescaleDB (metadata)
            └─► blob store (frame bytes)
     │          t = monotonic offset from runs.started_at
     ▼
GET /runs/{id}/{stream}?t_start=&t_end=&bucket_seconds=&agg=&limit=
                                                  (range queries and downsampling)
GET /{stream}?filter=&run_id=&after=          (cross-run queries)
GET /runs/{id}/summary                        (stats; drift gated on declared ground truth)
```

## Two decisions worth understanding

**Timestamp policy.** Every record's `t` field is a *monotonic offset in seconds since the run started* (the Jetson's own clock, `time.monotonic()`) — never a wall-clock timestamp. `runs.started_at` holds the one wall-clock timestamp for the whole run; any consumer that needs wall-clock time computes `started_at + t`. This sidesteps clock skew between the Jetson and the server entirely, since nothing ever compares the two clocks' wall-clock readings directly. A separate `received_at` column (set server-side, at insert time) exists purely as the TimescaleDB hypertable partitioning column — it has to increase monotonically across the *whole* table, which `t` can't do (`t` resets to ~0 at the start of every run). `t` and `received_at` are solving two different problems and are never interchangeable.

Every ingested number must be finite — `t` and every measurement alike. A negative `t` is legal (a record may legitimately predate the instant `started_at` was stamped), but `NaN`, `±Infinity`, and out-of-range literals like `1e999` are rejected with `422`, including inside `cov_json`, `bbox_json`, and `config_json`. They are refused at ingest rather than on read because a stored non-finite value serialises to a bare `NaN` token, which is not valid JSON: the record would be accepted and then break every query that returned it. For the same reason — the value cannot survive the round trip — text fields reject the NUL character, and integers outside the range of the column they fill (`seq`, `width`, `height`, and the `after` cursors) are rejected rather than handed to the driver.

**Idempotent batched writes.** Every ingest batch carries a client-generated `batch_id` (UUID), assigned once and never regenerated on retry. A small `ingest_batches` ledger table (not a per-row constraint on the stream tables — TimescaleDB hypertable unique constraints must include the partitioning column, which `batch_id` doesn't) enforces the actual idempotency: `INSERT INTO ingest_batches (...) ON CONFLICT (run_id, stream, batch_id) DO NOTHING RETURNING batch_id`. A returned row means this is a new batch and its records get inserted; no returned row means the batch was already processed, so the API skips inserting anything and still returns success. This is what makes it safe for the ingest client to buffer a batch locally on a network drop and blindly resend it once connectivity returns — the server silently no-ops the duplicate instead of double-inserting.

## Running locally

```bash
docker compose up -d db
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.lock -e ".[dev]"    # reproducible install; what CI uses
alembic upgrade head
cat >> .env <<'EOF'
BLOB_BACKEND=local
BLOB_SPOOL_ROOT=./var/blob-spool
BLOB_LOCAL_ROOT=./var/blobs
EOF
uvicorn app.main:app --reload
```

The blob settings are required, not optional. `BLOB_BACKEND` defaults to `s3` so that a real deployment cannot silently store frame bytes in ephemeral container storage, and the app validates the configured backend in its lifespan startup handler — so without them `uvicorn` exits immediately with `missing required S3 blob settings: ...`. Both roots must be on the same filesystem: local blobs are published with `os.replace`, which fails across mounts.

`GET http://localhost:8000/health` should return `{"status":"ok"}` with no API key. Every other API route requires an `X-API-Key` header matching `API_KEY` in `.env` (see `.env.example`; defaults to `balise-dev-key` for local dev only). Two surfaces are deliberately outside that header: the web UI under `/ui` authenticates with a session cookie instead, and FastAPI's schema routes (`/openapi.json`, `/docs`, `/redoc`) are open — they describe the API's shape, expose no data, and the same schema is public in this repo.

`docker compose up -d` (no service name) additionally starts the containerised `app`, which uses the `s3` backend by default and will exit at boot unless the `BLOB_S3_*` variables are set — see [`DEPLOY.md`](./DEPLOY.md).

## Usage

### From the capture device

`balise_client.IngestClient` is the supported way to write. It batches records in memory, flushes on a background thread, and spills to a local SQLite buffer when the network is down — so a capture loop never blocks on the API and never loses a batch to a dropped link.

```python
import time
import httpx
from balise_client import IngestClient

BASE_URL, API_KEY = "http://localhost:8000", "balise-dev-key"
http = httpx.Client(base_url=BASE_URL, headers={"X-API-Key": API_KEY}, timeout=5.0)

run_id = http.post("/runs", json={"platform": "jetson-orin-nano", "source_type": "real"}).json()["id"]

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
    client.stop()                            # stages and flushes what is still buffered, then closes

http.patch(f"/runs/{run_id}", json={
    "mark_ended": True,
    "ground_truth_end_pose_json": {"x": 12.0, "y": 0.5, "z": 0.0},   # optional; unlocks drift
})
```

`upload_blob` is a *synchronous* call that returns only once the bytes are stored, and `record_frame` rejects any `blob_ref` that is not `sha256:<64 hex>`. That ordering is deliberate: frame metadata never enters the buffer naming bytes that were never written. It also means an offline device records no frames — a visible failure at capture time instead of a silent one at labeling time.

Uploading blobs without the client is a plain `PUT`, since the key *is* the digest:

```bash
REF="sha256:$(sha256sum frame.jpg | cut -d' ' -f1)"
curl -X PUT "http://localhost:8000/blobs/$REF" \
  -H "X-API-Key: balise-dev-key" -H "Content-Type: image/jpeg" \
  --data-binary @frame.jpg          # 204 stored; 400 digest mismatch; 413 too large
```

### Writing without the client

Any HTTP client can post batches directly. The idempotency contract is the whole interface: generate `batch_id` once per batch and reuse it verbatim on every retry.

```bash
curl -X POST http://localhost:8000/runs/1/poses \
  -H "X-API-Key: balise-dev-key" -H "Content-Type: application/json" \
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
curl -H "X-API-Key: balise-dev-key" \
  "http://localhost:8000/runs/1/poses?t_start=0&t_end=30"

# Across every run: which frames had a near-collision estimate?
curl -H "X-API-Key: balise-dev-key" \
  "http://localhost:8000/ttc?ttc_seconds_lt=2.0"

# Per-run statistics; drift is reported only if ground truth was declared
curl -H "X-API-Key: balise-dev-key" \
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

Fetching frame bytes back is the same content-addressed key: `GET /blobs/{blob_ref}` streams them, `HEAD` checks existence without transferring. A blob exists once its upload has committed, and not before: `GET`, `HEAD` and frame ingest all read existence from the same committed row, so an upload that is still in flight — or whose bytes landed but whose commit never did — is a `404` on every one of them rather than a `200` on some.

## Configuration

Read from `.env` (see `.env.example`) or the environment. Defaults are development-only.

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql+asyncpg://balise:balise@localhost:5432/balise` | Postgres/TimescaleDB connection. |
| `API_KEY` | `balise-dev-key` | Required in `X-API-Key` on every route except `/health`. |
| `SESSION_SECRET` | `balise-dev-session-secret` | Signs the web UI's login cookie. **Must** be replaced in any deployment — a known secret lets anyone forge a session. |
| `SESSION_HTTPS_ONLY` | `false` | Set `true` behind TLS so the session cookie is `Secure`. |
| `BLOB_BACKEND` | `s3` | `s3` or `local`. Defaults to `s3` so a deployment cannot silently store frames in ephemeral container storage. |
| `BLOB_SPOOL_ROOT` | *(unset)* | Staging directory for in-flight uploads. Required for `local`. |
| `BLOB_LOCAL_ROOT` | *(unset)* | Published blob directory. Required for `local`, and must share a filesystem with the spool root. |
| `BLOB_S3_ENDPOINT_URL`, `BLOB_S3_BUCKET`, `BLOB_S3_REGION`, `BLOB_S3_ACCESS_KEY_ID`, `BLOB_S3_SECRET_ACCESS_KEY` | *(unset)* | Required together for `s3`; validated at startup, not at first write. |
| `MAX_BLOB_BYTES` | `33554432` (32 MiB) | Upload cap. Exceeding it returns `413` and the spool file is removed. |
| `GRAFANA_DB_PASSWORD` | `balise-grafana-ro` | Password for the read-only Postgres role the Grafana datasource uses. |

## Web UI

A read-only browser UI lives at `http://localhost:8000/ui/login` — log in with the API key to browse runs and view a trajectory chart per run. Session-cookie auth, separate from the API's `X-API-Key` header.

## Grafana

`docker compose up -d grafana` starts a Grafana instance at `http://localhost:3000` (default login `admin`/`admin`), pre-provisioned with a read-only datasource and a "Balise Overview" dashboard (runs over time, pose trajectory, sample rates, TTC timeline).

## Running the tests

```bash
docker compose up -d db
source .venv/bin/activate
pytest -v
```

The suite runs against the Compose database and truncates between tests, so it needs exclusive use of it — running two suites against the same database concurrently produces phantom failures. It covers the API, the ingest client's buffering and retry behaviour, both blob backends (S3 via `moto`), an Alembic up/down/up cycle on a throwaway database, and the internal consistency of the deployment and Grafana provisioning files.

## Soak testing

The suite above is deterministic and single-threaded. The properties that only
exist under concurrent load — the idempotency ledger under simultaneous retries
of one `batch_id`, the blob spool under simultaneous identical-byte uploads,
reads running against tables that are being written — are covered by a separate
harness, `scripts/soak.py`. It is a CLI tool, not a test: it is not collected by
`pytest` and never runs in CI.

It creates its own scratch database and blob roots, starts a real
`uvicorn app.main:app` against them, drives it over real HTTP from many
concurrent workers, and repeatedly checks eight system invariants — reading the
whole database for one pass inside a single read-only `REPEATABLE READ` snapshot,
so that ordinary in-flight commits cannot masquerade as corruption. It exits
non-zero on any invariant violation or any 5xx, and drops everything it created.

```bash
docker compose up -d db
.venv/bin/python scripts/soak.py --duration-seconds 300 --concurrency 24
```

Useful flags: `--runs`, `--sealed-runs`, `--retry-rate` (fraction of batches
deliberately re-sent with the same `batch_id`, concurrently), `--dup-blob-rate`
(fraction of blob PUTs re-uploaded as simultaneous identical bytes),
`--abort-rate` (fraction of PUTs disconnected mid-body), `--seed`, `--fail-fast`.

Two commands prove the harness can actually fail, which is the only thing that
makes a clean run mean anything:

```bash
.venv/bin/python scripts/soak.py --self-test              # planted violations, in memory
.venv/bin/python scripts/soak.py --duration-seconds 10 \
    --inject-fault corrupt-blob                            # negative control, real stack
```

`--self-test` feeds every checker a hand-built violation and a clean control, and
fails if any planted violation goes uncaught. `--inject-fault` damages the
scratch database or blob root after the load phase and requires the specific
named check to report it — `dup-records`, `truncate-batch`, `mutate-record`,
`orphan-ledger`, `orphan-records`, `dup-seq`, `nan-t`, `corrupt-blob`,
`shrink-blob`, `delete-blob-file`, `spool-leak`, `dangling-frame-ref`.

The invariants, why each one is checkable without racing the check, and the
independent review the design went through are in
[`docs/SOAK_PLAN.md`](./docs/SOAK_PLAN.md).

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

GET  /runs/{id}/poses?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/imu?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/frames?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/ttc?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /runs/{id}/fpga_metrics?t_start=&t_end=&bucket_seconds=&agg=&limit=
GET  /ttc?ttc_seconds_lt=&run_id=&after=     # cross-run filter

PUT  /blobs/{blob_ref}               # 204; 400 digest mismatch; 413 too large; 422 malformed ref
GET  /blobs/{blob_ref}               # 200; 404 until the upload commits; 422 malformed ref
HEAD /blobs/{blob_ref}               # 200; 404 until the upload commits; 422 malformed ref

GET  /health                         # no API key required
```

## Status and scope

Every phase of [`BALISE_OVERVIEW.md`](./BALISE_OVERVIEW.md) is implemented, including the content-addressed blob store described in [`docs/BLOB_STORAGE_PLAN.md`](./docs/BLOB_STORAGE_PLAN.md). Deliberately out of scope for v1:

- **Real DigitalOcean Spaces verification.** The S3 backend is exercised against `moto`; the one check that proves a `blob_ref` survives a real deploy needs a paid Spaces account and is documented as a manual step in [`DEPLOY.md`](./DEPLOY.md).
- **Blob retention is operational, not enforced.** Content-addressing constrains naming, not durability — anything with bucket credentials can still delete an object, which is why the never-overwrite guarantee is stated as an operational invariant rather than implied by the scheme.
- **No orphan sweep.** Bytes uploaded for a batch that never committed are left in place; deleting them safely would need a generous age threshold.
- **No image validation.** Balise stores bytes and a caller-supplied media type; it does not check that they decode.

## License

[MIT](./LICENSE) © Brian Nguyen

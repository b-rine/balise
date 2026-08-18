# Balise

Balise ingests every sensor/pose/estimator stream a robot platform produces — VIO pose, IMU, camera frame metadata, TTC estimates, FPGA stage latency/throughput — and makes it queryable through an API. Every capture session (a real Jetson run, or a later simulated run) is a first-class "run" record.

Full design rationale: [`BALISE_OVERVIEW.md`](./BALISE_OVERVIEW.md).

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
GET /runs/{id}/{stream}?t_start=&t_end=      (per-run range queries)
GET /{stream}?filter=&run_id=&after=          (cross-run queries)
GET /runs/{id}/summary                        (stats; drift gated on declared ground truth)
```

## Two decisions worth understanding

**Timestamp policy.** Every record's `t` field is a *monotonic offset in seconds since the run started* (the Jetson's own clock, `time.monotonic()`) — never a wall-clock timestamp. `runs.started_at` holds the one wall-clock timestamp for the whole run; any consumer that needs wall-clock time computes `started_at + t`. This sidesteps clock skew between the Jetson and the server entirely, since nothing ever compares the two clocks' wall-clock readings directly. A separate `received_at` column (set server-side, at insert time) exists purely as the TimescaleDB hypertable partitioning column — it has to increase monotonically across the *whole* table, which `t` can't do (`t` resets to ~0 at the start of every run). `t` and `received_at` are solving two different problems and are never interchangeable.

**Idempotent batched writes.** Every ingest batch carries a client-generated `batch_id` (UUID), assigned once and never regenerated on retry. A small `ingest_batches` ledger table (not a per-row constraint on the stream tables — TimescaleDB hypertable unique constraints must include the partitioning column, which `batch_id` doesn't) enforces the actual idempotency: `INSERT INTO ingest_batches (...) ON CONFLICT (run_id, stream, batch_id) DO NOTHING RETURNING batch_id`. A returned row means this is a new batch and its records get inserted; no returned row means the batch was already processed, so the API skips inserting anything and still returns success. This is what makes it safe for the ingest client to buffer a batch locally on a network drop and blindly resend it once connectivity returns — the server silently no-ops the duplicate instead of double-inserting.

## Running locally

```bash
docker compose up -d db
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
alembic upgrade head
cat >> .env <<'EOF'
BLOB_BACKEND=local
BLOB_SPOOL_ROOT=./var/blob-spool
BLOB_LOCAL_ROOT=./var/blobs
EOF
uvicorn app.main:app --reload
```

The blob settings are required, not optional. `BLOB_BACKEND` defaults to `s3` so that a real deployment cannot silently store frame bytes in ephemeral container storage, and the app validates the configured backend in its lifespan startup handler — so without them `uvicorn` exits immediately with `missing required S3 blob settings: ...`. Both roots must be on the same filesystem: local blobs are published with `os.replace`, which fails across mounts.

`GET http://localhost:8000/health` should return `{"status":"ok"}` with no API key. Every other route requires an `X-API-Key` header matching `API_KEY` in `.env` (see `.env.example`; defaults to `balise-dev-key` for local dev only).

`docker compose up -d` (no service name) additionally starts the containerised `app`, which uses the `s3` backend by default and will exit at boot unless the `BLOB_S3_*` variables are set — see [`DEPLOY.md`](./DEPLOY.md).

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

PUT  /blobs/{blob_ref}               # 204; 400 digest mismatch; 413 too large; 422 malformed ref
GET  /blobs/{blob_ref}               # 200; 404 if missing; 422 malformed ref
HEAD /blobs/{blob_ref}               # 200; 404 if missing; 422 malformed ref

GET  /health                         # no API key required
```

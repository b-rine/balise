# Balise — Telemetry & Logging Service

## What This Is

Balise ingests every sensor/pose/estimator stream your robot platform produces — VIO pose, IMU, camera frame metadata, TTC estimates, FPGA stage latency/throughput — and makes it queryable through an API, instead of every project hand-collecting CSVs for a one-off benchmark. Every capture session (a real Jetson run or a later simulated run from Mirage) is a first-class "run" record. It's the load-bearing piece of the autonomy-infra stack: Mirage, Étiquette, and Escadrille all either write into it or read from it.

No GPU needed. This is storage, API, and edge-reliability engineering — the same "data and orchestration layer" muscle Entrepôt/Forge were built to demonstrate, just applied to real sensor data instead of a synthetic domain.

## Status (as of 2026-08-15)

Phases 1–5 are done, plus both stretch goals (Grafana dashboard, web UI). Open items:
- **Component 7 (frame/blob storage) is not actually implemented.** `blob_ref` is accepted end-to-end (schema, API, `balise_client.record_frame()`) but nothing uploads bytes to DigitalOcean Spaces — callers just hand in a string. The upload responsibility described in Component 7 still needs a real implementation in the ingest client.
- **Phase 6 checkpoint 23** (confirm Mirage's `source_type=sim` runs work against the live endpoints with no changes) is unblocked now that Mirage Phase A exists, but hasn't been explicitly re-verified since.
- **Phase 6 checkpoint 24** (Étiquette resolving `blob_ref` from Spaces) is blocked on both the gap above and Étiquette not existing yet.
- **Real deployment** (`DEPLOY.md`) is written but has not been run against an actual droplet yet.

## Why This Matters

Perception-infra teams at AV/drone companies build exactly this: a flight-data-recorder-as-a-service that every other system depends on for both live debugging and after-the-fact analysis. The engineering content isn't the schema — it's handling the two failure modes that make telemetry systems hard in practice: **clock skew between the edge device and the server**, and **network drops in the field**. Both get designed for explicitly below, not discovered later.

## Core Components

### 1. Ingest API
Accepts timestamped, batched records for five streams: pose, IMU, frame metadata, TTC estimates, FPGA metrics. Batched, not per-sample — a Jetson pushing one HTTP request per IMU sample would drown the network and the API in overhead.

### 2. Timestamp Policy (decide this before writing any schema)
`t` on every record is a **monotonic offset in seconds since the run started** (the Jetson's own clock, e.g. `time.monotonic()`), not a wall-clock UTC timestamp. `runs.started_at` holds the one wall-clock timestamp for the whole run. Any consumer that needs wall-clock time computes `started_at + t`. This sidesteps clock-skew between the Jetson and the DigitalOcean server entirely — you never need NTP to be perfectly synced, because nothing compares the two clocks directly.

Caveat: `time.monotonic()` is only monotonic within a single process lifetime. If the ingest client crashes and restarts mid-run, its monotonic clock resets to near-zero and newly computed `t` values will collide with (or precede) ones already sent earlier in that same run. Either persist the process's monotonic-start offset across restarts (e.g., alongside the SQLite buffer in Component 5) and reapply it, or treat a client restart mid-run as grounds to end that run and start a new one rather than silently continuing it.

### 3. Idempotent Batched Writes
Every ingest batch carries a client-generated `batch_id` (UUID) and each record in the batch carries its `seq` (position within that batch, kept for record ordering/debugging). Idempotency itself is enforced by a small `ingest_batches` ledger table, not by a per-row constraint on the stream tables: within the same transaction as the row inserts, the API does `INSERT INTO ingest_batches (run_id, batch_id, stream) VALUES (...) ON CONFLICT (run_id, stream, batch_id) DO NOTHING RETURNING batch_id`. A returned row means this is a new batch, so its records get inserted; no returned row means the batch was already processed, so the API skips inserting any records and returns success. The conflict target is the composite `(run_id, stream, batch_id)`, not `batch_id` alone — a `batch_id` collision across different runs (or, once Phase 2 adds more streams, different streams) must not be mistaken for a duplicate of an unrelated batch. This is the single most important reliability property in the whole system — without it, the buffering/retry behavior in Component 5 would silently corrupt the data it's trying to protect.

A per-row `UNIQUE(run_id, batch_id, seq)` constraint directly on the stream tables was the original design here, but TimescaleDB requires a unique constraint on a hypertable to include its partitioning column (Component 4's `received_at`), which `batch_id`/`seq` don't — so that constraint can't be created once these tables are hypertables. The ledger table sidesteps this by living on a small, ordinary (non-hypertable) table where a plain composite unique constraint on `(run_id, stream, batch_id)` works with no such restriction.

### 4. Storage
Postgres + TimescaleDB extension. Pragmatic choice — you already know SQL, and it avoids standing up a dedicated TSDB unless you specifically want that resume line. `poses`, `imu_samples`, `frame_meta`, `ttc_estimates`, and `fpga_metrics` — all five stream tables — need to be converted to hypertables explicitly after creation (`SELECT create_hypertable(...)` per table) — installing the extension alone doesn't do this.

Hypertables must partition on a column that increases monotonically across the *whole table*, not per run — `t` fails this: it resets to ~0 at the start of every run, so partitioning on it would pile every run's rows into the same early chunks forever instead of always writing to the newest chunk, which is the property that makes hypertables worth using. Each stream table gets a `received_at timestamptz not null default now()` column, set at insert time, and that's the hypertable partitioning column. `t` stays a plain indexed column (composite index on `(run_id, t)`) for the per-run `t_start`/`t_end` range queries in Component 6 — chunking and query filtering are solving two different problems here and shouldn't share a column.

### 5. Ingest Client (runs on the Jetson)
A Python library that batches records on a timer/size threshold and POSTs them. Critically, it **buffers to local disk (SQLite is fine) when the network is down**, and flushes the backlog once connectivity returns, rather than dropping data. A Jetson doing perception testing outside your apartment's wifi range will drop connectivity — design for that from the start rather than treating it as an edge case. The local buffer must persist each record's already-assigned `batch_id` and `seq` and resend them unchanged on flush — it must never regenerate them. If a retry after a client crash/restart reassigns a fresh `batch_id` to already-buffered data, the Component 3 idempotency check never fires (it's keyed on the original `batch_id`), and the "no-op retry" guarantee silently becomes a duplicate-row bug instead.

### 6. Query API
Range queries per run (`t_start`/`t_end`), plus cross-run filtered queries — the thing that actually answers "show me every frame across all runs where TTC dropped below 2 seconds," which a per-run-only API can't do. Cross-run and run-listing endpoints paginate via `after`, an opaque cursor on the table's primary key (`id`) — not on `t`, since `t` is only meaningful within a single run and isn't comparable across runs with different `started_at` values.

### 7. Frame Storage
`frame_meta` carries a `blob_ref` pointing at object storage (DigitalOcean Spaces), not just a local Jetson file path — Étiquette runs on a different machine and needs to fetch the actual bytes. The ingest client is responsible for uploading frame bytes to Spaces *before or alongside* sending the metadata row; write this dependency down now so it isn't discovered later when Étiquette comes up empty trying to read a path that only ever existed on the Jetson's own disk. `frame_path` in the schema below is the original on-Jetson path, kept for local debugging only — no off-device consumer should ever read it. `blob_ref` is the only frame location any other service may rely on.

### 8. Run Summary
Descriptive stats (duration, per-stream sample counts, mean Hz, estimated path length from poses) can always be computed. **Drift specifically cannot be computed without ground truth** — for monocular VIO with no stereo/LiDAR reference, the only ground truth available is a deliberately-designed test (e.g. a loop-closure run where you walk out and back to the same physical start point). `runs` carries an optional `ground_truth_end_pose_json` field; drift is computed only when a run declares one, and the summary should say "not computed (no ground truth declared)" rather than silently reporting a meaningless zero or omitting the field with no explanation.

## Data Model

```sql
runs(
  id, started_at, ended_at, platform, source_type[real|sim],
  config_json, git_commit, ground_truth_end_pose_json  -- nullable
)

poses(id, run_id, t, received_at, x, y, z, qw, qx, qy, qz, cov_json, batch_id, seq)
imu_samples(id, run_id, t, received_at, ax, ay, az, gx, gy, gz, batch_id, seq)
frame_meta(id, run_id, t, received_at, frame_path, blob_ref, width, height, exposure_ms, batch_id, seq)
ttc_estimates(id, run_id, t, received_at, object_id, ttc_seconds, bbox_json, batch_id, seq)
fpga_metrics(id, run_id, t, received_at, stage, latency_us, throughput_mbps, batch_id, seq)

-- On every one of the five stream tables:
INDEX (run_id, t)                -- serves per-run t_start/t_end range queries
-- received_at (timestamptz, default now()) is the hypertable partitioning column — see Component 4
-- batch_id/seq are kept per row for traceability but are NOT a uniqueness constraint — see ingest_batches below

ingest_batches(run_id, batch_id, stream, received_at)
-- ordinary (non-hypertable) table; UNIQUE (run_id, stream, batch_id) is the actual idempotency gate — see Component 3
```

`t` is the monotonic per-run offset described above, never wall-clock — see Component 2. `received_at` is a separate wall-clock column set at insert time, used only for hypertable chunking (Component 4) — don't confuse it with `t` or with `runs.started_at`. `frame_meta.id` is what Étiquette's future `labels.frame_id` will reference, so it needs to exist as a real primary key from the start, not be added later once something else depends on it.

## API Surface

```
POST /runs                          # {platform, source_type, config_json, git_commit} → run_id
PATCH /runs/{id}                    # mark ended_at, optionally set ground_truth_end_pose_json

POST /runs/{id}/poses               # {batch_id, records: [{seq, t, x, y, z, qw, qx, qy, qz, cov_json}, ...]}
POST /runs/{id}/imu                 # same batch shape, IMU fields
POST /runs/{id}/frames              # same batch shape, frame fields (blob_ref must already exist in Spaces)
POST /runs/{id}/ttc                 # same batch shape, TTC fields
POST /runs/{id}/fpga_metrics        # same batch shape, FPGA fields

GET  /runs/{id}/poses?t_start=&t_end=
GET  /runs/{id}/imu?t_start=&t_end=
GET  /runs/{id}/frames?t_start=&t_end=
GET  /runs/{id}/ttc?t_start=&t_end=
GET  /runs/{id}/fpga_metrics?t_start=&t_end=
GET  /ttc?ttc_seconds_lt=&run_id=&after=     # cross-run filter
GET  /runs?platform=&source_type=&after=
GET  /runs/{id}/summary                       # stats always; drift only if ground truth declared
GET  /health
```

## Data Flow

```
Jetson ingest client
     │  buffers to local SQLite if network is down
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

## Stack

- **API**: FastAPI (or Go if you specifically want that resume line — Go is common in AV infra)
- **Storage**: Postgres + TimescaleDB, DigitalOcean droplet (reuse the credits/setup from Veille if it's still standing)
- **Blob storage**: DigitalOcean Spaces (S3-compatible), for frame bytes
- **Ingest client**: Python, with local SQLite buffering
- **Auth**: single API key required on every route except `GET /health`, which stays open so external uptime monitors can hit it — this is your own data, not a shared service, don't over-invest here

## Non-Goals for v1

Naming these explicitly so scope doesn't quietly creep:
- Data retention/downsampling policies — unbounded retention is fine at this scale
- Multi-tenant auth — single API key is sufficient
- Delivery guarantees beyond the batch-level idempotency above — sufficient for the actual failure modes here (network drop, retry), not building for arbitrary distributed-systems failure classes
- Live push/streaming queries — WebSocket live-tail is a stretch goal (below), not core scope

## How This Connects to Mirage, Étiquette, Escadrille

- **Mirage**: a sim episode is just a run with `source_type=sim`, written through the exact same ingest endpoints — no schema or endpoint changes needed if this is built generically
- **Étiquette**: reads `frame_meta.blob_ref` to fetch frame bytes for labeling — depends entirely on Component 7 being built correctly
- **Escadrille**: agents (real or simulated) can each be tied to their own runs for telemetry, using the same `source_type` convention

## Suggested Build Order / Roadmap

**Phase 1 — Schema, hypertables, first ingest endpoint**
1. Set up local Postgres, enable the TimescaleDB extension
2. Create the schema above, including the `received_at` column and the `(run_id, t)` index on all five stream tables, plus the `ingest_batches` ledger table with its `UNIQUE (batch_id)` constraint
3. Convert `poses`, `imu_samples`, `frame_meta`, `ttc_estimates`, `fpga_metrics` — all five stream tables — into hypertables explicitly, partitioned on `received_at` (not `t` — see Component 4)
4. Build `POST /runs` and `PATCH /runs/{id}`
5. Build `POST /runs/{id}/poses` as the first stream endpoint — get the batch/idempotency pattern right once here before repeating it four more times
6. Test: submit the same pose batch twice (same `batch_id`) and confirm the second submission inserts zero additional rows

**Phase 2 — Remaining streams + query API**
7. Repeat the Phase 1 batch-insert pattern for `imu`, `frames`, `ttc`, `fpga_metrics`
8. For `frames` specifically: the ingest client uploads bytes to DigitalOcean Spaces first, gets back a key, and only then POSTs the metadata row with that key as `blob_ref` — sequence this correctly so a `frame_meta` row is never created pointing at a blob that doesn't exist yet
9. Build the five per-run `GET .../{t_start,t_end}` range endpoints
10. Build the cross-run filter endpoint (`GET /ttc?ttc_seconds_lt=&run_id=&after=`)
11. Test: ingest a small synthetic run across all five streams, confirm every GET endpoint returns exactly what was inserted, correctly bounded by the range filters

**Phase 3 — Run listing and summary**
12. Build `GET /runs?platform=&source_type=&after=`
13. Build `GET /runs/{id}/summary`: duration, per-stream sample counts, and mean Hz always computed; path length from poses always computed; drift computed only if `ground_truth_end_pose_json` is set on the run, otherwise the field explicitly reports "not computed — no ground truth declared" rather than a bare null or a misleading zero
14. Test: run a real short capture, compute its summary, and sanity-check mean Hz against the actual sensor rate you configured

**Phase 4 — Ingest client and edge reliability**
15. Build the Python ingest client: batches records on a timer/size threshold, generates `batch_id`s, POSTs to the API
16. Add local SQLite buffering: on a failed POST, records queue to disk instead of being dropped; a background flush loop retries the backlog once the API becomes reachable again
17. Wire the client into your VIO pipeline — pose and IMU records pushed per estimate
18. Test: start a capture, kill network connectivity partway through, confirm records queue locally instead of erroring out, restore connectivity, confirm the backlog flushes and the run's data is complete with no gaps and no duplicates (this exercises the buffering from step 16 together with the idempotency from step 6 — both need to work for this test to pass)

**Phase 5 — Deploy and polish**
19. Add API key auth and a `GET /health` endpoint
20. Deploy to the DigitalOcean droplet, point the Jetson client at the deployed URL instead of localhost
21. Re-run the step 18 network-interruption test against the real deployed instance — deployment-specific failure modes (DNS, TLS handshake, firewall) are different from a local network drop and deserve their own pass
22. README with the data flow diagram above and a short explanation of the timestamp policy and idempotency design — these are the two decisions worth being able to explain in an interview

**Phase 6 — Integration checkpoints (once the later projects exist)**
23. Confirm Mirage's worker can open a run with `source_type=sim` and push into the same endpoints with no changes needed
24. Confirm Étiquette's labeling worker can resolve a `frame_meta.blob_ref` and successfully fetch real bytes from Spaces

## Stretch

- WebSocket live-tail endpoint for watching a run's telemetry arrive in real time
- Grafana dashboard on top of the Timescale tables — cheap to add, high visual payoff for a portfolio writeup

## Context

First of the four autonomy-infra projects (Balise → Mirage → Étiquette → Escadrille), and the one to build first since the other three depend on it. Runs in parallel with the start of monocular VIO work on the Jetson, not after it — the VIO pipeline should be pushing real pose/IMU data through this from day one rather than logging to local files first and migrating later. No GPU required.

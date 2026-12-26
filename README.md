# Balise

Balise stores and serves robot telemetry using Python, FastAPI and TimescaleDB.

![Grafana trajectory and sample counts](docs/images/run-dashboard.png)

Synthetic figure-eight run over 60 s with 1,801 poses and 12,001 IMU samples.

With one CSV per experiment, it is hard to compare estimator drift across firmware revisions
or find the frames where time-to-collision (TTC) was low. Balise groups each capture into a run and
stores its poses, IMU samples, frame metadata, TTC estimates and FPGA metrics on one time base.
You can query a time range, downsample it, search TTC across runs or summarise a run.

```mermaid
flowchart LR
    subgraph device["Capture device"]
        client["IngestClient"] --> queue[("SQLite queue")]
    end
    client -->|"frame bytes<br/>PUT /blobs/{ref}"| api["<b>Balise API</b><br/>FastAPI"]
    queue -->|"record batches<br/>same ID on retry"| api
    api <--> blobs[("Blob store<br/>local or S3")]
    api <--> db[("TimescaleDB<br/>runs, streams,<br/>batch ledger")]
    api --> readers["API clients,<br/>browser UI"]
    db --> grafana["Grafana"]
```

## Related projects

| Repo | What it is |
|---|---|
| **balise** | Telemetry ingest and query API in Python, on TimescaleDB. Start here. |
| [mirage](https://github.com/b-rine/mirage) | Generates synthetic runs with faults, and holds the [ingest contract](https://github.com/b-rine/mirage/blob/main/docs/INGEST_CONTRACT.md). |
| [phare](https://github.com/b-rine/phare) | A second implementation of the contract in Go, on plain PostgreSQL. |

## Design

- [Time](docs/DESIGN.md#time-and-ordering) is measured in seconds from the start of capture.
- A [batch ledger](docs/DESIGN.md#batch-retries) lets you retry a write after a lost response.
- [Frame bytes](docs/DESIGN.md#frame-bytes) live in local files or S3 under their SHA-256 digest.
- [Downsampling](docs/DESIGN.md#downsampling) selects real samples or aggregates measurements by time bucket.

## Quick start

Start in a fresh Balise checkout with Docker Compose, uv, Python 3.12, Git and curl.
Ports 3000, 5432 and 8000 must be free. If 3000 is taken, add `GRAFANA_PORT=3300` to `.env` after the first command and open Grafana on that port.

```bash
cp .env.example .env
docker compose up -d --build
curl -fsS --retry 60 --retry-all-errors --retry-delay 1 --retry-max-time 60 --max-time 2 http://127.0.0.1:8000/health
```

Once health returns `{"status":"ok"}`, run the bundled loop scenario. Skip the clone if you already have Mirage alongside Balise. The run takes about a minute and prints nothing until it finishes.

```bash
git clone https://github.com/b-rine/mirage.git ../mirage
cd ../mirage
uv sync --locked --extra dev
uv run --no-sync mirage run scenarios/network-flaky-loop.yaml \
  --target http://127.0.0.1:8000 --api-key balise-dev-key
cd -
```

Open [the run browser](http://127.0.0.1:8000/ui/login) with `balise-dev-key`.
Sign in to [Grafana](http://127.0.0.1:3000) with `admin` / `admin`, skip the password prompt and open **Dashboards > Balise Overview**.
Its time-to-collision (TTC) panel stays empty because Mirage sends no TTC data.

`docker compose down` stops everything and keeps the telemetry and blobs.

## Capture client

In Balise, run `uv sync --locked --extra dev`. Supply the capture loop and sensor readings.

```python
import time
import httpx
from balise_client.client import IngestClient
http = httpx.Client(base_url="http://127.0.0.1:8000", headers={"X-API-Key": "balise-dev-key"})
run = http.post("/runs", json={"platform": "jetson-orin-nano", "source_type": "real"})
run.raise_for_status()
run_id = run.json()["id"]
client = IngestClient(run_id, http_client=http)
client.start()
t0 = time.monotonic()
try:
    while capturing():
        t = time.monotonic() - t0
        client.record_pose(t=t, x=x, y=y, z=z, qw=qw, qx=qx, qy=qy, qz=qz)
        client.record_imu(t=t, ax=ax, ay=ay, az=az, gx=gx, gy=gy, gz=gz)
        ref = client.upload_blob(jpeg_bytes, content_type="image/jpeg")
        client.record_frame(t=t, blob_ref=ref, width=1280, height=720)
        client.record_ttc(t=t, object_id="lead-vehicle", ttc_seconds=1.8)
        client.record_fpga_metric(t=t, stage="rectify", latency_us=820.0, throughput_mbps=310.0)
finally:
    client.stop()
http.patch(f"/runs/{run_id}", json={"mark_ended": True}).raise_for_status()
```

Once `stop()` begins, the client rejects new records, even if shutdown times out.
If it reports unstored records, check local storage and call `stop()` again on the same client.
For batches already saved, reopen the same SQLite file to [retry delivery](docs/DESIGN.md#client-delivery).

## Reading data

Replace 1 with the run ID. See the [API](docs/API.md) for writes, filters and downsampling.

```bash
api=http://127.0.0.1:8000
auth='X-API-Key: balise-dev-key'
curl -H "$auth" "$api/runs/1/poses?t_start=0&t_end=30"
curl -H "$auth" "$api/ttc?ttc_seconds_lt=2.0"
curl -H "$auth" "$api/runs/1/summary"
```

## Status and limits

Tested locally with synthetic runs. Not yet deployed to a server or used for a real Jetson capture.

Three live Mirage tests (duplicate resend, retry after a simulated client-side drop, late delivery) pass unchanged against Balise and Phare. They send poses and IMU and read back poses only.
On 2026-12-24, Mirage `0331657` ran against Balise `a860eed` (TimescaleDB on PostgreSQL 16) and Phare `97ee6a7` (PostgreSQL 19).

Blob uploads need a live connection. The [Spaces smoke test](DEPLOY.md#blob-durability-smoke-test) remains unverified.

## Configuration

Replace the secrets in [the local example](.env.example) before [deployment](DEPLOY.md).

| Setting | Purpose |
|---|---|
| `API_KEY` | API requests and browser login |
| `SESSION_SECRET`, `SESSION_HTTPS_ONLY` | Cookie signing and the Secure flag |
| `BLOB_BACKEND` | Defaults to `s3`. Use `local` for files. |
| `MAX_BLOB_BYTES` | Upload limit, default 33554432 bytes |
| `APP_BIND` | Compose API address, default `127.0.0.1` |
| `GRAFANA_PORT` | Compose Grafana port on `127.0.0.1`, default `3000` |

Change `API_KEY` and `SESSION_SECRET` before you set `APP_BIND`. Anyone who knows the example session secret can forge a browser login.
The [example file](.env.example) and [Compose file](docker-compose.yml) list the remaining settings.

## Running outside Docker

Create `.env` as in the quick start and run `uv sync --locked --extra dev`.
The API then reads its settings from `.env` and stores blobs under `.data/`. It cannot see blobs uploaded to the Docker app.
If you changed `GRAFANA_DB_PASSWORD`, export it before the migration, which does not read `.env`.

```bash
docker compose stop app
docker compose up -d --wait db
uv run --no-sync alembic upgrade head
uv run --no-sync uvicorn app.main:app --reload
```

## Testing

[Start a disposable database and export DATABASE_URL](docs/SOAK.md#test-database).
Run `uv run --no-sync alembic upgrade head` there. Migration `0003` creates a cluster-wide role.

The tests erase all data in the database named by `DATABASE_URL`.

```bash
uv run --no-sync pytest -q
```

[MIT license](LICENSE)

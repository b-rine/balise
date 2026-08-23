# Gap Audit — 2026-08-23

Audit of `BALISE_OVERVIEW.md`, `autonomy-infra-projects.md` §1, `docs/BLOB_STORAGE_PLAN.md`,
`docs/DOWNSAMPLING_PLAN.md`, `README.md`, `DEPLOY.md`, and the code (`app/`,
`balise_client/`, `migrations/`, the web UI, Grafana provisioning) for work promised in
writing but not delivered, and for caller-supplied input that reaches the database as a
500 instead of a structured 4xx.

Every finding below was reproduced against the live Compose database
(`postgresql+asyncpg://balise:balise@localhost:5432/balise`, `alembic upgrade head`) or,
for G4, against a live provisioned Grafana container, before being written down.

---

## G1 — Out-of-range integers reach `int4`/`int8` columns and return 500

**Promised.** `BALISE_OVERVIEW.md` API Surface enumerates `run_id` path params on eleven
routes plus the `after` cursors, and Component 6 says "Cross-run and run-listing endpoints
paginate via `after`, an opaque cursor on the table's primary key (`id`)" — an opaque
value the caller is invited to echo back. `README.md`'s API-surface block repeats all of
them. Nothing documents any of these params as unbounded-width, and no route documents a
500.

**Delivered.** Every one of them is typed `int` with no bound
(`app/routers/runs.py:23,56,66`, `app/routers/poses.py:15,35`, `app/routers/imu.py:14,31`,
`app/routers/ttc.py:16,32,69-71`, `app/routers/frames.py:16,46`,
`app/routers/fpga_metrics.py:14,31`, `app/routers/ui.py:61`), and the ingest schemas type
`seq`, `width`, and `height` as bare `int` (`app/schemas.py:56,74,90,103,116,120,121`),
while `runs.id`, `run_id`, `seq`, `width`, `height` are all PostgreSQL `integer` and the
stream `id` cursors are `bigint`. A value outside the column width raises
`asyncpg.exceptions.DataError: value out of int32 range`, which nothing catches.

**Reproduced** (all return 500 Internal Server Error):

| request | result |
| --- | --- |
| `GET /runs/2147483648/poses` (same for `imu`, `frames`, `ttc`, `fpga_metrics`, `summary`) | 500 |
| `PATCH /runs/2147483648` | 500 |
| `POST /runs/2147483648/poses` | 500 |
| `GET /runs?after=2147483648` | 500 |
| `GET /ttc?ttc_seconds_lt=2&run_id=2147483648` | 500 |
| `GET /ttc?ttc_seconds_lt=2&after=9223372036854775808` | 500 |
| `POST /runs/{id}/poses` with `seq=2147483648` | 500 |
| `POST /runs/{id}/frames` with `width=2147483648` | 500 |
| `GET /ui/runs/2147483648` (logged in) | 500 |

**Severity: high.** It is the whole run-scoped surface, and the ingest paths fail *after*
the idempotency ledger row has been claimed in the same transaction (the rollback saves
it, but the caller sees a 500 for a request that is permanently malformed and should never
be retried).

**Fix.** Bound each caller-supplied integer to the width of the column it reaches:
`Annotated[int, Field(ge=-2**31, le=2**31-1)]` for `run_id`, `after` on `GET /runs`,
`run_id` on `GET /ttc`, and `seq`/`width`/`height`; the `int64` bound for `after` on
`GET /ttc`, whose cursor is the `bigint` stream `id`. FastAPI turns both into a structured
422 naming the parameter.

---

## G2 — Non-finite floats are rejected for `t` only; every other float field poisons the run

**Promised.** `README.md:59`: "`t` must be finite … They are refused at ingest rather than
on read because a stored non-finite `t` serialises to a bare `NaN` token, which is not
valid JSON: the record would be accepted and then break every query that returned it."
`docs/DOWNSAMPLING_PLAN.md` D4a states the same mechanism. The reasoning is a property of
the *serialiser*, not of the column named `t`.

**Delivered.** `app/schemas.py:52` defines `OffsetSeconds` with `allow_inf_nan=False` and
applies it to `t` alone (commit `7be31ad`). `x, y, z, qw, qx, qy, qz`, `ax…gz`,
`ttc_seconds`, `latency_us`, `throughput_mbps`, and `exposure_ms` are bare `float`.

**Reproduced.** `POST /runs/{id}/poses` with `"x": NaN` returns **202 accepted**. Every
subsequent `GET /runs/{id}/poses` then raises
`ValueError: Out of range float values are not JSON compliant: nan` → **500**, forever, for
that run's whole stream. Same with `"ax": Infinity` on `/imu`. The only remedy is deleting
rows out of the database by hand.

**Severity: high.** Accepted-then-unreadable is strictly the failure mode the `t` fix
exists to prevent, left in place for eleven other fields.

**Fix.** Apply the same finite-float annotation to every float field on every ingest
record schema.

---

## G3 — Non-finite numbers inside the JSON columns return 500 at write

**Promised.** Same contract as G2; `BALISE_OVERVIEW.md`'s Data Model carries `cov_json`,
`bbox_json`, `config_json`, and `ground_truth_end_pose_json` as caller-supplied JSON.

**Delivered.** `app/schemas.py` types them as bare `dict`, so a `NaN`/`Infinity` token
inside the object passes validation and is handed to `json.dumps` (which emits the
non-standard bare token) and then to PostgreSQL `jsonb`, which rejects it.

**Reproduced.** `POST /runs/{id}/poses` with `"cov_json": {"a": NaN}` → **500**.
`POST /runs` with `"config_json": {"a": Infinity}` → **500**.

**Severity: medium.** No stored corruption (the write fails), but it is a 500 on
caller-supplied input that should be a 422, and it is unreachable by any retry.

**Fix.** Reject non-finite floats anywhere inside the JSON payload fields with an
`AfterValidator` that walks the parsed object, returning 422.

---

## G4 — The provisioned Grafana dashboard binds to a datasource that does not exist

**Promised.** `README.md:208`: "`docker compose up -d grafana` starts a Grafana instance …
**pre-provisioned** with a read-only datasource and a 'Balise Overview' dashboard (runs
over time, pose trajectory, sample rates, TTC timeline)."
`docs/superpowers/plans/2026-08-15-balise-grafana-dashboard.md:17`: "a fresh
`git clone && docker compose up` must produce a fully working dashboard with no manual
steps beyond that."

**Delivered.** All five panels and the `run_id` template variable in
`grafana/dashboards/balise-overview.json` reference
`"datasource": {"type": "postgres", "uid": "${DS_BALISE}"}`, while
`grafana/provisioning/datasources/timescale.yml` declares **no `uid`** at all, and the
dashboard JSON has no `__inputs` block and no `DS_BALISE` template variable. The plan
asserts (line 398) that "`${DS_BALISE}` is Grafana's own dashboard-provisioning
input-variable syntax … Grafana resolves `${DS_BALISE}` to the actual provisioned
datasource's `uid` at load time". That is false: `${DS_*}` is resolved only by the
dashboard *import* API against an `__inputs` block, never by file provisioning. The plan's
own verification step queried the datasource by its real uid, so the dashboard binding was
never actually exercised.

**Reproduced** against `docker compose up -d grafana` on this machine:

```
$ curl -su admin:admin localhost:3000/api/datasources        # provisioned uid is autogenerated
Balise (TimescaleDB)  P719855BC954FBADD

$ curl -su admin:admin localhost:3000/api/dashboards/uid/balise-overview   # stored verbatim
Runs Started Per Day -> {'type': 'postgres', 'uid': '${DS_BALISE}'}   (and the other four, and run_id)

$ curl -su admin:admin -X POST localhost:3000/api/ds/query -d '{"queries":[{"refId":"A",
    "datasource":{"type":"postgres","uid":"${DS_BALISE}"},"rawSql":"SELECT count(*) FROM runs",
    "format":"table"}]}'
{"message":"Data source not found"}

# the same query against the real uid returns 200 with the row count
```

**Severity: high.** The stretch goal the README advertises as working renders five broken
panels on a fresh clone.

**Fix.** Pin an explicit `uid: balise-timescale` in `timescale.yml` (provisioning supports
it and it is the documented way to make dashboard references stable), reference that uid
from every panel and from the template variable, and add a test asserting that every
`datasource.uid` in the dashboard JSON is a uid declared in the provisioning directory —
so the two files cannot drift apart again.

---

## Considered and not proposed

- **`/docs`, `/redoc`, `/openapi.json` are reachable without an API key**, against
  `BALISE_OVERVIEW.md`'s "single API key required on every route except `GET /health`".
  Not proposed: the same section frames auth as protecting "your own data, not a shared
  service", these routes expose no data, and the schema is already public in a public
  repo. Reporting it would be over-reading a sentence about data routes.
- **`GET /ttc` and `GET /runs` have no `limit`.** `docs/DOWNSAMPLING_PLAN.md` explicitly
  scopes downsampling of the cross-run filter and server-enforced row caps out.
- **Known deferred items** (real Spaces verification and deployment, blob retention as an
  operational invariant, orphan sweep, image-format validation, WebSocket live-tail,
  gap-filling, continuous aggregates, Alembic `downgrade()` coverage) were checked and are
  deliberate, documented boundaries, not gaps.

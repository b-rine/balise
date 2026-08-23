# Gap Audit — 2026-08-23

Reviewed independently by Codex after the first draft; the outcome of that review
is recorded per finding below, and the corrections it forced are in the changelog
at the end. Every finding that survived is fixed on this branch.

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

**Fixed** in `dfe3211`. Two contracts, not one — the first draft proposed 422 for
everything and Codex was right that a run id is different in kind from a query
parameter:

- **`run_id` in the path → 404.** `runs.id` is `integer`, so a wider id names no run;
  404 makes it indistinguishable from every other absent run instead of inventing a
  second way for the same request to fail (`app/params.py`'s `RunId` dependency).
- **`after`, `run_id` on `GET /ttc`, `seq`, `width`, `height` → 422.** These are values
  outside the domain of the column they filter or fill, which is what 422 already means
  here for `limit` and `bucket_seconds` (`Int32`/`Int64` in `app/params.py`).

Severity revised from high to **medium**, per Codex: the routes are unusable only for
inputs no client generates by accident.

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
exists to prevent, left in place for the other **17** stream floats (the first draft said
eleven; Codex counted correctly) plus the three `GroundTruthEndPose` coordinates on
`PATCH /runs/{id}`, which 500 the same way and which the first draft missed.

**Fixed** in `d34b9b8`: `FiniteFloat` in `app/schemas.py` on all 25 caller-supplied
floats.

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

**Fixed** in `fb908dd`: `JsonObject` in `app/schemas.py` walks the parsed object and
returns 422.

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

**Fixed** in `9a0eff3`: `uid: balise-timescale` pinned in `timescale.yml` and referenced
from every panel and from the template variable, with a test asserting that every
`datasource.uid` in the dashboard JSON is declared in the provisioning directory.

Codex asked what a pinned uid does to an instance that already stored the datasource
without one, and the answer turned out to be worse than a stale reference: Grafana
**exits at boot** with `Datasource provisioning error: data source not found`. Reproduced
by restarting the container that had been running the old config. The datasource is
therefore listed under `deleteDatasources` as well, so an existing instance drops it and
takes the new uid; the test asserts that pairing, because a pinned uid without it is a
boot failure rather than a wrong dashboard.

Verified after that fix, on the same instance that had the old config persisted: the
datasource comes back as `balise-timescale`, the stored dashboard references only that
uid, and all five panels' SQL runs `status=200` against the live database.

---

## G5 — A NUL character in caller-supplied text returns 500

Raised by Codex's review (its M1), reproduced afterwards.

**Promised.** The same contract as G1–G3: `BALISE_OVERVIEW.md`'s Data Model carries
`platform`, `git_commit`, `object_id`, `stage`, and `frame_path` as caller-supplied text.

**Delivered.** They are bare `str`. JSON legally encodes a NUL as `\u0000`, PostgreSQL
`text` and `jsonb` cannot store one, and nothing rejects it in between.

**Reproduced** (all 500): `platform`, `git_commit`, `object_id`, `stage`, `frame_path`,
and a NUL in any string or key inside `config_json`/`cov_json`/`bbox_json`.

**Severity: medium.** Same class as G1 and G3 — a 500 on input that can never succeed.

**Fixed** in `e1833a2`: `Text` in `app/schemas.py`, and the `JsonObject` walker extended
to strings and keys.

Not fixed, deliberately: the `Content-Type` header on `PUT /blobs/{ref}` reaches
`blobs.content_type` and 500s the same way when called through an in-process ASGI
transport — but h11 rejects a NUL in a header value as a protocol error
(`illegal header line`, verified directly), so no HTTP client can reach it on a running
server. Guarding it would be guarding an unreachable path.

---

## Considered and not proposed

- **`/docs`, `/redoc`, `/openapi.json` are reachable without an API key**, against
  `BALISE_OVERVIEW.md`'s "single API key required on every route except `GET /health`".
  Codex disagreed with dropping this and it is right that the sentence, read literally,
  is false. But the sentence is already loose — `/ui/login` is a third open route the
  README documents separately — and these routes expose route shapes, not data, from a
  schema that is public in a public repo. Closing them would remove a real development
  affordance no document asks for, so the **documentation** was corrected to name the
  open routes instead of the code being changed.
- **Oversized integers inside the JSON columns** (Codex's M3, that a JSON integer too
  large for `numeric` 500s). Not reproducible: `config_json` accepts a 4000-digit integer
  fine, and anything larger is refused by Python's 4300-digit integer-parsing limit as a
  structured `400 There was an error parsing the body` before any driver sees it. A huge
  *exponent* (`1e400`) does 500, but as a float `inf` — already covered by G3.
- **`GET /ttc` and `GET /runs` have no `limit`.** `docs/DOWNSAMPLING_PLAN.md` explicitly
  scopes downsampling of the cross-run filter and server-enforced row caps out.
- **Known deferred items** (real Spaces verification and deployment, blob retention as an
  operational invariant, orphan sweep, image-format validation, WebSocket live-tail,
  gap-filling, continuous aggregates, Alembic `downgrade()` coverage) were checked and are
  deliberate, documented boundaries, not gaps.

---

## Review changelog

Codex reviewed the first draft of this document (read-only, foreground) against the repo
and the running services. What it changed:

- **G1's contract was wrong.** 422 for an out-of-range `run_id` invents a second failure
  mode for "no such run"; it is now 404, and 422 is kept for the parameters that are
  genuinely out of domain.
- **G2 undercounted** the affected fields (eleven → 17) and missed the three
  `GroundTruthEndPose` floats entirely. Both corrected and covered by tests.
- **G5 (NUL characters) was missed altogether** — found by Codex, reproduced here, and
  fixed. Its blob `Content-Type` variant was verified unreachable through h11 and left
  alone.
- **G3 was claimed incomplete** for oversized JSON integers; that part did not reproduce
  and is recorded above as not-a-defect, with the evidence.
- **G4's fix was incomplete in a way that would have broken every existing deployment.**
  The uid pin alone makes Grafana exit at boot; `deleteDatasources` is what makes it
  survive an upgrade.
- **The `/docs` dismissal was challenged** and resolved by correcting the documentation
  rather than the code.

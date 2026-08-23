# Balise Grafana Dashboard Implementation Plan

> **For agentic workers:** This plan is executed by handing it to Codex (via the Codex CLI's `task` command, write-capable) rather than a Claude subagent — the surrounding session reviews Codex's output and commits task-by-task itself. Steps use checkbox (`- [ ]`) syntax for tracking regardless of executor. This plan has no Python test suite to drive TDD with — verification steps are real `docker compose`/`psql`/`curl` commands with stated expected output instead of `pytest` runs; treat them with the same rigor (run them, don't assume).

**Goal:** Stand up a local Grafana instance, provisioned entirely as code (datasource + dashboard checked into the repo, zero manual clicking after `docker compose up`), reading directly from Balise's own Postgres/TimescaleDB through a new read-only role — giving the project the "cheap to add, high visual payoff" dashboard `BALISE_OVERVIEW.md`'s own Stretch section calls for.

**Architecture:** Purely additive infrastructure. One new Alembic migration creates a `balise_ro` Postgres role with `SELECT`-only privileges (never write access — Grafana must never be able to mutate data). One new `grafana` service in `docker-compose.yml`, configured entirely through Grafana's file-based provisioning (`grafana/provisioning/`), pointed at that role. No changes to `app/`, no new Python dependencies, no API changes — Grafana talks straight to Postgres, bypassing Balise's own REST API entirely (this is a deliberate choice: the API's job is idempotent ingest and query-with-validation, not analytics; Grafana's SQL panels are read-only and don't need the API's guarantees).

**Tech Stack:** `grafana/grafana` (official Docker image), Grafana's built-in Postgres data source (has native TimescaleDB awareness via `jsonData.timescaledb: true`), file-based provisioning (YAML + dashboard JSON), one new Alembic migration (same tooling every other schema change in this repo already uses).

**Spec:** `BALISE_OVERVIEW.md`'s Stretch section ("Grafana dashboard on top of the Timescale tables — cheap to add, high visual payoff for a portfolio writeup") and this session's scoping conversation.

## Global Constraints

- Grafana connects as a dedicated `balise_ro` role with `SELECT`-only privileges — never the app's own `balise` superuser-adjacent credentials. This is non-negotiable: a dashboarding tool must not be able to write.
- No changes to any file under `app/` and no new entries in `pyproject.toml` — this plan is infrastructure-only.
- All Grafana configuration (datasource, dashboard, folder structure) is provisioned from files checked into the repo under `grafana/`. Nothing is configured by hand through Grafana's UI — a fresh `git clone && docker compose up` must produce a fully working dashboard with no manual steps beyond that.
- Secrets (the `balise_ro` role's password) follow the exact existing convention in this repo: an env var with a committed local-dev fallback default (`API_KEY: ${API_KEY:-balise-dev-key}` in `docker-compose.yml` is the precedent — `GRAFANA_DB_PASSWORD` follows the identical pattern), documented in `.env.example`, with `DEPLOY.md` told to override it for any real deployment (out of scope for this plan to actually touch `DEPLOY.md`'s deploy steps, since deployment itself is explicitly not in scope right now — but the `.env.example` addition is in scope, since that file is read locally too).
- `t` (monotonic run-relative offset) and `received_at` (wall-clock insert time, the hypertable partitioning column) are never interchangeable — this is Balise's own documented timestamp policy (`README.md`). Any panel comparing runs to each other or showing "when did this happen in the real world" uses `received_at`/`started_at`; any panel showing a single run's internal timeline (a trajectory, a sample-rate curve) uses `t`. Getting this backwards would silently produce a nonsensical dashboard.

---

## File Structure

```
balise/
  migrations/versions/
    0003_grafana_readonly_role.py     # new: balise_ro role, SELECT-only
  docker-compose.yml                  # modified: adds `grafana` service
  .env.example                        # modified: adds GRAFANA_DB_PASSWORD
  grafana/
    provisioning/
      datasources/
        timescale.yml                 # new: Postgres/Timescale datasource, balise_ro creds
      dashboards/
        dashboards.yml                # new: tells Grafana to load dashboards/ below
    dashboards/
      balise-overview.json            # new: the actual dashboard definition
```

---

### Task 1: Read-only `balise_ro` Postgres role

**Files:**
- Create: `migrations/versions/0003_grafana_readonly_role.py`

**Interfaces:**
- Consumes: nothing new — this is a plain Alembic migration, same shape as the two already in `migrations/versions/`.
- Produces: a Postgres role named `balise_ro`, `LOGIN`-capable, with `CONNECT` on the `balise` database, `USAGE` on the `public` schema, `SELECT` on every existing table, and a default-privileges rule so any table created by *future* migrations is automatically readable by this role too (Balise's own migration history shows the schema growing — Phase 6/Étiquette-adjacent additions are plausible — this role's grants should not need revisiting every time a table is added).
- Password comes from the `GRAFANA_DB_PASSWORD` environment variable (already present in the `app` container's environment per Task 2 below), falling back to `balise-grafana-ro` if unset — matching the existing `API_KEY`/`balise-dev-key` fallback convention exactly.

- [ ] **Step 1: Check the existing migration style to match it exactly**

Run: `cat migrations/versions/0002_hypertables.py`
Expected: confirms the `revision`/`down_revision` header style and that migrations here use plain `op.execute(...)` for anything outside the ORM's DDL helpers (hypertable conversion already does this for `SELECT create_hypertable(...)`) — this migration follows the same pattern for role creation, which has no `op.` helper of its own.

- [ ] **Step 2: Write the migration**

```python
# migrations/versions/0003_grafana_readonly_role.py
"""add read-only balise_ro role for Grafana

Revision ID: 0003
Revises: 0002
Create Date: 2026-08-15
"""
import os

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

_ROLE = "balise_ro"


def upgrade() -> None:
    password = os.environ.get("GRAFANA_DB_PASSWORD", "balise-grafana-ro")
    # CREATE ROLE is a DDL/utility statement -- Postgres's extended query
    # protocol (what asyncpg uses under the hood) doesn't accept a bound
    # parameter ($1) in the PASSWORD position; sa.text(...).bindparams(...)
    # produces exactly that and fails with "syntax error at or near $1"
    # (confirmed by actually running this migration during this plan's
    # review). The password must be a literal in the SQL text instead, with
    # embedded single quotes doubled -- the standard SQL-literal escape --
    # since there's no parameterized-statement mechanism available here.
    password_literal = password.replace("'", "''")
    op.execute(f"CREATE ROLE {_ROLE} WITH LOGIN PASSWORD '{password_literal}'")
    op.execute(f"GRANT CONNECT ON DATABASE balise TO {_ROLE}")
    op.execute(f"GRANT USAGE ON SCHEMA public TO {_ROLE}")
    op.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {_ROLE}")
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {_ROLE}"
    )


def downgrade() -> None:
    op.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT ON TABLES FROM {_ROLE}")
    op.execute(f"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {_ROLE}")
    op.execute(f"REVOKE USAGE ON SCHEMA public FROM {_ROLE}")
    op.execute(f"REVOKE CONNECT ON DATABASE balise FROM {_ROLE}")
    op.execute(f"DROP ROLE {_ROLE}")
```

Note on the password handling: `CREATE ROLE`'s password value is manually quote-escaped (`password.replace("'", "''")`) rather than passed as a bind parameter, because Postgres's extended query protocol — what asyncpg uses under the hood — does not accept a bound parameter in a DDL/utility statement's `PASSWORD` position at all (this was tried first, during this plan's review, and failed with `syntax error at or near "$1"`). Doubling embedded single quotes is the correct, standard escape for a SQL string literal, and it's the only mechanism available for this particular statement. The role name itself (`_ROLE`) is plain f-string-interpolated because Postgres DDL doesn't support bind parameters for identifiers (role/table/schema names) at all either — that's a separate Postgres limitation, not a shortcut; it's fine here because `_ROLE` is a hardcoded constant, never external input.

- [ ] **Step 3: Apply the migration against the local dev database**

Run:
```bash
docker compose up -d db
source .venv/bin/activate
alembic upgrade head
```
Expected: no errors; `alembic current` reports `0003 (head)`.

- [ ] **Step 4: Verify the role can read but not write — over the same TCP path Grafana will actually use**

```bash
docker compose exec -T -e PGPASSWORD=balise-grafana-ro db psql -h db -U balise_ro -d balise -c "SELECT count(*) FROM runs;"
docker compose exec -T -e PGPASSWORD=balise-grafana-ro db psql -h db -U balise_ro -d balise -c "INSERT INTO runs (platform, source_type) VALUES ('x', 'sim');"
docker compose exec -T -e PGPASSWORD=wrong-password db psql -h db -U balise_ro -d balise -c "SELECT 1;"
```

The `-h db` is not optional here — a bare `psql -U balise_ro -d balise` from inside the `db` container connects over the local Unix socket, which the official Postgres/TimescaleDB image trusts unconditionally regardless of password (confirmed by actually running it that way first during this plan's review — it let every role in with no password at all). `-h db` forces a real TCP connection to the same hostname Grafana's datasource config uses in Task 2, which does enforce the password — that's the path actually worth verifying, since a check that silently passes over trust auth would validate nothing about the real setup.

Expected: the first `SELECT` succeeds (a nonzero count is fine, includes any test/demo data already in the local database — the exact number doesn't matter, only that it returns rows without error). The `INSERT` fails with `ERROR: permission denied for table runs`. The third command (wrong password) fails with `FATAL: password authentication failed for user "balise_ro"`. If the `INSERT` succeeds, something in Task 1 is wrong — stop and fix it before proceeding to Task 2; a dashboarding role that can write is a real security bug, not a style nit.

- [ ] **Step 5: Verify the downgrade path**

Run:
```bash
alembic downgrade -1
docker compose exec db psql -U balise -d balise -c "SELECT 1 FROM pg_roles WHERE rolname = 'balise_ro';"
alembic upgrade head
```
Expected: after `downgrade -1`, the `pg_roles` query returns zero rows (role is gone). After `upgrade head` again, Step 4's checks pass again — confirms the migration is safely re-runnable, matching every other migration in this repo.

- [ ] **Step 6: Commit**

```bash
git add migrations/versions/0003_grafana_readonly_role.py
git commit -m "feat: add read-only balise_ro Postgres role for Grafana"
```

---

### Task 2: Grafana service + provisioned datasource

**Files:**
- Modify: `docker-compose.yml`
- Modify: `.env.example`
- Create: `grafana/provisioning/datasources/timescale.yml`

**Interfaces:**
- Consumes: the `balise_ro` role from Task 1 (must be applied — i.e. `alembic upgrade head` run — before Grafana can successfully connect; Task 3's verification step confirms this ordering explicitly).
- Produces: a running `grafana` container on `localhost:3000`, with one working datasource named `Balise (TimescaleDB)` pointed at the `db` service using the `balise_ro` role.

- [ ] **Step 1: Add `GRAFANA_DB_PASSWORD` to `.env.example`**

```bash
# .env.example
DATABASE_URL=postgresql+asyncpg://balise:balise@localhost:5432/balise
API_KEY=balise-dev-key
GRAFANA_DB_PASSWORD=balise-grafana-ro
```

- [ ] **Step 2: Add the `grafana` service to `docker-compose.yml`, and pass `GRAFANA_DB_PASSWORD` into `app` too**

The `app` service needs `GRAFANA_DB_PASSWORD` in its environment because Task 1's migration (`os.environ.get("GRAFANA_DB_PASSWORD", ...)`) runs inside that container. The full modified file:

```yaml
# docker-compose.yml
services:
  db:
    image: timescale/timescaledb:latest-pg16
    environment:
      POSTGRES_USER: balise
      POSTGRES_PASSWORD: balise
      POSTGRES_DB: balise
    ports:
      - "5432:5432"
    volumes:
      - balise_pg_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U balise"]
      interval: 5s
      timeout: 5s
      retries: 5

  app:
    build: .
    environment:
      DATABASE_URL: postgresql+asyncpg://balise:balise@db:5432/balise
      API_KEY: ${API_KEY:-balise-dev-key}
      GRAFANA_DB_PASSWORD: ${GRAFANA_DB_PASSWORD:-balise-grafana-ro}
    ports:
      - "8000:8000"
    depends_on:
      db:
        condition: service_healthy

  grafana:
    image: grafana/grafana:latest
    environment:
      GRAFANA_DB_PASSWORD: ${GRAFANA_DB_PASSWORD:-balise-grafana-ro}
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_ADMIN_PASSWORD:-admin}
      GF_AUTH_ANONYMOUS_ENABLED: "false"
    ports:
      - "3000:3000"
    volumes:
      - ./grafana/provisioning:/etc/grafana/provisioning:ro
      - ./grafana/dashboards:/var/lib/grafana/dashboards:ro
    depends_on:
      db:
        condition: service_healthy

volumes:
  balise_pg_data:
```

Note: `grafana` does not `depends_on: app` — it only needs `db` (it talks to Postgres directly, per the Architecture section above), so it can start even if `app` is still building.

- [ ] **Step 3: Write the datasource provisioning file**

```yaml
# grafana/provisioning/datasources/timescale.yml
apiVersion: 1

datasources:
  - name: Balise (TimescaleDB)
    type: postgres
    access: proxy
    url: db:5432
    database: balise
    user: balise_ro
    isDefault: true
    editable: false
    jsonData:
      sslmode: disable
      postgresVersion: 1600
      timescaledb: true
    secureJsonData:
      password: $GRAFANA_DB_PASSWORD
```

The password uses `$GRAFANA_DB_PASSWORD` (no braces) deliberately, not `${GRAFANA_DB_PASSWORD}` — Grafana's own provisioning docs note the brace form re-expands if the resolved value itself contains a `$`, which a generated password plausibly could in a real deployment; the bare form avoids that double-expansion risk even though the local dev fallback value doesn't happen to contain one.

- [ ] **Step 4: Bring the stack up and verify the datasource connects**

Run:
```bash
docker compose up -d --build
sleep 15  # first boot runs Grafana's own internal DB migrations; 5s is not enough
curl -s -u admin:admin "http://localhost:3000/api/datasources/name/Balise%20(TimescaleDB)" | python3 -m json.tool
```
The URL must be quoted — it contains a literal `(` and `)`, which bash treats as command-grouping syntax outside of quotes and fails with `syntax error near unexpected token '('` (hit exactly this running the unquoted form during this plan's review; every command below that touches this URL is quoted for the same reason).

Expected: JSON showing `"type": "grafana-postgresql-datasource"`, `"database": "balise"`, `"user": "balise_ro"`. Then check the connection actually works (not just that the config was accepted) — capture the datasource's `uid` into a shell variable first (name it something other than `UID`: that's a read-only bash builtin, and silently assigning to it does nothing and leaves you querying garbage — also hit this during review):

```bash
DS_UID=$(curl -s -u admin:admin "http://localhost:3000/api/datasources/name/Balise%20(TimescaleDB)" | python3 -c "import json,sys; print(json.load(sys.stdin)['uid'])")
curl -s -u admin:admin -X POST "http://localhost:3000/api/datasources/uid/$DS_UID/health" | python3 -m json.tool
```
Expected: `{"message": "Database Connection OK", "status": "OK"}`. If this instead reports an auth failure, the most likely cause is Task 1's migration not having been applied in this environment (the `balise_ro` role doesn't exist) — re-run `alembic upgrade head` and retry.

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yml .env.example grafana/provisioning/datasources/timescale.yml
git commit -m "feat: add Grafana service with provisioned read-only TimescaleDB datasource"
```

---

### Task 3: Balise Overview dashboard

**Files:**
- Create: `grafana/provisioning/dashboards/dashboards.yml`
- Create: `grafana/dashboards/balise-overview.json`

**Interfaces:**
- Consumes: the `Balise (TimescaleDB)` datasource from Task 2 (referenced by name inside the dashboard JSON).
- Produces: a dashboard visible in Grafana's UI at `http://localhost:3000`, five panels, described below.

- [ ] **Step 1: Write the dashboard-provider config**

```yaml
# grafana/provisioning/dashboards/dashboards.yml
apiVersion: 1

providers:
  - name: Balise
    type: file
    updateIntervalSeconds: 30
    allowUiUpdates: false
    options:
      path: /var/lib/grafana/dashboards
```

- [ ] **Step 2: Write the dashboard JSON**

Five panels: (A) runs started per day, native Grafana time range, using `started_at`; (B) run counts by platform/source_type; (C) a per-run pose trajectory (x vs y — an `xychart` panel, not a time series: position isn't a function of wall-clock time here); (D) per-run sample counts and mean Hz across all five stream tables in one table; (E) a per-run TTC timeline (a `trend` panel — `t` is a monotonic non-time x-axis, exactly what Grafana's `trend` panel type is for). C, D, and E are all scoped to one run at a time via a dashboard variable, since `t` resets to ~0 at the start of every run and plotting multiple runs' `t` values on the same axis would silently overlay unrelated timelines — Balise's own documented timestamp policy is exactly why this variable exists.

```json
{
  "title": "Balise Overview",
  "uid": "balise-overview",
  "editable": false,
  "timezone": "browser",
  "time": { "from": "now-30d", "to": "now" },
  "templating": {
    "list": [
      {
        "name": "run_id",
        "type": "query",
        "datasource": { "type": "postgres", "uid": "${DS_BALISE}" },
        "query": "SELECT id AS __value, id::text || ' (' || platform || ', ' || source_type || ')' AS __text FROM runs ORDER BY id DESC",
        "refresh": 2,
        "sort": 0
      }
    ]
  },
  "panels": [
    {
      "id": 1,
      "title": "Runs Started Per Day",
      "type": "timeseries",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 0 },
      "datasource": { "type": "postgres", "uid": "${DS_BALISE}" },
      "targets": [
        {
          "rawSql": "SELECT $__timeGroup(started_at, '1d') AS time, count(*) AS runs FROM runs WHERE $__timeFilter(started_at) GROUP BY 1 ORDER BY 1",
          "format": "time_series"
        }
      ]
    },
    {
      "id": 2,
      "title": "Runs by Platform / Source Type",
      "type": "table",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 0 },
      "datasource": { "type": "postgres", "uid": "${DS_BALISE}" },
      "targets": [
        {
          "rawSql": "SELECT platform, source_type, count(*) AS runs FROM runs GROUP BY 1, 2 ORDER BY 3 DESC",
          "format": "table"
        }
      ]
    },
    {
      "id": 3,
      "title": "Pose Trajectory (x vs y) — Run $run_id",
      "type": "xychart",
      "gridPos": { "h": 9, "w": 12, "x": 0, "y": 8 },
      "datasource": { "type": "postgres", "uid": "${DS_BALISE}" },
      "targets": [
        {
          "rawSql": "SELECT x, y FROM poses WHERE run_id = $run_id ORDER BY t",
          "format": "table"
        }
      ]
    },
    {
      "id": 4,
      "title": "Sample Counts / Mean Hz — Run $run_id",
      "type": "table",
      "gridPos": { "h": 9, "w": 12, "x": 12, "y": 8 },
      "datasource": { "type": "postgres", "uid": "${DS_BALISE}" },
      "targets": [
        {
          "rawSql": "SELECT 'poses' AS stream, count(*) AS samples, count(*) / NULLIF(max(t) - min(t), 0) AS mean_hz FROM poses WHERE run_id = $run_id UNION ALL SELECT 'imu', count(*), count(*) / NULLIF(max(t) - min(t), 0) FROM imu_samples WHERE run_id = $run_id UNION ALL SELECT 'frames', count(*), count(*) / NULLIF(max(t) - min(t), 0) FROM frame_meta WHERE run_id = $run_id UNION ALL SELECT 'ttc', count(*), count(*) / NULLIF(max(t) - min(t), 0) FROM ttc_estimates WHERE run_id = $run_id UNION ALL SELECT 'fpga_metrics', count(*), count(*) / NULLIF(max(t) - min(t), 0) FROM fpga_metrics WHERE run_id = $run_id",
          "format": "table"
        }
      ]
    },
    {
      "id": 5,
      "title": "TTC Timeline — Run $run_id",
      "type": "trend",
      "gridPos": { "h": 8, "w": 24, "x": 0, "y": 17 },
      "datasource": { "type": "postgres", "uid": "${DS_BALISE}" },
      "fieldConfig": { "defaults": { "custom": { "xField": "t" } }, "overrides": [] },
      "targets": [
        {
          "rawSql": "SELECT t, ttc_seconds, object_id FROM ttc_estimates WHERE run_id = $run_id ORDER BY t",
          "format": "table"
        }
      ]
    }
  ]
}
```

**Correction (2026-08-23, see `docs/GAP_AUDIT.md` G4): this paragraph was wrong and the dashboard it produced never worked.** It claimed `${DS_BALISE}` is Grafana's dashboard-provisioning input-variable syntax for "the datasource named in this dashboard's provider config", resolved to the provisioned datasource's `uid` at load time. `${DS_*}` is resolved only by the dashboard *import* API against an `__inputs` block, never by file provisioning: Grafana stored the placeholder verbatim and every panel failed with "Data source not found". The datasource now pins `uid: balise-timescale` and the dashboard references it directly. Task 4's verification below missed this because it queried the datasource by its real uid instead of through the dashboard. Panel E (TTC Timeline) will render an empty chart against a fresh database or any run with no `ttc_estimates` rows — expected and correct, not a bug: Phase A of both Balise and Mirage never populate that stream (no real Jetson runs or TTC detector exist yet), so an empty panel here is telling the truth about the data, not a sign something's broken.

- [ ] **Step 3: Restart Grafana and verify the dashboard loads with no panel errors**

Run:
```bash
docker compose restart grafana
sleep 5
curl -s -u admin:admin http://localhost:3000/api/dashboards/uid/balise-overview | python3 -m json.tool | head -20
```
Expected: JSON with `"title": "Balise Overview"` and five panels under `dashboard.panels`.

- [ ] **Step 4: Verify against real data, not an empty database**

This is the step that actually proves the panels' SQL is correct, not just that Grafana accepted the JSON — an empty database can't catch a bad `JOIN`/`GROUP BY`. Use Mirage (already built, this same session) to create a real run to look at:

```bash
cd ../mirage && source .venv/bin/activate
mirage run scenarios/sharp-maneuver.yaml --target http://localhost:8000 --api-key balise-dev-key
```
(If `scenarios/sharp-maneuver.yaml` doesn't exist yet because the scenario-library plan hasn't been applied to the mirage repo yet, use any other scenario file, or `tests/fixtures/network_drop_scenario.yaml` from that repo instead — any scenario with pose data works for this check.)

Then, back in the Balise repo:
```bash
curl -s -u admin:admin "http://localhost:3000/api/ds/query" -H "Content-Type: application/json" -d '{
  "queries": [{"refId": "A", "datasource": {"type": "postgres", "uid": "'"$(curl -s -u admin:admin http://localhost:3000/api/datasources/name/Balise%20\(TimescaleDB\) | python3 -c "import json,sys; print(json.load(sys.stdin)['"'"'uid'"'"'])")"'"}, "rawSql": "SELECT x, y FROM poses WHERE run_id = (SELECT max(id) FROM runs) ORDER BY t", "format": "table"}]
}' | python3 -m json.tool | head -30
```
Expected: a non-empty `results.A.frames[0].data.values` array with real `x`/`y` numbers from the run just created — confirms Panel C's exact query returns real rows against real data, end to end, through Grafana's own query API (not just `psql` directly).

- [ ] **Step 5: Commit**

```bash
git add grafana/provisioning/dashboards/dashboards.yml grafana/dashboards/balise-overview.json
git commit -m "feat: add Balise Overview Grafana dashboard (runs, trajectory, sample rates, TTC timeline)"
```

---

## Self-Review Notes

- **Spec coverage:** `BALISE_OVERVIEW.md`'s one-line Stretch mention ("Grafana dashboard on top of the Timescale tables") is intentionally underspecified — this plan's own scoping conversation is the real spec (runs-over-time, sample counts/mean Hz, pose trajectory, TTC timeline). All four are covered: Task 3 Panels A/B (runs), D (sample counts/mean Hz), C (trajectory), E (TTC).
- **Placeholder scan:** none — every step has literal file contents, and every verification step is a real command with a stated expected result, not "verify it works."
- **Security property is load-bearing, not decorative:** Task 1 Step 4 is written as a hard stop ("if the INSERT succeeds... stop and fix it") rather than a soft check, because a dashboard role that can write would defeat the entire point of Global Constraints' first line. This is the one property in this plan worth being paranoid about.
- **`t` vs `received_at` discipline, checked panel by panel:** Panel A (runs over time) uses `started_at` — correct, it's comparing runs to each other in wall-clock time. Panels C/D/E all use `t`, scoped to a single `$run_id` — correct, per Global Constraints' last line. No panel mixes them.
- **Considered and rejected: querying Balise's own REST API instead of Postgres directly.** Grafana has a generic JSON/HTTP data source, which would mean every panel goes through the API's existing auth (`X-API-Key`) and validation. Rejected: the API's job (idempotent ingest, validated query params) isn't what a read-only analytics tool needs, direct Postgres access is simpler to provision and is exactly what Grafana's Postgres data source is built for, and `BALISE_OVERVIEW.md`'s own Stretch line already frames this as "Grafana dashboard on top of the Timescale tables" — on top of the tables, not behind the API.
- **Considered and rejected: packaging the dashboard as a Grafana Cloud-hosted dashboard or using `grafonnet`/Jsonnet templating for the dashboard JSON.** Both add real tooling weight (a Grafana Cloud account, or a Jsonnet build step) for a single-dashboard, single-datasource setup. Plain provisioned JSON is the right amount of infrastructure for what this actually is right now — matches this project's repeatedly-stated "keep it minimal" philosophy (see `BALISE_OVERVIEW.md`'s own stack section and this session's earlier frontend-stack reasoning).
- **Known limitation, not a bug:** Panel E (TTC Timeline) is empty until a real TTC-generating detector exists — documented inline in Task 3 Step 2 rather than silently shipped, so nobody mistakes an empty chart for a broken query during Task 3 Step 3's verification (which only checks the dashboard *loads*, not that every panel has data — Step 4's real-run check specifically targets Panel C's query instead, since pose data is the one stream Mirage can actually populate right now).

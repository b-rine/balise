# Balise Phase 1 — Schema, Hypertables, First Ingest Endpoint — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up Balise's database schema (including the TimescaleDB hypertable and idempotency-ledger fixes made to `BALISE_OVERVIEW.md`) and the first working ingest endpoint (`POST /runs`, `PATCH /runs/{id}`, `POST /runs/{id}/poses`), proving the batch/idempotency pattern end-to-end before it's repeated for the other four streams in a later plan.

**Architecture:** FastAPI app backed by Postgres + TimescaleDB, accessed via SQLAlchemy 2.0 async ORM, with schema changes managed through Alembic migrations. Idempotency is enforced by an `ingest_batches` ledger table (`INSERT ... ON CONFLICT (batch_id) DO NOTHING`) gating the batch insert, inside the same transaction — not by a per-row constraint on the stream tables, because TimescaleDB requires unique constraints on a hypertable to include its partitioning column (`received_at`), which `(run_id, batch_id, seq)` doesn't.

**Tech Stack:** Python 3.11+, FastAPI, SQLAlchemy 2.0 (async, `asyncpg` driver), Alembic, Postgres + TimescaleDB (Docker Compose locally), pytest + pytest-asyncio + httpx for tests.

## Global Constraints

- `t` on every stream row is a per-run monotonic offset in seconds (never wall-clock) — see `BALISE_OVERVIEW.md` Component 2.
- Every stream table gets a `received_at timestamptz default now()` column; this — not `t` — is the hypertable partitioning column, because `t` resets to ~0 every run (Component 4).
- Idempotency is enforced only via the `ingest_batches` ledger table's `UNIQUE(batch_id)`/PK, never a per-row constraint on a stream table (Component 3).
- `frame_meta.id` (and every other stream table's `id`) must be a stable, single-column-comparable identifier from the start, even though its DB-level primary key is composite `(id, received_at)` for TimescaleDB compatibility — `id` itself still comes from one global sequence per table, so it stays unique on its own.
- Every stream table needs a `(run_id, t)` index to serve per-run range queries.
- Auth, `GET /health` exemption, and the other four streams are out of scope for this plan — see Non-Goals below.

## Non-Goals for This Plan

- The `imu`, `frames`, `ttc`, `fpga_metrics` ingest endpoints and their GET range endpoints (Phase 2 — separate plan)
- API key auth (Phase 5 — separate plan)
- The Python ingest client / SQLite buffering (Phase 4 — separate plan)
- Deployment (Phase 5 — separate plan)

---

## File Structure

```
balise/
  pyproject.toml
  docker-compose.yml
  .env.example
  alembic.ini
  migrations/
    env.py
    script.py.mako
    versions/
      0001_initial_schema.py
      0002_hypertables.py
  app/
    __init__.py
    config.py          # Settings (DATABASE_URL)
    db.py               # async engine/session, get_session() dependency
    models.py            # SQLAlchemy models: Run, IngestBatch, Pose, ImuSample, FrameMeta, TtcEstimate, FpgaMetric
    schemas.py            # Pydantic request/response models
    main.py                # FastAPI app, router registration, /health
    routers/
      __init__.py
      runs.py                # POST /runs, PATCH /runs/{id}
      poses.py                # POST /runs/{id}/poses
  tests/
    conftest.py
    test_schema.py
    test_hypertables.py
    test_runs_api.py
    test_poses_api.py
```

`app/models.py` defines all five stream tables now (matching the full Data Model in `BALISE_OVERVIEW.md`) even though only `Pose` gets an endpoint in this plan — the other four are inert until Phase 2 wires up their routers, but defining them together keeps the schema migration a single coherent unit instead of four near-identical follow-up migrations.

---

### Task 1: Local TimescaleDB + project scaffolding + initial schema migration

**Files:**
- Create: `docker-compose.yml`
- Create: `.env.example`
- Create: `pyproject.toml`
- Create: `app/__init__.py`
- Create: `app/config.py`
- Create: `app/db.py`
- Create: `app/models.py`
- Create: `alembic.ini`
- Create: `migrations/env.py`
- Create: `migrations/script.py.mako`
- Create: `migrations/versions/0001_initial_schema.py`
- Test: `tests/test_schema.py`

**Interfaces:**
- Produces: `app.config.settings.database_url: str`; `app.db.get_session() -> AsyncGenerator[AsyncSession, None]`; `app.db.engine`, `app.db.async_session`; ORM classes in `app.models`: `Base`, `Run`, `IngestBatch`, `Pose`, `ImuSample`, `FrameMeta`, `TtcEstimate`, `FpgaMetric`.

- [ ] **Step 1: Write `docker-compose.yml`**

```yaml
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

volumes:
  balise_pg_data:
```

- [ ] **Step 2: Write `.env.example` and start the database**

```
DATABASE_URL=postgresql+asyncpg://balise:balise@localhost:5432/balise
```

```bash
cp .env.example .env
docker compose up -d
docker compose ps   # wait until db shows "healthy"
```

- [ ] **Step 3: Write `pyproject.toml` and install dependencies**

```toml
[project]
name = "balise"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "fastapi>=0.115",
    "uvicorn[standard]>=0.32",
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.30",
    "alembic>=1.13",
    "pydantic-settings>=2.6",
]

[project.optional-dependencies]
dev = ["pytest>=8.3", "pytest-asyncio>=0.24", "httpx>=0.27"]

[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.build_meta"

[tool.pytest.ini_options]
asyncio_mode = "auto"
```

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

- [ ] **Step 4: Write `app/__init__.py` (empty), `app/config.py`, `app/db.py`**

```python
# app/config.py
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")
    database_url: str = "postgresql+asyncpg://balise:balise@localhost:5432/balise"


settings = Settings()
```

```python
# app/db.py
from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

engine = create_async_engine(settings.database_url, echo=False)
async_session = async_sessionmaker(engine, expire_on_commit=False)


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with async_session() as session:
        yield session
```

- [ ] **Step 5: Write `app/models.py`**

```python
import uuid
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy import ForeignKey, PrimaryKeyConstraint, String
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Run(Base):
    __tablename__ = "runs"

    id: Mapped[int] = mapped_column(primary_key=True)
    started_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    ended_at: Mapped[datetime | None] = mapped_column(sa.TIMESTAMP(timezone=True), nullable=True)
    platform: Mapped[str] = mapped_column(String, nullable=False)
    source_type: Mapped[str] = mapped_column(String, nullable=False)
    config_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    git_commit: Mapped[str | None] = mapped_column(String, nullable=True)
    ground_truth_end_pose_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)


class IngestBatch(Base):
    """Idempotency ledger: one row per accepted ingest batch.

    An ordinary (non-hypertable) table, so a plain UNIQUE(batch_id) works —
    see BALISE_OVERVIEW.md Component 3 for why the stream tables below
    can't carry this constraint themselves once they're hypertables.
    """

    __tablename__ = "ingest_batches"

    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    stream: Mapped[str] = mapped_column(String, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())


def _stream_columns() -> dict[str, Mapped]:
    """Shared column shape for every stream table. Not directly usable as a
    mixin because TimescaleDB's PK-must-include-partition-column rule means
    each table needs its own PrimaryKeyConstraint — see Pose below for the
    per-table pattern this documents.
    """
    raise NotImplementedError("documentation helper only — see each model's __table_args__")


class Pose(Base):
    """`id` + `received_at` form a composite primary key because TimescaleDB
    requires unique/primary-key constraints on a hypertable to include the
    partitioning column. `id` still comes from one sequence per table, so it
    stays globally unique on its own — safe for Étiquette (a separate
    service/database) to use as a stable single-column reference.
    """

    __tablename__ = "poses"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    x: Mapped[float] = mapped_column(sa.Float, nullable=False)
    y: Mapped[float] = mapped_column(sa.Float, nullable=False)
    z: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qw: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qx: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qy: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qz: Mapped[float] = mapped_column(sa.Float, nullable=False)
    cov_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_poses"),
        sa.Index("ix_poses_run_id_t", "run_id", "t"),
    )


class ImuSample(Base):
    __tablename__ = "imu_samples"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    ax: Mapped[float] = mapped_column(sa.Float, nullable=False)
    ay: Mapped[float] = mapped_column(sa.Float, nullable=False)
    az: Mapped[float] = mapped_column(sa.Float, nullable=False)
    gx: Mapped[float] = mapped_column(sa.Float, nullable=False)
    gy: Mapped[float] = mapped_column(sa.Float, nullable=False)
    gz: Mapped[float] = mapped_column(sa.Float, nullable=False)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_imu_samples"),
        sa.Index("ix_imu_samples_run_id_t", "run_id", "t"),
    )


class FrameMeta(Base):
    __tablename__ = "frame_meta"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    frame_path: Mapped[str | None] = mapped_column(String, nullable=True)
    blob_ref: Mapped[str] = mapped_column(String, nullable=False)
    width: Mapped[int] = mapped_column(sa.Integer, nullable=False)
    height: Mapped[int] = mapped_column(sa.Integer, nullable=False)
    exposure_ms: Mapped[float | None] = mapped_column(sa.Float, nullable=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_frame_meta"),
        sa.Index("ix_frame_meta_run_id_t", "run_id", "t"),
    )


class TtcEstimate(Base):
    __tablename__ = "ttc_estimates"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    object_id: Mapped[str] = mapped_column(String, nullable=False)
    ttc_seconds: Mapped[float] = mapped_column(sa.Float, nullable=False)
    bbox_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_ttc_estimates"),
        sa.Index("ix_ttc_estimates_run_id_t", "run_id", "t"),
    )


class FpgaMetric(Base):
    __tablename__ = "fpga_metrics"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    stage: Mapped[str] = mapped_column(String, nullable=False)
    latency_us: Mapped[float] = mapped_column(sa.Float, nullable=False)
    throughput_mbps: Mapped[float] = mapped_column(sa.Float, nullable=False)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_fpga_metrics"),
        sa.Index("ix_fpga_metrics_run_id_t", "run_id", "t"),
    )
```

Delete the `_stream_columns()` placeholder function above before committing — it was scaffolding for this plan document only, not real code. The five stream models each declare their own columns explicitly, matching `BALISE_OVERVIEW.md`'s Data Model section.

- [ ] **Step 6: Write the failing schema test**

```python
# tests/test_schema.py
import pytest
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings

EXPECTED_TABLES = {
    "runs", "ingest_batches", "poses", "imu_samples",
    "frame_meta", "ttc_estimates", "fpga_metrics",
}


@pytest.mark.asyncio
async def test_all_tables_exist():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        table_names = await conn.run_sync(lambda c: set(inspect(c).get_table_names()))
    await engine.dispose()
    assert EXPECTED_TABLES.issubset(table_names)


@pytest.mark.asyncio
async def test_ingest_batches_primary_key_is_batch_id():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        pk_cols = await conn.run_sync(
            lambda c: inspect(c).get_pk_constraint("ingest_batches")["constrained_columns"]
        )
    await engine.dispose()
    assert pk_cols == ["batch_id"]


@pytest.mark.asyncio
async def test_poses_primary_key_includes_received_at():
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        pk_cols = await conn.run_sync(
            lambda c: set(inspect(c).get_pk_constraint("poses")["constrained_columns"])
        )
    await engine.dispose()
    assert pk_cols == {"id", "received_at"}
```

- [ ] **Step 7: Run the test to verify it fails**

Run: `pytest tests/test_schema.py -v`
Expected: FAIL — tables don't exist yet (`UndefinedTable` or empty `table_names`).

- [ ] **Step 8: Set up Alembic and write `alembic.ini` / `migrations/env.py` / `migrations/script.py.mako`**

```bash
alembic init migrations
```

Replace the generated `alembic.ini`'s `sqlalchemy.url` line — leave it blank, `env.py` sets it from `settings` at runtime:

```ini
sqlalchemy.url =
```

Replace `migrations/env.py` with:

```python
import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.ext.asyncio import async_engine_from_config

from app.config import settings
from app.models import Base

config = context.config
config.set_main_option("sqlalchemy.url", settings.database_url)

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(url=settings.database_url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
```

Leave the Alembic-generated `migrations/script.py.mako` template untouched.

- [ ] **Step 9: Write `migrations/versions/0001_initial_schema.py`**

```python
"""initial schema

Revision ID: 0001
Revises:
Create Date: 2026-08-10
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def _stream_columns() -> list[sa.Column]:
    """Fresh Column instances every call — SQLAlchemy Column objects can't
    be shared across tables, so this must be re-invoked per create_table."""
    return [
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("run_id", sa.Integer(), sa.ForeignKey("runs.id"), nullable=False),
        sa.Column("t", sa.Float(), nullable=False),
        sa.Column("received_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("batch_id", UUID(as_uuid=True), nullable=False),
        sa.Column("seq", sa.Integer(), nullable=False),
    ]


def upgrade() -> None:
    op.create_table(
        "runs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("started_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("ended_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("platform", sa.String(), nullable=False),
        sa.Column("source_type", sa.String(), nullable=False),
        sa.Column("config_json", JSONB(), nullable=True),
        sa.Column("git_commit", sa.String(), nullable=True),
        sa.Column("ground_truth_end_pose_json", JSONB(), nullable=True),
    )

    op.create_table(
        "ingest_batches",
        sa.Column("batch_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("run_id", sa.Integer(), sa.ForeignKey("runs.id"), nullable=False),
        sa.Column("stream", sa.String(), nullable=False),
        sa.Column("received_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    op.create_table(
        "poses",
        *_stream_columns(),
        sa.Column("x", sa.Float(), nullable=False),
        sa.Column("y", sa.Float(), nullable=False),
        sa.Column("z", sa.Float(), nullable=False),
        sa.Column("qw", sa.Float(), nullable=False),
        sa.Column("qx", sa.Float(), nullable=False),
        sa.Column("qy", sa.Float(), nullable=False),
        sa.Column("qz", sa.Float(), nullable=False),
        sa.Column("cov_json", JSONB(), nullable=True),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_poses"),
    )
    op.create_index("ix_poses_run_id_t", "poses", ["run_id", "t"])

    op.create_table(
        "imu_samples",
        *_stream_columns(),
        sa.Column("ax", sa.Float(), nullable=False),
        sa.Column("ay", sa.Float(), nullable=False),
        sa.Column("az", sa.Float(), nullable=False),
        sa.Column("gx", sa.Float(), nullable=False),
        sa.Column("gy", sa.Float(), nullable=False),
        sa.Column("gz", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_imu_samples"),
    )
    op.create_index("ix_imu_samples_run_id_t", "imu_samples", ["run_id", "t"])

    op.create_table(
        "frame_meta",
        *_stream_columns(),
        sa.Column("frame_path", sa.String(), nullable=True),
        sa.Column("blob_ref", sa.String(), nullable=False),
        sa.Column("width", sa.Integer(), nullable=False),
        sa.Column("height", sa.Integer(), nullable=False),
        sa.Column("exposure_ms", sa.Float(), nullable=True),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_frame_meta"),
    )
    op.create_index("ix_frame_meta_run_id_t", "frame_meta", ["run_id", "t"])

    op.create_table(
        "ttc_estimates",
        *_stream_columns(),
        sa.Column("object_id", sa.String(), nullable=False),
        sa.Column("ttc_seconds", sa.Float(), nullable=False),
        sa.Column("bbox_json", JSONB(), nullable=True),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_ttc_estimates"),
    )
    op.create_index("ix_ttc_estimates_run_id_t", "ttc_estimates", ["run_id", "t"])

    op.create_table(
        "fpga_metrics",
        *_stream_columns(),
        sa.Column("stage", sa.String(), nullable=False),
        sa.Column("latency_us", sa.Float(), nullable=False),
        sa.Column("throughput_mbps", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_fpga_metrics"),
    )
    op.create_index("ix_fpga_metrics_run_id_t", "fpga_metrics", ["run_id", "t"])


def downgrade() -> None:
    for table in ("fpga_metrics", "ttc_estimates", "frame_meta", "imu_samples", "poses", "ingest_batches", "runs"):
        op.drop_table(table)
```

- [ ] **Step 10: Run the migration and verify the test passes**

```bash
alembic upgrade head
pytest tests/test_schema.py -v
```
Expected: PASS

- [ ] **Step 11: Commit**

```bash
git init   # this repo has no VCS yet
git add docker-compose.yml .env.example pyproject.toml app migrations alembic.ini tests/test_schema.py .gitignore
git commit -m "Add project scaffolding and initial Balise schema migration"
```

(Add a `.gitignore` with `.venv/`, `__pycache__/`, `.env` before staging, so the real `.env` with local credentials isn't committed.)

---

### Task 2: Hypertable conversion migration

**Files:**
- Create: `migrations/versions/0002_hypertables.py`
- Test: `tests/test_hypertables.py`

**Interfaces:**
- Consumes: the five stream tables and `received_at` columns from Task 1.
- Produces: no new Python symbols — this task's deliverable is purely a schema-state change verified by `tests/test_hypertables.py`.

- [ ] **Step 1: Write the failing hypertable test**

```python
# tests/test_hypertables.py
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings

STREAM_TABLES = {"poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics"}


async def _hypertable_names() -> set[str]:
    engine = create_async_engine(settings.database_url)
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT hypertable_name FROM timescaledb_information.hypertables"))
        names = {row[0] for row in result}
    await engine.dispose()
    return names


@pytest.mark.asyncio
async def test_all_stream_tables_are_hypertables():
    assert STREAM_TABLES.issubset(await _hypertable_names())


@pytest.mark.asyncio
async def test_runs_and_ingest_batches_are_not_hypertables():
    names = await _hypertable_names()
    assert "runs" not in names
    assert "ingest_batches" not in names
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `pytest tests/test_hypertables.py -v`
Expected: FAIL — `timescaledb_information.hypertables` returns no rows for the stream tables yet.

- [ ] **Step 3: Write `migrations/versions/0002_hypertables.py`**

```python
"""convert stream tables to hypertables, partitioned on received_at

Revision ID: 0002
Revises: 0001
Create Date: 2026-08-10
"""
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

STREAM_TABLES = ["poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics"]


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    for table in STREAM_TABLES:
        # by_range('received_at') is current TimescaleDB syntax (2.13+).
        # On an older TimescaleDB, use the 2-arg form instead:
        #   SELECT create_hypertable('{table}', 'received_at', migrate_data => true)
        op.execute(
            f"SELECT create_hypertable('{table}', by_range('received_at'), migrate_data => true)"
        )


def downgrade() -> None:
    raise NotImplementedError(
        "TimescaleDB has no built-in un-hypertable operation. "
        "To downgrade, drop and recreate the plain tables via 0001's downgrade/upgrade instead."
    )
```

- [ ] **Step 4: Run the migration and verify the test passes**

```bash
alembic upgrade head
pytest tests/test_hypertables.py -v
```
Expected: PASS. If `create_hypertable` errors about the primary key not including the partitioning column, re-check that Task 1's `PrimaryKeyConstraint("id", "received_at", ...)` was actually applied (not left as a plain `id` PK) — that's the exact failure mode this plan's PK design exists to avoid.

- [ ] **Step 5: Commit**

```bash
git add migrations/versions/0002_hypertables.py tests/test_hypertables.py
git commit -m "Convert stream tables to TimescaleDB hypertables partitioned on received_at"
```

---

### Task 3: `POST /runs` and `PATCH /runs/{id}`

**Files:**
- Create: `app/schemas.py`
- Create: `app/main.py`
- Create: `app/routers/__init__.py`
- Create: `app/routers/runs.py`
- Create: `tests/conftest.py`
- Test: `tests/test_runs_api.py`

**Interfaces:**
- Consumes: `app.db.get_session`, `app.models.Run` from Task 1.
- Produces: `app.schemas.RunCreate`, `RunUpdate`, `RunOut`; `app.main.app` (the FastAPI instance, imported by later routers and by `tests/conftest.py`); `GET /health` on `app.main.app`.

- [ ] **Step 1: Write `app/schemas.py` (Run schemas only for now)**

```python
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class RunCreate(BaseModel):
    platform: str
    source_type: Literal["real", "sim"]
    config_json: dict | None = None
    git_commit: str | None = None


class RunUpdate(BaseModel):
    ended_at: datetime | None = None
    ground_truth_end_pose_json: dict | None = None


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    started_at: datetime
    ended_at: datetime | None
    platform: str
    source_type: str
    config_json: dict | None
    git_commit: str | None
    ground_truth_end_pose_json: dict | None
```

- [ ] **Step 2: Write `tests/conftest.py`**

```python
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings
from app.main import app

TABLES = ["ingest_batches", "poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics", "runs"]


@pytest_asyncio.fixture(autouse=True)
async def clean_tables():
    yield
    engine = create_async_engine(settings.database_url)
    async with engine.begin() as conn:
        for table in TABLES:
            await conn.execute(text(f"TRUNCATE TABLE {table} CASCADE"))
    await engine.dispose()


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
```

- [ ] **Step 3: Write the failing test `tests/test_runs_api.py`**

```python
import pytest


@pytest.mark.asyncio
async def test_create_run_returns_201_with_run_id(client):
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    assert response.status_code == 201
    body = response.json()
    assert "id" in body
    assert body["platform"] == "jetson-orin"
    assert body["source_type"] == "real"
    assert body["ended_at"] is None


@pytest.mark.asyncio
async def test_patch_run_sets_ended_at(client):
    create_response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    run_id = create_response.json()["id"]

    patch_response = await client.patch(f"/runs/{run_id}", json={"ended_at": "2026-08-10T12:00:00Z"})
    assert patch_response.status_code == 200
    assert patch_response.json()["ended_at"] is not None


@pytest.mark.asyncio
async def test_patch_unknown_run_returns_404(client):
    response = await client.patch("/runs/999999", json={"ended_at": "2026-08-10T12:00:00Z"})
    assert response.status_code == 404
```

- [ ] **Step 4: Run the test to verify it fails**

Run: `pytest tests/test_runs_api.py -v`
Expected: FAIL — `app.main` doesn't exist yet (`ModuleNotFoundError` / collection error).

- [ ] **Step 5: Write `app/routers/__init__.py` (empty), `app/routers/runs.py`, `app/main.py`**

```python
# app/routers/runs.py
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import Run
from app.schemas import RunCreate, RunOut, RunUpdate

router = APIRouter()


@router.post("/runs", response_model=RunOut, status_code=201)
async def create_run(payload: RunCreate, session: AsyncSession = Depends(get_session)) -> Run:
    run = Run(**payload.model_dump())
    session.add(run)
    await session.commit()
    await session.refresh(run)
    return run


@router.patch("/runs/{run_id}", response_model=RunOut)
async def update_run(run_id: int, payload: RunUpdate, session: AsyncSession = Depends(get_session)) -> Run:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(run, field, value)
    await session.commit()
    await session.refresh(run)
    return run
```

```python
# app/main.py
from fastapi import FastAPI

from app.routers import runs

app = FastAPI(title="Balise")
app.include_router(runs.router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

- [ ] **Step 6: Run the test to verify it passes**

Run: `pytest tests/test_runs_api.py -v`
Expected: PASS

- [ ] **Step 7: Commit**

```bash
git add app/schemas.py app/main.py app/routers tests/conftest.py tests/test_runs_api.py
git commit -m "Add POST /runs and PATCH /runs/{id}"
```

---

### Task 4: `POST /runs/{id}/poses` with idempotent batch insert

**Files:**
- Modify: `app/schemas.py` (add `PoseRecord`, `PoseBatchCreate`)
- Modify: `app/main.py` (register the poses router)
- Modify: `tests/conftest.py` (add `db_session` fixture for direct row-count assertions)
- Create: `app/routers/poses.py`
- Test: `tests/test_poses_api.py`

**Interfaces:**
- Consumes: `app.db.get_session`, `app.models.{Run, Pose, IngestBatch}` from Task 1; `app.main.app` from Task 3.
- Produces: `POST /runs/{run_id}/poses` returning `{"status": "accepted" | "duplicate"}`.

- [ ] **Step 1: Add pose schemas to `app/schemas.py`**

```python
from uuid import UUID

# ... existing imports/classes above ...


class PoseRecord(BaseModel):
    seq: int
    t: float
    x: float
    y: float
    z: float
    qw: float
    qx: float
    qy: float
    qz: float
    cov_json: dict | None = None


class PoseBatchCreate(BaseModel):
    batch_id: UUID
    records: list[PoseRecord]
```

- [ ] **Step 2: Add `db_session` fixture to `tests/conftest.py`**

```python
from sqlalchemy.ext.asyncio import async_sessionmaker

# ... existing imports/fixtures above ...


@pytest_asyncio.fixture
async def db_session():
    engine = create_async_engine(settings.database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    async with session_factory() as session:
        yield session
    await engine.dispose()
```

- [ ] **Step 3: Write the failing test `tests/test_poses_api.py`**

```python
import uuid

import pytest
from sqlalchemy import func, select

from app.models import Pose


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    return response.json()["id"]


def _pose_batch(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "records": [
            {"seq": 0, "t": 0.0, "x": 1.0, "y": 2.0, "z": 3.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
            {"seq": 1, "t": 0.1, "x": 1.1, "y": 2.1, "z": 3.1, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0},
        ],
    }


@pytest.mark.asyncio
async def test_pose_batch_inserts_all_records(client, db_session):
    run_id = await _create_run(client)
    batch = _pose_batch(str(uuid.uuid4()))

    response = await client.post(f"/runs/{run_id}/poses", json=batch)
    assert response.status_code == 202
    assert response.json()["status"] == "accepted"

    count = await db_session.scalar(select(func.count()).select_from(Pose).where(Pose.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_retrying_same_batch_id_inserts_zero_additional_rows(client, db_session):
    run_id = await _create_run(client)
    batch = _pose_batch(str(uuid.uuid4()))

    first = await client.post(f"/runs/{run_id}/poses", json=batch)
    second = await client.post(f"/runs/{run_id}/poses", json=batch)

    assert first.status_code == 202
    assert second.status_code == 202
    assert second.json()["status"] == "duplicate"

    count = await db_session.scalar(select(func.count()).select_from(Pose).where(Pose.run_id == run_id))
    assert count == 2


@pytest.mark.asyncio
async def test_pose_batch_for_unknown_run_returns_404(client):
    response = await client.post(f"/runs/999999/poses", json=_pose_batch(str(uuid.uuid4())))
    assert response.status_code == 404
```

- [ ] **Step 4: Run the test to verify it fails**

Run: `pytest tests/test_poses_api.py -v`
Expected: FAIL — `POST /runs/{id}/poses` doesn't exist yet (404 on all requests, including the ones expecting 202).

- [ ] **Step 5: Write `app/routers/poses.py`**

```python
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import IngestBatch, Pose, Run
from app.schemas import PoseBatchCreate

router = APIRouter()


@router.post("/runs/{run_id}/poses", status_code=202)
async def ingest_poses(
    run_id: int, payload: PoseBatchCreate, session: AsyncSession = Depends(get_session)
) -> dict[str, str]:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")

    gate = (
        pg_insert(IngestBatch)
        .values(batch_id=payload.batch_id, run_id=run_id, stream="poses")
        .on_conflict_do_nothing(index_elements=["batch_id"])
        .returning(IngestBatch.batch_id)
    )
    result = await session.execute(gate)
    accepted = result.scalar_one_or_none() is not None

    if accepted:
        session.add_all(
            Pose(run_id=run_id, batch_id=payload.batch_id, **record.model_dump())
            for record in payload.records
        )

    await session.commit()
    return {"status": "accepted" if accepted else "duplicate"}
```

- [ ] **Step 6: Register the router in `app/main.py`**

```python
# app/main.py
from fastapi import FastAPI

from app.routers import poses, runs

app = FastAPI(title="Balise")
app.include_router(runs.router)
app.include_router(poses.router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

- [ ] **Step 7: Run the test to verify it passes**

Run: `pytest tests/test_poses_api.py -v`
Expected: PASS

- [ ] **Step 8: Run the full test suite**

Run: `pytest -v`
Expected: All tests in `tests/test_schema.py`, `tests/test_hypertables.py`, `tests/test_runs_api.py`, `tests/test_poses_api.py` PASS.

- [ ] **Step 9: Commit**

```bash
git add app/schemas.py app/main.py app/routers/poses.py tests/conftest.py tests/test_poses_api.py
git commit -m "Add idempotent POST /runs/{id}/poses"
```

---

## Self-Review

**Spec coverage** (against `BALISE_OVERVIEW.md` Phase 1, roadmap steps 1–6):
- Step 1 (Postgres/TimescaleDB setup) → Task 1, Steps 1–2.
- Step 2 (schema + constraints/index) → Task 1, Steps 5, 9.
- Step 3 (hypertable conversion) → Task 2.
- Step 4 (`POST /runs`, `PATCH /runs/{id}`) → Task 3.
- Step 5 (`POST /runs/{id}/poses`) → Task 4.
- Step 6 (retry-same-batch test) → Task 4, `test_retrying_same_batch_id_inserts_zero_additional_rows`.
- The `received_at`/hypertable-partitioning fix and the `ingest_batches` ledger redesign (both made to `BALISE_OVERVIEW.md` during this session) → Task 1 models/migration, Task 4 router.

**Placeholder scan:** the only stand-in is `_stream_columns()` in the Task 1 model listing, which is explicitly flagged as documentation-only with an instruction to delete it before committing — every real model class is written out in full with no `TODO`/`pass`/elided fields.

**Type consistency:** `IngestBatch`/`Pose`/`Run` field names and `get_session`/`settings.database_url` signatures are used identically across Tasks 1, 3, and 4. `PoseBatchCreate.records: list[PoseRecord]` matches the `record.model_dump()` unpacking in `poses.py`, and `PoseRecord`'s fields (`seq, t, x, y, z, qw, qx, qy, qz, cov_json`) match `Pose`'s non-generated columns exactly.

---

## What's Deliberately Not Here

Phases 2–6 of `BALISE_OVERVIEW.md` (remaining stream endpoints, query API, run summary, ingest client, deployment, integration checkpoints) each deserve their own plan once this one is built and reviewed — bundling them here would violate the writing-plans scope check for multi-phase specs. Phase 2 in particular should reuse this plan's `Pose`/`poses.py` pattern near-verbatim for `imu`, `frames`, `ttc`, `fpga_metrics`.

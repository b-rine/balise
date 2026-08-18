import asyncio
import os
import subprocess
import sys
import uuid
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy.engine import make_url

from app.config import settings

ALEMBIC = str(Path(sys.executable).parent / "alembic")


def _async_url(database: str) -> str:
    url = make_url(settings.database_url).set(database=database)
    return url.render_as_string(hide_password=False)


def _sync_dsn(database: str) -> str:
    url = make_url(settings.database_url).set(drivername="postgresql", database=database)
    return url.render_as_string(hide_password=False)


def _run(coro):
    """A private loop: asyncio.run() would clear the session-scoped loop that
    pytest-asyncio hands to every other test in this suite."""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


def _admin_sql(statement: str) -> None:
    async def run() -> None:
        connection = await asyncpg.connect(_sync_dsn("postgres"))
        try:
            await connection.execute(statement)
        finally:
            await connection.close()

    _run(run())


def _alembic(database: str, *args: str) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["DATABASE_URL"] = _async_url(database)
    return subprocess.run(
        [ALEMBIC, *args],
        cwd=str(Path(__file__).resolve().parent.parent),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture
def scratch_database():
    """A throwaway database, so migration up/down cycles never touch the suite's."""
    name = f"balise_migtest_{uuid.uuid4().hex[:12]}"
    _admin_sql(f'CREATE DATABASE "{name}"')
    try:
        yield name
    finally:
        _admin_sql(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def test_hypertable_revision_can_be_downgraded_then_reapplied(scratch_database):
    # Stops at 0002: 0003 creates a cluster-wide role and grants on the literal
    # "balise" database, so it is not runnable against a scratch database.
    assert _alembic(scratch_database, "upgrade", "0002").returncode == 0
    assert _alembic(scratch_database, "downgrade", "0001").returncode == 0

    reapplied = _alembic(scratch_database, "upgrade", "0002")
    assert reapplied.returncode == 0, reapplied.stderr


def test_full_downgrade_to_base_leaves_no_tables(scratch_database):
    assert _alembic(scratch_database, "upgrade", "0002").returncode == 0
    downgraded = _alembic(scratch_database, "downgrade", "base")
    assert downgraded.returncode == 0, downgraded.stderr

    async def table_names() -> set[str]:
        connection = await asyncpg.connect(_sync_dsn(scratch_database))
        try:
            rows = await connection.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            )
        finally:
            await connection.close()
        return {row["tablename"] for row in rows}

    # alembic_version is alembic's own bookkeeping and outlives `downgrade base`.
    assert _run(table_names()) == {"alembic_version"}

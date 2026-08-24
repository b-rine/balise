#!/usr/bin/env python3
"""Soak / concurrency harness for Balise.

Drives a real `uvicorn app.main:app` over real HTTP against a dedicated scratch
database, under sustained concurrent load, and continuously asserts the system
invariants documented in docs/SOAK_PLAN.md.

This is a CLI tool, not a pytest test: it lives outside the collection path and
must never join the suite.

    scripts/soak.py --duration-seconds 60 --concurrency 16
    scripts/soak.py --self-test
    scripts/soak.py --duration-seconds 20 --inject-fault dup-records
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import math
import os
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import asyncpg
import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent

# Ledger `stream` values are NOT the table names -- app/routers/*.py passes
# "imu"/"frames"/"ttc" for tables imu_samples/frame_meta/ttc_estimates.
STREAMS: dict[str, dict[str, Any]] = {
    "poses": {
        "table": "poses",
        "path": "poses",
        "fields": ["t", "x", "y", "z", "qw", "qx", "qy", "qz", "cov_json"],
        "floats": ["t", "x", "y", "z", "qw", "qx", "qy", "qz"],
        "json": ["cov_json"],
        "numeric_agg": [],
        "group": [],
    },
    "imu": {
        "table": "imu_samples",
        "path": "imu",
        "fields": ["t", "ax", "ay", "az", "gx", "gy", "gz"],
        "floats": ["t", "ax", "ay", "az", "gx", "gy", "gz"],
        "json": [],
        "numeric_agg": ["ax", "ay", "az", "gx", "gy", "gz"],
        "group": [],
    },
    "frames": {
        "table": "frame_meta",
        "path": "frames",
        "fields": ["t", "frame_path", "blob_ref", "width", "height", "exposure_ms"],
        "floats": ["t", "exposure_ms"],
        "json": [],
        "numeric_agg": [],
        "group": [],
    },
    "ttc": {
        "table": "ttc_estimates",
        "path": "ttc",
        "fields": ["t", "object_id", "ttc_seconds", "bbox_json"],
        "floats": ["t", "ttc_seconds"],
        "json": ["bbox_json"],
        "numeric_agg": ["ttc_seconds"],
        "group": ["object_id"],
    },
    "fpga_metrics": {
        "table": "fpga_metrics",
        "path": "fpga_metrics",
        "fields": ["t", "stage", "latency_us", "throughput_mbps"],
        "floats": ["t", "latency_us", "throughput_mbps"],
        "json": [],
        "numeric_agg": ["latency_us", "throughput_mbps"],
        "group": ["stage"],
    },
}

CHECK_NAMES = [
    "I1.batch_idempotency",
    "I2.no_partial_batch",
    "I3.seq_unique_in_batch",
    "I3.finite_values",
    "I4.blob_integrity",
    "I5.spool_clean",
    "I6.frame_blob_resolves",
    "I7.range_window",
    "I7.cross_run_filter",
    "I7.downsample_agrees",
    "I7.decimation_is_real",
    "I7.summary_matches",
    "I8.no_5xx",
]


@dataclass(frozen=True)
class Violation:
    check: str
    message: str
    rows: tuple[Any, ...] = ()
    total: int = 0

    def render(self) -> str:
        head = f"[{self.check}] {self.message}"
        if not self.rows:
            return head
        shown = "\n".join(f"    {row!r}" for row in self.rows[:20])
        more = f"\n    ... {self.total - len(self.rows[:20])} more" if self.total > 20 else ""
        return f"{head} ({self.total} offending)\n{shown}{more}"


@dataclass
class BatchExpectation:
    """What the harness intends a batch to contain.

    A retry re-sends an identical body, so a batch has exactly one expected
    content no matter how many times it was sent.
    """

    run_id: int
    stream: str
    batch_id: uuid.UUID
    records: dict[int, dict[str, Any]]
    sends: int = 0
    acked: bool = False
    unknown: bool = False


@dataclass
class BlobRow:
    size_bytes: int
    content_type: str


@dataclass
class DbFacts:
    """One read-only REPEATABLE READ snapshot of the scratch database."""

    ledger: set[tuple[int, str, uuid.UUID]] = field(default_factory=set)
    # (run_id, stream, batch_id) -> (row_count, distinct_seq_count)
    batch_counts: dict[tuple[int, str, uuid.UUID], tuple[int, int]] = field(default_factory=dict)
    # only for sampled batches: full per-row values
    sampled_rows: dict[tuple[int, str, uuid.UUID], list[dict[str, Any]]] = field(default_factory=dict)
    sampled_keys: set[tuple[int, str, uuid.UUID]] = field(default_factory=set)
    nonfinite: list[tuple[str, int, str, float]] = field(default_factory=list)
    blobs: dict[str, BlobRow] = field(default_factory=dict)
    frame_refs: set[str] = field(default_factory=set)
    dangling_frame_refs: list[tuple[int, str]] = field(default_factory=list)
    dangling_frame_total: int = 0


@dataclass
class FsFacts:
    """Filesystem state of the scratch blob and spool roots."""

    # digest hex -> (size on disk, sha256 of contents)
    files: dict[str, tuple[int, str]] = field(default_factory=dict)
    spool_entries: list[str] = field(default_factory=list)
    misplaced: list[str] = field(default_factory=list)


@dataclass
class Stats:
    ops: Counter = field(default_factory=Counter)
    outcomes: Counter = field(default_factory=Counter)
    checks_run: Counter = field(default_factory=Counter)
    checks_examined: Counter = field(default_factory=Counter)
    violations: list[Violation] = field(default_factory=list)
    spool_max_in_flight: int = 0
    passes: int = 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Balise soak / concurrency harness")
    p.add_argument("--duration-seconds", type=float, default=60.0)
    p.add_argument("--runs", type=int, default=4, help="runs created and shared by workers")
    p.add_argument("--sealed-runs", type=int, default=2, help="runs written once, then frozen")
    p.add_argument("--concurrency", type=int, default=16)
    p.add_argument("--retry-rate", type=float, default=0.3)
    p.add_argument("--dup-blob-rate", type=float, default=0.3)
    p.add_argument("--abort-rate", type=float, default=0.05,
               help="fraction of blob PUTs aborted mid-body")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--fail-fast", action="store_true")
    p.add_argument("--check-interval-seconds", type=float, default=8.0)
    p.add_argument("--check-batch-sample", type=int, default=300)
    p.add_argument("--blob-max-bytes", type=int, default=4096)
    p.add_argument("--inject-fault", default=None, help="negative control; inverts the exit code")
    p.add_argument("--self-test", action="store_true")
    p.add_argument("--keep-scratch", action="store_true")
    p.add_argument("--database-url", default=None, help="maintenance DSN (default from app settings)")
    p.add_argument("--scratch-root", default=None)
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args(argv)


# --------------------------------------------------------------------------
# scratch environment
# --------------------------------------------------------------------------


def asyncpg_dsn(url: str) -> str:
    return url.replace("postgresql+asyncpg://", "postgresql://").replace("postgres+asyncpg://", "postgresql://")


def default_database_url() -> str:
    sys.path.insert(0, str(REPO_ROOT))
    from app.config import settings  # noqa: PLC0415  (import after sys.path fix)

    return settings.database_url


def swap_database(dsn: str, name: str) -> str:
    base, _, _ = dsn.rpartition("/")
    return f"{base}/{name}"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Scratch:
    """Owns everything the harness creates: database, blob roots, server."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        source_url = args.database_url or default_database_url()
        self.admin_dsn = swap_database(asyncpg_dsn(source_url), "postgres")
        self.db_name = f"balise_soak_{os.getpid()}_{int(time.time())}"
        self.db_dsn = swap_database(asyncpg_dsn(source_url), self.db_name)
        self.sqlalchemy_url = f"postgresql+asyncpg://{self.db_dsn.split('://', 1)[1]}"
        self.root = Path(args.scratch_root or tempfile.mkdtemp(prefix="balise-soak-"))
        self.spool_root = self.root / "spool"
        self.blob_root = self.root / "blobs"
        self.log_path = self.root / "uvicorn.log"
        self.api_key = f"soak-{uuid.uuid4()}"
        self.port = free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.server: subprocess.Popen | None = None
        self._log_file = None

    # -- database ---------------------------------------------------------

    async def create_database(self) -> None:
        conn = await asyncpg.connect(self.admin_dsn)
        try:
            await conn.execute(f'CREATE DATABASE "{self.db_name}"')
        finally:
            await conn.close()

    async def drop_database(self) -> None:
        conn = await asyncpg.connect(self.admin_dsn)
        try:
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1",
                self.db_name,
            )
            await conn.execute(f'DROP DATABASE IF EXISTS "{self.db_name}" WITH (FORCE)')
        finally:
            await conn.close()

    def migrate(self) -> None:
        env = {**os.environ, "DATABASE_URL": self.sqlalchemy_url}
        # 0003 creates the cluster-wide `balise_ro` role (already present) and
        # GRANTs on the literal database name `balise`, so it is stamped.
        for command in (["upgrade", "0002"], ["stamp", "0003"], ["upgrade", "0004"]):
            result = subprocess.run(
                [sys.executable, "-m", "alembic", *command],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
            )
            if result.returncode != 0:
                raise RuntimeError(f"alembic {' '.join(command)} failed:\n{result.stdout}\n{result.stderr}")

    # -- server -----------------------------------------------------------

    def start_server(self) -> None:
        self.spool_root.mkdir(parents=True, exist_ok=True)
        self.blob_root.mkdir(parents=True, exist_ok=True)
        env = {
            **os.environ,
            "DATABASE_URL": self.sqlalchemy_url,
            "API_KEY": self.api_key,
            "BLOB_BACKEND": "local",
            "BLOB_SPOOL_ROOT": str(self.spool_root),
            "BLOB_LOCAL_ROOT": str(self.blob_root),
            "SESSION_SECRET": "soak-session-secret",
            "MAX_BLOB_BYTES": str(max(self.args.blob_max_bytes * 4, 65536)),
        }
        self._log_file = self.log_path.open("wb")
        self.server = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--log-level",
                "warning",
            ],
            cwd=REPO_ROOT,
            env=env,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
        )

    async def wait_ready(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        async with httpx.AsyncClient(timeout=2.0) as probe:
            while time.monotonic() < deadline:
                if self.server is not None and self.server.poll() is not None:
                    raise RuntimeError(f"server exited early:\n{self.log_path.read_text()}")
                try:
                    response = await probe.get(f"{self.base_url}/health")
                    if response.status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.1)
        raise RuntimeError(f"server never became ready:\n{self.log_path.read_text()}")

    def stop_server(self) -> None:
        if self.server is None:
            return
        if self.server.poll() is None:
            self.server.send_signal(signal.SIGTERM)
            try:
                self.server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.server.kill()
                self.server.wait(timeout=10)
        if self._log_file is not None:
            self._log_file.close()
            self._log_file = None

    def server_log(self) -> str:
        try:
            return self.log_path.read_text(errors="replace")
        except OSError:
            return ""

    def cleanup_filesystem(self) -> None:
        if not self.args.keep_scratch:
            shutil.rmtree(self.root, ignore_errors=True)


# --------------------------------------------------------------------------
# fact gathering
# --------------------------------------------------------------------------


def _nonfinite_predicate(columns: list[str]) -> str:
    # Postgres treats NaN = NaN as true and sorts it above everything, so
    # `col <> col` never matches a stored NaN. Compare to the literals instead.
    parts = []
    for col in columns:
        parts.append(f"{col} = 'NaN'::float8")
        parts.append(f"{col} = 'Infinity'::float8")
        parts.append(f"{col} = '-Infinity'::float8")
    return " OR ".join(parts)


def _decode(stream: str, row: asyncpg.Record) -> dict[str, Any]:
    spec = STREAMS[stream]
    out: dict[str, Any] = {}
    for name in spec["fields"]:
        value = row[name]
        if name in spec["json"] and isinstance(value, str):
            value = json.loads(value)
        out[name] = value
    return out


async def gather_db_facts(dsn: str, sample: set[tuple[int, str, uuid.UUID]] | None) -> DbFacts:
    """All database checks for one pass read this single snapshot.

    Reading `ingest_batches` and a stream table in separate statements makes an
    ordinary in-flight commit look like a partially applied batch; one
    REPEATABLE READ snapshot is what makes the checks meaningful at all.
    """
    facts = DbFacts()
    conn = await asyncpg.connect(dsn)
    try:
        tx = conn.transaction(isolation="repeatable_read", readonly=True)
        await tx.start()
        try:
            for run_id, stream, batch_id in await conn.fetch(
                "SELECT run_id, stream, batch_id FROM ingest_batches"
            ):
                facts.ledger.add((run_id, stream, batch_id))

            for stream, spec in STREAMS.items():
                table = spec["table"]
                rows = await conn.fetch(
                    f"SELECT run_id, batch_id, count(*)::bigint AS n, "
                    f"count(DISTINCT seq)::bigint AS n_seq FROM {table} GROUP BY 1, 2"
                )
                for row in rows:
                    facts.batch_counts[(row["run_id"], stream, row["batch_id"])] = (row["n"], row["n_seq"])

                wanted = (
                    [key[2] for key in sample if key[1] == stream]
                    if sample is not None
                    else [key[2] for key in facts.batch_counts if key[1] == stream]
                )
                if wanted:
                    columns = ", ".join(["id", "run_id", "batch_id", "seq", *spec["fields"]])
                    detail = await conn.fetch(
                        f"SELECT {columns} FROM {table} WHERE batch_id = ANY($1::uuid[])", wanted
                    )
                    for row in detail:
                        key = (row["run_id"], stream, row["batch_id"])
                        facts.sampled_keys.add(key)
                        record = _decode(stream, row)
                        record["seq"] = row["seq"]
                        record["id"] = row["id"]
                        facts.sampled_rows.setdefault(key, []).append(record)
                    facts.sampled_keys.update(
                        (key[0], stream, key[2]) for key in (sample or set()) if key[1] == stream
                    )

                float_cols = spec["floats"]
                offenders = await conn.fetch(
                    f"SELECT id, run_id, {', '.join(float_cols)} FROM {table} "
                    f"WHERE {_nonfinite_predicate(float_cols)} LIMIT 50"
                )
                for row in offenders:
                    for col in float_cols:
                        value = row[col]
                        if value is not None and not math.isfinite(value):
                            facts.nonfinite.append((table, row["id"], col, value))

            for row in await conn.fetch("SELECT blob_ref, size_bytes, content_type FROM blobs"):
                facts.blobs[row["blob_ref"]] = BlobRow(row["size_bytes"], row["content_type"])

            dangling = await conn.fetch(
                "SELECT f.id, f.blob_ref FROM frame_meta f "
                "LEFT JOIN blobs b ON b.blob_ref = f.blob_ref WHERE b.blob_ref IS NULL LIMIT 50"
            )
            facts.frame_refs = {
                row["blob_ref"] for row in await conn.fetch("SELECT DISTINCT blob_ref FROM frame_meta")
            }
            facts.dangling_frame_refs = [(row["id"], row["blob_ref"]) for row in dangling]
            facts.dangling_frame_total = len(facts.dangling_frame_refs)
        finally:
            await tx.rollback()
    finally:
        await conn.close()
    return facts


def gather_fs_facts(blob_root: Path, spool_root: Path) -> FsFacts:
    """Walked after the snapshot closes.

    Safe in one direction only: `app/routers/blobs.py` publishes the file with
    os.replace *before* committing the `blobs` row, and files are only ever
    added, so a row visible in the snapshot already has its file on disk. The
    reverse (every file has a row) is only asserted at quiescence.
    """
    facts = FsFacts()
    if blob_root.is_dir():
        for path in blob_root.rglob("*"):
            if not path.is_file():
                continue
            digest = path.name
            expected_parent = blob_root / digest[:2] / digest[2:4]
            if path.parent != expected_parent or not re.fullmatch(r"[0-9a-f]{64}", digest):
                facts.misplaced.append(str(path.relative_to(blob_root)))
                continue
            data = path.read_bytes()
            facts.files[digest] = (len(data), hashlib.sha256(data).hexdigest())
    if spool_root.is_dir():
        facts.spool_entries = sorted(p.name for p in spool_root.glob("spool-*"))
    return facts


# --------------------------------------------------------------------------
# checkers -- pure functions over facts, so --self-test can plant violations
# --------------------------------------------------------------------------


def _sample(rows: list[Any]) -> tuple[Any, ...]:
    return tuple(rows[:20])


def check_batch_idempotency(
    facts: DbFacts, expectations: dict[tuple[int, str, uuid.UUID], BatchExpectation]
) -> tuple[list[Violation], int]:
    """A batch_id re-sent any number of times inserts its records exactly once.

    Only the direction "ledger row present => records exactly right" is checked
    here, and it is race-free: claim_batch does not commit, so the ledger row
    and its records land in one transaction and a REPEATABLE READ snapshot sees
    both or neither. The reverse direction lives in check_no_partial_batch and
    only runs at quiescence.
    """
    check = "I1.batch_idempotency"
    wrong_count: list[Any] = []
    wrong_values: list[Any] = []
    duplicate_seq: list[Any] = []
    examined = 0

    for key in facts.ledger:
        expectation = expectations.get(key)
        if expectation is None:
            continue
        counts = facts.batch_counts.get(key)
        if counts is None:
            continue  # ledger row with no records at all -> I2
        examined += 1
        n_rows, _ = counts
        if n_rows != len(expectation.records):
            wrong_count.append(
                {"key": _key_str(key), "rows": n_rows, "expected": len(expectation.records),
                 "sends": expectation.sends}
            )
        rows = facts.sampled_rows.get(key)
        if rows is None:
            continue
        by_seq: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            by_seq[row["seq"]].append(row)
        for seq, seq_rows in sorted(by_seq.items()):
            if len(seq_rows) > 1:
                duplicate_seq.append({"key": _key_str(key), "seq": seq, "copies": len(seq_rows)})
            expected = expectation.records.get(seq)
            if expected is None:
                wrong_values.append({"key": _key_str(key), "seq": seq, "problem": "unexpected seq"})
                continue
            for name, want in expected.items():
                got = seq_rows[0].get(name)
                if not _same(got, want):
                    wrong_values.append(
                        {"key": _key_str(key), "seq": seq, "field": name, "got": got, "expected": want}
                    )
        for seq in expectation.records:
            if seq not in by_seq:
                wrong_values.append({"key": _key_str(key), "seq": seq, "problem": "missing record"})

    violations = []
    if wrong_count:
        violations.append(
            Violation(check, "batch row count differs from the one send it should hold",
                      _sample(wrong_count), len(wrong_count))
        )
    if duplicate_seq:
        violations.append(
            Violation(check, "batch holds a seq more than once (records applied twice)",
                      _sample(duplicate_seq), len(duplicate_seq))
        )
    if wrong_values:
        violations.append(
            Violation(check, "stored record differs from the record that was sent",
                      _sample(wrong_values), len(wrong_values))
        )
    return violations, examined


def check_no_partial_batch(
    facts: DbFacts,
    expectations: dict[tuple[int, str, uuid.UUID], BatchExpectation],
    quiesced: bool,
) -> tuple[list[Violation], int]:
    """A batch is all-or-nothing: no ledger row without records, no records
    without a ledger row. An empty batch is unreachable (records has
    min_length=1), so a zero-record ledger row is never a legitimate transient."""
    check = "I2.no_partial_batch"
    ledger_without_records = [
        _key_str(key) for key in sorted(facts.ledger, key=_key_str) if key not in facts.batch_counts
    ]
    records_without_ledger = [
        {"key": _key_str(key), "rows": facts.batch_counts[key][0]}
        for key in sorted(facts.batch_counts, key=_key_str)
        if key not in facts.ledger
    ]
    violations = []
    if ledger_without_records:
        violations.append(
            Violation(check, "ledger row with no records", _sample(ledger_without_records),
                      len(ledger_without_records))
        )
    if records_without_ledger:
        violations.append(
            Violation(check, "records with no ledger row", _sample(records_without_ledger),
                      len(records_without_ledger))
        )
    if quiesced:
        missing = [
            {"key": _key_str(key), "sends": exp.sends}
            for key, exp in sorted(expectations.items(), key=lambda item: _key_str(item[0]))
            if exp.acked and key not in facts.ledger
        ]
        if missing:
            violations.append(
                Violation(check, "batch acknowledged by the server but absent from the ledger",
                          _sample(missing), len(missing))
            )
    return violations, len(facts.ledger) + len(facts.batch_counts)


def check_seq_unique_in_batch(facts: DbFacts) -> tuple[list[Violation], int]:
    offenders = [
        {"key": _key_str(key), "rows": n, "distinct_seq": n_seq}
        for key, (n, n_seq) in sorted(facts.batch_counts.items(), key=lambda item: _key_str(item[0]))
        if n != n_seq
    ]
    violations = []
    if offenders:
        violations.append(
            Violation("I3.seq_unique_in_batch", "seq repeats within a batch",
                      _sample(offenders), len(offenders))
        )
    return violations, len(facts.batch_counts)


def check_finite_values(facts: DbFacts) -> tuple[list[Violation], int]:
    violations = []
    if facts.nonfinite:
        violations.append(
            Violation("I3.finite_values", "non-finite value reached storage",
                      _sample(facts.nonfinite), len(facts.nonfinite))
        )
    return violations, len(facts.blobs) + len(facts.batch_counts)


def check_blob_integrity(facts: DbFacts, fs: FsFacts, quiesced: bool) -> tuple[list[Violation], int]:
    """Content addressing makes "never overwritten with different bytes"
    equivalent to "the stored bytes still hash to the ref"."""
    check = "I4.blob_integrity"
    missing: list[Any] = []
    corrupt: list[Any] = []
    wrong_size: list[Any] = []
    for ref, row in sorted(facts.blobs.items()):
        digest = ref.removeprefix("sha256:")
        entry = fs.files.get(digest)
        if entry is None:
            missing.append({"blob_ref": ref})
            continue
        size, actual = entry
        if actual != digest:
            corrupt.append({"blob_ref": ref, "sha256_of_stored_bytes": actual})
        if size != row.size_bytes:
            wrong_size.append({"blob_ref": ref, "on_disk": size, "recorded": row.size_bytes})

    violations = []
    if missing:
        violations.append(Violation(check, "blobs row with no stored object", _sample(missing), len(missing)))
    if corrupt:
        violations.append(
            Violation(check, "stored bytes do not hash to their own blob_ref", _sample(corrupt), len(corrupt))
        )
    if wrong_size:
        violations.append(
            Violation(check, "stored size differs from blobs.size_bytes", _sample(wrong_size), len(wrong_size))
        )
    if fs.misplaced:
        violations.append(
            Violation(check, "object outside the content-addressed layout", _sample(fs.misplaced),
                      len(fs.misplaced))
        )
    if quiesced:
        orphans = [d for d in sorted(fs.files) if f"sha256:{d}" not in facts.blobs]
        if orphans:
            violations.append(
                Violation(check, "stored object with no blobs row after quiescence",
                          _sample(orphans), len(orphans))
            )
    return violations, len(facts.blobs)


def check_spool_clean(fs: FsFacts, quiesced: bool) -> tuple[list[Violation], int]:
    """In-flight PUTs legitimately hold a spool file, so emptiness is only an
    invariant once every request has finished."""
    violations = []
    if quiesced and fs.spool_entries:
        violations.append(
            Violation("I5.spool_clean", "spool files left behind after quiescence",
                      _sample(fs.spool_entries), len(fs.spool_entries))
        )
    return violations, 1


def check_frame_blob_resolves(facts: DbFacts, fs: FsFacts) -> tuple[list[Violation], int]:
    """file -> blobs row -> frame_meta row is the publish order, so a frame row
    visible in the snapshot must resolve at both levels."""
    check = "I6.frame_blob_resolves"
    violations = []
    if facts.dangling_frame_refs:
        violations.append(
            Violation(check, "frame_meta.blob_ref with no blobs row",
                      _sample(facts.dangling_frame_refs), facts.dangling_frame_total)
        )
    unresolved = [
        ref for ref in sorted(facts.frame_refs)
        if ref.removeprefix("sha256:") not in fs.files
    ]
    if unresolved:
        violations.append(
            Violation(check, "frame_meta.blob_ref names bytes that are not stored",
                      _sample(unresolved), len(unresolved))
        )
    return violations, len(facts.frame_refs)


def _key_str(key: tuple[int, str, uuid.UUID]) -> str:
    return f"run={key[0]} stream={key[1]} batch={key[2]}"


def _same(got: Any, want: Any) -> bool:
    if isinstance(got, float) and isinstance(want, float):
        return got == want or (math.isnan(got) and math.isnan(want))
    if isinstance(got, (int, float)) and isinstance(want, (int, float)):
        return float(got) == float(want)
    return got == want


# --------------------------------------------------------------------------
# query-consistency checkers (I7) and the 5xx gate (I8)
# --------------------------------------------------------------------------


def bucket_start(t: float, width: float) -> float:
    """Mirror of app/downsample.py's D2 bucket expression: floor in exact
    decimal, cast back to float once."""
    from decimal import Decimal, ROUND_FLOOR

    w = Decimal(repr(width))
    return float((Decimal(repr(t)) / w).to_integral_value(rounding=ROUND_FLOOR) * w)


def check_range_window(
    rows: list[dict[str, Any]], t_start: float | None, t_end: float | None, label: str
) -> tuple[list[Violation], int]:
    outside = [
        {"id": row.get("id"), "t": row["t"], "t_start": t_start, "t_end": t_end, "query": label}
        for row in rows
        if (t_start is not None and not row["t"] >= t_start)
        or (t_end is not None and not row["t"] <= t_end)
    ]
    violations = []
    if outside:
        violations.append(
            Violation("I7.range_window", "range query returned a row outside its window",
                      _sample(outside), len(outside))
        )
    return violations, len(rows)


def check_cross_run_filter(
    rows: list[dict[str, Any]], threshold: float, run_id: int | None
) -> tuple[list[Violation], int]:
    bad_value = [row for row in rows if not row["ttc_seconds"] < threshold]
    bad_run = [row for row in rows if run_id is not None and row["run_id"] != run_id]
    ids = [row["id"] for row in rows]
    unordered = ids != sorted(set(ids)) or len(ids) != len(set(ids))
    violations = []
    if bad_value:
        violations.append(
            Violation("I7.cross_run_filter", "cross-run filter returned a row above its threshold",
                      _sample(bad_value), len(bad_value))
        )
    if bad_run:
        violations.append(
            Violation("I7.cross_run_filter", "cross-run filter returned a row from another run",
                      _sample(bad_run), len(bad_run))
        )
    if unordered:
        violations.append(
            Violation("I7.cross_run_filter", "cross-run filter ids not strictly increasing/unique",
                      _sample(ids), len(ids))
        )
    return violations, len(rows)


def check_after_pagination(pages: list[list[dict[str, Any]]]) -> tuple[list[Violation], int]:
    seen: list[int] = []
    for page in pages:
        seen.extend(row["id"] for row in page)
    violations = []
    if seen != sorted(seen) or len(seen) != len(set(seen)):
        violations.append(
            Violation("I7.cross_run_filter", "`after` cursor repeated or reordered ids",
                      _sample(seen), len(seen))
        )
    return violations, len(seen)


def check_downsample_agrees(
    stream: str, raw: list[dict[str, Any]], buckets: list[dict[str, Any]], width: float, agg: str
) -> tuple[list[Violation], int]:
    """Bucket means/min/max must match the raw rows in the same window, `n` must
    match, and the number of bucket rows must equal the number of non-empty
    buckets. Only ever run against a sealed run, so the two responses describe
    the same data."""
    check = "I7.downsample_agrees"
    spec = STREAMS[stream]
    group_cols = spec["group"]
    numeric_cols = spec["numeric_agg"]
    grouped: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
    for row in raw:
        key = (bucket_start(row["t"], width), *(row[col] for col in group_cols))
        grouped[key].append(row)

    expected = sorted(grouped.items(), key=lambda item: item[0])
    got = sorted(
        buckets, key=lambda row: (row["t"], *(row[col] for col in group_cols))
    )
    problems: list[Any] = []
    if len(expected) != len(got):
        problems.append(
            {"problem": "bucket count", "expected": len(expected), "got": len(got), "stream": stream}
        )
    for (key, members), row in zip(expected, got):
        if not math.isclose(row["t"], key[0], rel_tol=1e-12, abs_tol=1e-12):
            problems.append({"problem": "bucket start", "expected": key[0], "got": row["t"]})
            continue
        for index, col in enumerate(group_cols):
            if row[col] != key[index + 1]:
                problems.append({"problem": f"group {col}", "expected": key[index + 1], "got": row[col]})
        if row["n"] != len(members):
            problems.append({"problem": "n", "bucket": key, "expected": len(members), "got": row["n"]})
        for col in numeric_cols:
            values = [member[col] for member in members]
            if agg == "mean":
                want = sum(values) / len(values)
                ok = math.isclose(row[col], want, rel_tol=1e-9, abs_tol=1e-12)
            elif agg == "min":
                want = min(values)
                ok = row[col] == want
            else:
                want = max(values)
                ok = row[col] == want
            if not ok:
                problems.append({"problem": f"{agg}({col})", "bucket": key, "expected": want, "got": row[col]})

    violations = []
    if problems:
        violations.append(
            Violation(check, f"downsampled {stream} disagrees with the raw rows in the same window",
                      _sample(problems), len(problems))
        )
    return violations, len(expected)


def check_decimation_is_real(
    stream: str, raw: list[dict[str, Any]], decimated: list[dict[str, Any]], width: float, agg: str
) -> tuple[list[Violation], int]:
    """Decimation returns whole, unmodified rows -- one per non-empty bucket,
    chosen deterministically by (t, id) per D6."""
    check = "I7.decimation_is_real"
    grouped: dict[float, list[dict[str, Any]]] = defaultdict(list)
    for row in raw:
        grouped[bucket_start(row["t"], width)].append(row)
    expected = []
    for key in sorted(grouped):
        members = sorted(grouped[key], key=lambda row: (row["t"], row["id"]))
        expected.append(members[0] if agg == "first" else members[-1])

    raw_by_id = {row["id"]: row for row in raw}
    problems: list[Any] = []
    if len(expected) != len(decimated):
        problems.append({"problem": "one row per non-empty bucket",
                         "expected": len(expected), "got": len(decimated)})
    for want, got in zip(expected, sorted(decimated, key=lambda row: row["t"])):
        source = raw_by_id.get(got["id"])
        if source is None:
            problems.append({"problem": "returned row is not a real raw row", "id": got.get("id")})
            continue
        if any(not _same(got[k], source[k]) for k in got if k in source):
            problems.append({"problem": "returned row was modified", "id": got["id"]})
        if got["id"] != want["id"]:
            problems.append({"problem": f"{agg} picked the wrong row",
                             "expected_id": want["id"], "got_id": got["id"]})
    violations = []
    if problems:
        violations.append(
            Violation(check, f"decimated {stream} is not the real rows it must be",
                      _sample(problems), len(problems))
        )
    return violations, len(expected)


def check_summary_matches(
    summary: dict[str, Any], expected_counts: dict[str, int]
) -> tuple[list[Violation], int]:
    problems = [
        {"stream": stream, "expected": count, "got": summary["sample_counts"].get(stream)}
        for stream, count in sorted(expected_counts.items())
        if summary["sample_counts"].get(stream) != count
    ]
    violations = []
    if problems:
        violations.append(
            Violation("I7.summary_matches", "run summary counts disagree with what was sent",
                      _sample(problems), len(problems))
        )
    return violations, len(expected_counts)


def check_no_5xx(
    responses: list[tuple[str, str, int]], examined: int | None = None
) -> tuple[list[Violation], int]:
    bad = [entry for entry in responses if entry[2] >= 500]
    violations = []
    if bad:
        violations.append(
            Violation("I8.no_5xx", "endpoint returned 5xx", _sample(bad), len(bad))
        )
    return violations, len(responses) if examined is None else examined


UNEXPECTED_TRACEBACK = re.compile(r"^(?!.*ClientDisconnect)([A-Za-z_][\w.]*(?:Error|Exception|Warning)): ", re.M)


def check_server_log(log: str) -> tuple[list[Violation], int, int]:
    """ClientDisconnect is expected whenever --abort-rate > 0; any other
    exception surfacing in the server log is a violation."""
    disconnects = log.count("starlette.requests.ClientDisconnect")
    offenders = [
        line.strip()
        for line in log.splitlines()
        if UNEXPECTED_TRACEBACK.match(line.strip()) and "ClientDisconnect" not in line
    ]
    violations = []
    if offenders:
        violations.append(
            Violation("I8.no_5xx", "unexpected exception in the server log",
                      _sample(sorted(set(offenders))), len(offenders))
        )
    return violations, disconnects, len(offenders)


# --------------------------------------------------------------------------
# workload
# --------------------------------------------------------------------------


def make_record(stream: str, rng: random.Random, seq: int, t: float) -> dict[str, Any]:
    if stream == "poses":
        record = {
            "seq": seq, "t": t,
            "x": round(rng.uniform(-100, 100), 6), "y": round(rng.uniform(-100, 100), 6),
            "z": round(rng.uniform(-10, 10), 6),
            "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0,
        }
        if rng.random() < 0.3:
            record["cov_json"] = {"diag": [0.25, 0.5, 0.125]}
        return record
    if stream == "imu":
        return {
            "seq": seq, "t": t,
            "ax": round(rng.uniform(-20, 20), 6), "ay": round(rng.uniform(-20, 20), 6),
            "az": round(rng.uniform(-20, 20), 6), "gx": round(rng.uniform(-5, 5), 6),
            "gy": round(rng.uniform(-5, 5), 6), "gz": round(rng.uniform(-5, 5), 6),
        }
    if stream == "ttc":
        record = {
            "seq": seq, "t": t,
            "object_id": f"obj-{rng.randrange(4)}",
            "ttc_seconds": round(rng.uniform(0.1, 10.0), 6),
        }
        if rng.random() < 0.3:
            record["bbox_json"] = {"x": 1.5, "y": 2.5, "w": 3.0, "h": 4.0}
        return record
    if stream == "fpga_metrics":
        return {
            "seq": seq, "t": t,
            "stage": rng.choice(["rectify", "warp", "match"]),
            "latency_us": round(rng.uniform(10, 5000), 6),
            "throughput_mbps": round(rng.uniform(1, 900), 6),
        }
    raise ValueError(stream)


def expected_fields(stream: str, record: dict[str, Any]) -> dict[str, Any]:
    """The stored shape of a submitted record: every column the harness can
    predict, with the schema's defaults filled in for omitted optionals."""
    spec = STREAMS[stream]
    out: dict[str, Any] = {}
    for name in spec["fields"]:
        value = record.get(name)
        if name in spec["floats"] and value is not None:
            value = float(value)
        out[name] = value
    return out


@dataclass
class SealedRun:
    run_id: int
    counts: dict[str, int]
    imu_width: float = 0.1
    pose_width: float = 0.1


class Harness:
    def __init__(self, scratch: Scratch, args: argparse.Namespace) -> None:
        self.scratch = scratch
        self.args = args
        self.stats = Stats()
        self.expectations: dict[tuple[int, str, uuid.UUID], BatchExpectation] = {}
        self.responses: dict[tuple[int, str, uuid.UUID], Counter] = defaultdict(Counter)
        self.run_ids: list[int] = []
        self.sealed: list[SealedRun] = []
        self.sent_keys: list[tuple[int, str, uuid.UUID]] = []
        self.payload_pool: list[bytes] = []
        self.bad_responses: list[tuple[str, str, int]] = []
        self.must_not_exist: set[tuple[int, str, uuid.UUID]] = set()
        self.blob_content_types: dict[str, set[str]] = {}
        self.observed_content_types: dict[str, str] = {}
        self.response_count = 0
        self.client: httpx.AsyncClient | None = None
        self.stop = asyncio.Event()

    # -- http -------------------------------------------------------------

    async def request(self, method: str, path: str, **kwargs: Any) -> httpx.Response | None:
        assert self.client is not None
        try:
            response = await self.client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            self.stats.outcomes[f"transport:{type(exc).__name__}"] += 1
            return None
        self.response_count += 1
        bucket = f"{response.status_code // 100}xx"
        self.stats.outcomes[bucket] += 1
        if response.status_code >= 500:
            self.bad_responses.append((method, path, response.status_code))
        return response

    # -- setup ------------------------------------------------------------

    async def create_run(self, platform: str) -> int:
        response = await self.request(
            "POST", "/runs", json={"platform": platform, "source_type": "sim", "git_commit": "soak"}
        )
        if response is None or response.status_code != 201:
            raise RuntimeError(f"could not create run: {response and response.text}")
        return response.json()["id"]

    async def send_batch(
        self, run_id: int, stream: str, records: list[dict[str, Any]], copies: int = 1
    ) -> tuple[int, str, uuid.UUID]:
        batch_id = uuid.uuid4()
        key = (run_id, stream, batch_id)
        self.expectations[key] = BatchExpectation(
            run_id=run_id,
            stream=stream,
            batch_id=batch_id,
            records={record["seq"]: expected_fields(stream, record) for record in records},
        )
        body = {"batch_id": str(batch_id), "records": records}
        await self._post_batch(key, body, copies)
        self.sent_keys.append(key)
        return key

    async def _post_batch(self, key: tuple[int, str, uuid.UUID], body: dict[str, Any], copies: int) -> None:
        run_id, stream, _ = key
        path = f"/runs/{run_id}/{STREAMS[stream]['path']}"
        expectation = self.expectations[key]
        expectation.sends += copies
        results = await asyncio.gather(*[self.request("POST", path, json=body) for _ in range(copies)])
        for response in results:
            if response is None:
                expectation.unknown = True
                self.responses[key]["unknown"] += 1
                continue
            if response.status_code == 202:
                expectation.acked = True
                self.responses[key][response.json().get("status", "?")] += 1
            else:
                expectation.unknown = True
                self.responses[key][f"http-{response.status_code}"] += 1

    async def build_sealed_run(self, index: int, rng: random.Random) -> SealedRun:
        """Written once with a fully-known workload, then frozen: I7's
        raw-vs-downsampled comparisons need two responses that describe the same
        data, which is impossible on a run that is still being written."""
        run_id = await self.create_run(f"sealed-{index}")
        counts: dict[str, int] = {}

        # D2 boundary: t = 0.3 / 0.7 with bucket_seconds=0.1 must land in their
        # own buckets, which the naive double-precision expression gets wrong.
        imu_ts = [round(0.05 * i, 2) for i in range(40)] + [0.3, 0.7, -0.05]
        imu = [make_record("imu", rng, seq, t) for seq, t in enumerate(imu_ts)]
        await self.send_batch(run_id, "imu", imu)
        counts["imu"] = len(imu)

        # deliberate ties on t, so D6's (t, id) tiebreak is exercised
        pose_ts = [round(0.05 * i, 2) for i in range(20)] + [0.35, 0.35, 0.35, -0.05]
        poses = [make_record("poses", rng, seq, t) for seq, t in enumerate(pose_ts)]
        await self.send_batch(run_id, "poses", poses)
        counts["poses"] = len(poses)

        ttc = [
            {**make_record("ttc", rng, seq, round(0.05 * (seq // 2), 2)), "object_id": f"obj-{seq % 2}"}
            for seq in range(24)
        ]
        await self.send_batch(run_id, "ttc", ttc)
        counts["ttc"] = len(ttc)

        fpga = [
            {**make_record("fpga_metrics", rng, seq, round(0.05 * (seq // 2), 2)),
             "stage": ["rectify", "warp"][seq % 2]}
            for seq in range(24)
        ]
        await self.send_batch(run_id, "fpga_metrics", fpga)
        counts["fpga_metrics"] = len(fpga)

        frames = []
        for seq in range(6):
            payload = f"sealed-{index}-frame-{seq}".encode() * 8
            ref = await self.put_blob(payload)
            frames.append({"seq": seq, "t": round(0.2 * seq, 2), "blob_ref": ref,
                           "width": 640, "height": 480, "exposure_ms": 12.5,
                           "frame_path": f"/data/{index}/{seq}.jpg"})
        await self.send_batch(run_id, "frames", frames)
        counts["frames"] = len(frames)
        return SealedRun(run_id=run_id, counts=counts)

    # -- blob helpers -----------------------------------------------------

    async def put_blob(self, payload: bytes, copies: int = 1) -> str:
        ref = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        results = await asyncio.gather(
            *[
                self.request("PUT", f"/blobs/{ref}", content=payload,
                             headers={"Content-Type": "application/octet-stream"})
                for _ in range(copies)
            ]
        )
        for response in results:
            if response is not None and response.status_code not in (204,):
                self.stats.outcomes[f"blob-put-{response.status_code}"] += 1
        return ref

    # -- operations -------------------------------------------------------

    async def op_ingest(self, rng: random.Random) -> None:
        run_id = rng.choice(self.run_ids)
        stream = rng.choice(["poses", "imu", "ttc", "fpga_metrics"])
        count = rng.randrange(1, 26)
        base = round(rng.uniform(-1.0, 600.0), 6)
        records = [make_record(stream, rng, seq, round(base + seq * 0.01, 6)) for seq in range(count)]
        # A concurrent duplicate is the race; a later replay is only a replay.
        copies = rng.randrange(2, 5) if rng.random() < self.args.retry_rate else 1
        await self.send_batch(run_id, stream, records, copies=copies)
        self.stats.ops["ingest"] += 1
        if copies > 1:
            self.stats.ops["retry-concurrent"] += 1

    async def op_retry(self, rng: random.Random) -> None:
        if rng.random() >= self.args.retry_rate or not self.sent_keys:
            await self.op_ingest(rng)
            return
        key = rng.choice(self.sent_keys[-2000:])
        expectation = self.expectations[key]
        records = [
            {"seq": seq, **{name: value for name, value in fields.items() if value is not None}}
            for seq, fields in sorted(expectation.records.items())
        ]
        body = {"batch_id": str(key[2]), "records": records}
        await self._post_batch(key, body, rng.randrange(1, 3))
        self.stats.ops["retry"] += 1

    async def op_blob(self, rng: random.Random) -> None:
        """Concurrent identical-byte PUTs, deliberately with different content
        types, overlapped with GET/HEAD so the publish window is exercised."""
        if self.payload_pool and rng.random() < self.args.dup_blob_rate:
            payload = rng.choice(self.payload_pool)
            copies = rng.randrange(2, 5)
            self.stats.ops["blob-duplicate"] += 1
        else:
            payload = bytes(rng.randrange(256) for _ in range(rng.randrange(16, self.args.blob_max_bytes)))
            copies = 1
            self.payload_pool.append(payload)
            if len(self.payload_pool) > 64:
                self.payload_pool.pop(0)

        ref = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        content_types = ["image/jpeg", "image/png", "text/plain"]
        puts = [
            self.request("PUT", f"/blobs/{ref}", content=payload,
                         headers={"Content-Type": content_types[index % len(content_types)]})
            for index in range(copies)
        ]
        reads = [self.request("GET", f"/blobs/{ref}"), self.request("HEAD", f"/blobs/{ref}")]
        results = await asyncio.gather(*puts, *reads)
        self.stats.ops["blob"] += 1
        racing_get = results[copies]
        if racing_get is not None and racing_get.status_code == 200:
            if racing_get.headers.get("content-type") == "application/octet-stream":
                # No PUT sent that type, so the object was readable before its
                # blobs row was visible -- the I4b publish window (observation).
                self.stats.outcomes["blob-read-before-metadata"] += 1
        for response in results[:copies]:
            if response is not None and response.status_code != 204:
                self.stats.outcomes[f"blob-put-{response.status_code}"] += 1
        if copies > 1:
            self.blob_content_types[ref] = {
                content_types[index % len(content_types)] for index in range(copies)
            }

        settled = await self.request("GET", f"/blobs/{ref}")
        if settled is not None and settled.status_code == 200:
            if hashlib.sha256(settled.content).hexdigest() != ref.removeprefix("sha256:"):
                self.stats.violations.append(
                    Violation("I4.blob_integrity",
                              "GET /blobs returned bytes that do not hash to the ref", (ref,), 1)
                )
            self.observed_content_types[ref] = settled.headers.get("content-type", "")

    async def op_frames(self, rng: random.Random) -> None:
        run_id = rng.choice(self.run_ids)
        if rng.random() < 0.1:
            # The frames router claims the batch and only then rejects on the
            # missing blob, relying on the session closing without a commit to
            # roll the ledger insert back. I2 covers the outcome; this asserts
            # the response and remembers the key so nothing may appear for it.
            ref = f"sha256:{hashlib.sha256(str(uuid.uuid4()).encode()).hexdigest()}"
            batch_id = uuid.uuid4()
            body = {
                "batch_id": str(batch_id),
                "records": [{"seq": 0, "t": 1.0, "blob_ref": ref, "width": 8, "height": 8}],
            }
            response = await self.request("POST", f"/runs/{run_id}/frames", json=body)
            self.stats.ops["frames-missing-blob"] += 1
            self.must_not_exist.add((run_id, "frames", batch_id))
            if response is not None and response.status_code != 422:
                self.stats.violations.append(
                    Violation("I6.frame_blob_resolves",
                              "frame batch naming an unknown blob was not rejected with 422",
                              ((run_id, str(batch_id), response.status_code),), 1)
                )
            return
        records = []
        for seq in range(rng.randrange(1, 5)):
            payload = bytes(rng.randrange(256) for _ in range(rng.randrange(16, 512)))
            ref = f"sha256:{hashlib.sha256(payload).hexdigest()}"
            await self.request("PUT", f"/blobs/{ref}", content=payload,
                               headers={"Content-Type": "image/jpeg"})
            records.append({"seq": seq, "t": round(rng.uniform(0, 600), 6), "blob_ref": ref,
                            "width": 640, "height": 480, "exposure_ms": 10.0,
                            "frame_path": f"/data/{seq}.jpg"})
        copies = rng.randrange(2, 4) if rng.random() < self.args.retry_rate else 1
        await self.send_batch(run_id, "frames", records, copies=copies)
        self.stats.ops["frames"] += 1

    REJECT_BODIES: list[tuple[str, dict]] = [
        ("imu", {"records": [{"seq": 0, "t": float("nan"), "ax": 0.0, "ay": 0.0, "az": 0.0,
                              "gx": 0.0, "gy": 0.0, "gz": 0.0}]}),
        ("imu", {"records": [{"seq": 0, "t": 1.0, "ax": float("inf"), "ay": 0.0, "az": 0.0,
                              "gx": 0.0, "gy": 0.0, "gz": 0.0}]}),
        ("ttc", {"records": [{"seq": 0, "t": 1.0, "object_id": "a\u0000b", "ttc_seconds": 1.0}]}),
        ("ttc", {"records": [{"seq": 2 ** 40, "t": 1.0, "object_id": "a", "ttc_seconds": 1.0}]}),
        ("poses", {"records": [{"seq": 0, "t": 1.0, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0,
                                "qx": 0.0, "qy": 0.0, "qz": 0.0,
                                "cov_json": {"a": float("inf")}}]}),
        ("imu", {"records": []}),
    ]

    async def op_reject(self, rng: random.Random) -> None:
        """Non-finite values, NUL text, oversize integers and empty batches must
        be refused at the boundary and must leave nothing behind. The absence is
        asserted for that exact batch_id, never as a global row count."""
        run_id = rng.choice(self.run_ids)
        stream, template = rng.choice(self.REJECT_BODIES)
        batch_id = uuid.uuid4()
        body = {"batch_id": str(batch_id), **template}
        response = await self.request(
            "POST", f"/runs/{run_id}/{STREAMS[stream]['path']}",
            content=json.dumps(body, allow_nan=True).encode(),
            headers={"Content-Type": "application/json"},
        )
        self.stats.ops["reject"] += 1
        self.must_not_exist.add((run_id, stream, batch_id))
        if response is not None and not 400 <= response.status_code < 500:
            self.stats.violations.append(
                Violation("I3.finite_values", "unstorable payload was not rejected",
                          ((stream, response.status_code, response.text[:200]),), 1)
            )

    async def op_patch(self, rng: random.Random) -> None:
        """PATCH and a live summary of the same run, concurrently with ingest.
        Driven for I8; nothing about the summary's cross-statement consistency
        is asserted, because build_run_summary reads on READ COMMITTED."""
        run_id = rng.choice(self.run_ids)
        payload: dict[str, Any] = {}
        if rng.random() < 0.5:
            payload["ground_truth_end_pose_json"] = {"x": 1.0, "y": 2.0, "z": 3.0}
        else:
            payload["mark_ended"] = True
        await asyncio.gather(
            self.request("PATCH", f"/runs/{run_id}", json=payload),
            self.request("GET", f"/runs/{run_id}/summary"),
            self.request("GET", "/runs", params={"source_type": "sim"}),
        )
        self.stats.ops["patch"] += 1

    async def op_abort(self, rng: random.Random) -> None:
        """Disconnect mid-upload: the spool file must still be cleaned up."""
        payload = bytes(rng.randrange(256) for _ in range(4096))
        ref = f"sha256:{hashlib.sha256(payload).hexdigest()}"
        self.stats.ops["abort"] += 1
        self.stats.outcomes["aborted"] += 1
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", self.scratch.port)
        except OSError:
            return
        crlf = "\r\n"
        header = (
            f"PUT /blobs/{ref} HTTP/1.1{crlf}"
            f"Host: 127.0.0.1{crlf}"
            f"X-API-Key: {self.scratch.api_key}{crlf}"
            f"Content-Type: application/octet-stream{crlf}"
            f"Content-Length: {len(payload)}{crlf}{crlf}"
        ).encode()
        writer.write(header + payload[:64])
        with contextlib.suppress(OSError):
            await writer.drain()
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()

    async def op_query(self, rng: random.Random) -> None:
        self.stats.ops["query"] += 1
        run_id = rng.choice(self.run_ids)
        stream = rng.choice(list(STREAMS))
        t_start = round(rng.uniform(-2, 300), 4)
        t_end = round(t_start + rng.uniform(0, 300), 4)
        response = await self.request(
            "GET", f"/runs/{run_id}/{STREAMS[stream]['path']}",
            params={"t_start": t_start, "t_end": t_end},
        )
        if response is not None and response.status_code == 200:
            self._record("I7.range_window", check_range_window(response.json(), t_start, t_end, f"{stream} range"))

        threshold = round(rng.uniform(0.5, 9.0), 4)
        params: dict[str, Any] = {"ttc_seconds_lt": threshold}
        scoped = rng.random() < 0.5
        if scoped:
            params["run_id"] = run_id
        response = await self.request("GET", "/ttc", params=params)
        if response is not None and response.status_code == 200:
            self._record("I7.cross_run_filter", check_cross_run_filter(response.json(), threshold, run_id if scoped else None))

        if self.sealed:
            await self.check_sealed(rng.choice(self.sealed), rng)

    async def check_sealed(self, sealed: SealedRun, rng: random.Random) -> None:
        """Every comparison of two responses lives here, against a run nothing
        writes to any more -- otherwise ordinary concurrency reads as
        disagreement between the raw and the reduced answer."""
        width = rng.choice([0.1, 0.05, 0.2])
        for stream in ("imu", "ttc", "fpga_metrics"):
            raw = await self.request("GET", f"/runs/{sealed.run_id}/{STREAMS[stream]['path']}")
            if raw is None or raw.status_code != 200:
                continue
            agg = rng.choice(["mean", "min", "max"])
            bucketed = await self.request(
                "GET", f"/runs/{sealed.run_id}/{STREAMS[stream]['path']}",
                params={"bucket_seconds": width, "agg": agg},
            )
            if bucketed is not None and bucketed.status_code == 200:
                self._record("I7.downsample_agrees", check_downsample_agrees(stream, raw.json(), bucketed.json(), width, agg))

        for stream in ("poses", "imu", "frames"):
            raw = await self.request("GET", f"/runs/{sealed.run_id}/{STREAMS[stream]['path']}")
            if raw is None or raw.status_code != 200:
                continue
            agg = rng.choice(["first", "last"])
            params = {"bucket_seconds": width, "agg": agg}
            decimated = await self.request(
                "GET", f"/runs/{sealed.run_id}/{STREAMS[stream]['path']}", params=params
            )
            if decimated is None or decimated.status_code != 200:
                continue
            self._record("I7.decimation_is_real", check_decimation_is_real(stream, raw.json(), decimated.json(), width, agg))
            repeat = await self.request(
                "GET", f"/runs/{sealed.run_id}/{STREAMS[stream]['path']}", params=params
            )
            if repeat is not None and repeat.status_code == 200 and repeat.json() != decimated.json():
                self.stats.violations.append(
                    Violation("I7.decimation_is_real",
                              "identical decimation queries returned different rows (D6)",
                              ((stream, agg, width),), 1)
                )

        # Paging completeness is only well defined where the row set is fixed.
        pages: list[list[dict[str, Any]]] = []
        after: int | None = None
        while True:
            page_params: dict[str, Any] = {"ttc_seconds_lt": 1e9, "run_id": sealed.run_id}
            if after is not None:
                page_params["after"] = after
            response = await self.request("GET", "/ttc", params=page_params)
            if response is None or response.status_code != 200:
                break
            page = response.json()
            if not page:
                break
            pages.append(page)
            after = page[-1]["id"]
            if len(pages) > 8:
                break
        if pages:
            self._record("I7.cross_run_filter", check_after_pagination(pages))
            total = sum(len(page) for page in pages)
            if total != sealed.counts["ttc"]:
                self.stats.violations.append(
                    Violation("I7.cross_run_filter",
                              "paging a sealed run did not return exactly its rows",
                              ((sealed.run_id, total, sealed.counts["ttc"]),), 1)
                )

        response = await self.request("GET", f"/runs/{sealed.run_id}/summary")
        if response is not None and response.status_code == 200:
            self._record("I7.summary_matches", check_summary_matches(response.json(), sealed.counts))

    ADVERSARIAL_PARAMS: list[dict[str, Any]] = [
        {"t_start": "nan"}, {"t_end": "inf"}, {"t_start": "-inf", "t_end": "inf"},
        {"t_start": 1e308, "t_end": -1e308}, {"t_start": 5, "t_end": 1},
        {"bucket_seconds": 0, "agg": "mean"}, {"bucket_seconds": -1, "agg": "mean"},
        {"bucket_seconds": 1e-300, "agg": "first"}, {"bucket_seconds": 1e300, "agg": "last"},
        {"bucket_seconds": "nan", "agg": "mean"}, {"bucket_seconds": "inf", "agg": "min"},
        {"bucket_seconds": 0.1}, {"agg": "mean"}, {"bucket_seconds": 0.1, "agg": ""},
        {"bucket_seconds": 0.1, "agg": "MEAN"}, {"bucket_seconds": 0.1, "agg": "median"},
        {"bucket_seconds": 0.1, "agg": "first", "limit": 0},
        {"bucket_seconds": 0.1, "agg": "first", "limit": -1},
        {"bucket_seconds": 0.1, "agg": "first", "limit": 50001},
        {"bucket_seconds": 0.1, "agg": "first", "limit": 2 ** 63},
        {"limit": "abc"}, {"t_start": "abc"},
        {"bucket_seconds": 1e-9, "agg": "mean", "limit": 50000},
        {"bucket_seconds": 1e-9, "agg": "first"},
    ]

    ADVERSARIAL_REFS = [
        "sha256:" + "g" * 64, "sha256:" + "A" * 64, "sha256:abc", "not-a-ref",
        "sha256:" + "a" * 63, "sha256:" + "a" * 65, "sha256:" + "a" * 64, "sha256:", "%2e%2e",
    ]

    async def op_adversarial(self, rng: random.Random) -> None:
        self.stats.ops["adversarial"] += 1
        stream = rng.choice(list(STREAMS))
        run_id = rng.choice([*self.run_ids, 2 ** 31, -(2 ** 63), 0, -1])
        await self.request(
            "GET", f"/runs/{run_id}/{STREAMS[stream]['path']}", params=rng.choice(self.ADVERSARIAL_PARAMS)
        )
        await self.request("GET", "/ttc", params=rng.choice([
            {"ttc_seconds_lt": "nan"}, {"ttc_seconds_lt": "inf"}, {"ttc_seconds_lt": -1e308},
            {"ttc_seconds_lt": 1.0, "after": 2 ** 63}, {"ttc_seconds_lt": 1.0, "after": -(2 ** 63) - 1},
            {"ttc_seconds_lt": 1.0, "run_id": 2 ** 31}, {"ttc_seconds_lt": "abc"},
        ]))
        await self.request("GET", "/runs", params=rng.choice([
            {"after": 2 ** 31}, {"after": "abc"}, {"platform": " "}, {"source_type": "nope"},
        ]))
        await self.request("GET", f"/runs/{rng.choice(self.run_ids)}/summary")
        bad_ref = rng.choice(self.ADVERSARIAL_REFS)
        await self.request("GET", f"/blobs/{bad_ref}")
        await self.request("HEAD", f"/blobs/{bad_ref}")

    def _record(self, name: str, result: tuple[list[Violation], int]) -> None:
        violations, examined = result
        self.stats.violations.extend(violations)
        self.stats.checks_run[name] += 1
        self.stats.checks_examined[name] += examined

    OPS = [
        ("ingest", 34), ("retry", 18), ("blob", 12), ("frames", 10),
        ("query", 12), ("adversarial", 6), ("reject", 3), ("patch", 3),
    ]

    async def worker(self, index: int) -> None:
        rng = random.Random(self.args.seed * 100003 + index)
        kinds = [name for name, _ in self.OPS]
        weights = [weight for _, weight in self.OPS]
        handlers = {
            "ingest": self.op_ingest, "retry": self.op_retry, "blob": self.op_blob,
            "frames": self.op_frames, "query": self.op_query, "adversarial": self.op_adversarial,
            "reject": self.op_reject, "patch": self.op_patch,
        }
        while not self.stop.is_set():
            kind = rng.choices(kinds, weights=weights)[0]
            try:
                await handlers[kind](rng)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - a harness bug must not look like a clean run
                self.stats.outcomes[f"harness-error:{type(exc).__name__}"] += 1
                if self.args.verbose:
                    print(f"  worker {index} {kind}: {type(exc).__name__}: {exc}", file=sys.stderr)
            await asyncio.sleep(0)


    # -- invariant passes -------------------------------------------------

    async def run_check_pass(self, quiesced: bool) -> int:
        """One pass: one REPEATABLE READ snapshot, one filesystem walk, every
        checker."""
        sample: set[tuple[int, str, uuid.UUID]] | None = None
        if not quiesced:
            keys = list(self.expectations)
            picker = random.Random(self.args.seed + self.stats.passes)
            sample = set(picker.sample(keys, min(len(keys), self.args.check_batch_sample)))
        facts = await gather_db_facts(self.scratch.db_dsn, sample)
        fs = gather_fs_facts(self.scratch.blob_root, self.scratch.spool_root)
        self.stats.spool_max_in_flight = max(self.stats.spool_max_in_flight, len(fs.spool_entries))

        before = len(self.stats.violations)
        self._record("I1.batch_idempotency", check_batch_idempotency(facts, self.expectations))
        self._record("I2.no_partial_batch", check_no_partial_batch(facts, self.expectations, quiesced))
        self._record("I2.no_partial_batch", check_rejected_left_nothing(facts, self.must_not_exist))
        self._record("I3.seq_unique_in_batch", check_seq_unique_in_batch(facts))
        self._record("I3.finite_values", check_finite_values(facts))
        self._record("I4.blob_integrity", check_blob_integrity(facts, fs, quiesced))
        self._record("I5.spool_clean", check_spool_clean(fs, quiesced))
        self._record("I6.frame_blob_resolves", check_frame_blob_resolves(facts, fs))
        self._record("I8.no_5xx", check_no_5xx(self.bad_responses, self.response_count))
        if quiesced:
            self._record("I1.batch_idempotency",
                         check_idempotency_responses(self.responses, self.expectations))
        self.stats.passes += 1
        return len(self.stats.violations) - before

    async def checker_loop(self) -> None:
        while not self.stop.is_set():
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=self.args.check_interval_seconds)
                return
            except asyncio.TimeoutError:
                pass
            try:
                new = await self.run_check_pass(quiesced=False)
            except Exception as exc:  # noqa: BLE001
                self.stats.outcomes[f"check-error:{type(exc).__name__}"] += 1
                continue
            if new and self.args.fail_fast:
                self.stop.set()
                return


def check_rejected_left_nothing(
    facts: DbFacts, rejected: set[tuple[int, str, uuid.UUID]]
) -> tuple[list[Violation], int]:
    """A refused batch must leave neither a ledger row nor records -- asserted
    for that exact (run_id, stream, batch_id), not as a global row count."""
    offenders = [
        {"key": _key_str(key),
         "ledger": key in facts.ledger,
         "rows": facts.batch_counts.get(key, (0, 0))[0]}
        for key in sorted(rejected, key=_key_str)
        if key in facts.ledger or key in facts.batch_counts
    ]
    violations = []
    if offenders:
        violations.append(
            Violation("I2.no_partial_batch", "a rejected batch left rows behind",
                      _sample(offenders), len(offenders))
        )
    return violations, len(rejected)


def check_idempotency_responses(
    responses: dict[tuple[int, str, uuid.UUID], Counter],
    expectations: dict[tuple[int, str, uuid.UUID], BatchExpectation],
) -> tuple[list[Violation], int]:
    """Across every send of one batch_id, exactly one response says `accepted`.

    A cardinality, never a per-request role: when k identical POSTs race,
    Postgres does not privilege whichever one the harness called the original,
    so a retry legitimately wins the ledger insert and the original returns
    `duplicate`.
    """
    multiple: list[Any] = []
    none_accepted: list[Any] = []
    for key, counter in responses.items():
        expectation = expectations.get(key)
        if expectation is None:
            continue
        accepted = counter.get("accepted", 0)
        unknown = sum(count for name, count in counter.items() if name not in {"accepted", "duplicate"})
        if accepted > 1:
            multiple.append({"key": _key_str(key), "accepted": accepted, "sends": expectation.sends})
        if accepted == 0 and unknown == 0 and expectation.acked:
            none_accepted.append({"key": _key_str(key), "responses": dict(counter)})
    violations = []
    if multiple:
        violations.append(
            Violation("I1.batch_idempotency", "a batch_id was accepted more than once",
                      _sample(multiple), len(multiple))
        )
    if none_accepted:
        violations.append(
            Violation("I1.batch_idempotency", "every send of a batch reported duplicate; none applied it",
                      _sample(none_accepted), len(none_accepted))
        )
    return violations, len(responses)


# --------------------------------------------------------------------------
# negative control: deliberately injected faults
# --------------------------------------------------------------------------


async def _pick_batch(conn: asyncpg.Connection, minimum_rows: int = 1) -> tuple[int, uuid.UUID] | None:
    row = await conn.fetchrow(
        "SELECT run_id, batch_id FROM poses GROUP BY 1, 2 HAVING count(*) >= $1 LIMIT 1", minimum_rows
    )
    return (row["run_id"], row["batch_id"]) if row else None


POSE_COLUMNS = "run_id, t, x, y, z, qw, qx, qy, qz, cov_json, batch_id, seq"


async def fault_dup_records(harness: Harness, conn: asyncpg.Connection) -> str:
    picked = await _pick_batch(conn)
    if picked is None:
        raise RuntimeError("no pose batch to duplicate")
    # id and received_at are defaulted, so the copies get their own primary key.
    await conn.execute(
        f"INSERT INTO poses ({POSE_COLUMNS}) SELECT {POSE_COLUMNS} FROM poses WHERE batch_id = $1",
        picked[1],
    )
    return f"duplicated every record of batch {picked[1]}"


async def fault_truncate_batch(harness: Harness, conn: asyncpg.Connection) -> str:
    picked = await _pick_batch(conn, minimum_rows=2)
    if picked is None:
        raise RuntimeError("no multi-record pose batch to truncate")
    await conn.execute(
        "DELETE FROM poses WHERE batch_id = $1 AND seq = "
        "(SELECT max(seq) FROM poses WHERE batch_id = $1)",
        picked[1],
    )
    return f"deleted the last record of batch {picked[1]}"


async def fault_mutate_record(harness: Harness, conn: asyncpg.Connection) -> str:
    picked = await _pick_batch(conn)
    if picked is None:
        raise RuntimeError("no pose batch to mutate")
    await conn.execute(
        "UPDATE poses SET x = x + 1234.5 WHERE batch_id = $1 AND seq = "
        "(SELECT min(seq) FROM poses WHERE batch_id = $1)",
        picked[1],
    )
    return f"changed x on one record of batch {picked[1]}"


async def fault_orphan_ledger(harness: Harness, conn: asyncpg.Connection) -> str:
    picked = await _pick_batch(conn)
    if picked is None:
        raise RuntimeError("no pose batch")
    await conn.execute("DELETE FROM poses WHERE batch_id = $1", picked[1])
    return f"deleted every record of batch {picked[1]}, keeping its ledger row"


async def fault_orphan_records(harness: Harness, conn: asyncpg.Connection) -> str:
    picked = await _pick_batch(conn)
    if picked is None:
        raise RuntimeError("no pose batch")
    await conn.execute(
        "DELETE FROM ingest_batches WHERE batch_id = $1 AND stream = 'poses'", picked[1]
    )
    return f"deleted the ledger row of batch {picked[1]}, keeping its records"


async def fault_dup_seq(harness: Harness, conn: asyncpg.Connection) -> str:
    picked = await _pick_batch(conn)
    if picked is None:
        raise RuntimeError("no pose batch")
    await conn.execute(
        f"INSERT INTO poses ({POSE_COLUMNS}) SELECT {POSE_COLUMNS} FROM poses "
        "WHERE batch_id = $1 ORDER BY seq LIMIT 1",
        picked[1],
    )
    return f"inserted a second copy of one seq in batch {picked[1]}"


async def fault_nan_t(harness: Harness, conn: asyncpg.Connection) -> str:
    row = await conn.fetchrow("SELECT id, run_id FROM poses LIMIT 1")
    if row is None:
        raise RuntimeError("no pose row")
    await conn.execute("UPDATE poses SET t = 'NaN'::float8 WHERE id = $1", row["id"])
    # I8 is defined over observed responses, so the injector issues the read
    # itself rather than assuming the load phase happened to cover this run.
    response = await harness.request("GET", f"/runs/{row['run_id']}/poses")
    status = response.status_code if response is not None else "no response"
    return f"set t = NaN on pose {row['id']}; GET /runs/{row['run_id']}/poses -> {status}"


async def fault_corrupt_blob(harness: Harness, conn: asyncpg.Connection) -> str:
    path = _some_blob(harness)
    with path.open("ab") as handle:
        handle.write(b"x")
    return f"appended a byte to {path.name}"


async def fault_shrink_blob(harness: Harness, conn: asyncpg.Connection) -> str:
    path = _some_blob(harness)
    data = path.read_bytes()
    path.write_bytes(data[:-1] if len(data) > 1 else b"")
    return f"truncated {path.name}"


async def fault_delete_blob_file(harness: Harness, conn: asyncpg.Connection) -> str:
    path = _some_blob(harness)
    path.unlink()
    return f"deleted the stored object {path.name}"


async def fault_spool_leak(harness: Harness, conn: asyncpg.Connection) -> str:
    path = harness.scratch.spool_root / f"spool-{uuid.uuid4()}"
    path.write_bytes(b"leaked")
    return f"planted {path.name} in the spool root"


async def fault_dangling_frame_ref(harness: Harness, conn: asyncpg.Connection) -> str:
    row = await conn.fetchrow("SELECT id FROM frame_meta LIMIT 1")
    if row is None:
        raise RuntimeError("no frame_meta row")
    await conn.execute(
        "UPDATE frame_meta SET blob_ref = $1 WHERE id = $2", "sha256:" + "0" * 64, row["id"]
    )
    return f"pointed frame_meta {row['id']} at a blob that does not exist"


def _some_blob(harness: Harness) -> Path:
    for path in sorted(harness.scratch.blob_root.rglob("*")):
        if path.is_file():
            return path
    raise RuntimeError("no stored blob to damage")


FAULTS: dict[str, tuple[str, Any]] = {
    "dup-records": ("I1.batch_idempotency", fault_dup_records),
    "truncate-batch": ("I1.batch_idempotency", fault_truncate_batch),
    "mutate-record": ("I1.batch_idempotency", fault_mutate_record),
    "orphan-ledger": ("I2.no_partial_batch", fault_orphan_ledger),
    "orphan-records": ("I2.no_partial_batch", fault_orphan_records),
    "dup-seq": ("I3.seq_unique_in_batch", fault_dup_seq),
    "nan-t": ("I3.finite_values", fault_nan_t),
    "corrupt-blob": ("I4.blob_integrity", fault_corrupt_blob),
    "shrink-blob": ("I4.blob_integrity", fault_shrink_blob),
    "delete-blob-file": ("I4.blob_integrity", fault_delete_blob_file),
    "spool-leak": ("I5.spool_clean", fault_spool_leak),
    "dangling-frame-ref": ("I6.frame_blob_resolves", fault_dangling_frame_ref),
}


# --------------------------------------------------------------------------
# --self-test: every checker fed a planted violation, plus a clean control
# --------------------------------------------------------------------------

SELFTEST_BYTES = b"abc"
SELFTEST_DIGEST = hashlib.sha256(SELFTEST_BYTES).hexdigest()
SELFTEST_REF = f"sha256:{SELFTEST_DIGEST}"


def _pose_row(seq: int, x: float) -> dict[str, Any]:
    return {"id": 100 + seq, "seq": seq, "t": 0.1 * seq, "x": x, "y": 0.0, "z": 0.0,
            "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0, "cov_json": None}


def _baseline() -> tuple[Any, ...]:
    key = (1, "poses", uuid.UUID(int=1))
    expectation = BatchExpectation(
        run_id=1, stream="poses", batch_id=key[2],
        records={seq: {name: value for name, value in _pose_row(seq, float(seq)).items()
                       if name not in {"id", "seq"}} for seq in (0, 1)},
        sends=2, acked=True,
    )
    facts = DbFacts(
        ledger={key},
        batch_counts={key: (2, 2)},
        sampled_rows={key: [_pose_row(0, 0.0), _pose_row(1, 1.0)]},
        sampled_keys={key},
        blobs={SELFTEST_REF: BlobRow(len(SELFTEST_BYTES), "image/jpeg")},
        frame_refs={SELFTEST_REF},
    )
    fs = FsFacts(files={SELFTEST_DIGEST: (len(SELFTEST_BYTES), SELFTEST_DIGEST)})
    return key, {key: expectation}, facts, fs


def _run_db_checks(facts: DbFacts, expectations: dict, fs: FsFacts, quiesced: bool,
                   rejected: set | None = None) -> list[Violation]:
    found: list[Violation] = []
    for result in (
        check_batch_idempotency(facts, expectations),
        check_no_partial_batch(facts, expectations, quiesced),
        check_rejected_left_nothing(facts, rejected or set()),
        check_seq_unique_in_batch(facts),
        check_finite_values(facts),
        check_blob_integrity(facts, fs, quiesced),
        check_spool_clean(fs, quiesced),
        check_frame_blob_resolves(facts, fs),
    ):
        found.extend(result[0])
    return found


def _imu_raw() -> list[dict[str, Any]]:
    rows = []
    for index, t in enumerate([0.0, 0.05, 0.1, 0.3, 0.7]):
        rows.append({"id": 10 + index, "run_id": 1, "t": t,
                     "ax": float(index), "ay": 1.0, "az": 2.0,
                     "gx": 3.0, "gy": 4.0, "gz": 5.0})
    return rows


def _imu_buckets(raw: list[dict[str, Any]], width: float, agg: str) -> list[dict[str, Any]]:
    grouped: dict[float, list[dict[str, Any]]] = defaultdict(list)
    for row in raw:
        grouped[bucket_start(row["t"], width)].append(row)
    out = []
    for key in sorted(grouped):
        members = grouped[key]
        row: dict[str, Any] = {"t": key, "n": len(members), "run_id": 1}
        for col in STREAMS["imu"]["numeric_agg"]:
            values = [member[col] for member in members]
            row[col] = sum(values) / len(values) if agg == "mean" else (
                min(values) if agg == "min" else max(values))
        out.append(row)
    return out


def _pose_raw() -> list[dict[str, Any]]:
    return [
        {"id": 1, "run_id": 1, "t": 0.00, "x": 0.0, "y": 0.0, "z": 0.0,
         "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0, "cov_json": None},
        {"id": 2, "run_id": 1, "t": 0.05, "x": 1.0, "y": 0.0, "z": 0.0,
         "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0, "cov_json": None},
        {"id": 3, "run_id": 1, "t": 0.05, "x": 2.0, "y": 0.0, "z": 0.0,
         "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0, "cov_json": None},
        {"id": 4, "run_id": 1, "t": 0.20, "x": 3.0, "y": 0.0, "z": 0.0,
         "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0, "cov_json": None},
    ]


def _pose_decimated(raw: list[dict[str, Any]], width: float, agg: str) -> list[dict[str, Any]]:
    grouped: dict[float, list[dict[str, Any]]] = defaultdict(list)
    for row in raw:
        grouped[bucket_start(row["t"], width)].append(row)
    out = []
    for key in sorted(grouped):
        members = sorted(grouped[key], key=lambda row: (row["t"], row["id"]))
        out.append(members[0] if agg == "first" else members[-1])
    return out


def self_test() -> int:
    """Prove the detectors work. This proves checker LOGIC only; --inject-fault
    is what proves the gathering and wiring around it."""
    failures: list[str] = []
    passed = 0

    def expect(name: str, violations: list[Violation], check: str, needle: str = "") -> None:
        """`needle` pins WHICH detector fired, not merely which invariant --
        several sub-checks share one check name."""
        nonlocal passed
        matched = [
            violation for violation in violations
            if violation.check == check and needle in violation.render()
        ]
        if matched:
            passed += 1
        else:
            failures.append(f"{name}: planted violation NOT caught (wanted {check} / {needle!r}, got "
                            f"{[v.render() for v in violations] or 'nothing'})")

    def expect_clean(name: str, violations: list[Violation]) -> None:
        nonlocal passed
        if violations:
            failures.append(f"{name}: control fired {[v.render() for v in violations]}")
        else:
            passed += 1

    # -- controls ---------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    expect_clean("control/db-live", _run_db_checks(facts, expectations, fs, quiesced=False))
    key, expectations, facts, fs = _baseline()
    expect_clean("control/db-quiesced", _run_db_checks(facts, expectations, fs, quiesced=True))

    # -- I1 ---------------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    facts.batch_counts[key] = (4, 2)
    facts.sampled_rows[key] = facts.sampled_rows[key] + [_pose_row(0, 0.0), _pose_row(1, 1.0)]
    expect("I1/records-applied-twice", _run_db_checks(facts, expectations, fs, False),
           "I1.batch_idempotency", "row count differs")

    key, expectations, facts, fs = _baseline()
    facts.batch_counts[key] = (1, 1)
    facts.sampled_rows[key] = [_pose_row(0, 0.0)]
    expect("I1/batch-partially-applied", _run_db_checks(facts, expectations, fs, False),
           "I1.batch_idempotency", "row count differs")

    key, expectations, facts, fs = _baseline()
    facts.sampled_rows[key][1]["x"] = 999.0
    expect("I1/record-value-changed", _run_db_checks(facts, expectations, fs, False),
           "I1.batch_idempotency", "differs from the record that was sent")

    key, expectations, facts, fs = _baseline()
    facts.sampled_rows[key][1]["seq"] = 7
    expect("I1/unexpected-seq", _run_db_checks(facts, expectations, fs, False),
           "I1.batch_idempotency", "unexpected seq")

    key, expectations, facts, fs = _baseline()
    facts.sampled_rows[key][1]["cov_json"] = {"diag": [1.0]}
    expect("I1/json-payload-changed", _run_db_checks(facts, expectations, fs, False),
           "I1.batch_idempotency", "cov_json")

    responses = {key: Counter({"accepted": 2})}
    expect("I1/accepted-twice", check_idempotency_responses(responses, expectations)[0],
           "I1.batch_idempotency", "accepted more than once")
    responses = {key: Counter({"duplicate": 2})}
    expect("I1/never-accepted", check_idempotency_responses(responses, expectations)[0],
           "I1.batch_idempotency", "none applied it")
    responses = {key: Counter({"accepted": 1, "duplicate": 3})}
    expect_clean("control/idempotency-responses",
                 check_idempotency_responses(responses, expectations)[0])

    # -- I2 ---------------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    del facts.batch_counts[key]
    facts.sampled_rows.pop(key)
    expect("I2/ledger-row-with-no-records", _run_db_checks(facts, expectations, fs, False),
           "I2.no_partial_batch", "ledger row with no records")

    key, expectations, facts, fs = _baseline()
    facts.ledger.clear()
    expect("I2/records-with-no-ledger-row", _run_db_checks(facts, expectations, fs, False),
           "I2.no_partial_batch", "records with no ledger row")

    key, expectations, facts, fs = _baseline()
    ghost = (1, "poses", uuid.UUID(int=99))
    expectations[ghost] = BatchExpectation(1, "poses", ghost[2], {0: {}}, sends=1, acked=True)
    expect("I2/acked-batch-missing-from-ledger", _run_db_checks(facts, expectations, fs, True),
           "I2.no_partial_batch", "absent from the ledger")
    expect_clean("control/acked-check-is-quiescence-only",
                 _run_db_checks(facts, expectations, fs, False))

    key, expectations, facts, fs = _baseline()
    expect("I2/rejected-batch-left-rows",
           _run_db_checks(facts, expectations, fs, False, rejected={key}), "I2.no_partial_batch",
           "rejected batch left rows")

    # -- I3 ---------------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    facts.batch_counts[key] = (3, 2)
    expect("I3/seq-repeats-in-batch", _run_db_checks(facts, expectations, fs, False),
           "I3.seq_unique_in_batch")

    key, expectations, facts, fs = _baseline()
    facts.sampled_rows[key].append(_pose_row(1, 1.0))
    expect("I3/duplicate-seq-rows-sampled", _run_db_checks(facts, expectations, fs, False),
           "I1.batch_idempotency", "seq more than once")

    for label, value in (("nan", float("nan")), ("inf", float("inf")), ("-inf", float("-inf"))):
        key, expectations, facts, fs = _baseline()
        facts.nonfinite = [("poses", 100, "t", value)]
        expect(f"I3/non-finite-t-{label}", _run_db_checks(facts, expectations, fs, False),
               "I3.finite_values")

    key, expectations, facts, fs = _baseline()
    facts.nonfinite = [("imu_samples", 5, "ax", float("inf"))]
    expect("I3/non-finite-measurement", _run_db_checks(facts, expectations, fs, False),
           "I3.finite_values")

    # -- I4 ---------------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    fs.files.clear()
    expect("I4/blobs-row-with-no-object", _run_db_checks(facts, expectations, fs, False),
           "I4.blob_integrity", "no stored object")

    key, expectations, facts, fs = _baseline()
    fs.files[SELFTEST_DIGEST] = (3, hashlib.sha256(b"different").hexdigest())
    expect("I4/bytes-do-not-hash-to-ref", _run_db_checks(facts, expectations, fs, False),
           "I4.blob_integrity", "do not hash to their own blob_ref")

    key, expectations, facts, fs = _baseline()
    fs.files[SELFTEST_DIGEST] = (99, SELFTEST_DIGEST)
    expect("I4/size-differs-from-blobs-row", _run_db_checks(facts, expectations, fs, False),
           "I4.blob_integrity", "size differs")

    key, expectations, facts, fs = _baseline()
    fs.misplaced = ["stray-object"]
    expect("I4/object-outside-layout", _run_db_checks(facts, expectations, fs, False),
           "I4.blob_integrity", "outside the content-addressed layout")

    key, expectations, facts, fs = _baseline()
    fs.files["f" * 64] = (1, "f" * 64)
    expect("I4/orphan-object-at-quiescence", _run_db_checks(facts, expectations, fs, True),
           "I4.blob_integrity", "no blobs row after quiescence")
    expect_clean("control/orphan-object-is-quiescence-only",
                 [v for v in _run_db_checks(facts, expectations, fs, False)
                  if v.check == "I4.blob_integrity"])

    # -- I5 ---------------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    fs.spool_entries = ["spool-abc"]
    expect("I5/spool-file-after-quiescence", _run_db_checks(facts, expectations, fs, True),
           "I5.spool_clean")
    expect_clean("control/spool-file-in-flight",
                 [v for v in _run_db_checks(facts, expectations, fs, False)
                  if v.check == "I5.spool_clean"])

    # -- I6 ---------------------------------------------------------------
    key, expectations, facts, fs = _baseline()
    facts.dangling_frame_refs = [(7, "sha256:" + "0" * 64)]
    facts.dangling_frame_total = 1
    expect("I6/frame-ref-with-no-blobs-row", _run_db_checks(facts, expectations, fs, False),
           "I6.frame_blob_resolves", "no blobs row")

    key, expectations, facts, fs = _baseline()
    facts.frame_refs.add("sha256:" + "1" * 64)
    expect("I6/frame-ref-names-absent-bytes", _run_db_checks(facts, expectations, fs, False),
           "I6.frame_blob_resolves", "not stored")

    # -- I7 ---------------------------------------------------------------
    window = [{"id": 1, "t": 1.0}, {"id": 2, "t": 2.0}]
    expect_clean("control/range-window", check_range_window(window, 0.5, 2.5, "x")[0])
    expect("I7/row-below-t_start", check_range_window(window, 1.5, 2.5, "x")[0], "I7.range_window",
           "'t': 1.0")
    expect("I7/row-above-t_end", check_range_window(window, 0.5, 1.5, "x")[0], "I7.range_window",
           "'t': 2.0")

    rows = [{"id": 1, "run_id": 1, "ttc_seconds": 0.5}, {"id": 2, "run_id": 1, "ttc_seconds": 0.9}]
    expect_clean("control/cross-run-filter", check_cross_run_filter(rows, 1.0, 1)[0])
    expect("I7/row-above-threshold", check_cross_run_filter(rows, 0.6, 1)[0], "I7.cross_run_filter",
           "above its threshold")
    expect("I7/row-from-another-run", check_cross_run_filter(rows, 1.0, 2)[0], "I7.cross_run_filter",
           "from another run")
    expect("I7/ids-not-increasing",
           check_cross_run_filter(list(reversed(rows)), 1.0, 1)[0], "I7.cross_run_filter",
           "not strictly increasing")
    expect_clean("control/pagination", check_after_pagination([[{"id": 1}], [{"id": 2}]])[0])
    expect("I7/cursor-repeated-an-id",
           check_after_pagination([[{"id": 1}], [{"id": 1}]])[0], "I7.cross_run_filter",
           "repeated or reordered")

    raw = _imu_raw()
    for agg in ("mean", "min", "max"):
        expect_clean(f"control/downsample-{agg}",
                     check_downsample_agrees("imu", raw, _imu_buckets(raw, 0.1, agg), 0.1, agg)[0])
    buckets = _imu_buckets(raw, 0.1, "mean")
    buckets[0]["ax"] += 1.0
    expect("I7/bucket-mean-disagrees",
           check_downsample_agrees("imu", raw, buckets, 0.1, "mean")[0], "I7.downsample_agrees",
           "mean(ax)")
    buckets = _imu_buckets(raw, 0.1, "mean")
    buckets[0]["n"] += 1
    expect("I7/bucket-n-disagrees",
           check_downsample_agrees("imu", raw, buckets, 0.1, "mean")[0], "I7.downsample_agrees",
           "'n'")
    buckets = _imu_buckets(raw, 0.1, "mean")[:-1]
    expect("I7/bucket-missing",
           check_downsample_agrees("imu", raw, buckets, 0.1, "mean")[0], "I7.downsample_agrees",
           "bucket count")
    buckets = _imu_buckets(raw, 0.1, "mean")
    buckets[1]["t"] = 0.2
    expect("I7/bucket-start-wrong",
           check_downsample_agrees("imu", raw, buckets, 0.1, "mean")[0], "I7.downsample_agrees",
           "bucket start")

    ttc_raw = [
        {"id": 1, "run_id": 1, "t": 0.0, "object_id": "a", "ttc_seconds": 1.0},
        {"id": 2, "run_id": 1, "t": 0.0, "object_id": "b", "ttc_seconds": 5.0},
    ]
    ttc_buckets = [
        {"t": 0.0, "n": 1, "run_id": 1, "object_id": "a", "ttc_seconds": 1.0},
        {"t": 0.0, "n": 1, "run_id": 1, "object_id": "b", "ttc_seconds": 5.0},
    ]
    expect_clean("control/downsample-grouped",
                 check_downsample_agrees("ttc", ttc_raw, ttc_buckets, 0.1, "mean")[0])
    mixed = [{"t": 0.0, "n": 2, "run_id": 1, "object_id": "a", "ttc_seconds": 3.0}]
    expect("I7/grouping-mixed-object_ids",
           check_downsample_agrees("ttc", ttc_raw, mixed, 0.1, "mean")[0], "I7.downsample_agrees",
           "bucket count")

    pose_raw = _pose_raw()
    for agg in ("first", "last"):
        expect_clean(f"control/decimation-{agg}",
                     check_decimation_is_real("poses", pose_raw, _pose_decimated(pose_raw, 0.1, agg),
                                              0.1, agg)[0])
    fabricated = _pose_decimated(pose_raw, 0.1, "first")
    fabricated[0] = {**fabricated[0], "id": 9999}
    expect("I7/decimated-row-is-not-real",
           check_decimation_is_real("poses", pose_raw, fabricated, 0.1, "first")[0],
           "I7.decimation_is_real", "not a real raw row")
    modified = _pose_decimated(pose_raw, 0.1, "first")
    modified[0] = {**modified[0], "x": -1.0}
    expect("I7/decimated-row-was-modified",
           check_decimation_is_real("poses", pose_raw, modified, 0.1, "first")[0],
           "I7.decimation_is_real", "was modified")
    wrong_pick = _pose_decimated(pose_raw, 0.1, "last")
    expect("I7/decimation-picked-the-wrong-row",
           check_decimation_is_real("poses", pose_raw, wrong_pick, 0.1, "first")[0],
           "I7.decimation_is_real", "picked the wrong row")
    short = _pose_decimated(pose_raw, 0.1, "first")[:1]
    expect("I7/decimation-dropped-a-bucket",
           check_decimation_is_real("poses", pose_raw, short, 0.1, "first")[0],
           "I7.decimation_is_real", "one row per non-empty bucket")

    summary = {"sample_counts": {"poses": 4, "imu": 5}}
    expect_clean("control/summary", check_summary_matches(summary, {"poses": 4, "imu": 5})[0])
    expect("I7/summary-count-disagrees",
           check_summary_matches(summary, {"poses": 3, "imu": 5})[0], "I7.summary_matches")

    # -- I8 ---------------------------------------------------------------
    expect_clean("control/no-5xx", check_no_5xx([("GET", "/runs", 200), ("GET", "/x", 404)])[0])
    expect("I8/5xx-response", check_no_5xx([("GET", "/runs/1/poses", 500)])[0], "I8.no_5xx")
    log_violations, disconnects, _ = check_server_log(
        "starlette.requests.ClientDisconnect\nstarlette.requests.ClientDisconnect\n"
    )
    expect_clean("control/client-disconnect-is-expected", log_violations)
    if disconnects != 2:
        failures.append("control/client-disconnect-count: miscounted")
    else:
        passed += 1
    log_violations, _, _ = check_server_log("ValueError: Out of range float values\n")
    expect("I8/unexpected-exception-in-log", log_violations, "I8.no_5xx")

    # -- D2 bucket arithmetic --------------------------------------------
    for t, width, want in ((0.3, 0.1, 0.3), (0.7, 0.1, 0.7), (-0.05, 0.1, -0.1), (0.35, 0.05, 0.35)):
        if bucket_start(t, width) != want:
            failures.append(f"D2/bucket({t}, {width}) = {bucket_start(t, width)}, wanted {want}")
        else:
            passed += 1

    print(f"self-test: {passed} assertions passed, {len(failures)} failed")
    for failure in failures:
        print(f"  FAIL {failure}")
    return 1 if failures else 0


# --------------------------------------------------------------------------
# report and entry point
# --------------------------------------------------------------------------


def print_report(args: argparse.Namespace, harness: Harness, extra: list[str]) -> None:
    stats = harness.stats
    by_check: dict[str, int] = Counter(violation.check for violation in stats.violations)
    total_ops = sum(stats.ops.values())
    print()
    print(f"soak: seed={args.seed} duration={args.duration_seconds}s "
          f"concurrency={args.concurrency} runs={args.runs} sealed={args.sealed_runs} "
          f"retry-rate={args.retry_rate} dup-blob-rate={args.dup_blob_rate}")
    print(f"database  {harness.scratch.db_name}")
    print(f"operations{total_ops:>12} total   ({len(harness.expectations)} batches, "
          f"{sum(e.sends for e in harness.expectations.values())} sends)")
    print("  by kind     " + "  ".join(f"{name} {count}" for name, count in sorted(stats.ops.items())))
    print("  by outcome  " + "  ".join(f"{name} {count}" for name, count in sorted(stats.outcomes.items())))
    print(f"check passes{stats.passes:>10}")
    print("checks")
    for name in CHECK_NAMES:
        print(f"  {name:<28} {stats.checks_run.get(name, 0):>6} runs "
              f"{stats.checks_examined.get(name, 0):>10} examined "
              f"{by_check.get(name, 0):>4} violations")
    for line in extra:
        print(line)
    print(f"violations{len(stats.violations):>12}")
    for violation in stats.violations[:40]:
        print(violation.render())
    if len(stats.violations) > 40:
        print(f"  ... {len(stats.violations) - 40} more violations")


async def run_soak(args: argparse.Namespace) -> int:
    scratch = Scratch(args)
    harness = Harness(scratch, args)
    extra: list[str] = []
    fault_expected: str | None = None
    violations_before_fault = 0
    try:
        await scratch.create_database()
        scratch.migrate()
        scratch.start_server()
        await scratch.wait_ready()
        harness.client = httpx.AsyncClient(
            base_url=scratch.base_url,
            headers={"X-API-Key": scratch.api_key},
            timeout=httpx.Timeout(30.0),
            limits=httpx.Limits(max_connections=max(args.concurrency * 4, 32)),
        )

        rng = random.Random(args.seed)
        for index in range(args.sealed_runs):
            harness.sealed.append(await harness.build_sealed_run(index, rng))
        for index in range(args.runs):
            harness.run_ids.append(await harness.create_run(f"soak-{index}"))
        if not harness.run_ids:
            raise RuntimeError("--runs must be at least 1")

        workers = [asyncio.create_task(harness.worker(index)) for index in range(args.concurrency)]
        checker = asyncio.create_task(harness.checker_loop())
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(harness.stop.wait(), timeout=args.duration_seconds)
        harness.stop.set()
        await asyncio.gather(*workers, checker, return_exceptions=True)

        if args.inject_fault:
            if args.inject_fault not in FAULTS:
                raise RuntimeError(f"unknown fault {args.inject_fault!r}; "
                                   f"known: {', '.join(sorted(FAULTS))}")
            fault_expected, apply_fault = FAULTS[args.inject_fault]
            violations_before_fault = len(harness.stats.violations)
            conn = await asyncpg.connect(scratch.db_dsn)
            try:
                note = await apply_fault(harness, conn)
            finally:
                await conn.close()
            extra.append(f"injected fault  {args.inject_fault}: {note}")

        # Quiescence means no handler is still unwinding: an aborted upload's
        # `finally` runs after its task is cancelled, so the server has to be
        # gone before the spool and orphan-object checks mean anything.
        await harness.client.aclose()
        harness.client = None
        scratch.stop_server()
        await harness.run_check_pass(quiesced=True)

        log_violations, disconnects, unexpected = check_server_log(scratch.server_log())
        harness.stats.violations.extend(log_violations)
        harness.stats.checks_run["I8.no_5xx"] += 1
        extra.append(f"server log      {unexpected} unexpected exceptions "
                     f"({disconnects} ClientDisconnect, expected with --abort-rate)")
        extra.append(f"spool peak      {harness.stats.spool_max_in_flight} in flight")
        observed = sorted(
            (ref, harness.observed_content_types.get(ref, "?"), sorted(sent))
            for ref, sent in harness.blob_content_types.items()
            if harness.observed_content_types.get(ref) not in sent
        )
        extra.append(
            f"blob metadata   {len(harness.blob_content_types)} refs PUT concurrently with differing "
            f"content types; {len(observed)} settled on a type no PUT sent (I4b, observation only)"
        )
        for row in observed[:5]:
            extra.append(f"                {row}")
    finally:
        scratch.stop_server()
        if harness.client is not None:
            with contextlib.suppress(Exception):
                await harness.client.aclose()
        with contextlib.suppress(Exception):
            await scratch.drop_database()
        scratch.cleanup_filesystem()

    print_report(args, harness, extra)

    if fault_expected is not None:
        new = harness.stats.violations[violations_before_fault:]
        detected = [violation for violation in new if violation.check == fault_expected]
        unrelated = [violation for violation in new if violation.check != fault_expected]
        print()
        print(f"negative control: fault {args.inject_fault!r} expected {fault_expected}")
        print(f"  detected: {'YES' if detected else 'NO'} ({len(detected)} matching violations)")
        if unrelated:
            print(f"  unrelated violations also reported: "
                  f"{sorted({violation.check for violation in unrelated})}")
        return 0 if detected else 1

    return 1 if harness.stats.violations else 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.self_test:
        return self_test()
    try:
        return asyncio.run(run_soak(args))
    except KeyboardInterrupt:
        return 2
    except Exception as exc:  # noqa: BLE001
        print(f"soak: harness error: {type(exc).__name__}: {exc}", file=sys.stderr)
        import traceback

        traceback.print_exc()
        return 2


if __name__ == "__main__":
    sys.exit(main())

import contextlib
import json
import sqlite3
import threading
from pathlib import Path
from uuid import UUID


class SqliteBatchBuffer:
    """Durable local queue of ingest batches pending delivery to the Balise API.

    Safe to call from multiple threads: every method acquires an internal
    lock before touching the underlying sqlite3 connection.
    """

    def __init__(self, db_path: str | Path) -> None:
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        with self._lock, self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_batches (
                    batch_id TEXT PRIMARY KEY,
                    run_id INTEGER NOT NULL,
                    stream TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT (datetime('now'))
                )
                """
            )
            self._encoding = self._conn.execute("PRAGMA encoding").fetchone()[0]
            columns = {
                row[1] for row in self._conn.execute("PRAGMA table_info(pending_batches)")
            }
            if "status" not in columns:
                self._conn.execute(
                    "ALTER TABLE pending_batches ADD COLUMN status TEXT NOT NULL DEFAULT 'pending'"
                )
            if "last_error" not in columns:
                self._conn.execute("ALTER TABLE pending_batches ADD COLUMN last_error TEXT")

    def enqueue(self, batch_id: UUID, run_id: int, stream: str, records: list[dict]) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO pending_batches (batch_id, run_id, stream, payload_json) VALUES (?, ?, ?, ?)"
                " ON CONFLICT(batch_id) DO NOTHING",
                (str(batch_id), run_id, stream, json.dumps(records, allow_nan=False)),
            )

    def pending(self) -> list[tuple[str, int, str, list[dict]]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT batch_id, run_id, stream, CAST(payload_json AS BLOB)
                FROM pending_batches
                WHERE status != 'blocked'
                ORDER BY rowid
                """
            ).fetchall()
        batches = []
        for batch_id, run_id, stream, payload in rows:
            try:
                if not isinstance(batch_id, str):
                    raise ValueError("Expected a UUID string")
                UUID(batch_id)
                records = json.loads(payload.decode(self._encoding))
                body = {"batch_id": batch_id, "records": records}
                json.dumps(body, allow_nan=False, ensure_ascii=False).encode("utf-8")
            except (ValueError, TypeError, OverflowError, RecursionError) as exc:
                # A row that can't be marked is skipped again next time.
                with contextlib.suppress(sqlite3.Error):
                    self.mark_blocked(batch_id, f"Invalid batch ID or JSON: {exc}")
                continue
            batches.append((batch_id, run_id, stream, records))
        return batches

    def mark_sent(self, batch_id: UUID | str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM pending_batches WHERE batch_id = ?", (str(batch_id),))

    def record_error(self, batch_id: UUID | str, error: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE pending_batches SET last_error = ? WHERE batch_id = ? AND last_error IS NOT ?",
                (error, str(batch_id), error),
            )

    def mark_blocked(self, batch_id: UUID | str, error: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE pending_batches SET status = 'blocked', last_error = ? WHERE batch_id = ?",
                (error, str(batch_id)),
            )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

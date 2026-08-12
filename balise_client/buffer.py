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
        with self._lock:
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
            self._conn.commit()

    def enqueue(self, batch_id: UUID, run_id: int, stream: str, records: list[dict]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO pending_batches (batch_id, run_id, stream, payload_json) VALUES (?, ?, ?, ?)",
                (str(batch_id), run_id, stream, json.dumps(records)),
            )
            self._conn.commit()

    def pending(self) -> list[tuple[str, int, str, list[dict]]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_id, run_id, stream, payload_json FROM pending_batches ORDER BY rowid"
            ).fetchall()
        return [(batch_id, run_id, stream, json.loads(payload)) for batch_id, run_id, stream, payload in rows]

    def mark_sent(self, batch_id: UUID) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM pending_batches WHERE batch_id = ?", (str(batch_id),))
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

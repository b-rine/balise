import json
import sqlite3
import uuid
from unittest.mock import MagicMock

import pytest

from balise_client.buffer import SqliteBatchBuffer


@pytest.mark.parametrize("encoding", ["UTF-16le", "UTF-16be"])
def test_pending_decodes_payload_in_database_encoding(monkeypatch, encoding):
    batch_id = str(uuid.uuid4())
    records = [{"seq": 0, "object_id": "vélo"}]
    payload = json.dumps(records, ensure_ascii=False).encode(encoding)
    connection = MagicMock()
    cursor = connection.execute.return_value
    cursor.fetchone.return_value = (encoding,)
    cursor.fetchall.return_value = [(batch_id, 1, "ttc", payload)]
    monkeypatch.setattr(sqlite3, "connect", lambda *args, **kwargs: connection)

    buffer = SqliteBatchBuffer("buffer.sqlite")
    assert buffer.pending() == [(batch_id, 1, "ttc", records)]
    buffer.close()


def test_enqueue_then_pending_returns_the_batch(tmp_path):
    buffer = SqliteBatchBuffer(tmp_path / "buffer.sqlite")
    batch_id = uuid.uuid4()
    records = [{"seq": 0, "t": 0.0, "x": 1.0}]

    buffer.enqueue(batch_id, run_id=1, stream="poses", records=records)

    pending = buffer.pending()
    assert len(pending) == 1
    got_batch_id, got_run_id, got_stream, got_records = pending[0]
    assert got_batch_id == str(batch_id)
    assert got_run_id == 1
    assert got_stream == "poses"
    assert got_records == records
    buffer.close()


def test_mark_sent_removes_the_batch_from_pending(tmp_path):
    buffer = SqliteBatchBuffer(tmp_path / "buffer.sqlite")
    batch_id = uuid.uuid4()
    buffer.enqueue(batch_id, run_id=1, stream="poses", records=[{"seq": 0, "t": 0.0}])

    buffer.mark_sent(batch_id)

    assert buffer.pending() == []
    buffer.close()


def test_pending_survives_reopening_the_same_file(tmp_path):
    db_path = tmp_path / "buffer.sqlite"
    batch_id = uuid.uuid4()

    buffer = SqliteBatchBuffer(db_path)
    buffer.enqueue(batch_id, run_id=1, stream="poses", records=[{"seq": 0, "t": 0.0}])
    buffer.close()

    reopened = SqliteBatchBuffer(db_path)
    pending = reopened.pending()
    assert len(pending) == 1
    assert pending[0][0] == str(batch_id)
    reopened.close()


def test_pending_is_ordered_by_insertion_order(tmp_path):
    buffer = SqliteBatchBuffer(tmp_path / "buffer.sqlite")
    first_id, second_id = uuid.uuid4(), uuid.uuid4()
    buffer.enqueue(first_id, run_id=1, stream="poses", records=[])
    buffer.enqueue(second_id, run_id=1, stream="imu", records=[])

    pending = buffer.pending()

    assert [row[0] for row in pending] == [str(first_id), str(second_id)]
    buffer.close()


def test_open_upgrades_old_schema_without_losing_pending_batches(tmp_path):
    db_path = tmp_path / "old-buffer.sqlite"
    batch_id = uuid.uuid4()
    records = [{"seq": 0, "t": 0.0}]
    connection = sqlite3.connect(db_path)
    connection.execute(
        """
        CREATE TABLE pending_batches (
            batch_id TEXT PRIMARY KEY,
            run_id INTEGER NOT NULL,
            stream TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    connection.execute(
        "INSERT INTO pending_batches (batch_id, run_id, stream, payload_json) VALUES (?, ?, ?, ?)",
        (str(batch_id), 1, "poses", json.dumps(records)),
    )
    connection.commit()
    connection.close()

    buffer = SqliteBatchBuffer(db_path)

    inspector = sqlite3.connect(db_path)
    columns = {row[1] for row in inspector.execute("PRAGMA table_info(pending_batches)")}
    status, last_error = inspector.execute(
        "SELECT status, last_error FROM pending_batches WHERE batch_id = ?", (str(batch_id),)
    ).fetchone()
    inspector.close()
    assert {"status", "last_error"} <= columns
    assert status == "pending"
    assert last_error is None
    assert buffer.pending() == [(str(batch_id), 1, "poses", records)]
    buffer.close()

    fresh_path = tmp_path / "fresh-buffer.sqlite"
    fresh = SqliteBatchBuffer(fresh_path)
    fresh_batch_id = uuid.uuid4()
    fresh.enqueue(fresh_batch_id, run_id=2, stream="imu", records=records)
    assert fresh.pending() == [(str(fresh_batch_id), 2, "imu", records)]
    fresh.close()

    fresh_inspector = sqlite3.connect(fresh_path)
    fresh_columns = {
        row[1] for row in fresh_inspector.execute("PRAGMA table_info(pending_batches)")
    }
    fresh_inspector.close()
    assert {"status", "last_error"} <= fresh_columns


def test_failed_commit_rolls_back_before_retry(tmp_path):
    path = tmp_path / "buffer.sqlite"
    buffer = SqliteBatchBuffer(path)
    buffer._conn.execute("PRAGMA busy_timeout = 0")
    reader = sqlite3.connect(path)
    reader.execute("BEGIN")
    reader.execute("SELECT * FROM pending_batches")
    batch_id = uuid.uuid4()
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        buffer.enqueue(batch_id, 1, "poses", [])
    reader.close()
    assert buffer.pending() == []
    buffer.enqueue(batch_id, 1, "poses", [])
    assert buffer.pending() == [(str(batch_id), 1, "poses", [])]
    buffer.close()

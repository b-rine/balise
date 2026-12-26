import json
import sqlite3
import threading
import uuid

import httpx
import pytest

from balise_client.client import IngestClient


def make_client(tmp_path, sent, batch_size=1):
    def handler(request):
        sent.append(json.loads(request.content))
        return httpx.Response(202)

    return IngestClient(
        run_id=1, buffer_path=str(tmp_path / "buffer.sqlite"), batch_size=batch_size,
        http_client=httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)),
        flush_interval_s=0.01,
    )


class Scalar:
    def __init__(self, value):
        self.value = value

    def item(self):
        return self.value


@pytest.mark.parametrize("bad", [
    float("nan"), float("inf"), object(), "\ud800", Scalar(Scalar(1)), Scalar(float("-inf")),
])
def test_bad_record_rejected_before_queueing(tmp_path, bad):
    client = make_client(tmp_path, [], batch_size=2)
    with pytest.raises(ValueError, match="JSON"):
        client.record_ttc(0, "car", 1, {"box": [bad]})
    assert client._pending_records["ttc"] == []
    client.stop()


def test_record_snapshots_nested_values_and_scalars(tmp_path):
    sent = []
    client = make_client(tmp_path, sent, batch_size=10)
    data = {"values": [Scalar(2)]}
    client.record_pose(Scalar(0.5), 1, 2, 3, 1, 0, 0, 0, data)
    client.record_ttc(1, "car", 1, data)
    data["values"][0] = 9
    client.stop()
    pose, ttc = [batch["records"][0] for batch in sent]
    assert pose["t"] == 0.5
    assert pose["cov_json"] == ttc["bbox_json"] == {"values": [2]}


def test_bad_buffer_rows_are_blocked_individually(tmp_path):
    sent = []
    client = make_client(tmp_path, sent)
    with sqlite3.connect(tmp_path / "buffer.sqlite") as db:
        for payload in ["{", '[{"t":NaN}]', r'[{"id":"\ud800"}]']:
            db.execute(
                "INSERT INTO pending_batches (batch_id, run_id, stream, payload_json) VALUES (?,1,'ttc',?)",
                (str(uuid.uuid4()), payload),
            )
    client.record_ttc(1, "car", 2)
    client.stop()
    assert len(sent) == 1
    rows = db.execute("SELECT status, last_error FROM pending_batches").fetchall()
    assert len(rows) == 3
    assert all(status == "blocked" and error for status, error in rows)
    db.close()


def test_failed_storage_preserves_fifo_ids_and_batch_sequences(tmp_path, monkeypatch):
    sent = []
    client = make_client(tmp_path, sent, batch_size=2)
    enqueue = client._buffer.enqueue
    attempts = []

    def fail(batch_id, *args):
        attempts.append(batch_id)
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(client._buffer, "enqueue", fail)
    for i in range(4):
        client.record_ttc(i, "car", 1)
    with pytest.raises(RuntimeError, match="4"):
        client.stop()
    assert len(set(attempts)) == 1
    monkeypatch.setattr(client._buffer, "enqueue", enqueue)
    client.stop()
    assert sent[0]["batch_id"] == str(attempts[0])
    assert [[(r["seq"], r["t"]) for r in b["records"]] for b in sent] == [
        [(0, 0), (1, 1)], [(0, 2), (1, 3)],
    ]


def test_storage_limit_counts_partial_batches_across_streams(tmp_path, monkeypatch):
    monkeypatch.setattr("balise_client.client.MAX_UNSTORED_RECORDS", 3)
    sent = []
    client = make_client(tmp_path, sent, batch_size=2)
    client._buffer._conn.execute("PRAGMA query_only = ON")
    client.record_ttc(0, "car", 1)
    client.record_ttc(1, "car", 1)
    client.record_fpga_metric(0, "stage", 2, 3)
    with pytest.raises(RuntimeError):
        client.record_ttc(2, "car", 1)
    client._buffer._conn.execute("PRAGMA query_only = OFF")
    client.stop()
    assert sum(len(batch["records"]) for batch in sent) == 3


def test_sender_retries_after_sqlite_bookkeeping_failure(tmp_path, monkeypatch):
    sent = []
    client = make_client(tmp_path, sent)
    mark_sent = client._buffer.mark_sent
    done = threading.Event()
    failed = []

    def fail_once(batch_id):
        if not failed:
            failed.append(batch_id)
            raise sqlite3.OperationalError("busy")
        mark_sent(batch_id)
        if batch_id == failed[0]:
            done.set()

    monkeypatch.setattr(client._buffer, "mark_sent", fail_once)
    client.record_ttc(0, "car", 1)
    client.record_ttc(1, "car", 1)
    client.start()
    try:
        assert done.wait(2)
    finally:
        client.stop()
    assert [batch["records"][0]["t"] for batch in sent] == [0, 1]


def test_read_only_queue_does_not_hold_back_later_batches(tmp_path):
    sent = []
    client = make_client(tmp_path, sent)
    for i in range(3):
        client.record_ttc(i, "car", 1)
    client._buffer._conn.execute("PRAGMA query_only = ON")
    client._send_pending()
    client._send_pending()
    assert [batch["records"][0]["t"] for batch in sent] == [0, 1, 2]
    client._buffer._conn.execute("PRAGMA query_only = OFF")
    client._send_pending()
    assert client._buffer.pending() == []
    assert client._delivered == set()
    client.stop()


def test_recording_at_the_limit_does_not_wait_for_storage(tmp_path, monkeypatch):
    monkeypatch.setattr("balise_client.client.MAX_UNSTORED_RECORDS", 1)
    client = make_client(tmp_path, [], batch_size=2)
    client.record_ttc(0, "car", 1)
    monkeypatch.setattr(client, "_store_staged", lambda: pytest.fail("touched storage"))
    with pytest.raises(RuntimeError, match="Cannot accept"):
        client.record_ttc(1, "car", 1)


def test_recording_after_stop_raises(tmp_path):
    client = make_client(tmp_path, [])
    client.stop()
    client.stop()
    with pytest.raises(RuntimeError, match="after stop"):
        client.record_ttc(0, "car", 1)


def test_stop_reports_unstored_records_while_sender_is_busy(tmp_path, monkeypatch):
    busy = threading.Event()
    release = threading.Event()

    def wait_for_release(*args):
        busy.set()
        assert release.wait(5)

    monkeypatch.setattr("balise_client.client.post_batch", wait_for_release)
    client = make_client(tmp_path, [])
    client.record_ttc(0, "car", 1)
    client.start()
    try:
        assert busy.wait(2)
        client._buffer._conn.execute("PRAGMA query_only = ON")
        client.record_ttc(1, "car", 1)
        with pytest.raises(RuntimeError, match="1 record"):
            client.stop(timeout=0)
        assert client._flush_thread.is_alive()
    finally:
        client._buffer._conn.execute("PRAGMA query_only = OFF")
        release.set()
        client.stop()


def test_slow_storage_does_not_block_other_records(tmp_path, monkeypatch):
    sent = []
    client = make_client(tmp_path, sent, batch_size=2)
    enqueue = client._buffer.enqueue
    storing = threading.Event()
    release = threading.Event()

    def slow_enqueue(*args):
        storing.set()
        assert release.wait(5)
        enqueue(*args)

    monkeypatch.setattr(client._buffer, "enqueue", slow_enqueue)
    client.record_ttc(0, "car", 1)
    filler = threading.Thread(target=client.record_ttc, args=(1, "car", 1))
    filler.start()
    try:
        assert storing.wait(2)
        other = threading.Thread(target=client.record_fpga_metric, args=(0, "stage", 2, 3))
        other.start()
        other.join(1)
        assert not other.is_alive()
    finally:
        release.set()
        filler.join(5)
    client.stop()
    assert sum(len(batch["records"]) for batch in sent) == 3

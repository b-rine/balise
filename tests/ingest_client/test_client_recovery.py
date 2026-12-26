import json
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import httpx
import pytest

from balise_client.client import IngestClient


def make_client(tmp_path, sent, batch_size=1, flush_interval_s=0.01):
    def handler(request):
        sent.append(json.loads(request.content))
        return httpx.Response(202)

    return IngestClient(
        run_id=1, buffer_path=str(tmp_path / "buffer.sqlite"), batch_size=batch_size,
        http_client=httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)),
        flush_interval_s=flush_interval_s,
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


def test_deep_record_cannot_block_later_batches(tmp_path):
    sent = []
    client = make_client(tmp_path, sent)
    box = {}
    for _ in range(128):
        box = {"child": box}
    with pytest.raises(ValueError, match="JSON"):
        client.record_ttc(0, "car", 1, box)
    client.record_ttc(1, "car", 2)
    client.stop()
    assert [r["t"] for batch in sent for r in batch["records"]] == [1]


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


def test_timed_out_stop_rejects_records_and_can_finish(tmp_path, monkeypatch):
    client = make_client(tmp_path, [], batch_size=2)
    busy = threading.Event()
    release = threading.Event()

    def wait_for_release(*args):
        busy.set()
        assert release.wait(5)

    monkeypatch.setattr("balise_client.client.post_batch", wait_for_release)
    client.record_ttc(0, "car", 1)
    client.start()
    try:
        assert busy.wait(2)
        client.stop(timeout=0)
    finally:
        release.set()
        client._flush_thread.join(2)
    with pytest.raises(RuntimeError, match="after stop"):
        client.record_ttc(1, "car", 1)
    client.stop()
    assert client._closed


def test_stop_times_out_while_sender_is_storing(tmp_path, monkeypatch):
    sent = []
    client = make_client(tmp_path, sent, batch_size=2)
    storing = threading.Event()
    release = threading.Event()
    enqueue = client._buffer.enqueue

    def slow_enqueue(*args):
        storing.set()
        assert release.wait(5)
        enqueue(*args)

    monkeypatch.setattr(client._buffer, "enqueue", slow_enqueue)
    client.record_ttc(0, "car", 1)
    client.start()
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            assert storing.wait(2)
            stopped = pool.submit(client.stop, timeout=0)
            with pytest.raises(RuntimeError, match="1 record"):
                stopped.result(timeout=1)
            assert client._stop_event.is_set()
        finally:
            release.set()
            client.stop()
    assert len(sent) == 1


def test_startup_does_not_split_a_size_threshold_batch(tmp_path, monkeypatch):
    sent = []
    client = make_client(tmp_path, sent, batch_size=2, flush_interval_s=60)
    initial_pass = threading.Event()
    delivered = threading.Event()
    send = client._send_pending

    def observe_send():
        send()
        initial_pass.set()
        if sent:
            delivered.set()

    monkeypatch.setattr(client, "_send_pending", observe_send)
    client.record_ttc(0, "car", 1)
    client.start()
    try:
        assert initial_pass.wait(2)
        assert not sent
        client.record_ttc(1, "car", 2)
        assert delivered.wait(2)
        assert [r["t"] for r in sent[0]["records"]] == [0, 1]
    finally:
        client.stop()


def test_start_retries_after_thread_creation_fails(tmp_path, monkeypatch):
    client = make_client(tmp_path, [])
    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", Mock(side_effect=RuntimeError("no thread")))
        with pytest.raises(RuntimeError, match="no thread"):
            client.start()
    client.start()
    try:
        assert client._flush_thread.is_alive()
    finally:
        client.stop()


def test_repeated_start_keeps_one_sender(tmp_path):
    client = make_client(tmp_path, [])
    client.start()
    sender = client._flush_thread
    try:
        client.start()
        assert client._flush_thread is sender
    finally:
        client.stop()
        sender.join(2)


def test_concurrent_stops_finish_delivery_once(tmp_path, monkeypatch):
    client = make_client(tmp_path, [])
    joined = threading.Barrier(2, timeout=2)
    sender = Mock()
    sender.join.side_effect = lambda timeout: joined.wait()
    sender.is_alive.return_value = False
    monkeypatch.setattr(client, "_flush_thread", sender)
    monkeypatch.setattr(client, "_send_pending", Mock())
    with ThreadPoolExecutor(max_workers=1) as pool:
        other = pool.submit(client.stop)
        client.stop()
        other.result(timeout=2)
    client._send_pending.assert_called_once_with()


def test_failed_block_retries_only_the_status_update(tmp_path, monkeypatch):
    sent = []
    client = make_client(tmp_path, sent)
    mark_blocked = client._buffer.mark_blocked
    attempts = []

    def reject(request):
        sent.append(json.loads(request.content))
        return httpx.Response(422, text="bad record")

    def fail_once(batch_id, error):
        attempts.append((batch_id, error))
        if len(attempts) == 1:
            raise sqlite3.OperationalError("busy")
        mark_blocked(batch_id, error)

    monkeypatch.setattr(client._buffer, "mark_blocked", fail_once)
    client._http_client = httpx.Client(base_url="http://test", transport=httpx.MockTransport(reject))
    client.record_ttc(0, "car", 1)
    client._send_pending()
    client._send_pending()
    assert len(sent) == 1
    assert attempts == [(sent[0]["batch_id"], "unexpected status 422: bad record")] * 2
    assert client._buffer.pending() == []
    client.stop()


def test_invalid_batch_id_does_not_hold_back_later_batches(tmp_path):
    sent = []
    client = make_client(tmp_path, sent)
    with sqlite3.connect(tmp_path / "buffer.sqlite") as db:
        db.execute(
            "INSERT INTO pending_batches (batch_id, run_id, stream, payload_json) VALUES ('broken',1,'ttc','[]')"
        )
    client.record_ttc(1, "car", 2)
    client.stop()
    assert len(sent) == 1
    assert sent[0]["records"][0]["t"] == 1
    assert db.execute("SELECT batch_id, status FROM pending_batches").fetchall() == [("broken", "blocked")]
    db.close()

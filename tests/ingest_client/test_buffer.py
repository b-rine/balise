import uuid

from balise_client.buffer import SqliteBatchBuffer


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

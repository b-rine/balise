import hashlib
import sqlite3

import httpx
import pytest

from balise_client.client import IngestClient
from balise_client.transport import PermanentTransportError, TransportError


def test_upload_blob_returns_ref_that_head_confirms_exists(tmp_path):
    stored: dict[str, bytes] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        blob_ref = request.url.path.removeprefix("/blobs/")
        if request.method == "PUT":
            stored[blob_ref] = request.content
            assert request.headers["Content-Type"] == "image/jpeg"
            return httpx.Response(204)
        if request.method == "HEAD":
            return httpx.Response(200 if blob_ref in stored else 404)
        return httpx.Response(405)

    http_client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    client = IngestClient(run_id=1, http_client=http_client, buffer_path=str(tmp_path / "buffer.sqlite"))
    data = b"frame bytes"

    blob_ref = client.upload_blob(data, "image/jpeg")

    assert blob_ref == f"sha256:{hashlib.sha256(data).hexdigest()}"
    assert http_client.head(f"/blobs/{blob_ref}").status_code == 200
    client._buffer.close()


@pytest.mark.parametrize(
    ("status_code", "expected"),
    [
        (307, TransportError),
        (413, PermanentTransportError),
        (422, PermanentTransportError),
        (503, TransportError),
    ],
)
def test_upload_blob_classifies_permanent_and_transient_failures(tmp_path, status_code, expected):
    """A 413/422 upload can never clear by retrying; raising a plain retryable
    TransportError for it invites the same hot loop that blocking prevents for batches."""
    http_client = httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(status_code, text="nope")),
        base_url="http://test",
    )
    client = IngestClient(run_id=1, http_client=http_client, buffer_path=str(tmp_path / "buffer.sqlite"))

    with pytest.raises(expected) as raised:
        client.upload_blob(b"frame bytes", "image/jpeg")
    if expected is TransportError:
        assert not isinstance(raised.value, PermanentTransportError)
    client._buffer.close()


def test_permanent_422_blocks_batch_and_does_not_retry(tmp_path):
    request_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1
        return httpx.Response(422, text="missing blob")

    db_path = tmp_path / "buffer.sqlite"
    http_client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    client = IngestClient(run_id=1, http_client=http_client, buffer_path=str(db_path), batch_size=1)
    client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    client._send_pending()
    client._send_pending()

    assert request_count == 1
    connection = sqlite3.connect(db_path)
    status, last_error = connection.execute(
        "SELECT status, last_error FROM pending_batches"
    ).fetchone()
    connection.close()
    assert status == "blocked"
    assert "missing blob" in last_error
    assert client._buffer.pending() == []
    client._buffer.close()


def test_503_batch_is_retried(tmp_path):
    request_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1
        if request_count == 1:
            return httpx.Response(503, text="try later")
        return httpx.Response(202)

    db_path = tmp_path / "buffer.sqlite"
    http_client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    client = IngestClient(run_id=1, http_client=http_client, buffer_path=str(db_path), batch_size=1)
    client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)

    client._send_pending()
    assert len(client._buffer.pending()) == 1
    client._send_pending()

    assert request_count == 2
    assert client._buffer.pending() == []
    client._buffer.close()


def test_redirected_batches_record_why_and_warn_once_a_minute(tmp_path, caplog, monkeypatch):
    now = 1000.0
    monkeypatch.setattr("balise_client.client.time.monotonic", lambda: now)
    db_path = tmp_path / "buffer.sqlite"
    http_client = httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                308, headers={"Location": f"https://test{request.url.path}"}
            )
        ),
        base_url="http://test",
    )
    client = IngestClient(run_id=1, http_client=http_client, buffer_path=str(db_path), batch_size=1)
    client.record_pose(t=0.0, x=0.0, y=0.0, z=0.0, qw=1.0, qx=0.0, qy=0.0, qz=0.0)
    client.record_imu(t=0.0, ax=0.0, ay=0.0, az=0.0, gx=0.0, gy=0.0, gz=0.0)

    client._send_pending()
    client._send_pending()
    assert len(caplog.records) == 1
    now += 60.0
    client._send_pending()
    assert len(caplog.records) == 2

    connection = sqlite3.connect(db_path)
    rows = connection.execute("SELECT status, last_error FROM pending_batches ORDER BY rowid").fetchall()
    connection.close()
    assert rows == [
        ("pending", "unexpected status 308: redirect to https://test/runs/1/poses"),
        ("pending", "unexpected status 308: redirect to https://test/runs/1/imu"),
    ]
    client._buffer.close()


def test_record_frame_rejects_malformed_blob_ref_without_buffering(tmp_path):
    http_client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(202)))
    client = IngestClient(
        run_id=1, http_client=http_client, buffer_path=str(tmp_path / "buffer.sqlite"), batch_size=1
    )

    with pytest.raises(ValueError):
        client.record_frame(t=0.0, blob_ref="frames/legacy.jpg", width=1920, height=1080)

    assert client._pending_records["frames"] == []
    assert client._buffer.pending() == []
    client._buffer.close()

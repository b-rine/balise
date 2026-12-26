import hashlib
import json
import logging
import re
import sqlite3
import threading
import time
import uuid
from collections import deque

import httpx

from balise_client.buffer import SqliteBatchBuffer
from balise_client.transport import (
    PermanentTransportError,
    TransportError,
    error_for_request,
    error_for_response,
    post_batch,
)

logger = logging.getLogger(__name__)

STREAM_NAMES = ("poses", "imu", "ttc", "fpga_metrics", "frames")
SHA256_BLOB_REF_PATTERN = re.compile(r"sha256:[0-9a-f]{64}")
WARNING_INTERVAL_S = 60.0
MAX_UNSTORED_RECORDS = 100_000
MAX_RECORD_DEPTH = 128


def _scalar(value: object) -> int | float | bool | str:
    item = getattr(value, "item", None)
    if callable(item) and getattr(value, "ndim", 0) == 0:
        result = item()
        if type(result) in (int, float, bool, str):
            return result
    raise TypeError(f"unsupported value of type {type(value).__name__}")


def _check_depth(container: dict | list, depth: int = 1) -> None:
    if depth > MAX_RECORD_DEPTH:
        raise ValueError(f"JSON record exceeds {MAX_RECORD_DEPTH} levels of nesting")
    values = container.values() if isinstance(container, dict) else container
    for value in values:
        if isinstance(value, (dict, list)):
            _check_depth(value, depth + 1)


def _snapshot(fields: dict) -> dict:
    try:
        payload = json.dumps(fields, default=_scalar, allow_nan=False, ensure_ascii=False)
        record = json.loads(payload.encode("utf-8"))
        _check_depth(record)
        return record
    except (ValueError, TypeError, OverflowError, RecursionError) as exc:
        raise ValueError(f"Record must be finite UTF-8 JSON: {exc}") from exc


class IngestClient:
    """Batch records, buffer them locally, and send them in the background."""

    def __init__(
        self,
        run_id: int,
        base_url: str | None = None,
        http_client: httpx.Client | None = None,
        api_key: str | None = None,
        buffer_path: str | None = None,
        batch_size: int = 200,
        flush_interval_s: float = 1.0,
    ) -> None:
        if http_client is None:
            if base_url is None:
                raise ValueError("Provide either base_url or http_client")
            headers = {"X-API-Key": api_key} if api_key is not None else {}
            http_client = httpx.Client(base_url=base_url, timeout=5.0, headers=headers)
        self._http_client = http_client
        self._run_id = run_id
        self._batch_size = batch_size
        self._flush_interval_s = flush_interval_s
        self._buffer = SqliteBatchBuffer(buffer_path or f"balise_buffer_run{run_id}.sqlite")
        self._pending_records: dict[str, list[dict]] = {stream: [] for stream in STREAM_NAMES}
        self._staged: deque[tuple[uuid.UUID, str, list[dict]]] = deque()
        self._unstored = 0
        self._lock = threading.Lock()
        # Never taken while holding _lock, so a slow disk only stalls the caller that fills a batch.
        self._store_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._flush_thread: threading.Thread | None = None
        self._next_warning_at: dict[str, float] = {}
        self._closed = False
        # Sent, but still in the buffer because deleting the row failed.
        self._delivered: set[str] = set()
        self._blocked: dict[str, str] = {}

    def start(self) -> None:
        with self._lock:
            if self._flush_thread is not None or self._stop_event.is_set():
                return
            sender = threading.Thread(target=self._flush_loop, daemon=True)
            sender.start()
            self._flush_thread = sender

    def stop(self, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        with self._lock:
            if self._closed:
                return
            self._stop_event.set()
            self._wake_event.set()
        self._stage_all_streams()
        self._store_staged(deadline)
        if self._flush_thread is not None:
            self._flush_thread.join(timeout=max(0, deadline - time.monotonic()))
        with self._lock:
            if self._closed:
                return
            if self._unstored:
                raise RuntimeError(f"{self._unstored} records remain unstored in memory")
            if self._flush_thread is not None and self._flush_thread.is_alive():
                # still mid-request; closing the buffer now would crash it
                return
            self._closed = True
        self._send_pending()
        self._buffer.close()

    def record_pose(
        self,
        t: float,
        x: float,
        y: float,
        z: float,
        qw: float,
        qx: float,
        qy: float,
        qz: float,
        cov_json: dict | None = None,
    ) -> None:
        self._record(
            "poses",
            {"t": t, "x": x, "y": y, "z": z, "qw": qw, "qx": qx, "qy": qy, "qz": qz, "cov_json": cov_json},
        )

    def record_imu(self, t: float, ax: float, ay: float, az: float, gx: float, gy: float, gz: float) -> None:
        self._record("imu", {"t": t, "ax": ax, "ay": ay, "az": az, "gx": gx, "gy": gy, "gz": gz})

    def record_ttc(self, t: float, object_id: str, ttc_seconds: float, bbox_json: dict | None = None) -> None:
        self._record(
            "ttc", {"t": t, "object_id": object_id, "ttc_seconds": ttc_seconds, "bbox_json": bbox_json}
        )

    def record_fpga_metric(self, t: float, stage: str, latency_us: float, throughput_mbps: float) -> None:
        self._record(
            "fpga_metrics",
            {"t": t, "stage": stage, "latency_us": latency_us, "throughput_mbps": throughput_mbps},
        )

    def record_frame(
        self,
        t: float,
        blob_ref: str,
        width: int,
        height: int,
        frame_path: str | None = None,
        exposure_ms: float | None = None,
    ) -> None:
        if not isinstance(blob_ref, str) or SHA256_BLOB_REF_PATTERN.fullmatch(blob_ref) is None:
            raise ValueError("blob_ref must be sha256 followed by 64 lowercase hex characters")
        self._record(
            "frames",
            {
                "t": t,
                "blob_ref": blob_ref,
                "width": width,
                "height": height,
                "frame_path": frame_path,
                "exposure_ms": exposure_ms,
            },
        )

    def upload_blob(self, data: bytes, content_type: str) -> str:
        blob_ref = f"sha256:{hashlib.sha256(data).hexdigest()}"
        try:
            response = self._http_client.put(
                f"/blobs/{blob_ref}", content=data, headers={"Content-Type": content_type}
            )
        except httpx.HTTPError as exc:
            raise error_for_request(exc) from exc
        if response.status_code != 204:
            raise error_for_response(response)
        return blob_ref

    def _record(self, stream: str, fields: dict) -> None:
        record = _snapshot(fields)
        with self._lock:
            if self._stop_event.is_set():
                raise RuntimeError("Cannot record after stop()")
            if self._unstored >= MAX_UNSTORED_RECORDS:
                # Only the sender retries storage here: a locked file can take seconds.
                self._wake_event.set()
                raise RuntimeError(f"Cannot accept more than {self._unstored} unstored records")
            records = self._pending_records[stream]
            records.append({"seq": len(records), **record})
            self._unstored += 1
            full = len(records) >= self._batch_size
            if full:
                self._stage_batch(stream)
        if full:
            self._store_staged()
            self._wake_event.set()

    def _stage_batch(self, stream: str) -> None:
        records = self._pending_records[stream]
        if records:
            self._staged.append((uuid.uuid4(), stream, records))
            self._pending_records[stream] = []

    def _store_staged(self, deadline: float | None = None) -> None:
        timeout = -1 if deadline is None else max(0, deadline - time.monotonic())
        if not self._store_lock.acquire(timeout=timeout):
            return
        try:
            while True:
                with self._lock:
                    if not self._staged:
                        return
                    batch_id, stream, records = self._staged[0]
                try:
                    self._buffer.enqueue(batch_id, self._run_id, stream, records)
                except sqlite3.Error as exc:
                    self._warn("unstored, will retry", str(batch_id), exc)
                    return
                with self._lock:
                    self._staged.popleft()
                    self._unstored -= len(records)
        finally:
            self._store_lock.release()

    def _stage_all_streams(self) -> None:
        with self._lock:
            for stream in STREAM_NAMES:
                self._stage_batch(stream)

    def _flush_loop(self) -> None:
        while not self._stop_event.is_set():
            self._store_staged()
            self._send_pending()
            # clear after waiting, not before, so a wake during send isn't missed
            self._wake_event.wait(self._flush_interval_s)
            self._wake_event.clear()
            self._stage_all_streams()

    def _send_pending(self) -> None:
        try:
            self._deliver_batches()
        except sqlite3.Error as exc:
            self._warn("delivery deferred, will retry", "queue", exc)

    def _deliver_batches(self) -> None:
        for batch in self._buffer.pending():
            try:
                self._deliver(*batch)
            except sqlite3.Error as exc:
                self._warn("not updated in the local queue", batch[0], exc)

    def _deliver(self, batch_id: str, run_id: int, stream: str, records: list[dict]) -> None:
        if batch_id not in self._delivered and batch_id not in self._blocked:
            try:
                post_batch(self._http_client, run_id, stream, batch_id, records)
            except PermanentTransportError as exc:
                self._warn("blocked", batch_id, exc)
                self._blocked[batch_id] = str(exc)
            except TransportError as exc:
                self._warn("still queued, will retry", batch_id, exc)
                self._buffer.record_error(batch_id, str(exc))
                return
            else:
                self._delivered.add(batch_id)
        if batch_id in self._blocked:
            self._buffer.mark_blocked(batch_id, self._blocked[batch_id])
            del self._blocked[batch_id]
            return
        self._buffer.mark_sent(batch_id)
        self._delivered.discard(batch_id)

    def _warn(self, outcome: str, batch_id: str, exc: Exception) -> None:
        now = time.monotonic()
        if now >= self._next_warning_at.get(outcome, now):
            self._next_warning_at[outcome] = now + WARNING_INTERVAL_S
            logger.warning("batch %s %s: %s", batch_id, outcome, exc)

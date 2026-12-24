import hashlib
import logging
import re
import threading
import time
import uuid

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
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._flush_thread: threading.Thread | None = None
        self._next_warning_at: dict[str, float] = {}

    def start(self) -> None:
        self._flush_thread = threading.Thread(target=self._flush_loop, daemon=True)
        self._flush_thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stage_all_streams()
        self._stop_event.set()
        self._wake_event.set()
        if self._flush_thread is not None:
            self._flush_thread.join(timeout=timeout)
            if self._flush_thread.is_alive():
                # still mid-request; closing the buffer now would crash it
                return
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
        if SHA256_BLOB_REF_PATTERN.fullmatch(blob_ref) is None:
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
        with self._lock:
            seq = len(self._pending_records[stream])
            self._pending_records[stream].append({"seq": seq, **fields})
            should_flush = len(self._pending_records[stream]) >= self._batch_size
        if should_flush:
            self._stage_batch(stream)
            self._wake_event.set()

    def _stage_batch(self, stream: str) -> None:
        with self._lock:
            records = self._pending_records[stream]
            if not records:
                return
            self._pending_records[stream] = []
        self._buffer.enqueue(uuid.uuid4(), self._run_id, stream, records)

    def _stage_all_streams(self) -> None:
        for stream in STREAM_NAMES:
            self._stage_batch(stream)

    def _flush_loop(self) -> None:
        while not self._stop_event.is_set():
            self._stage_all_streams()
            self._send_pending()
            # clear after waiting, not before, so a wake during send isn't missed
            self._wake_event.wait(self._flush_interval_s)
            self._wake_event.clear()

    def _send_pending(self) -> None:
        for batch_id, run_id, stream, records in self._buffer.pending():
            try:
                post_batch(self._http_client, run_id, stream, batch_id, records)
            except PermanentTransportError as exc:
                self._buffer.mark_blocked(uuid.UUID(batch_id), str(exc))
                self._warn("blocked", batch_id, exc)
                continue
            except TransportError as exc:
                self._buffer.record_error(uuid.UUID(batch_id), str(exc))
                self._warn("still queued, will retry", batch_id, exc)
                continue
            self._buffer.mark_sent(uuid.UUID(batch_id))

    def _warn(self, outcome: str, batch_id: str, exc: TransportError) -> None:
        now = time.monotonic()
        if now >= self._next_warning_at.get(outcome, now):
            self._next_warning_at[outcome] = now + WARNING_INTERVAL_S
            logger.warning("batch %s %s: %s", batch_id, outcome, exc)

from datetime import datetime
from math import isfinite
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from app.params import Int32

# NaN/Infinity survive Python's json module in both directions, so a non-finite
# measurement would be stored and then serialised back as a bare `NaN` token
# that strict JSON parsers reject and `json.dumps` refuses to emit at all —
# every later read of that run's stream becomes a 500. Rejecting them at ingest
# is the only boundary that can.
FiniteFloat = Annotated[float, Field(allow_inf_nan=False)]


def _reject_nul(text: str) -> str:
    """Postgres text and `jsonb` strings cannot hold a NUL, but JSON can encode
    one as `\\u0000`, so it arrives here and fails at the insert instead."""
    if "\x00" in text:
        raise ValueError("text must not contain NUL characters")
    return text


def _reject_unstorable(payload: dict) -> dict:
    """`jsonb` has no NaN or Infinity, so `json.dumps` emitting a bare token for
    one is an unparseable write, not a stored value — the same reason
    FiniteFloat exists, one level down inside a caller-supplied object. NUL is
    rejected for the same reason it is in a plain text column."""
    stack: list[object] = [payload]
    while stack:
        node = stack.pop()
        if isinstance(node, float) and not isfinite(node):
            raise ValueError("JSON payload must not contain NaN or Infinity")
        if isinstance(node, str):
            _reject_nul(node)
        elif isinstance(node, dict):
            stack.extend(node.keys())
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return payload


Text = Annotated[str, AfterValidator(_reject_nul)]
JsonObject = Annotated[dict, AfterValidator(_reject_unstorable)]


class RunCreate(BaseModel):
    platform: Text
    source_type: Literal["real", "sim"]
    config_json: JsonObject | None = None
    git_commit: Text | None = None


class GroundTruthEndPose(BaseModel):
    x: FiniteFloat
    y: FiniteFloat
    z: FiniteFloat


class RunSummaryOut(BaseModel):
    run_id: int
    duration_seconds: float | None
    sample_counts: dict[str, int]
    mean_hz: dict[str, float | None]
    path_length_m: float
    drift_meters: float | None
    drift_note: str | None


class RunUpdate(BaseModel):
    mark_ended: bool = False
    ground_truth_end_pose_json: GroundTruthEndPose | None = None


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    started_at: datetime
    ended_at: datetime | None
    platform: str
    source_type: str
    config_json: dict | None
    git_commit: str | None
    ground_truth_end_pose_json: dict | None


class PoseRecord(BaseModel):
    seq: Int32
    t: FiniteFloat
    x: FiniteFloat
    y: FiniteFloat
    z: FiniteFloat
    qw: FiniteFloat
    qx: FiniteFloat
    qy: FiniteFloat
    qz: FiniteFloat
    cov_json: JsonObject | None = None


class PoseBatchCreate(BaseModel):
    batch_id: UUID
    records: list[PoseRecord] = Field(min_length=1)


class ImuRecord(BaseModel):
    seq: Int32
    t: FiniteFloat
    ax: FiniteFloat
    ay: FiniteFloat
    az: FiniteFloat
    gx: FiniteFloat
    gy: FiniteFloat
    gz: FiniteFloat


class ImuBatchCreate(BaseModel):
    batch_id: UUID
    records: list[ImuRecord] = Field(min_length=1)


class TtcRecord(BaseModel):
    seq: Int32
    t: FiniteFloat
    object_id: Text
    ttc_seconds: FiniteFloat
    bbox_json: JsonObject | None = None


class TtcBatchCreate(BaseModel):
    batch_id: UUID
    records: list[TtcRecord] = Field(min_length=1)


class FpgaMetricRecord(BaseModel):
    seq: Int32
    t: FiniteFloat
    stage: Text
    latency_us: FiniteFloat
    throughput_mbps: FiniteFloat


class FpgaMetricBatchCreate(BaseModel):
    batch_id: UUID
    records: list[FpgaMetricRecord] = Field(min_length=1)


class FrameRecord(BaseModel):
    seq: Int32
    t: FiniteFloat
    frame_path: Text | None = None
    blob_ref: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    width: Int32
    height: Int32
    exposure_ms: FiniteFloat | None = None


class FrameBatchCreate(BaseModel):
    batch_id: UUID
    records: list[FrameRecord] = Field(min_length=1)


class PoseOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    run_id: int
    t: float
    x: float
    y: float
    z: float
    qw: float
    qx: float
    qy: float
    qz: float
    cov_json: dict | None


class ImuOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    run_id: int
    t: float
    ax: float
    ay: float
    az: float
    gx: float
    gy: float
    gz: float


class ImuBucketOut(BaseModel):
    t: float
    n: int
    run_id: int
    ax: float
    ay: float
    az: float
    gx: float
    gy: float
    gz: float


class FrameOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    run_id: int
    t: float
    frame_path: str | None
    blob_ref: str
    width: Int32
    height: Int32
    exposure_ms: float | None


class TtcOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    run_id: int
    t: float
    object_id: str
    ttc_seconds: float
    bbox_json: dict | None


class TtcBucketOut(BaseModel):
    t: float
    n: int
    run_id: int
    object_id: str
    ttc_seconds: float


class FpgaMetricOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    run_id: int
    t: float
    stage: str
    latency_us: float
    throughput_mbps: float


class FpgaMetricBucketOut(BaseModel):
    t: float
    n: int
    run_id: int
    stage: str
    latency_us: float
    throughput_mbps: float

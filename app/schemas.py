from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.params import Int32


class RunCreate(BaseModel):
    platform: str
    source_type: Literal["real", "sim"]
    config_json: dict | None = None
    git_commit: str | None = None


class GroundTruthEndPose(BaseModel):
    x: float
    y: float
    z: float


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


# NaN/Infinity survive Python's json module in both directions, so a non-finite
# `t` would be stored and then serialised back as a bare `NaN` token that strict
# JSON parsers reject. Rejecting it here is the only boundary that can.
OffsetSeconds = Annotated[float, Field(allow_inf_nan=False)]


class PoseRecord(BaseModel):
    seq: Int32
    t: OffsetSeconds
    x: float
    y: float
    z: float
    qw: float
    qx: float
    qy: float
    qz: float
    cov_json: dict | None = None


class PoseBatchCreate(BaseModel):
    batch_id: UUID
    records: list[PoseRecord] = Field(min_length=1)


class ImuRecord(BaseModel):
    seq: Int32
    t: OffsetSeconds
    ax: float
    ay: float
    az: float
    gx: float
    gy: float
    gz: float


class ImuBatchCreate(BaseModel):
    batch_id: UUID
    records: list[ImuRecord] = Field(min_length=1)


class TtcRecord(BaseModel):
    seq: Int32
    t: OffsetSeconds
    object_id: str
    ttc_seconds: float
    bbox_json: dict | None = None


class TtcBatchCreate(BaseModel):
    batch_id: UUID
    records: list[TtcRecord] = Field(min_length=1)


class FpgaMetricRecord(BaseModel):
    seq: Int32
    t: OffsetSeconds
    stage: str
    latency_us: float
    throughput_mbps: float


class FpgaMetricBatchCreate(BaseModel):
    batch_id: UUID
    records: list[FpgaMetricRecord] = Field(min_length=1)


class FrameRecord(BaseModel):
    seq: Int32
    t: OffsetSeconds
    frame_path: str | None = None
    blob_ref: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    width: Int32
    height: Int32
    exposure_ms: float | None = None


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

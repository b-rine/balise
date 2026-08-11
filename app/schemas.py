from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class RunCreate(BaseModel):
    platform: str
    source_type: Literal["real", "sim"]
    config_json: dict | None = None
    git_commit: str | None = None


class RunUpdate(BaseModel):
    mark_ended: bool = False
    ground_truth_end_pose_json: dict | None = None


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
    seq: int
    t: float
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

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class RunCreate(BaseModel):
    platform: str
    source_type: Literal["real", "sim"]
    config_json: dict | None = None
    git_commit: str | None = None


class RunUpdate(BaseModel):
    ended_at: datetime | None = None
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

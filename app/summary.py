import math

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import FpgaMetric, FrameMeta, ImuSample, Pose, Run, TtcEstimate
from app.schemas import RunSummaryOut


def path_length_m(points: list[tuple[float, float, float]]) -> float:
    total = 0.0
    for (x1, y1, z1), (x2, y2, z2) in zip(points, points[1:]):
        total += math.sqrt((x2 - x1) ** 2 + (y2 - y1) ** 2 + (z2 - z1) ** 2)
    return total


def mean_hz(sample_count: int, t_min: float | None, t_max: float | None) -> float | None:
    if sample_count < 2 or t_min is None or t_max is None:
        return None
    span = t_max - t_min
    if span <= 0:
        return None
    return (sample_count - 1) / span


def compute_drift(
    ground_truth_end_pose: dict | None, last_pose: tuple[float, float, float] | None
) -> tuple[float | None, str | None]:
    if ground_truth_end_pose is None:
        return None, "not computed (no ground truth declared)"
    if last_pose is None:
        return None, "not computed (no poses recorded for this run)"
    try:
        dx = last_pose[0] - ground_truth_end_pose["x"]
        dy = last_pose[1] - ground_truth_end_pose["y"]
        dz = last_pose[2] - ground_truth_end_pose["z"]
    except (KeyError, TypeError):
        return None, "not computed (ground truth is malformed)"
    return math.sqrt(dx**2 + dy**2 + dz**2), None


STREAM_MODELS = {
    "poses": Pose,
    "imu": ImuSample,
    "frames": FrameMeta,
    "ttc": TtcEstimate,
    "fpga_metrics": FpgaMetric,
}


async def _stream_stats(session: AsyncSession, model: type, run_id: int) -> tuple[int, float | None, float | None]:
    result = await session.execute(
        select(func.count(), func.min(model.t), func.max(model.t)).where(model.run_id == run_id)
    )
    count, t_min, t_max = result.one()
    return count, t_min, t_max


async def build_run_summary(session: AsyncSession, run: Run) -> RunSummaryOut:
    sample_counts: dict[str, int] = {}
    mean_hz_by_stream: dict[str, float | None] = {}
    for stream, model in STREAM_MODELS.items():
        count, t_min, t_max = await _stream_stats(session, model, run.id)
        sample_counts[stream] = count
        mean_hz_by_stream[stream] = mean_hz(count, t_min, t_max)

    pose_rows = await session.execute(
        select(Pose.x, Pose.y, Pose.z).where(Pose.run_id == run.id).order_by(Pose.t, Pose.id)
    )
    points = [(x, y, z) for x, y, z in pose_rows.all()]

    duration_seconds = (
        (run.ended_at - run.started_at).total_seconds() if run.ended_at is not None else None
    )
    drift_meters, drift_note = compute_drift(
        run.ground_truth_end_pose_json, points[-1] if points else None
    )

    return RunSummaryOut(
        run_id=run.id,
        duration_seconds=duration_seconds,
        sample_counts=sample_counts,
        mean_hz=mean_hz_by_stream,
        path_length_m=path_length_m(points),
        drift_meters=drift_meters,
        drift_note=drift_note,
    )

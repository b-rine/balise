import math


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
    return sample_count / span


def compute_drift(
    ground_truth_end_pose: dict | None, last_pose: tuple[float, float, float] | None
) -> tuple[float | None, str | None]:
    if ground_truth_end_pose is None:
        return None, "not computed (no ground truth declared)"
    if last_pose is None:
        return None, "not computed (no poses recorded for this run)"
    dx = last_pose[0] - ground_truth_end_pose["x"]
    dy = last_pose[1] - ground_truth_end_pose["y"]
    dz = last_pose[2] - ground_truth_end_pose["z"]
    return math.sqrt(dx**2 + dy**2 + dz**2), None

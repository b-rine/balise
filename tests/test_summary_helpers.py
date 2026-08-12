import pytest

from app.summary import compute_drift, mean_hz, path_length_m


def test_path_length_m_sums_consecutive_distances():
    points = [(0.0, 0.0, 0.0), (3.0, 4.0, 0.0), (3.0, 4.0, 3.0)]
    assert path_length_m(points) == pytest.approx(8.0)


def test_path_length_m_empty_or_single_point_is_zero():
    assert path_length_m([]) == 0.0
    assert path_length_m([(1.0, 2.0, 3.0)]) == 0.0


def test_mean_hz_computes_rate_from_span():
    assert mean_hz(sample_count=5, t_min=0.0, t_max=0.4) == pytest.approx(12.5)


def test_mean_hz_none_when_fewer_than_two_samples():
    assert mean_hz(sample_count=0, t_min=None, t_max=None) is None
    assert mean_hz(sample_count=1, t_min=0.0, t_max=0.0) is None


def test_mean_hz_none_when_span_is_zero_or_negative():
    assert mean_hz(sample_count=5, t_min=1.0, t_max=1.0) is None


def test_compute_drift_none_without_ground_truth():
    drift, note = compute_drift(None, (1.0, 2.0, 3.0))
    assert drift is None
    assert note == "not computed (no ground truth declared)"


def test_compute_drift_none_without_poses():
    drift, note = compute_drift({"x": 0.0, "y": 0.0, "z": 0.0}, None)
    assert drift is None
    assert note == "not computed (no poses recorded for this run)"


def test_compute_drift_none_with_malformed_ground_truth():
    drift, note = compute_drift({"x": 1.0, "y": 2.0}, (0.0, 0.0, 0.0))
    assert drift is None
    assert note == "not computed (ground truth is malformed)"


def test_compute_drift_computes_euclidean_distance():
    drift, note = compute_drift({"x": 0.0, "y": 0.0, "z": 0.0}, (3.0, 4.0, 0.0))
    assert drift == pytest.approx(5.0)
    assert note is None

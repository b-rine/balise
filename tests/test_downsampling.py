import hashlib
import uuid

import pytest

from app.models import Blob, FpgaMetric, FrameMeta, ImuSample, Pose, TtcEstimate
from app.schemas import FpgaMetricOut, FrameOut, ImuOut, PoseOut, TtcOut


async def _create_run(client) -> int:
    response = await client.post(
        "/runs", json={"platform": "jetson-orin", "source_type": "real"}
    )
    assert response.status_code == 201
    return response.json()["id"]


async def _post(client, run_id: int, stream: str, records: list[dict]) -> None:
    response = await client.post(
        f"/runs/{run_id}/{stream}",
        json={"batch_id": str(uuid.uuid4()), "records": records},
    )
    assert response.status_code == 202, response.text


def _imu_record(seq: int, t: float, value: float) -> dict:
    return {
        "seq": seq,
        "t": t,
        "ax": value,
        "ay": value + 1,
        "az": value + 2,
        "gx": value + 3,
        "gy": value + 4,
        "gz": value + 5,
    }


@pytest.mark.asyncio
async def test_decimation_returns_real_first_and_last_rows_per_nonempty_bucket(client):
    run_id = await _create_run(client)
    await _post(
        client,
        run_id,
        "imu",
        [_imu_record(0, 0.01, 10), _imu_record(1, 0.09, 20), _imu_record(2, 0.25, 30)],
    )

    first = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "first"}
    )
    last = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "last"}
    )

    assert first.status_code == last.status_code == 200
    assert [row["t"] for row in first.json()] == [0.01, 0.25]
    assert [row["t"] for row in last.json()] == [0.09, 0.25]
    assert all(set(row) == set(ImuOut.model_fields) for row in first.json() + last.json())


@pytest.mark.asyncio
async def test_aggregation_returns_expected_bucket_starts_counts_and_values(client):
    run_id = await _create_run(client)
    source = [(0.02, 2.0), (0.08, 4.0), (0.21, 9.0)]
    await _post(
        client,
        run_id,
        "imu",
        [_imu_record(seq, t, value) for seq, (t, value) in enumerate(source)],
    )

    response = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "mean"}
    )

    assert response.status_code == 200
    assert response.json() == [
        {
            "t": 0.0,
            "n": 2,
            "run_id": run_id,
            "ax": 3.0,
            "ay": 4.0,
            "az": 5.0,
            "gx": 6.0,
            "gy": 7.0,
            "gz": 8.0,
        },
        {
            "t": 0.2,
            "n": 1,
            "run_id": run_id,
            "ax": 9.0,
            "ay": 10.0,
            "az": 11.0,
            "gx": 12.0,
            "gy": 13.0,
            "gz": 14.0,
        },
    ]


@pytest.mark.asyncio
async def test_decimal_float_boundaries_are_bucketed_in_numeric(client):
    run_id = await _create_run(client)
    await _post(
        client,
        run_id,
        "imu",
        [_imu_record(0, 0.3, 3), _imu_record(1, 0.7, 7)],
    )

    response = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "mean"}
    )

    assert response.status_code == 200
    assert [(row["t"], row["n"]) for row in response.json()] == [(0.3, 1), (0.7, 1)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stream", "expected_name"), [("poses", "poses"), ("frames", "frame_meta")]
)
async def test_aggregation_is_rejected_for_pose_and_frame_streams(
    client, stream, expected_name
):
    run_id = await _create_run(client)
    response = await client.get(
        f"/runs/{run_id}/{stream}", params={"bucket_seconds": 1, "agg": "mean"}
    )
    assert response.status_code == 422
    assert expected_name in response.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [
        {"bucket_seconds": 1},
        {"agg": "first"},
        {"bucket_seconds": 0, "agg": "first"},
        {"bucket_seconds": -1, "agg": "first"},
        {"bucket_seconds": "inf", "agg": "first"},
        {"bucket_seconds": "nan", "agg": "first"},
        {"bucket_seconds": 1, "agg": "median"},
        {"limit": 0},
        {"limit": 50001},
    ],
)
async def test_invalid_downsampling_parameter_combinations_return_422(client, params):
    run_id = await _create_run(client)
    response = await client.get(f"/runs/{run_id}/imu", params=params)
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_downsampling_composes_with_time_range_and_limit(client):
    run_id = await _create_run(client)
    await _post(
        client,
        run_id,
        "imu",
        [_imu_record(i, t, i) for i, t in enumerate([0.05, 0.15, 0.25, 0.35])],
    )
    response = await client.get(
        f"/runs/{run_id}/imu",
        params={
            "t_start": 0.1,
            "t_end": 0.29,
            "bucket_seconds": 0.1,
            "agg": "first",
            "limit": 1,
        },
    )
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [0.15]


@pytest.mark.asyncio
async def test_equal_t_ties_are_resolved_by_id(client, db_session):
    run_id = await _create_run(client)
    batch_id = uuid.uuid4()
    first_values = _imu_record(0, 0.05, 1)
    second_values = _imu_record(1, 0.05, 2)
    first_values.pop("seq")
    second_values.pop("seq")
    rows = [
        ImuSample(run_id=run_id, batch_id=batch_id, seq=0, **first_values),
        ImuSample(run_id=run_id, batch_id=batch_id, seq=1, **second_values),
    ]
    db_session.add_all(rows)
    await db_session.commit()
    await db_session.refresh(rows[0])
    await db_session.refresh(rows[1])

    first = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "first"}
    )
    last = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "last"}
    )
    assert first.status_code == last.status_code == 200
    assert first.json()[0]["id"] == min(row.id for row in rows)
    assert last.json()[0]["id"] == max(row.id for row in rows)


@pytest.mark.asyncio
async def test_empty_range_returns_empty_list(client):
    run_id = await _create_run(client)
    response = await client.get(
        f"/runs/{run_id}/imu",
        params={"t_start": 10, "bucket_seconds": 0.1, "agg": "mean"},
    )
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.asyncio
async def test_fpga_aggregation_groups_each_stage_separately(client):
    run_id = await _create_run(client)
    records = [
        {"seq": 0, "t": 0.01, "stage": "rectify", "latency_us": 10, "throughput_mbps": 100},
        {"seq": 1, "t": 0.02, "stage": "rectify", "latency_us": 30, "throughput_mbps": 300},
        {"seq": 2, "t": 0.03, "stage": "warp", "latency_us": 100, "throughput_mbps": 1000},
        {"seq": 3, "t": 0.04, "stage": "warp", "latency_us": 200, "throughput_mbps": 2000},
    ]
    await _post(client, run_id, "fpga_metrics", records)
    response = await client.get(
        f"/runs/{run_id}/fpga_metrics", params={"bucket_seconds": 0.1, "agg": "mean"}
    )
    assert response.status_code == 200
    assert response.json() == [
        {"t": 0.0, "n": 2, "run_id": run_id, "stage": "rectify", "latency_us": 20.0, "throughput_mbps": 200.0},
        {"t": 0.0, "n": 2, "run_id": run_id, "stage": "warp", "latency_us": 150.0, "throughput_mbps": 1500.0},
    ]


@pytest.mark.asyncio
async def test_ttc_aggregation_groups_each_object_separately(client):
    run_id = await _create_run(client)
    records = [
        {"seq": 0, "t": 0.01, "object_id": "a", "ttc_seconds": 1},
        {"seq": 1, "t": 0.02, "object_id": "a", "ttc_seconds": 3},
        {"seq": 2, "t": 0.03, "object_id": "b", "ttc_seconds": 10},
        {"seq": 3, "t": 0.04, "object_id": "b", "ttc_seconds": 20},
    ]
    await _post(client, run_id, "ttc", records)
    response = await client.get(
        f"/runs/{run_id}/ttc", params={"bucket_seconds": 0.1, "agg": "mean"}
    )
    assert response.status_code == 200
    assert response.json() == [
        {"t": 0.0, "n": 2, "run_id": run_id, "object_id": "a", "ttc_seconds": 2.0},
        {"t": 0.0, "n": 2, "run_id": run_id, "object_id": "b", "ttc_seconds": 15.0},
    ]


@pytest.mark.asyncio
async def test_negative_t_buckets_downward(client):
    run_id = await _create_run(client)
    await _post(client, run_id, "imu", [_imu_record(0, -0.05, 1)])
    response = await client.get(
        f"/runs/{run_id}/imu", params={"bucket_seconds": 0.1, "agg": "mean"}
    )
    assert response.status_code == 200
    assert response.json()[0]["t"] == -0.1


@pytest.mark.asyncio
async def test_pose_stream_decimates_to_one_real_row_per_bucket(client):
    run_id = await _create_run(client)
    records = [
        {"seq": i, "t": t, "x": float(i), "y": 0.0, "z": 0.0,
         "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
        for i, t in enumerate([0.01, 0.09, 0.25])
    ]
    await _post(client, run_id, "poses", records)

    first = await client.get(
        f"/runs/{run_id}/poses", params={"bucket_seconds": 0.1, "agg": "first"}
    )
    last = await client.get(
        f"/runs/{run_id}/poses", params={"bucket_seconds": 0.1, "agg": "last"}
    )

    assert first.status_code == last.status_code == 200
    assert [(row["t"], row["x"]) for row in first.json()] == [(0.01, 0.0), (0.25, 2.0)]
    assert [(row["t"], row["x"]) for row in last.json()] == [(0.09, 1.0), (0.25, 2.0)]
    assert all(set(row) == set(PoseOut.model_fields) for row in first.json() + last.json())


@pytest.mark.asyncio
async def test_frame_stream_decimates_to_one_real_row_per_bucket(client):
    run_id = await _create_run(client)
    refs = []
    for i in range(3):
        body = f"decimated frame {i}".encode()
        ref = f"sha256:{hashlib.sha256(body).hexdigest()}"
        assert (await client.put(f"/blobs/{ref}", content=body)).status_code == 204
        refs.append(ref)
    records = [
        {"seq": i, "t": t, "blob_ref": refs[i], "width": 1920, "height": 1080}
        for i, t in enumerate([0.01, 0.09, 0.25])
    ]
    await _post(client, run_id, "frames", records)

    first = await client.get(
        f"/runs/{run_id}/frames", params={"bucket_seconds": 0.1, "agg": "first"}
    )
    last = await client.get(
        f"/runs/{run_id}/frames", params={"bucket_seconds": 0.1, "agg": "last"}
    )

    assert first.status_code == last.status_code == 200
    assert [(row["t"], row["blob_ref"]) for row in first.json()] == [
        (0.01, refs[0]),
        (0.25, refs[2]),
    ]
    assert [(row["t"], row["blob_ref"]) for row in last.json()] == [
        (0.09, refs[1]),
        (0.25, refs[2]),
    ]
    assert all(set(row) == set(FrameOut.model_fields) for row in first.json() + last.json())


@pytest.mark.asyncio
async def test_ttc_min_reduces_within_each_object_not_across_them(client):
    run_id = await _create_run(client)
    records = [
        {"seq": 0, "t": 0.01, "object_id": "a", "ttc_seconds": 5},
        {"seq": 1, "t": 0.02, "object_id": "a", "ttc_seconds": 3},
        {"seq": 2, "t": 0.03, "object_id": "b", "ttc_seconds": 9},
        {"seq": 3, "t": 0.04, "object_id": "b", "ttc_seconds": 20},
    ]
    await _post(client, run_id, "ttc", records)
    response = await client.get(
        f"/runs/{run_id}/ttc", params={"bucket_seconds": 0.1, "agg": "min"}
    )
    assert response.status_code == 200
    assert response.json() == [
        {"t": 0.0, "n": 2, "run_id": run_id, "object_id": "a", "ttc_seconds": 3.0},
        {"t": 0.0, "n": 2, "run_id": run_id, "object_id": "b", "ttc_seconds": 9.0},
    ]


@pytest.mark.asyncio
async def test_fpga_max_reduces_within_each_stage_not_across_them(client):
    run_id = await _create_run(client)
    records = [
        {"seq": 0, "t": 0.01, "stage": "rectify", "latency_us": 10, "throughput_mbps": 100},
        {"seq": 1, "t": 0.02, "stage": "rectify", "latency_us": 30, "throughput_mbps": 300},
        {"seq": 2, "t": 0.03, "stage": "warp", "latency_us": 200, "throughput_mbps": 2000},
        {"seq": 3, "t": 0.04, "stage": "warp", "latency_us": 100, "throughput_mbps": 1000},
    ]
    await _post(client, run_id, "fpga_metrics", records)
    response = await client.get(
        f"/runs/{run_id}/fpga_metrics", params={"bucket_seconds": 0.1, "agg": "max"}
    )
    assert response.status_code == 200
    assert response.json() == [
        {
            "t": 0.0,
            "n": 2,
            "run_id": run_id,
            "stage": "rectify",
            "latency_us": 30.0,
            "throughput_mbps": 300.0,
        },
        {
            "t": 0.0,
            "n": 2,
            "run_id": run_id,
            "stage": "warp",
            "latency_us": 200.0,
            "throughput_mbps": 2000.0,
        },
    ]


@pytest.mark.asyncio
async def test_limit_bounds_bucket_rows_on_the_aggregation_path(client):
    run_id = await _create_run(client)
    await _post(
        client,
        run_id,
        "imu",
        [_imu_record(i, t, i) for i, t in enumerate([0.05, 0.15, 0.25])],
    )
    response = await client.get(
        f"/runs/{run_id}/imu",
        params={"bucket_seconds": 0.1, "agg": "mean", "limit": 2},
    )
    assert response.status_code == 200
    assert [row["t"] for row in response.json()] == [0.0, 0.1]


@pytest.mark.asyncio
async def test_no_parameter_responses_exactly_match_existing_output_models(client, db_session):
    run_id = await _create_run(client)
    batch_id = uuid.uuid4()
    blob_body = b"downsampling compatibility frame"
    blob_ref = f"sha256:{hashlib.sha256(blob_body).hexdigest()}"
    db_session.add(Blob(blob_ref=blob_ref, size_bytes=len(blob_body), content_type="image/jpeg"))
    objects = [
        Pose(run_id=run_id, batch_id=batch_id, seq=1, t=1.0, x=1, y=2, z=3, qw=1, qx=0, qy=0, qz=0, cov_json={"x": 1}),
        ImuSample(run_id=run_id, batch_id=batch_id, seq=1, t=1.0, ax=1, ay=2, az=3, gx=4, gy=5, gz=6),
        FrameMeta(run_id=run_id, batch_id=batch_id, seq=1, t=1.0, frame_path="frame.jpg", blob_ref=blob_ref, width=640, height=480, exposure_ms=2.5),
        TtcEstimate(run_id=run_id, batch_id=batch_id, seq=1, t=1.0, object_id="car", ttc_seconds=2.5, bbox_json={"x": 4}),
        FpgaMetric(run_id=run_id, batch_id=batch_id, seq=1, t=1.0, stage="warp", latency_us=5.5, throughput_mbps=6.5),
    ]
    db_session.add_all(objects)
    await db_session.commit()
    for obj in objects:
        await db_session.refresh(obj)

    cases = [
        ("poses", PoseOut, objects[0]),
        ("imu", ImuOut, objects[1]),
        ("frames", FrameOut, objects[2]),
        ("ttc", TtcOut, objects[3]),
        ("fpga_metrics", FpgaMetricOut, objects[4]),
    ]
    for stream, schema, obj in cases:
        response = await client.get(f"/runs/{run_id}/{stream}")
        assert response.status_code == 200
        expected = schema.model_validate(obj).model_dump(mode="json")
        body = response.json()
        assert body == [expected]
        assert set(body[0]) == set(schema.model_fields)
        assert {name: type(value) for name, value in body[0].items()} == {
            name: type(value) for name, value in expected.items()
        }

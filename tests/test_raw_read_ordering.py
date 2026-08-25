import uuid

import pytest
from sqlalchemy import text

from app.downsample import raw_query
from app.models import FpgaMetric, FrameMeta, ImuSample, Pose, TtcEstimate

TIED_T = 0.05


async def _create_run(client) -> int:
    response = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    assert response.status_code == 201
    return response.json()["id"]


@pytest.mark.parametrize("model", [Pose, ImuSample, FrameMeta, TtcEstimate, FpgaMetric])
def test_raw_query_breaks_t_ties_by_id(model):
    compiled = str(raw_query(model, 1, None, None, 10))
    table = model.__tablename__
    assert f"ORDER BY {table}.t, {table}.id" in compiled


@pytest.mark.asyncio
async def test_limited_raw_read_returns_the_lowest_ids_of_a_t_tie(client, db_session):
    run_id = await _create_run(client)
    batch_id = uuid.uuid4()
    rows = [
        ImuSample(
            run_id=run_id,
            batch_id=batch_id,
            seq=i,
            t=TIED_T,
            ax=i,
            ay=i,
            az=i,
            gx=i,
            gy=i,
            gz=i,
        )
        for i in range(6)
    ]
    db_session.add_all(rows)
    await db_session.commit()
    for row in rows:
        await db_session.refresh(row)
    ids = sorted(row.id for row in rows)

    # An UPDATE writes a new tuple version at the end of the heap, so scan order
    # no longer matches id order — which is all `ORDER BY t` alone would give.
    await db_session.execute(
        text("UPDATE imu_samples SET ax = ax + 1 WHERE id = :id"), {"id": ids[0]}
    )
    await db_session.commit()
    await db_session.execute(text("ANALYZE imu_samples"))
    await db_session.commit()

    response = await client.get(f"/runs/{run_id}/imu", params={"limit": 3})

    assert response.status_code == 200
    assert [row["id"] for row in response.json()] == ids[:3]

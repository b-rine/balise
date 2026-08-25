from collections.abc import Sequence
from decimal import Decimal
from math import isfinite
from typing import Any

from fastapi import HTTPException
from sqlalchemy import BigInteger, Numeric, cast, func, literal, select
from sqlalchemy.dialects.postgresql import DOUBLE_PRECISION
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql import Select
from sqlalchemy.sql.elements import ColumnElement

AGGREGATES = {"mean", "min", "max"}
DECIMATORS = {"first", "last"}
ALLOWED_AGGREGATIONS = {
    "poses": DECIMATORS,
    "frame_meta": DECIMATORS,
    "imu_samples": DECIMATORS | AGGREGATES,
    "ttc_estimates": DECIMATORS | AGGREGATES,
    "fpga_metrics": DECIMATORS | AGGREGATES,
}


def bucket_expression(model: Any, bucket_seconds: float) -> ColumnElement[float]:
    """The bucket key, computed in `numeric` so that widths with a short decimal
    form (0.1, 0.05, ...) do not land a row one bucket low — see D2 in
    docs/DOWNSAMPLING_PLAN.md. The width is bound as `numeric` via the float's
    shortest round-trip repr; binding it as `float8` would hand PostgreSQL a
    15-significant-digit conversion before the exact arithmetic starts."""
    width = literal(Decimal(repr(bucket_seconds)), Numeric)
    return cast(func.floor(cast(model.t, Numeric) / width) * width, DOUBLE_PRECISION)


def _range_query(
    query: Select,
    model: Any,
    run_id: int,
    t_start: float | None,
    t_end: float | None,
) -> Select:
    query = query.where(model.run_id == run_id)
    if t_start is not None:
        query = query.where(model.t >= t_start)
    if t_end is not None:
        query = query.where(model.t <= t_end)
    return query


def raw_query(
    model: Any,
    run_id: int,
    t_start: float | None,
    t_end: float | None,
    limit: int | None,
) -> Select:
    # `(t, id)`, not `t` alone: rows can share a `t`, so with `limit` the tie
    # decides which subset comes back — see D6 in docs/DOWNSAMPLING_PLAN.md.
    query = _range_query(select(model), model, run_id, t_start, t_end).order_by(
        model.t, model.id
    )
    if limit is not None:
        query = query.limit(limit)
    return query


def aggregate_query(
    model: Any,
    numeric_columns: Sequence[InstrumentedAttribute],
    group_columns: Sequence[InstrumentedAttribute],
    run_id: int,
    bucket_seconds: float,
    agg: str,
    t_start: float | None,
    t_end: float | None,
    limit: int | None,
) -> Select:
    bucket = bucket_expression(model, bucket_seconds)
    aggregate = {"mean": func.avg, "min": func.min, "max": func.max}[agg]
    query = select(
        bucket.label("t"),
        cast(func.count(), BigInteger).label("n"),
        literal(run_id).label("run_id"),
        *group_columns,
        *(aggregate(col).label(col.key) for col in numeric_columns),
    )
    query = _range_query(query, model, run_id, t_start, t_end)
    query = query.group_by(bucket, *group_columns).order_by(bucket, *group_columns)
    if limit is not None:
        query = query.limit(limit)
    return query


def decimate_query(
    model: Any,
    run_id: int,
    bucket_seconds: float,
    agg: str,
    t_start: float | None,
    t_end: float | None,
    limit: int | None,
) -> Select:
    bucket = bucket_expression(model, bucket_seconds)
    query = _range_query(select(model).distinct(bucket), model, run_id, t_start, t_end)
    if agg == "first":
        query = query.order_by(bucket, model.t, model.id)
    else:
        query = query.order_by(bucket, model.t.desc(), model.id.desc())
    if limit is not None:
        query = query.limit(limit)
    return query


def validate_params(
    stream: str,
    bucket_seconds: float | None,
    agg: str | None,
    limit: int | None,
) -> None:
    if (bucket_seconds is None) != (agg is None):
        raise HTTPException(
            status_code=422,
            detail="bucket_seconds and agg must be provided together",
        )
    if bucket_seconds is not None and not (isfinite(bucket_seconds) and bucket_seconds > 0):
        raise HTTPException(
            status_code=422, detail="bucket_seconds must be a finite value greater than 0"
        )
    if limit is not None and not 1 <= limit <= 50000:
        raise HTTPException(status_code=422, detail="limit must be between 1 and 50000")
    if agg is not None and agg not in ALLOWED_AGGREGATIONS[stream]:
        if agg in AGGREGATES and stream in {"poses", "frame_meta"}:
            reason = (
                "quaternion aggregation is not a valid mean rotation"
                if stream == "poses"
                else "frame metadata does not represent aggregatable quantities"
            )
            raise HTTPException(status_code=422, detail=f"{stream}: {reason}")
        raise HTTPException(
            status_code=422,
            detail=f"{stream}: agg must be one of {sorted(ALLOWED_AGGREGATIONS[stream])}",
        )

from typing import Annotated

from fastapi import Depends, HTTPException
from pydantic import Field

INT32_MIN, INT32_MAX = -(2**31), 2**31 - 1
INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1

# Postgres `integer`/`bigint`: a caller-supplied value wider than the column it
# reaches makes asyncpg raise DataError, which surfaces as a 500.
Int32 = Annotated[int, Field(ge=INT32_MIN, le=INT32_MAX)]
Int64 = Annotated[int, Field(ge=INT64_MIN, le=INT64_MAX)]


def _run_id_path(run_id: int) -> int:
    """`runs.id` is `integer`, so a wider id names no run — 404 keeps that
    indistinguishable from every other absent run."""
    if not INT32_MIN <= run_id <= INT32_MAX:
        raise HTTPException(status_code=404, detail="run not found")
    return run_id


RunId = Annotated[int, Depends(_run_id_path)]

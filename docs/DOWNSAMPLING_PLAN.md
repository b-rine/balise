# Downsampling Plan

## Why this exists

`autonomy-infra-projects.md` scopes Balise's query API as "range queries,
**downsampling**, and filtered queries". Range and filtered queries are built;
downsampling never was. Today `GET /runs/{id}/imu?t_start=&t_end=` returns every
row in the window with no bucketing and no bound — at 200 Hz over a ten-minute
run that is 120k rows in one JSON response, which is unusable for the trajectory
chart in the web UI, for Grafana, and for any client that wants an overview of a
long run.

This plan adds per-bucket reduction to the five per-run stream endpoints. It
adds no new routes: the doc's API surface stays exactly as specified, and
requests that omit the new parameters return the same fields with the same
values they do today (pinned by a test — see D4).

## D1 — Bucket on `t`, never on `received_at`

Buckets are computed from `t`, the run-relative monotonic offset every one of
these endpoints already filters on.

`received_at` is the hypertable partitioning column: server wall-clock at insert
time. It has no fixed relationship to `t` — the ingest client buffers batches to
SQLite across a network drop and resends them later, so a bucket over
`received_at` can span an arbitrary and non-contiguous slice of the actual run.
Bucketing on it would produce numbers that look plausible and mean nothing.

This also decides the mechanism. TimescaleDB's `time_bucket` accepts
smallint/int/bigint and the timestamp/date types; `t` is `double precision`, so
`time_bucket` is not applicable to it at all. Buckets are therefore plain SQL:

```sql
floor(t / :bucket_seconds) * :bucket_seconds
```

Consequence worth stating: this feature has no TimescaleDB dependency and works
on plain Postgres.

## D2 — Compute the bucket in `numeric`, not `double precision`

The expression above is wrong in floating point. With `bucket_seconds = 0.1` and
`t = 0.3`, `0.3 / 0.1` evaluates to `2.9999999999999996`, `floor` gives `2`, and
the row lands in bucket `0.2` instead of `0.3`. The error is not hypothetical —
it hits exactly the round decimal bucket widths a caller is most likely to pass.

The bucket key is therefore computed in exact decimal and cast back once:

```sql
(floor(t::numeric / :bucket_seconds::numeric) * :bucket_seconds::numeric)::double precision AS bucket_t
```

`0.3::numeric / 0.1::numeric` is exactly `3`, and the cast back to
`double precision` happens after flooring, so it cannot reintroduce the error.

Be precise about the strength of this, though: PostgreSQL's `numeric` division
is *not* unconditionally exact. It produces a result rounded to a computed
scale (at least 16 significant digits), so for a pathological width — one with
no short decimal form, say `1/3` — a quotient just below an integer can round up
to it and place a row one bucket high. What this decision actually buys is:

- every width with a finite short decimal representation (`0.1`, `0.05`, `0.001`,
  and every value a caller realistically passes) is exact, which is precisely the
  set the naive `double precision` expression gets **wrong**;
- for any other width the residual misplacement is bounded by rounding at ≥16
  significant digits — the same order as the float representation error already
  present in `t` itself. A row that lands within that distance of a boundary has
  no well-defined correct bucket to begin with, so either neighbour is defensible.

Exactness for arbitrary widths would need a correction term (re-checking
`k * w <= t < (k+1) * w` and adjusting `k`). That is deliberately not built: it
guards a case that is indistinguishable from float noise in the input.

## D3 — Two reductions, because averaging is wrong for two of the five streams

There is no single correct reduction across these streams, and offering only
`mean` would silently produce garbage for two of them.

**Aggregation** (`mean`, `min`, `max`) reduces each numeric column over the
bucket and returns a *synthetic* row.

**Decimation** (`first`, `last`) returns one *real, unmodified row* per bucket.

Per-stream permitted values:

| stream | `first` / `last` | `mean` / `min` / `max` | why |
| --- | --- | --- | --- |
| `poses` | yes | **rejected** | Component-wise averaging of `qw,qx,qy,qz` does not produce the mean rotation, and does not even produce a unit quaternion. A correct quaternion mean needs eigendecomposition of the outer-product matrix; silently emitting a non-unit quaternion that renders as a plausible orientation is worse than refusing. |
| `frame_meta` | yes | **rejected** | `blob_ref`, `frame_path`, `width`, `height` are not quantities. A "mean frame" is meaningless, and an averaged `blob_ref` cannot exist. |
| `imu_samples` | yes | yes | `ax..gz` are physical quantities; the mean over a bucket is the standard decimation for plotting. |
| `ttc_estimates` | yes | yes | `ttc_seconds` averages meaningfully, but `min` is the operationally interesting one (the worst case in the bucket is what a near-collision review wants) — so all three are offered and none is defaulted. |
| `fpga_metrics` | yes | yes | `latency_us` and `throughput_mbps` are quantities; `mean` and `max` are both routinely wanted. |

Requesting a rejected aggregate returns `422` naming the stream and the reason,
not a generic validation error.

### D3a — Two streams must group by a categorical column, not by bucket alone

`fpga_metrics` and `ttc_estimates` each carry a column that makes a
bucket-only aggregate meaningless:

- **`fpga_metrics.stage`.** Rows in one bucket come from different pipeline
  stages (`rectify`, `warp`, …) with different latency profiles. A mean over the
  bucket alone averages `latency_us` across unrelated stages and reports a number
  that describes no stage. The grouping key is therefore **`(bucket, stage)`**.
- **`ttc_estimates.object_id`.** One bucket holds estimates for several tracked
  objects. A mean across them is an average time-to-collision for a set of
  different objects, which is not a quantity. The grouping key is
  **`(bucket, object_id)`**.

Bucket rows for these two streams carry the grouping column, and ordering is by
`(bucket, stage)` / `(bucket, object_id)` so the output is deterministic.

This does cost one thing worth naming: "the minimum TTC anywhere in this bucket,
across every object" — the near-collision review query D3 calls out — is now a
`min` over the returned per-object minima rather than a single row. That is a
cheap client-side reduction over a correct answer, and it is strictly better than
a single row computed from a grouping that silently mixes objects. Decimation
(`first`/`last`) is unaffected: it returns whole real rows, which already carry
their own `stage`/`object_id`.

`imu_samples` and `poses` have no such column — every row in a bucket describes
the same single sensor — so they group by bucket alone.

`x`, `y`, `z` on `poses` *would* average correctly. They are still not offered,
because a response carrying an averaged position next to a decimated quaternion
would be two different rows welded together and labelled as one.

## D4 — Response shape follows the reduction

Decimation returns real rows, so it returns the existing `PoseOut`, `ImuOut`,
`FrameOut`, `TtcOut`, `FpgaMetricOut` unchanged — same `id`, same every field.

Aggregation cannot: there is no `id`, no `seq`, no `cov_json` for a synthesised
bucket. It returns a new `*BucketOut` per stream carrying:

- `t` — the bucket's **start**, not the mean of the members' `t`
- `n` — how many rows the bucket reduced
- `run_id`
- one field per aggregated numeric column, named identically to the raw column

Non-numeric columns are omitted from bucket rows rather than nulled, so a client
cannot mistake an absent field for a measured null.

The two shapes are trivially distinguishable — bucket rows have `n` and no `id`.
The endpoints declare `response_model=None` and return already-constructed
Pydantic objects, so FastAPI serialises exactly what the handler built. A
declared union `list[ImuOut] | list[ImuBucketOut]` is deliberately avoided:
Pydantic union coercion picks the first member that validates, which for these
overlapping shapes can silently reshape the response.

Dropping `response_model` does move the raw path off FastAPI's
`from_attributes=True` validation and onto explicit construction. The output
should be identical, but "should be" is not a guarantee — and `pyproject.toml`
pins only `fastapi>=0.115` with no upper bound, so a future install could change
serialisation behaviour underneath it. The guarantee is therefore made by a
**test**, not by an assumption: for every stream, a no-parameter request's JSON
body must have exactly the field set of the corresponding `*Out` model, with the
same types. That test is what makes the compatibility claim falsifiable.

## D4a — Negative and non-finite `t`

Neither the schema nor the ingest validators constrain `t` to be finite or
non-negative (`app/models.py` stores `double precision`; `app/schemas.py` accepts
a bare `float`), so both cases are reachable today.

- **Negative `t`** buckets by mathematical floor: `t = -0.05` with
  `bucket_seconds = 0.1` lands in bucket `-0.1`, not `-0.0`. This is the correct
  reading of `floor` and needs no special case, only a test pinning it.
- **`NaN` / `±Infinity` in `t`** produce a `NaN` bucket key, which serialises to
  bare `NaN` in JSON and is not valid JSON for a strict parser.

The second is **not introduced by this feature** — a non-finite `t` already
breaks the existing raw endpoints the same way, since `PoseOut.t` serialises the
stored value directly. Fixing it belongs at the ingest boundary (reject
non-finite `t` with `422`), which is a separate change with its own commit and
its own test, not something to smuggle in here. This plan's obligation is to not
make it worse, and to name it.

## D5 — Parameters

Added to all five `GET /runs/{id}/{stream}` endpoints:

| param | type | rules |
| --- | --- | --- |
| `bucket_seconds` | `float` | `> 0`. Absent ⇒ no downsampling, current behaviour exactly. |
| `agg` | `str` | One of `first`, `last`, `mean`, `min`, `max`, subject to D3. Required when `bucket_seconds` is given; rejected with `422` when it is not, since it would otherwise silently do nothing. |
| `limit` | `int` | Optional, `1 <= limit <= 50000`. Applies to rows actually returned — raw rows when not downsampling, bucket rows when downsampling. |

`bucket_seconds` without `agg`, and `agg` without `bucket_seconds`, are both
`422`. Neither has a safe default: defaulting `agg` would pick a reduction on the
caller's behalf that D3 says is stream-specific, and defaulting
`bucket_seconds` would change existing responses.

`limit` deliberately does **not** get a default. Imposing one would silently
truncate today's unbounded responses, which is a worse failure than a large
response: the caller cannot tell a truncated answer from a complete one. The
unbounded raw query remains available and remains the caller's responsibility;
`bucket_seconds` is the supported way to bound it.

## D6 — Determinism and gaps

**`first`/`last` order by `(t, id)`**, not `t` alone. Several rows can share a
`t` — the ingest client stamps a whole loop iteration with one `t` — so `t`
alone leaves the choice up to the plan, and the same query can return different
rows on different runs.

**The raw path orders by `(t, id)` as well**, for the same reason: once `limit`
(D5) can truncate an unbucketed read, `ORDER BY t` alone lets PostgreSQL return
any subset of the rows tied on the cut-off `t`.

**Empty buckets are absent, not gap-filled.** A bucket with no rows produces no
row. Gap-filling would require choosing an interpolation policy (and, on the
Timescale path, `time_bucket_gapfill`); absence is honest and a client that
wants a fixed-width series can reconstruct it from `bucket_seconds`.

**Ordering is by bucket start ascending**, matching the raw endpoints'
`ORDER BY t, id`.

## D7 — One shared implementation, not five copies

The five routers currently each hand-roll their range query. The reduction is
identical across them modulo the column list, so it goes in one new module
`app/downsample.py`:

```python
def bucket_expression(bucket_seconds: float) -> ColumnElement[float]: ...

def aggregate_query(model, numeric_columns, group_columns, run_id,
                    bucket_seconds, agg, t_start, t_end, limit): ...

def decimate_query(model, run_id, bucket_seconds, agg, t_start, t_end, limit): ...

def validate_params(stream, bucket_seconds, agg, limit) -> None: ...
```

`group_columns` is what carries D3a: `[FpgaMetric.stage]` for `fpga_metrics`,
`[TtcEstimate.object_id]` for `ttc_estimates`, and `[]` for `imu_samples`. It is
a required positional argument rather than an optional one with a `[]` default,
so adding a stream forces an explicit answer to "does this have a categorical
column?" instead of silently inheriting the wrong grouping.

Decimation uses `DISTINCT ON (bucket) ... ORDER BY bucket, t, id` for `first`
and the same with `t DESC, id DESC` for `last` — one index-friendly pass, no
window function and no self-join.

Each router keeps ownership of its own column list and its own permitted-`agg`
set, since those are per-stream facts, and calls the shared builder.

## Roadmap

1. `app/downsample.py`: bucket expression (D2), the two query builders (D7), and
   parameter validation (D3/D5). Unit-testable without a router.
2. `app/schemas.py`: `ImuBucketOut` (`t`, `n`, `run_id`, `ax..gz`),
   `TtcBucketOut` (`t`, `n`, `run_id`, **`object_id`**, `ttc_seconds`),
   `FpgaMetricBucketOut` (`t`, `n`, `run_id`, **`stage`**, `latency_us`,
   `throughput_mbps`). Poses and frames get none — they are decimation-only by
   D3.
3. Wire the five `GET /runs/{id}/{stream}` endpoints to the shared builder,
   preserving the existing no-parameter path byte for byte.
4. Tests (`tests/test_downsampling.py`):
   - decimation returns real rows, one per non-empty bucket, `first` vs `last`
     picking different rows;
   - aggregation returns bucket starts and correct `n`, verified against values
     computed in the test rather than re-derived from the same SQL;
   - **the D2 boundary case**: `bucket_seconds=0.1` with `t` values including
     `0.3` and `0.7` land in their own buckets, which fails on the naive
     double-precision expression;
   - `mean` on `poses` and on `frames` → `422` with the stream named;
   - `bucket_seconds` without `agg`, `agg` without `bucket_seconds`,
     `bucket_seconds <= 0`, `limit` out of range → `422`;
   - downsampling composes with `t_start`/`t_end`;
   - ties on `t` resolve deterministically by `id`;
   - a stream with no rows in range returns `[]`, not an error;
   - **D3a**: two `fpga_metrics` stages in one bucket produce two rows, each
     averaging only its own stage — the test fails if a single mixed row comes
     back. Same for two `object_id`s in one `ttc_estimates` bucket;
   - **D4a**: a negative `t` buckets downward (`-0.05` → `-0.1`), not toward zero;
   - **D4 compatibility**: for each of the five streams, a request with no new
     parameters returns JSON whose field set is exactly the corresponding `*Out`
     model's fields, with the same types.
5. Docs: README API surface and a usage example; this plan's decisions are the
   reference for *why*, so the README stays short.

## Out of scope

- **Gap-filling / interpolation** (D6).
- **Downsampling the cross-run `GET /ttc` filter.** It is a "find the events"
  endpoint, not a "plot the series" one; bucketing across runs would mix
  unrelated time bases, since `t` is run-relative.
- **Continuous aggregates / materialised rollups.** A TimescaleDB continuous
  aggregate would make this cheaper at scale, but it fixes the bucket width at
  definition time, which is the opposite of what a caller-supplied
  `bucket_seconds` needs. Worth revisiting only if a fixed set of widths emerges.
- **Server-enforced row caps** (D5).
- **Rejecting non-finite `t` at ingestion** (D4a) — a real pre-existing defect,
  but a separate change with its own commit.
- **A bucket-only aggregate for `ttc_estimates`** ("worst case across all
  objects in one row"). D3a explains why it is a client-side `min` over correct
  per-object rows rather than a second grouping mode.

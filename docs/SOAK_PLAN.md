# Soak / Concurrency Harness Plan

## Why this exists

Balise's 313-test suite is deterministic and single-threaded: every test drives
the ASGI app in-process through `httpx.ASGITransport`, one request at a time,
against a database that is truncated between tests. Nothing in it exercises the
properties that only exist under sustained concurrent load:

- the `ingest_batches` ledger gate under *simultaneous* retries of the same
  `batch_id` (the single most important reliability property in the system —
  `BALISE_OVERVIEW.md` Component 3);
- the local blob store's spool/publish sequence under *simultaneous* PUTs of
  identical bytes;
- read endpoints running against tables that are being written while they read.

Four sibling repos already have such a harness. This is the plan for Balise's.

`scripts/soak.py` is a committed CLI tool, not a pytest test. It must not be
collected by the suite: `pytest --collect-only` stays at 313. It lives in
`scripts/`, which is not on the collection path, and its filename does not match
`test_*.py`.

## Shape

```
scripts/soak.py
  ├── scratch environment (creates and drops its own database + blob roots)
  ├── load generator  (N asyncio workers over real HTTP to a real uvicorn)
  ├── fact gathering  (one read-only REPEATABLE READ snapshot + one FS walk)
  ├── checkers        (pure functions: facts + expectations -> violations)
  └── report          (ops, per-outcome counts, checks per invariant, violations)
```

The split between *gathering* and *checking* is deliberate: the checkers are
pure functions over plain dataclasses, so they can be fed planted violations in
memory (`--self-test`) without a database. That is how the harness proves it can
fail.

### Scratch environment

- Database: `balise_soak_<pid>_<epoch>`, created with `CREATE DATABASE` on the
  `postgres` maintenance database and dropped in a `finally`. The main `balise`
  database is never touched.
- Migrations: `alembic upgrade 0002` → `alembic stamp 0003` → `alembic upgrade
  0004`, each a subprocess with `DATABASE_URL` pointed at the scratch database.
  `0003` creates the cluster-wide `balise_ro` role, which already exists on this
  cluster, so it is stamped rather than run. (`0003` also `GRANT`s on the
  literal database name `balise`, which is a second reason it cannot run here.)
- Blob roots: `--scratch-root` (default: a `tempfile.mkdtemp()`), with
  `spool/` and `blobs/` subdirectories on the same filesystem — `app/main.py`
  refuses to start otherwise, since publishing uses `os.replace`.
- Server: a real `uvicorn app.main:app` subprocess on a free port, with
  `DATABASE_URL`, `API_KEY`, `BLOB_BACKEND=local`, `BLOB_SPOOL_ROOT`,
  `BLOB_LOCAL_ROOT` in its environment; stdout/stderr to a log file the harness
  reads at the end. Readiness is `GET /health` polled with a timeout. Torn down
  by the PID the harness captured — never by name matching.

### Load generator

`--concurrency` worker tasks share one `httpx.AsyncClient` and a
`random.Random(--seed + worker_index)`, so a run is reproducible given the same
seed and shape. `--runs` runs are created up front and shared by all workers, so
workers contend on the same rows, the same ledger, and the same blobs.

Per iteration a worker picks an op:

| op | what it does |
| --- | --- |
| `ingest` | one batch of 1–25 records into one of the five streams |
| `retry` | re-sends an already-sent batch with the **same** `batch_id` and identical body, at `--retry-rate`; the retry may be fired *concurrently* with the original (`asyncio.gather` of k identical POSTs) — this is what makes it a race and not a replay |
| `blob` | PUT random bytes; at `--dup-blob-rate` instead fires k simultaneous PUTs of **identical** bytes and then a GET |
| `frames` | PUT a blob, then ingest a `frame_meta` batch naming it |
| `query` | range / downsample / cross-run / summary GETs (invariant 7) |
| `adversarial` | GETs with hostile parameters (invariant 8) |
| `reject` | deliberately invalid ingest (non-finite `t`, NUL text, oversize int) that must be refused with 4xx and must leave no row — checked against that exact `(run_id, stream, batch_id)`, never against a global row count |
| `patch` | `PATCH /runs/{id}` (mark ended / set ground truth) concurrently with reads of the same run, and a live `GET /runs/{id}/summary` — driven for I8, asserted only where race-free |
| `abort` | at `--abort-rate`, a raw-socket PUT that sends a partial body and closes, to test spool cleanup on client disconnect |

**Sealed runs.** A subset of runs (`--sealed-runs`, default 2) receive a fixed,
fully-known workload up front and are then never written to again. Invariant 7's
raw-vs-downsampled comparison is only ever run against a sealed run — see
"Avoiding false positives" below.

### Fact gathering

One pass gathers:

1. **DB facts**, inside a single
   `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY` against the
   scratch database via `asyncpg` (raw, not SQLAlchemy — no ORM identity map to
   reason about). Every DB check for that pass reads that one snapshot. This is
   not a nicety: reading `ingest_batches` and `poses` in two separate statements
   makes an ordinary in-flight commit look like "a ledger row with no records".
2. **FS facts**, walked *after* the snapshot closes: every file under the blob
   root with its size and SHA-256, and every `spool-*` entry.

Reading the filesystem outside the snapshot is safe in one direction only, and
the checks are written to use only that direction. The publish order in
`app/routers/blobs.py` is: write spool → `os.replace` into the blob root →
`INSERT INTO blobs` → commit. So a `blobs` row visible in the snapshot implies
its file was already published before the snapshot was taken, and files are only
ever added, never removed. Therefore "every `blobs` row resolves to a correct
file" cannot false-positive. The reverse ("every file has a row") *can* be
transiently false, and is only asserted at final quiescence.

## The invariants

Each check is a named pure function returning a list of violations, each
violation carrying the identifying columns of the offending rows (capped at 20
rows per violation in the report, with the full count).

### I1 — `batch_idempotency` (the important one)

For every `(run_id, stream, batch_id)` **present in the ledger in the snapshot**,
the corresponding stream table holds *exactly* the records of one send:

- row count equals the expected record count for that batch;
- the set of `seq` values equals the expected set, each appearing once;
- each row's scalar fields equal the expected values for that `seq`.

Expectations come from the harness's own generator: before sending, a worker
records `(run_id, stream, batch_id) -> {seq: fingerprint}` in an in-memory map.
Retries re-send the identical body, so a batch has exactly one expected content
regardless of how many times it was sent.

**Is this checkable without racing the check?** Yes, in this direction, and this
is the crux of the design:

- *Ledger row present ⇒ records exactly right.* Race-free. The ledger insert and
  the record inserts are in one transaction (`claim_batch` deliberately does not
  commit), so a REPEATABLE READ snapshot sees both or neither. There is no
  moment at which a committed ledger row legitimately has the wrong number of
  records.
- *Batch acked ⇒ ledger row present.* **Racy**, and therefore only asserted at
  final quiescence, after every worker task has completed and every response has
  been received. A batch whose POST is still in flight legitimately has no
  ledger row.
- *A batch that got no response* (timeout, abort) is recorded as `unknown` and
  is exempt from the quiescence direction, but not from the first direction: if
  its ledger row is there, its records must still be exactly right.

The check is deliberately *not* "count rows per `batch_id` and compare to the
number of sends", which would race the sender.

### I2 — `no_partial_batch`

In the snapshot: no `(run_id, stream, batch_id)` in `ingest_batches` with zero
rows in its stream table, and no `(run_id, batch_id)` in a stream table with no
matching ledger row. Both directions are snapshot-safe for the reason above.
Note the schema makes an empty batch unreachable by construction
(`records: list[...] = Field(min_length=1)`), so a zero-record ledger row is
always a violation and never a legitimate transient.

The `frames` router is the interesting case: it claims the batch, *then* checks
blob existence, and raises `422` if any ref is missing — relying on the session
closing without a commit to roll the ledger insert back. The harness drives that
path deliberately (an ingest of a frame naming a never-uploaded blob) so I2
covers it.

### I3 — `seq_unique_in_batch`, `finite_t`

- No `(run_id, stream, batch_id, seq)` appears twice.
- No stored `t` is non-finite. In Postgres, `NaN = NaN` is true and `NaN` sorts
  above everything, so the predicate is
  `t = 'NaN'::float8 OR t = 'Infinity'::float8 OR t = '-Infinity'::float8`,
  **not** `t <> t`. The same predicate is applied to every other `double
  precision` measurement column, which is nearly free once the rows are in hand.
- The `reject` op proves the boundary is doing the rejecting rather than the
  data happening not to contain any: a batch with `t = NaN` must come back 422
  and must leave no ledger row and no records.

### I4 — `blob_integrity`

For each `blobs` row in the snapshot:
- exactly one file exists at `root/<d[0:2]>/<d[2:4]>/<d>`;
- `sha256(file) == blob_ref`;
- `file size == size_bytes`.

Content addressing makes "never overwritten with different bytes" equivalent to
the hash check: an overwrite with different bytes necessarily breaks it. Note
the premise is *not* "files are never replaced" — `LocalBlobStore.put_from_path`
calls `os.replace` unconditionally, so a second identical-byte PUT does replace
the object. It is replaced with bytes the router already verified against the
digest, and `os.replace` is atomic, so no reader can observe a partial or
different object.
Convergence of concurrent identical-byte PUTs is checked at the source too — the
`blob` op fires k simultaneous PUTs of the same bytes, requires every one to
return 204, and requires exactly one file and one row afterwards.

At quiescence only, the reverse direction: every file under the blob root has a
`blobs` row.

### I5 — `spool_clean`

At quiescence the spool root contains no `spool-*` entries. Mid-run counts are
recorded as an informational maximum (in-flight PUTs legitimately have a spool
file), never as a violation. This covers the abort path: a client that
disconnects mid-upload must still leave nothing behind.

### I6 — `frame_blob_resolves`

Every `frame_meta.blob_ref` in the snapshot has a `blobs` row in the same
snapshot, and that ref resolves to a file. Race-free by the publish ordering
argument: file → `blobs` row → `frame_meta` row, each strictly after the last.

### I7 — `query_consistency`

Live HTTP checks, run against **sealed runs** for anything that compares two
responses:

- `range_window`: for any run, every row returned by
  `?t_start=a&t_end=b` satisfies `a <= t <= b`. Race-free, so this one runs
  against actively-written runs too.
- `cross_run_filter`: every row from `GET /ttc?ttc_seconds_lt=x` has
  `ttc_seconds < x`; with `run_id=` set, every row belongs to that run;
  `after=` returns strictly increasing ids and never repeats one.
- `downsample_agrees` (sealed runs only): fetch raw rows for a window, fetch
  `bucket_seconds=w&agg=mean|min|max`, and recompute the reduction in Python.
  Bucket starts, `n`, and the per-bucket values must match, with a float
  tolerance for `mean` only (`min`/`max`/`n`/bucket start are exact). Grouping
  follows D3a: `(bucket, stage)` for `fpga_metrics`, `(bucket, object_id)` for
  `ttc_estimates`, bucket alone for `imu_samples`.
- `decimation_is_real` (sealed runs only): every row returned by
  `agg=first|last` is byte-identical to a raw row in the window, exactly one row
  per non-empty bucket, and the count of returned rows equals the number of
  distinct non-empty buckets.
- `summary_matches` (sealed runs only): `GET /runs/{id}/summary` sample counts
  equal the exact number of records the harness sent to that run.

### I8 — `no_5xx`

Every response the harness receives, from any endpoint, must have
`status < 500`. Separately, an `adversarial` op hammers the GET surface with
hostile parameters and requires `status < 500` for each:

`t_start`/`t_end` of `nan`, `inf`, `-inf`, `1e308`, `-1e308`, inverted windows,
`bucket_seconds` of `0`, negative, `1e-300`, `1e300`, `nan`, `agg` of garbage /
wrong case / empty, `agg` without `bucket_seconds` and vice versa, `limit` of
`0`, `-1`, `50001`, `2**63`, `run_id` of `2**31`, `-2**63`, non-numeric,
`after` of `2**63`, `ttc_seconds_lt` of `nan`/`inf`, malformed and
wrong-length `blob_ref`s on GET/HEAD, and a `blob_ref` with uppercase hex.

A 5xx anywhere is a violation and makes the process exit non-zero.

Additionally the uvicorn log is scanned at teardown for tracebacks. Tracebacks
whose exception is `ClientDisconnect` are expected when `--abort-rate > 0` and
are reported as informational; any other exception type in the log is a
violation. This scan is the one check with a plausible false-positive surface
(shutdown noise, dependency warnings), so its matches are printed in full rather
than summarised, and it is reported separately from the response-derived 5xx
count.

### I4b — `blob_visibility` (observation, not an assertion)

`PUT /blobs` publishes the file with `os.replace` *before* it commits the
`blobs` row. Existence is read from that committed row by every reader (D15),
so the publish is invisible until it commits; what remains observable is
*recorded and reported*, not asserted, because the identity contract Balise
actually states is about bytes and not about metadata:

- two concurrent identical-byte PUTs carrying *different* `Content-Type` headers
  both return 204, and `ON CONFLICT DO NOTHING` persists whichever insert won —
  which need not be the one whose file publication won.

The `blob-read-before-metadata` counter stays as a regression detector: it fires
on a `GET` that returns 200 with `application/octet-stream` for a ref no PUT
labelled that way, which under D15 cannot happen and would mean existence had
drifted back onto the filesystem.

The `blob` op deliberately overlaps GET/HEAD with simultaneous identical-byte
PUTs that carry different content types, and the report prints what it observed.
A wrong *byte* payload here is a hard I4 violation; a surprising content type is
reported for judgement.

**Observed, reproduced deterministically, and since closed.** A 300-second soak
saw 24 GETs return `application/octet-stream` for objects whose PUTs had all
sent a real media type. Holding `LOCK TABLE blobs IN EXCLUSIVE MODE` stalls a
PUT precisely between its `os.replace` and its `INSERT`, and in that window:

| request | during the window (before D15) | after it |
| --- | --- | --- |
| `GET /blobs/{ref}` | `200`, correct bytes, `application/octet-stream` | `200`, `image/jpeg` |
| `HEAD /blobs/{ref}` | `200` | `200` |
| `POST /runs/{id}/frames` naming the ref | `422` missing blob | accepted |

So `/blobs` and `/frames` disagreed about whether a blob existed for as long as
the PUT's commit took, and the media type a reader got depended on when it
asked. The bytes were never wrong — that is what content addressing guarantees
and what I4 asserts — so the harness reported it rather than treating it as an
invariant breach, and left the contract decision to the plan.

D15 made that decision: the committed row is the only definition of existence,
so `GET` and `HEAD` now 404 through the window that `/frames` already 422'd
through. The same lock technique is a regression test in `tests/test_blobs_api.py`,
and a 120-second soak at concurrency 16 with `--dup-blob-rate 0.35` reports zero
violations and zero `blob-read-before-metadata` occurrences.

### Cheap extras from the docs

- `BALISE_OVERVIEW.md` Component 3: across *all* sends of one `batch_id`,
  exactly one response says `accepted` and every other says `duplicate`. This is
  asserted as a **cardinality**, never per-request: when k identical POSTs are
  fired with `asyncio.gather`, Postgres does not privilege the one the harness
  calls "the original", so a retry can legitimately win the ledger insert and
  return `accepted` while the original blocks and returns `duplicate`. Asserting
  roles rather than counts would be a false positive by construction. A send
  that got no response relaxes the assertion to "at most one `accepted`".
- `README.md`: a negative `t` is legal and must round-trip, not be rejected.
- `docs/DOWNSAMPLING_PLAN.md` D2: `bucket_seconds=0.1` with `t=0.3` must land in
  bucket `0.3`. Included in the sealed-run workload so the soak covers it.
- D6: `first`/`last` are deterministic when several rows share a `t` — the
  sealed workload plants `t` ties and the check repeats the query and requires
  an identical answer.

## Avoiding false positives

Every check was written against the question "what legitimate transient state
could make this fire?".

| risk | mitigation |
| --- | --- |
| ledger row read before its records are visible | one REPEATABLE READ snapshot for the whole DB pass |
| batch acked but not yet committed | the "acked ⇒ ledger row" direction runs only at quiescence |
| blob file published but `blobs` row not yet committed | FS→DB direction only at quiescence; DB→FS direction is safe by publish ordering |
| spool file for an in-flight PUT | spool emptiness only at quiescence |
| raw and downsampled responses fetched at different instants | those comparisons only run against sealed runs, which are never written to again |
| a run's summary counted while writes continue | `summary_matches` only on sealed runs. `build_run_summary` issues six separate statements on a `READ COMMITTED` session, so a live summary may legitimately mix states; the soak still drives it for 5xx (I8) but asserts nothing about its cross-statement consistency |
| which concurrent copy of a batch "wins" the ledger insert | the accepted/duplicate assertion is a cardinality over all sends, not a per-request role |
| an abort handler still unwinding when the FS is walked | the final FS walk and spool check happen *after* the uvicorn process has exited, not merely after the worker tasks are awaited |
| `GET /ttc` paging while rows are inserted | completeness paging is asserted only against a sealed run (`run_id=` scoped), where the row set is fixed and known |
| `NaN` compared with `<>` | explicit `= 'NaN'::float8` predicates |
| identical `t` values making decimation look nondeterministic | D6 says order by `(t, id)`; the check compares two identical queries, not two different orderings |

## Proving the harness can fail

Two independent mechanisms, both reported by the harness itself.

1. **`--self-test`** — in-process, no database. For each checker, hand-built
   facts with a planted violation, plus a clean control that must produce zero
   violations. Planted cases cover, at minimum: duplicated batch records,
   truncated batch records, wrong field value in one record, ledger row with no
   records, records with no ledger row, duplicate `seq`, `NaN`/`±Inf` `t`,
   non-finite measurement column, blob file whose bytes do not hash to its ref,
   blob size mismatch, missing blob file, orphan blob file (quiescence only),
   spool file present at quiescence, `frame_meta` pointing at an absent blob, a
   range response row outside its window, a bucket mean that disagrees with the
   raw rows, a bucket `n` that disagrees, a decimated row that is not a real
   raw row, a missing bucket, a cross-run filter row above the threshold, a
   non-increasing `after` cursor, and a 5xx response. Exit non-zero if any
   planted violation is *not* caught or any control fires.

2. **`--inject-fault <name>`** — documented negative control against the real
   stack. After the load phase and before the final check pass, the named fault
   is applied to the scratch database or scratch blob root, and the final pass
   must report the corresponding violation. `--inject-fault` inverts the exit
   code: the run fails if the fault is *not* detected. Faults:
   `dup-records`, `truncate-batch`, `mutate-record`, `orphan-ledger`,
   `orphan-records`, `dup-seq`, `nan-t`, `corrupt-blob`, `shrink-blob`,
   `delete-blob-file`, `spool-leak`, `dangling-frame-ref`.

   Each fault declares **which named check must fire**. "Some violation
   occurred" is not detection: an unrelated 5xx would otherwise make every fault
   look caught. The run succeeds only if a violation carrying the fault's
   expected check name is reported, and unrelated violations are printed
   separately.

   `nan-t` is only an I8 case if something actually serialises the poisoned row,
   so the injector issues the specific `GET /runs/{id}/poses` itself and records
   the response rather than assuming traffic covered it. Injected duplicate rows
   are inserted with fresh `id`/`received_at` (both are defaulted), not by
   copying the composite primary key.

   These faults exercise the full gather → check → report path against a real
   database and a real filesystem, which is precisely what the in-memory
   self-test cannot do: `--self-test` proves the checker logic, `--inject-fault`
   proves the wiring (SQL, stream-name mapping, decoding, and that the check is
   actually invoked in a pass).

   `nan-t` is expected to trip both I3 and I8 (a stored `NaN` makes the raw GET
   for that run serialise a bare `NaN` token), which is itself a useful
   confirmation that I8 is wired to real traffic.

## CLI

```
scripts/soak.py
  --duration-seconds N     load phase duration (default 60)
  --runs N                 runs created and shared by workers (default 4)
  --sealed-runs N          runs written once, then frozen for I7 (default 2)
  --concurrency N          worker tasks (default 16)
  --retry-rate F           fraction of batches re-sent with the same batch_id (default 0.3)
  --dup-blob-rate F        fraction of blob PUTs that are k simultaneous identical PUTs (default 0.3)
  --abort-rate F           fraction of blob PUTs aborted mid-body (default 0.02)
  --seed N                 RNG seed (default 0)
  --fail-fast              stop the load phase at the first violation
  --check-interval-seconds F   seconds between invariant passes (default 5)
  --inject-fault NAME      negative control; the run passes only if the fault's
                           own named check reports a violation
  --self-test              run the planted-violation checker tests and exit
  --keep-scratch           leave the scratch database and roots for debugging
  --database-url URL       maintenance DSN (default from app settings)
  -v/--verbose             per-op logging
```

Exit codes: `0` clean, `1` any violation or any 5xx, `2` harness/setup error.

## Report

```
soak: seed=0 duration=60s concurrency=16 runs=4 (2 sealed)
operations           12841 total
  by kind            ingest 5120  retry 2201  blob 1802  frames 901  query 1650  adversarial 900  reject 200  abort 67
  by outcome         2xx 11973  4xx 801  5xx 0  timeout 0  aborted 67
checks
  I1 batch_idempotency          13 passes,  61023 batches examined,  0 violations
  ...
violations           0
spool max in flight  7
server log           0 unexpected tracebacks (12 ClientDisconnect)
```

## Teardown

Ordered, in a `finally`, and each step independent of the last:
terminate the uvicorn PID the harness captured (`SIGTERM`, then `SIGKILL` after
a timeout) → close the HTTP client → `DROP DATABASE ... WITH (FORCE)` on the
scratch database, after `pg_terminate_backend` on anything still attached →
`shutil.rmtree` the scratch root. Nothing is matched by process name or by
`pgrep`.

## Out of scope

- The S3 blob backend. The soak runs `BLOB_BACKEND=local`; the S3 path is
  covered by moto in the existing suite and cannot be exercised without real
  credentials.
- The `/ui` surface (session cookies, HTML) — it reuses `fetch_runs` and the
  same query paths the API checks already cover.
- The ingest client's SQLite buffer (`balise_client`) — it is a client-side
  component with its own tests, and the soak drives the server contract it
  depends on.
- Multi-process concurrency. One uvicorn worker with many concurrent
  connections is the deployed shape (`Dockerfile`), and the interesting races
  here are in Postgres and the filesystem, both of which are cross-process
  anyway.

## Independent review

This plan was reviewed by Codex against the source before any code was written.
Findings that changed it, in the order they were raised:

1. **Gap — live summary.** `build_run_summary` runs six statements on a
   `READ COMMITTED` session, so a summary taken during ingest can mix states.
   The plan now drives it under load for I8 and states explicitly that its
   cross-statement consistency is *not* asserted, rather than leaving the
   omission implicit.
2. **Gap — blob visibility during publication.** GET/HEAD answer from the
   filesystem while `content_type` comes from the database, so the publish
   window is observable. Added as I4b, recorded rather than asserted.
3. **False positive — accepted/duplicate roles.** Asserting that "the original
   send is the one that returns `accepted`" is wrong under `asyncio.gather`;
   changed to a cardinality over all sends.
4. **Overstated premise — "files are never overwritten".** `os.replace` runs
   unconditionally; the conclusion survives because the bytes are digest-checked
   before publishing and the replace is atomic. Wording corrected.
5. **Quiescence is not "workers awaited".** An aborted request's `finally` may
   still be unwinding, so the final FS/spool walk now runs after the server
   process has exited.
6. **Fault detection must name its check.** "Any violation" would let an
   unrelated 5xx mark every fault as caught; each fault now declares the check
   that must fire. `nan-t` issues its own `GET` instead of assuming traffic
   covered it, and injected duplicates take fresh `id`/`received_at`.
7. **Self-test proves logic, not wiring.** Stated explicitly, with the
   fault-injection suite as the wiring proof.
8. **Gap — pagination completeness.** Added, scoped to a sealed run so the
   expected row set is fixed.
9. **Gap — concurrent `PATCH /runs/{id}`.** Added to the op mix.

Confirmed by the review and unchanged: I1's "ledger row present ⇒ records
exactly right" is genuinely race-free — all five routers share one session
across `claim_batch`, `add_all` and `commit`, so the ledger row and its records
become visible together — and the alembic `0002 / stamp 0003 / 0004` recipe, the
`= 'NaN'::float8` predicate, and `DROP DATABASE ... WITH (FORCE)` are correct.

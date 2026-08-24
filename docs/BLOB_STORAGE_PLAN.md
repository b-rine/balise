# Implementation Plan — Frame Blob Storage

## Status

Steps 1–7 are implemented:

1. Schema, blob configuration, startup validation, and test fixtures — `d713ad4`
2. Blob-store protocol and local filesystem backend — `43de0be`
3. Blob upload, retrieval, and HEAD routes — `9f3ba6f`
4. Frame-ingest validation requiring uploaded blob refs — `44a465e`
5. Client blob upload and permanent-failure handling — `c4b1350`
6. S3 backend, deployment wiring, and backend/deployment tests — `db93805`
7. Documentation updates — `1dbf337`

The one outstanding item is the manual real-DigitalOcean-Spaces smoke test documented in `DEPLOY.md`; automated S3 coverage uses moto and does not verify real Spaces infrastructure.

> Revision 6, reviewed build-ready. Revisions 1-5 were each reviewed against the code
> and found not build-ready; the substantive corrections are recorded in the changelog
> at the end, so the reasoning that produced each wrong version stays on the record.

## Why this exists

`frame_meta.blob_ref` is required and populated today, but nothing in Balise ever stores or serves the bytes it names. The column is a promise the service does not keep.

This blocks Étiquette, whose Milestone 1 is "pull N frame records **and bytes** from Balise, run SAM2/EdgeTAM." Étiquette's overview states the dependency and adds the constraint Balise must satisfy for its sealed snapshots to be reproducible:

> Étiquette's snapshot reproducibility depends on Balise guaranteeing that each target is content-addressed or otherwise unique per write and never overwritten: a given `blob_ref` must always resolve to the same frame bytes.

So the immutability guarantee is the product, not an implementation detail of file upload.

## Design decisions

Each decision is stated once here and referenced elsewhere rather than restated.

### D1 — Content-addressed keys, digest verified server-side

`blob_ref` becomes `sha256:<64 lowercase hex>`. Nothing else is a valid `blob_ref` for newly ingested frames.

Content-addressing is chosen because it makes the *identity* invariant structural: a key that is a digest of its own contents cannot name two different byte strings, so "the same ref always means the same bytes" is not a rule an implementer can violate. The server recomputes the digest of the uploaded body and rejects a mismatch — without that the key is a caller assertion rather than a property of the bytes.

**What this does not cover.** Content-addressing constrains naming, not durability or authorization. Anyone with bucket credentials, a buggy backend, or a future code path can still delete or replace the object at that key. SHA-256 is the identity invariant; the *retention* guarantee Étiquette actually depends on is operational (D8) and must be stated as such rather than implied by the naming scheme.

### D2 — Client computes the digest and uploads to a keyed endpoint

`PUT /blobs/{blob_ref}` with the raw bytes as the body.

Client-computes-first lets it skip re-uploading a blob it already sent (`HEAD /blobs/{blob_ref}`) and lets it place the ref into the metadata batch it is already assembling without an ordering dependency on an upload response. A server-assigns-the-key design would force a round trip per frame before the metadata record can be built.

Upload is idempotent: an existing object succeeds without rewriting. By D1 the stored bytes are necessarily identical.

### D3 — Upload bytes before posting metadata

A frame metadata record may only reference an already-uploaded `blob_ref`, enforced by D4 rather than trusted.

Same ordering rule the sibling designs use — Entrepôt uploads a model artifact before inserting its registry row, Étiquette uploads masks before the commit transaction. The failure it prevents is a committed metadata row naming bytes that were never stored.

The symmetric cost is accepted, also matching the siblings: an upload whose metadata never arrives leaves an orphaned object. No sweep is built; deleting unreferenced objects is unsafe without an age threshold well past how long an ingest batch can take.

### D4 — Validation runs AFTER `claim_batch`, inside the same transaction

`POST /runs/{id}/frames` keeps its current shape and adds validation in one place:

1. `claim_batch` as today. If it returns `False`, return `duplicate` immediately — **without validating**.
2. Only for a newly accepted batch: collect the distinct `blob_ref`s, check them against `blobs` in one query, and raise `422` naming the missing refs if any are absent.
3. Insert records and commit as today.

Both halves of this ordering are load-bearing, and revision 1 got it backwards.

*Why validation must not precede the claim:* a retry of an already-committed batch would be validated before being recognised as a duplicate, so it could return `422` instead of `duplicate` if the referenced blob row has since been removed. That turns a benign retry into a hard error and breaks the idempotency contract the ledger exists to provide.

*Accepted limitation, named rather than discovered:* the ledger stores no payload digest, so a `batch_id` reused within the same `(run_id, stream)` — the ledger's real key — carrying a DIFFERENT payload returns `duplicate` and its records are silently never committed. This is pre-existing behavior that D4 inherits rather than introduces, and returning `duplicate` before validating widens it slightly (the new payload's refs are not checked either). Storing a payload digest alongside the ledger row would close it and is out of scope. 

*Why claiming first is safe:* `claim_batch` stages its insert and deliberately does not commit (`app/ingest.py`) — the gate row and the frame rows commit together at the end of the handler (`app/routers/frames.py`). If validation raises afterward, request-session cleanup rolls the uncommitted gate back, so the `batch_id` is not consumed and the client's retry is accepted normally once the blobs exist. Revision 1 asserted the opposite and built two tests around it; both were worthless, since either ordering would have passed them.

### D5 — Whole-batch rejection

If any referenced blob is missing, the entire batch is rejected. The endpoint is already all-or-nothing — `claim_batch` gates the batch as a unit and the record inserts share its transaction — and partial acceptance would silently break that.

### D6 — A `blobs` table as an index, not as proof of existence

```
blobs(blob_ref PK, size_bytes, content_type, uploaded_at)
```

The table exists for one reason: D4's validation is a single `WHERE blob_ref = ANY(:refs)` instead of N `HEAD` requests to Spaces on the ingest hot path. A 100-frame batch would otherwise be 100 network round trips per ingest.

**Be precise about what it proves.** A row means "Balise successfully wrote this object at some point," not "the object exists now." A deleted object, a reconfigured or wrong bucket, a lost local volume, or a manual removal all produce a stale row, and D4 would then admit metadata referencing bytes that are gone. That is a real weakening of Étiquette's resolvability requirement and is accepted only because it is bounded by D8's operational invariant. The row is written after a successful object write, so the *other* direction — an object with no row — is the only failure the code itself can produce, and it is a harmless orphan (D3).

A reconciliation job that walks `blobs` against the store is the correct closure and is out of scope; `GET /blobs/{ref}` returning 404 for a row that exists is the symptom to watch for.

### D7 — Spool-to-temp-file, then publish: the router streams, the store publishes

Declaring the store's methods `async` is not by itself an implementable design, because the two halves don't compose: `Request.stream()` is an async iterator, and a synchronous boto3 call running in a worker thread cannot consume one. Bridging them directly needs a bounded producer/consumer queue with its own backpressure and cancellation semantics.

This plan avoids that bridge entirely by splitting responsibilities at a temp file:

- **The router** consumes `Request.stream()`, writes chunks to a temporary file, hashes incrementally, and counts bytes against the cap (D9). It owns streaming, hashing, and the size limit.
- **The store** takes a finished temp-file path and publishes it: `put_from_path(tmp_path, blob_ref, content_type)`, plus `get_stream(blob_ref)`, `exists(blob_ref)`, and `stat(blob_ref)` returning **size only** (or `None` when absent).

  `stat` deliberately does NOT return `content_type`, and the store does not persist one. The `blobs` row owns the media type (D12) and `GET` reads it from there with an octet-stream fallback (D11), so a store-level copy would be a redundant third consistency surface. For `LocalBlobStore` it would also mean a sidecar file written AFTER the object's atomic `os.replace` — a non-atomic second write whose loss to a crash leaves an object whose `stat` raises rather than degrades, which is exactly the graceful-crash-state behavior D10 requires. `put_from_path` still takes `content_type` because S3 sets it as object metadata for free at upload; `LocalBlobStore` ignores it.

  `get_stream` returns an **async iterator of `bytes`** in both backends, so the router can hand it straight to `StreamingResponse` without a per-backend branch. `LocalBlobStore` reads the file in chunks via `asyncio.to_thread`. `S3BlobStore` wraps boto3's synchronous `StreamingBody`, offloading each blocking `read(chunk_size)` through `asyncio.to_thread` and closing the body in a `finally` — an un-closed `StreamingBody` leaks its connection back into the pool unusable. Chunk size 64 KiB for both. Note that `httpx.ASGITransport` buffers the entire response body, so the ASGI suite can assert correctness but cannot prove streaming or backpressure; that is what the deployment smoke test is for.

The temp file is created inside **`blob_spool_root`**, a backend-neutral setting that is **required for BOTH backends** — this is the trap in the spool design and the reason it gets its own setting rather than living under the local root. Every upload spools, including S3 uploads, so an `s3` deployment with perfect credentials and no writable spool directory cannot accept a single byte. Making it a local-backend concern would break the default production backend.

Requirements, all validated at lifespan startup (D8):

- `blob_spool_root` is set and writable, whatever the backend.
- The directory is **created if absent** before first use.
- When the backend is `local`, `blob_spool_root` and `blob_local_root` must be on the **same filesystem** — compared by `os.stat().st_dev`, not assumed. Publication is `os.replace`, which is atomic within a filesystem and fails with `EXDEV` across one; a spool root on a different mount would break every local upload, and defaulting it to `<blob_local_root>/tmp` is convenient but not sufficient, because both are independently configurable.
- Compose mounts a writable volume for the spool root under **both** backends.

Both implementations keep blocking work off the event loop via `asyncio.to_thread`:

- `LocalBlobStore` — `os.replace` into `<root>/aa/bb/<hex>`.
- `S3BlobStore` — `upload_fileobj` from the temp file. boto3 is synchronous; offloading it is what keeps the event loop free. (`aioboto3` is the alternative; boto3-plus-offload avoids a second AWS SDK, and upload concurrency here is one Jetson.)

The cost is one disk write per upload, bounded by the 32 MiB cap. That is a deliberate trade for a design that is actually implementable, and it makes the cap, the hash, and cleanup all live in one place.

**Temp-file ownership is a `try/finally` around the whole request**, not a per-case cleanup. The router creates the file and is responsible for removing it on EVERY exit — successful publish included, alongside digest mismatch, size-cap rejection, malformed ref, client disconnect, backend upload failure, the `blobs` insert failing after publication, cancellation, and any unexpected stream error. Enumerating cases invites missing one; the `finally` covers them by construction. It must remove the file **unconditionally, including after a successful publish** — `unlink(missing_ok=True)` — because the two backends dispose of the spool file differently: `os.replace` CONSUMES the source (so the unlink is a harmless `ENOENT`), while `upload_fileobj` COPIES it and leaves the original behind. A `finally` that skipped cleanup on the success path would therefore leak one spool file per upload on S3 — the default production backend — until the process restarted.

Spool files are named with a unique prefix (`spool-<uuid4>`), and the startup sweep removes **only** files matching that prefix and older than an explicit threshold (1 hour, comfortably beyond any single upload bounded by the 32 MiB cap) — never the directory's arbitrary contents, which would be a footgun if the spool root is ever pointed somewhere shared. Note the honest limit of prefix-plus-age: it does not prove another process is not still writing that file. That is safe under the current single-worker deployment and would need revisiting for a multi-process or rolling-deploy setup.

### D8 — Production must fail fast without durable storage configured

`blob_backend` defaults to `s3`. `local` must be selected explicitly.

**The completeness check runs in the FastAPI lifespan startup handler, NOT at module import.** `app/config.py` constructs `settings = Settings()` at import time, and `tests/conftest.py` imports both `settings` and `app` before any fixture can run — so an import-time raise would break test collection and ordinary `uvicorn` startup before anything could configure a backend. Validating in lifespan keeps module import side-effect-free: `httpx.ASGITransport` does not run lifespan, so the ASGI suite is unaffected, while a real server always runs it and so always fails fast.

One test does drive a real uvicorn server (`tests/ingest_client/conftest.py`), so it does run lifespan and must select the local backend. **Setting environment variables will not work here** and the plan should not say so: that fixture starts the ALREADY-IMPORTED `fastapi_app` in a thread, not a subprocess, and `settings` was constructed at import — so an env change afterward reconstructs nothing. The fixture must instead mutate the imported settings object (`settings.blob_backend = "local"`, `settings.blob_spool_root = <tmp>`, `settings.blob_local_root = <tmp>`) before `thread.start()`, which works because lifespan reads settings at server startup, not at import. This mirrors the `dependency_overrides` mechanism the same fixture already uses to swap the DB session.

Revision 1 defaulted to local "for dev convenience," which would have been silently catastrophic: `docker-compose.yml` passes no blob configuration at all, and `DEPLOY.md` rebuilds the app container routinely with `docker compose up -d --build`, so default-local blobs would live in the replaceable container layer and vanish on the next deploy — taking Étiquette's reproducibility guarantee with them, with no error anywhere.

Dev compose gets an explicit named volume for the local root so that even local-backend blobs survive a rebuild, and a volume for `blob_spool_root` under both backends (D7).

**Retention is an operational invariant, stated here because nothing in the code enforces it:** blobs referenced by any frame must not be deleted. Bucket versioning or object-lock should be enabled where available, and the application's IAM credentials should permit `PutObject`/`GetObject` but not `DeleteObject`, so that a code bug cannot violate D1's identity guarantee even though the naming scheme alone cannot prevent it.

### D9 — Streaming upload with an enforced size cap

`max_blob_bytes` (default 32 MiB). The endpoint streams the request body via `Request.stream()`, hashing incrementally and counting bytes as it goes, and aborts as soon as the count exceeds the cap.

`Request.body()` would buffer the entire body in memory, and uvicorn exposes no request-body-size setting, so the cap has to be enforced in the handler. `Content-Length` may be used to reject early but must not be trusted — it can be absent, wrong, or a lie, and the streaming counter is the real enforcement.

Spooling, atomic publication, and temp-file placement are D7's; the cap and the incremental hash are the router's, and both are enforced while spooling so an oversized body is abandoned mid-stream rather than after a full buffer.

### D10 — Concurrency and crash recovery

- **Concurrent PUT of the same digest.** Both succeed. Local: temp-file-plus-atomic-rename means the loser's rename replaces identical bytes. S3: last write wins with identical bytes. The row insert is `ON CONFLICT (blob_ref) DO NOTHING`.
- **Object exists, row missing** (crash between write and insert, or an orphan from D3). A subsequent PUT of the same digest re-inserts the row and heals it. The object is **not** readable meanwhile — D15 made the row the existence authority for every reader, and revision 8 records why serving it was worse than hiding it.
- **Row exists, object missing.** Not self-healing — see D6. `GET`/`HEAD` still 404, because the row is necessary but never sufficient (D15).
- **Client disconnect mid-upload.** The temp file is removed; no row is written.

### D11 — Retrieval proxied through Balise

`GET /blobs/{blob_ref}` streams the bytes behind the existing `require_api_key`. Étiquette then needs one Balise API key and no object-storage credentials, and the backend stays swappable without changing the cross-service contract. Presigned URLs are the obvious v2 move if proxying becomes the bottleneck; at one-Jetson scale it is not.

`content_type` is served from the stored row, which D15 makes a precondition for the response existing at all — so there is nothing left for a read-path fallback to cover. `application/octet-stream` survives only as the PUT-side default for a request that sends no `Content-Type` (D12). Revisions 3-7 required a read-path fallback because D10 promised `GET` worked in the object-without-row state; D15 withdrew that promise, and revision 8 records why.

### D12 — `content_type` is set once by the first successful row insert

Taken from the request's `Content-Type` header, defaulting to `application/octet-stream` when absent. Because the row insert is `ON CONFLICT DO NOTHING` (D10), ownership belongs to the first successful ROW INSERT — not the first object write, which under concurrent PUTs of the same digest may be a different request. Bytes are identical either way, so only the media type is at stake; defining the winner as the insert is not a claim that WHICH request wins is predictable — under concurrency that is race-dependent — but that once one insert succeeds the value never changes, which is what the database actually enforces. Bytes are the immutable identity; media type is caller-supplied metadata about them, and silently changing it on re-upload would make a stored value depend on upload order.

### D13 — The client must distinguish permanent from transient failures

`balise_client/transport.py` currently converts every status `>= 400` into a retryable `TransportError`, and `_send_pending` leaves the batch in SQLite indefinitely. Adding a permanent `422` to the frames endpoint without changing this would produce an infinite hot retry loop against an error that can never clear.

So this plan **must** include: 4xx other than 408/429 is permanent — the batch moves to a `blocked` state in the buffer with the server's error body retained, and is not retried. 5xx, 408, 429, and transport errors retry as today.

**This needs a real SQLite upgrade path, not just new columns.** The existing buffer table has `batch_id`, `run_id`, `stream`, `payload_json`, `created_at`, and is created with `CREATE TABLE IF NOT EXISTS` — which will NOT add columns to a database file that already exists on a deployed Jetson. Adding `status` and `last_error` therefore requires an explicit idempotent upgrade on open: inspect `PRAGMA table_info(...)` and `ALTER TABLE ... ADD COLUMN status TEXT NOT NULL DEFAULT 'pending'` / `ADD COLUMN last_error TEXT` when absent. The send query must then select only retryable rows. Without this, an upgraded client either cannot persist the new state or silently strands every batch already buffered — a production upgrade failure that no test touching only fresh databases would catch, hence test 23.

This is in scope rather than deferred precisely because it is created by D4.

### D14 — Client uploads bytes before enqueuing the record

`upload_blob(data, content_type) -> blob_ref` is a new, explicit, synchronous call. `record_frame()` keeps its current signature and continues to take a `blob_ref` — it is not overloaded to accept bytes.

Ordering is a convention the client cannot fully enforce (it cannot know a ref exists without asking the server), but it should enforce what it can: `record_frame()` validates the `sha256:<64 hex>` format locally and raises immediately on a malformed or legacy ref. That converts the most likely mistake — enqueuing a ref that will permanently 422 and block the batch (D13) — from a silent durable failure into an exception at the capture site.

Consequence, stated plainly: **an offline Jetson records no frames**, where today it buffers frame metadata. This is a smaller regression than it appears. Today's buffered offline frames carry a `blob_ref` naming bytes that were never stored anywhere, so they are already unusable by Étiquette; the change converts a silent failure into a visible one at capture time.

Durable client-side buffering of image bytes is genuinely useful and genuinely a different problem (size, eviction, disk pressure on the Jetson). It is out of scope here and is the most likely thing to want next.

### D15 — The committed `blobs` row is the single definition of "exists"

`GET`, `HEAD`, and `POST /runs/{id}/frames` all decide existence from the `blobs` row. `GET`/`HEAD` 404 without one; `/frames` 422s without one, as it already did.

**The defect this closes.** D3 orders a publish as: spool, write the object, insert the row, commit. Existence was read from two different places — `GET`/`HEAD` from `store.stat()`, `/frames` from the row — so between the object write and the row's commit the API asserted both that the blob existed and that it did not. Holding `LOCK TABLE blobs IN EXCLUSIVE MODE` from a second connection parks a PUT exactly there, and in that window `GET` returned `200` with the correct bytes and `application/octet-stream`, `HEAD` returned `200`, and `/frames` returned `422 missing_blob_refs` for the same ref at the same instant. A 300-second soak at concurrency 16 recorded 24 occurrences, so this was ordinary-load behaviour, not an artifact of the lock.

**Why the row and not the object.** A publish has several steps and only its last one can serve as the visibility switch; gating on any earlier step necessarily exposes everything between that step and the end. The row's commit is last, and it is a transaction, so it is also the only step that flips atomically for concurrent readers. Reading existence from the object gates on the second-to-last step, which is why the window existed. **Inverting the order instead — insert first, then write — was rejected outright:** it is exactly the failure D3 exists to prevent, trading a transient visibility gap for a permanently committed row naming bytes that were never stored, and it would break D10's concurrent-PUT and crash cases as well.

**This does not weaken D6.** D6 says a row means "Balise successfully wrote this object at some point," not "the object exists now." D15 makes the row *necessary*, and D6 continues to deny that it is *sufficient*: `GET`/`HEAD` still `stat` the object after finding the row and still 404 when it is gone. D6 named that 404 as the symptom to watch for, so it now also emits a log line, which is the only thing distinguishing it from an unknown ref — the status and body are deliberately identical, since telling an unauthenticated-by-ref caller which of the two it hit discloses storage state for nothing.

**Three consequences, accepted deliberately.**

1. *Orphan objects (D3) become unreachable through the API.* This costs nothing that was reachable in practice. `/frames` requires the row, so no committed `frame_meta` row can ever reference an orphan; nothing points at one, and the only way to ask for one is to have computed its digest independently. Re-PUTting the same bytes still heals the row and restores it (D10), so recovery is unchanged. The pre-D15 behaviour was not orphan *visibility* in any useful sense — it was a reader disagreeing with the ingest path.
2. *A restored or rebuilt database with intact blob storage makes every blob unreadable.* Naming this is the point: it is a real regression in that scenario and it is accepted. It is narrower than it looks, because `frame_meta` lives in the same database, so a restore that loses `blobs` normally loses the metadata naming those refs too — leaving nothing that knows which digests to ask for. It bites on a *partial* restore, where `blobs` is lost and `frame_meta` survives, and the D6 reconciliation job (still out of scope) is the correct remedy: walking the store to rebuild rows is now a recovery procedure rather than a nice-to-have.
3. *The blob API's contract is now "existence" as Balise defines it, not "bytes happen to be on disk."* That is the honest description of what the endpoint always meant to say.

**What was rejected.** Keeping filesystem existence and making `/frames` agree by `HEAD`-ing the store per ref reintroduces exactly the cost D6 exists to avoid — a 100-frame batch becomes 100 round trips to Spaces on the ingest hot path — and leaves `content_type` dependent on when a reader asks. Serving the bytes during the window with some out-of-band signal (an extra header, a `409`, a `202`) adds a third state every caller must handle and still leaves the three endpoints disagreeing.

**One disagreement remains, and it is not new.** In the stale-row state (row present, object gone) `/frames` accepts a ref that `GET`/`HEAD` 404s. That is D6's known, non-self-healing hole, reachable only by deleting an object out from under the service — never by any interleaving the code itself can produce. D15 makes every code-producible state agree; closing the last one is the reconciliation job's job.


## Schema change

Migration `0004_blobs.py` (`down_revision = "0003"`), matching the existing numbered convention, with an explicit `downgrade()` that drops the table:

```sql
CREATE TABLE blobs (
    blob_ref     TEXT PRIMARY KEY,
    size_bytes   BIGINT NOT NULL,
    content_type TEXT NOT NULL,
    uploaded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

No change to `frame_meta`. `blob_ref` stays `TEXT NOT NULL`; D1 constrains its format for new writes at the API boundary, not by a check constraint, so historical rows stay readable.

`blobs` is not a hypertable — only the five stream tables are (`0002_hypertables.py`), and this is a content index, not a time series. No foreign key from `frame_meta`: one blob may back many frames, and D8 makes retention an operational invariant rather than something a constraint enforces.

## Backward compatibility

Existing `frame_meta` rows carry arbitrary `blob_ref` strings (`frames/run-1/000000.jpg` in the current tests) naming nothing.

- Existing rows keep their refs. `GET /blobs/{ref}` 404s for them; they were never retrievable.
- D4 applies only to new ingests; no historical data is invalidated.
- The `sha256:` format requirement lands in the request schema, for new frame records only.
- **Étiquette must skip or reject any `blob_ref` not matching `sha256:<hex>`** at import, rather than importing a frame whose bytes it can never fetch. This belongs in Étiquette's import step; it is noted here because it is a cross-service consequence of this plan.

## Files

| File | Change |
|---|---|
| `app/blobs.py` | new — async `BlobStore` protocol, `LocalBlobStore`, `S3BlobStore`, `get_blob_store()` |
| `app/routers/blobs.py` | new — `PUT`/`GET`/`HEAD /blobs/{blob_ref}` |
| `app/models.py` | add `Blob` |
| `app/schemas.py` | constrain `FrameRecord.blob_ref` to the `sha256:` pattern |
| `app/routers/frames.py` | D4 validation after `claim_batch` |
| `app/config.py` | `blob_backend`, `blob_spool_root` (required for both backends), `blob_local_root`, `blob_s3_*`, `max_blob_bytes`; D8 lifespan validation |
| `app/main.py` | register the blobs router behind `require_api_key` |
| `migrations/versions/0004_blobs.py` | new, with downgrade |
| `docker-compose.yml` | blob env vars; named volume for the spool root (BOTH backends) and the local root |
| `.env.example` | blob settings |
| `balise_client/client.py` | `upload_blob()` (D14) |
| `balise_client/transport.py` | permanent-vs-transient classification (D13) |
| `balise_client/buffer.py` | `blocked` state for permanently-failed batches (D13) |
| `pyproject.toml` | add `boto3` |
| `tests/conftest.py` | `blobs` in the truncate list; per-test temp blob root; store-singleton reset |
| `README.md`, `DEPLOY.md`, `BALISE_OVERVIEW.md` | bytes now land in Balise; Spaces setup; overview describes `blob_ref` as caller-supplied and needs updating |

## Tests

`tests/test_blobs_api.py`, plus additions to the frame tests.

**Blob API.** 1. Upload then retrieve returns identical bytes. 2. Digest/body mismatch → 400, nothing stored. 3. Malformed ref → 422. 4. Re-upload → success, one row, object unchanged, `content_type` unchanged from the first upload (D12). 5. `HEAD` missing → 404, existing → 200. 6. `GET` missing → 404. 7. Unauthenticated on each route → 401. 8. Oversized body → 413 with nothing stored, tested with accurate, absent, and *understated* `Content-Length` (D9). 9. Local sharding: two blobs differing in the first byte land in different directories.

**Concurrency and healing (D10).** 10. Two concurrent PUTs of the same digest both succeed, one row. 11. Object present with row deleted → `GET`/`HEAD` 404 until a PUT heals the row (D15), then serve normally. 11b. Row present with object deleted → `GET`/`HEAD` 404 (D6). 11c. A PUT parked between its object write and its row commit by `LOCK TABLE blobs IN EXCLUSIVE MODE` from a second connection → `GET`, `HEAD` and `POST /runs/{id}/frames` give the same answer inside the window and after it (D15).

**Frame ingest (D4).** 12. Batch referencing an uploaded blob → 202, unchanged behavior. 13. Batch referencing a missing blob → 422, and — counted by the ledger's real composite key `(run_id, stream='frames', batch_id)` — the stream filter is required, since `ingest_batches` is keyed on all three and the existing suite already proves the same run/batch IDs under different streams are legitimately distinct rows — zero `frame_meta` rows **and zero `ingest_batches` rows** — the second assertion is what proves the gate rolled back. 14. Rejected, then blob uploaded, then the *same* `batch_id` reposted → 202 with records inserted. This is the real regression test for D4: it fails if the rollback does not happen. 15. A committed batch reposted after its blob row is deleted → `duplicate`, not `422` — the case validation-first would have broken.

**Client (D13/D14).** 16. `upload_blob` returns a ref that `HEAD` confirms. 17. A permanent 422 moves the batch to `blocked` and stops retrying. 18. A 503 still retries.

**Config (D8).** 19. `s3` backend with incomplete config → the LIFESPAN startup handler raises (asserted by running the app through a lifespan-aware client, since `ASGITransport` does not trigger it — the same reason import-time validation was rejected). 20. Module import with an incomplete `s3` config does NOT raise, which is what keeps test collection working. 21. Deployment-artifact test asserts compose defines the blob env vars and the named volume.

**Backend conformance (D7).** 22. One shared test body parametrised over `LocalBlobStore` and `S3BlobStore`, covering `put_from_path`/`get_stream`/`exists`/`stat` and the missing-key path. The S3 side uses **moto** (`moto[s3]` added to dev deps) rather than a MinIO compose service: it is pure Python, needs no container or credentials, and keeps the suite runnable offline like the rest of it. One case must push a body past boto3's multipart threshold, since `upload_fileobj` switches to multipart above it and that path differs from a single PUT. Moto does not exercise real Spaces endpoint configuration, signing, TLS, or addressing mode — that gap is closed by the deployment smoke test, not by this suite. Note the size cap is deliberately NOT in this set — it belongs to the router (D9), not the store protocol, so it is tested once in test 8 rather than duplicated per backend.

**Client buffer upgrade (D13).** 23. Open a buffer database created WITHOUT the `status`/`last_error` columns, confirm the upgrade adds them, that pre-existing buffered batches survive and remain sendable, and that a fresh database is unaffected. This is the production-upgrade path; every other client test runs against a fresh database and would miss it.

## Out of scope

- **Orphan GC** (D3) and **`blobs`-to-store reconciliation** (D6).
- **Durable client-side byte buffering** (D14) — the most likely next thing to want.
- **Presigned retrieval** (D11).
- **Image format validation.** Balise stores bytes and a caller-supplied media type; it does not verify the bytes decode. Étiquette meets a corrupt frame at inference time, where its poison-frame `attempt_count` cap already handles it.
- **Backfilling historical `blob_ref` rows.**
- **Dependency pinning.** `pyproject.toml` carries only lower bounds and there is no lockfile, so the streaming/lifespan behaviors this plan relies on were verified against the currently-installed versions (httpx 0.28.1, Starlette 1.6.0, FastAPI 0.141.1, uvicorn 0.52.1) and a fresh resolve could differ. Adding a lockfile is worth doing and is not part of this change.

## Sequence

1. Migration + `Blob` model + config + D8 **lifespan** validation + **conftest changes** (`blobs` truncate, per-test temp root, store-singleton reset, local-backend selection for the live-server test by MUTATING the imported settings object — `blob_backend`, `blob_spool_root`, and `blob_local_root`, all three — before `thread.start()`, never via environment variables, for the reason D8 gives). Behavior-neutral only *with* both the lifespan placement and the conftest work: import-time validation would break collection outright, and without the conftest work the suite starts leaking rows and files as soon as step 3 lands. Tests 19 and 20 land HERE rather than in step 6, because they are this step's acceptance criterion — 20 (plain import does not raise) is precisely the regression that would otherwise be discovered by the whole suite failing to collect.
2. `BlobStore` + `LocalBlobStore` + conformance tests (22, local half).
3. Blobs router with streaming and size cap (D9) + tests 1–11.
4. D4 frame-ingest validation + tests 12–15, **and** updating every existing test that produces frame rows: `test_frames_api.py`, `test_frames_range_query.py`, and `tests/ingest_client/test_client_flush.py` (which drives a real uvicorn server, not the ASGI client). All in one commit so the suite is never left red.
5. Client D13 + D14 + tests 16–18 and 23 (the buffer upgrade path — write it in this step, not later, since it is the one that fails on real Jetsons rather than in CI).
6. `S3BlobStore` + compose/env wiring + tests 21–22 (21 deployment artifacts, 22 backend conformance; 19–20 shipped in step 1).
7. Docs.

Step 4 is the risky one: it changes an existing endpoint's contract and touches three test files including a live-server integration test.

## Changelog

Recorded so the same mistakes are not reintroduced.

### Revision 8 (blob publish-visibility window)

The soak harness recorded 24 GETs returning `application/octet-stream` for objects whose PUTs had all sent a real media type, which turned out to be the visible edge of a contract inconsistency rather than a metadata quirk: `GET`/`HEAD` read existence from the filesystem while `/frames` read it from the database, so for the length of a PUT's commit the API asserted a blob both existed and did not.

- **D15 added.** The committed `blobs` row is now the single definition of existence for all three readers. The write path is untouched — D3's ordering is the reason the fix had to be on the read side.
- **D10 and D11 corrected rather than quietly overridden.** D10's "`GET` serves the object regardless of the row" and D11's "the fallback is required rather than cosmetic" were deliberate, reasoned positions taken in revision 3, and D15 reverses both. The argument that justified them — that D10 permits an object-without-row state and promised retrieval through it — was sound given filesystem-based existence; it stops holding the moment existence is defined by the row. The `application/octet-stream` fallback remains only where D12 always needed it, on a PUT with no `Content-Type`.
- **The regression test parks a real PUT in the window.** `LOCK TABLE blobs IN EXCLUSIVE MODE` from a second connection blocks the row insert while the object is already published; the test asserts `GET`, `HEAD` and `/frames` return the same answer both inside the window and after it. It fails against the pre-D15 code with the exact disagreement above and no sleeps anywhere — the store signals publication through an event, and the lock, not timing, holds the window open.
- **The existing object-without-row test was inverted on purpose.** It asserted `GET` returns `200` with `application/octet-stream` for an orphan; it now asserts `404` from both `GET` and `HEAD`, and still proves the PUT heals the row. That assertion was the old contract, so keeping it would have meant keeping the bug.
- **Codex review, before implementation.** It confirmed the row commit is genuinely the last publish event in both backends, so no reverse window opens, and that no caller depends on filesystem-based existence: the ingest client has no `HEAD`-then-skip path (`upload_blob` always PUTs), and the soak's racing `GET` only counts a `200`-with-octet-stream, so a `404` there is silently correct. It also pointed out that the stale-row disagreement survives and that `HEAD` needed the session dependency it did not previously take.

### Revision 7 (post-implementation audit)

An adversarial pass over the finished 142-test-green tree, mapping the 23 numbered tests and 7 sequence steps against what actually exists. Every plan test had a real implementation and every sequence step had code — the defects were in deployment plumbing, in a migration that could not be re-applied, and in two coverage blind spots that a green suite actively concealed:

- **`SESSION_SECRET` never reached the app container.** `DEPLOY.md` step 3 tells the operator to generate a random value into `.env`, and warns that a known secret lets anyone forge a session. But `docker-compose.yml`'s `app` service uses an explicit `environment:` map that omitted it; Compose reads `.env` only for `${VAR}` substitution, and the Dockerfile never copies `.env` into the image. Every deployment therefore signed web-UI login cookies with the published default `balise-dev-session-secret`. `SESSION_HTTPS_ONLY`, which the firewall note also tells you to set, had the same problem. Both are now in the map, and a test asserts every secret `DEPLOY.md` names is passed through.
- **`0002_hypertables` could not be downgraded and re-applied.** Confirmed empirically against a scratch database: `upgrade 0002 → downgrade 0001 → upgrade 0002` died with `table "poses" is already a hypertable`. On the standing question of whether this revision's bare `pass` downgrade should be replaced: it should not. TimescaleDB has no inverse of `create_hypertable`; a real downgrade means build-plain-table, copy every row, drop, rename — a data-destructive rewrite with no caller — and the path that actually matters (`downgrade base`) already works because `0001` drops the tables outright. The defect was never the `pass`; it was that `upgrade()` was not re-runnable. Fixed with `if_not_exists => TRUE`, and `tests/test_migrations.py` now exercises both cycles on a throwaway database.
- **Following `DEPLOY.md` verbatim produced a crash-looping container.** `blob_backend` defaults to `s3` with lifespan fail-fast, but blob configuration appeared only in the optional smoke-test section at the bottom, so steps 1–5 as written ended with the container exiting on `missing required S3 blob settings` and step 5's `curl /health` never answering. Blob config moved into step 3.
- **The README's local-dev instructions did not start.** Verified directly: with no `.env`, both `uvicorn app.main:app --reload` and `docker compose up -d` fail the same way, for the same reason.
- **The S3 spool-file leak fixed in Revision 5 had no regression test.** Every blob-API test runs against `LocalBlobStore`, whose `os.replace` *consumes* the spool file — so they pass whether or not the router cleans up on success, which is the exact blind spot that let the original bug through. A moto-backed `S3BlobStore` test now drives the real PUT route; reinstating the Revision 4 behaviour makes it fail on the leaked path while the other fifteen tests in that file stay green.
- **D7/D8 startup behaviour was untested** — missing `blob_spool_root` on either backend, an unsupported backend value, roots created when absent, the same-filesystem/`EXDEV` check, and the stale-spool sweep's prefix-and-age scoping. Five tests added; these pass pre-fix and are coverage, not fixes.
- **`IngestClient.upload_blob` treated every failure as retryable.** A `413` (over cap) or `422` (malformed ref) can never clear, so a caller following the client's documented contract retried forever — the same loop D13 closes for batches, on the byte path. The existing batch classifier was factored into `transport.error_for_status()` and reused.

Reviewed and found correct, for the record: `BlobStat` is size-only with no `content_type` sidecar anywhere; every boto3 call goes through `asyncio.to_thread`; `StreamingBody` is closed in a `finally`; the spool unlink is an unconditional `missing_ok=True` in a request-wide `finally`; the S3 default validates at lifespan only, keeping import side-effect-free; the streaming digest uses a real byte counter and rejects before writing the offending chunk, never trusting `Content-Length`; the `sha256:[0-9a-f]{64}` pattern holds at all three boundaries against trailing-newline, prefix, and uppercase variants; `frames.py` returns `duplicate` before any blob validation; and `claim_batch` does not commit, so a 422 rolls the gate back.

### Revision 6 (fifth code review)

- Removed a self-contradiction introduced by revision 5's own fix: D7's cleanup paragraph asserted removal "on every exit that is not a successful publish" one sentence before requiring it "unconditionally, including after a successful publish."
- Corrected two Sequence references to the backend-conformance test (22, not 21 — 21 is the deployment-artifact test).

### Revision 5 (fourth code review)

- **The spool cleanup leaked on S3.** "Removal is a no-op once published" was true only for local, where `os.replace` consumes the source; `upload_fileobj` copies it and leaves the original, so every successful upload on the default production backend leaked a spool file until restart. The `finally` now unlinks unconditionally with `missing_ok=True`, which is correct for both.
- **The Sequence still carried the instruction D8 exists to forbid.** Step 1 said to set `BLOB_BACKEND=local` via env var for the live-server test — the exact unimplementable approach revision 4 rewrote D8 to eliminate. Fixing a decision and leaving the step that executes it stale is the same propagation failure this changelog keeps recording.
- Sweep threshold made explicit (1 hour), with the honest caveat that prefix-plus-age does not prove another process isn't mid-write — fine for the current single worker, not for a rolling deploy.

### Revision 4 (third code review)

Two of the three blockers were introduced by revision 3's own fix, which is the pattern worth noticing:

- **The spool design broke the S3 backend by omission.** Every upload spools to a temp file, including S3 uploads, but the spool directory was described as living under `blob_local_root` and required only for the local backend. An `s3` deployment with valid credentials and no local root could not accept a byte — in the default production backend. Now `blob_spool_root`, required for both, created at startup, with a same-filesystem check against `blob_local_root` when the backend is local (`os.replace` fails with `EXDEV` across mounts, and both paths are independently configurable, so the check cannot be skipped by defaulting one under the other).
- **The live-server test instruction was unimplementable.** I wrote "set `BLOB_BACKEND=local` in its server environment," but that fixture starts the already-imported app in a thread, not a subprocess, and `settings` was built at import — so env changes reach nothing. It must mutate the settings object before `thread.start()`, the same way the fixture already overrides the DB session.
- **Temp-file cleanup covered only client disconnect.** Replaced case-by-case cleanup with `try/finally` ownership across every non-publish exit, plus a uniquely-prefixed sweep so startup cleanup cannot delete unrelated files.

Also: `get_stream` given a real contract (async iterator of bytes on both backends, blocking S3 reads offloaded, `StreamingBody` closed in a `finally` or it leaks the connection); test 13's ledger assertion corrected to filter on `stream` too, since `ingest_batches` is keyed on `(run_id, stream, batch_id)` and my claim that run/batch alone was unambiguous was simply false; "deterministic" softened to what the database actually guarantees; a multipart-threshold case added to the moto tests; the reused-`batch_id` limitation scoped to the real key; dependency reproducibility named as an out-of-scope gap.

### Revision 3 (second code review)

Three blockers, all of which would have failed on the first day of implementation:

- **D8's fail-fast broke the test suite.** `settings = Settings()` runs at module import and `conftest.py` imports it before any fixture runs, so raising at import would have broken collection and ordinary local startup. Moved to the lifespan handler, which `ASGITransport` doesn't trigger and a real server always does.
- **D13 had no SQLite upgrade path.** `CREATE TABLE IF NOT EXISTS` doesn't add columns to an existing buffer database, so the `blocked` state would either fail to persist or strand every batch already buffered on a deployed Jetson. Now an explicit `PRAGMA table_info` + `ALTER TABLE` upgrade, with test 23 opening a pre-revision database.
- **D7 wasn't implementable.** Declaring the store async doesn't reconcile an async request iterator with synchronous boto3 in a thread. Replaced with spool-to-temp-file: the router streams/hashes/caps, the store publishes from a path. This also resolved the `EXDEV` risk (temp file must be on the destination filesystem) and clarified that the size cap is the router's, not the store protocol's.

Also: `GET` now falls back to `application/octet-stream` when the row is missing (D10 permits that state and promised `GET` works through it, while D12 sourced the type from the row — the two contradicted); `content_type` ownership defined as the first successful row insert rather than the ambiguous "first upload"; moto chosen concretely over "minio or moto"; the reused-`batch_id`-with-different-payload limitation named; `record_frame()` now validates the ref format locally; test 13's assertions scoped by run/batch rather than table-wide.

### Revision 2 (first code review)

- **D4 ordering was inverted, and its rationale was false.** Revision 1 claimed validating after `claim_batch` would burn the `batch_id`. It would not — the gate is uncommitted and rolls back. Two of the twelve tests existed only to catch that non-existent regression and would have passed under either ordering. The correct ordering is the opposite of what revision 1 specified, for a different reason (duplicate-retry semantics).
- **D8 reversed the backend default.** Local-by-default plus a compose file with no blob configuration meant production would have silently used ephemeral container storage.
- **D6 no longer claims the table proves existence.** A stale row is reachable by several ordinary operational paths.
- **D1 no longer claims overwrite is "impossible"** — only that content-addressing fixes identity; retention and authorization are D8's job.
- **D7, D9, D10, D12, D13 are new.** Async offloading, streaming with a real size cap, concurrency/crash semantics, `content_type` ownership, and client error classification were all absent. D13 in particular closes an infinite retry loop that revision 1 would have shipped.
- **Test isolation moved to step 1.** Revision 1 claimed steps 1–3 were behavior-neutral; the truncate fixture has no `blobs` entry and no filesystem cleanup.
- **Step 4's blast radius was understated** — two further test files, one of them a live-server integration test.

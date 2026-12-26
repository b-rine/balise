# How Balise stores a run

## Time and ordering

Use one clock for all sensors. Save a monotonic clock reading at the start
of capture and subtract it from each reading to get `t` in seconds.
A sample can predate the origin, so negative values are valid.

The client takes `t` from the caller. Reopening its queue restores batches,
but it does not restore your time origin. If you set a new origin mid-run,
new samples can sort before old ones. Keep the original origin while the
same clock remains valid. Otherwise start a new run.

PostgreSQL stamps `started_at` when the run is created. Adding `t` gives
an approximate wall time if capture began then. Summary duration uses
`ended_at - started_at`, so a fast replay can have a short duration.

Each stream is a TimescaleDB hypertable partitioned by server-side
`received_at`. This spreads writes over time even though every run starts
near zero. Range reads use `(run_id, t)`. They sort by increasing `t`,
then by row ID. Late data can change a previous result. The batch position
`seq` has no effect on read order.

## Batch retries

Assign a fresh UUID to each batch. Keep it and the payload for retries.
After request validation and the run lookup, the API claims the batch with
the following insert in the same transaction as the records.

```sql
INSERT INTO ingest_batches (run_id, stream, batch_id)
VALUES (:run_id, :stream, :batch_id)
ON CONFLICT (run_id, stream, batch_id) DO NOTHING
RETURNING batch_id;
```

Only the transaction that gets a row back inserts records. If it rolls
back, a retry can claim the batch. A separate table lets the key omit
`received_at`, which TimescaleDB requires in unique keys on the streams.
Including receipt time would let a later retry through.

The ledger stores no payload digest. Reusing the key with different,
otherwise valid records returns `duplicate` and discards the new records.
Malformed batches fail validation first. Sending the same records under
a new UUID stores them again.

## Client delivery

Each `record_*` call snapshots its inputs, including nested objects. Non-finite
numbers and values that cannot be encoded as UTF-8 JSON raise `ValueError`
before queuing. The client also rejects records with more than 128 nested
objects or arrays, counting the record itself, to leave room for the batch
wrapper during encoding. NumPy scalars work when `.item()` returns a native JSON scalar.

`IngestClient` collects records by stream and saves each batch in SQLite
before sending. The sender checks saved batches immediately on startup.
Partial batches wait for the first timer tick, a sender wake-up or shutdown.
If a write fails, the client retries staged batches oldest
first with their original UUIDs and per-batch sequence numbers. A crash can
lose records still in memory. The client keeps up to 100,000 unstored records
across all streams, including partial batches. At the limit `record_*` raises
`RuntimeError` at once without accepting the record, and the sender keeps
retrying storage. The limit counts records, so memory use depends on their size.

`record_*` also raises once `stop()` begins, even if it
times out or reports unstored records. If the sender thread fails to start, you can
retry `start()`. Calling it while running or after shutdown has no effect.

Reopen the same `buffer_path` and start the client to retry pending batches.
The default file is `balise_buffer_run{run_id}.sqlite` in the working directory.

A batch leaves the queue only when the server answers 202. A 4xx response other
than 408 or 429 marks it `blocked` in `pending_batches`, and the sender skips it.
The sender also blocks rows with invalid batch UUIDs or unreadable or
unencodable JSON and continues with later batches. Other HTTP responses
and network errors leave the batch pending for retry. If SQLite cannot
remove a delivered batch or mark a rejected batch blocked, the client
remembers the outcome and retries only the SQLite update while it runs.
The queue stores the reason in `last_error`.
Transport warnings are rate limited to one per kind per minute.

`stop()` signals the sender and stages remaining records. The timeout covers
waiting for the storage lock and the sender to exit. Writes and final delivery
performed by the caller can take additional time. If any records
remain unstored, it raises `RuntimeError` with the count, even on timeout.
Keep the client alive and call `stop()` again after fixing storage. Otherwise
it returns if the sender is still busy after the timeout, or tries pending
batches once more. Either path can leave work queued. Marking a run ended
only sets a timestamp. It neither confirms delivery nor prevents later writes.

## Frame bytes

Call `upload_blob` before `record_frame`. The upload is synchronous and
has no offline queue. If the network is down, keep the bytes yourself
to try again later.

The API streams the PUT body to a temporary file and checks its size and
SHA-256 digest. Local storage uses an atomic rename, so the spool and
store must share a filesystem. S3 uploads also use the local spool.
Balise commits a `blobs` row after storing the bytes. Repeating a PUT can
rewrite the same bytes. The first committed row keeps its media type.
Balise does not decode images.

Use a dedicated spool directory. At startup, Balise deletes files matching
`spool-*` that were last modified more than an hour ago, and it cannot tell
whether another worker is still writing them.

For a new frame batch, one database query checks all references. A missing
row rolls back the claim. A duplicate skips this lookup. The check avoids
a storage request per frame, so a stale row can admit a frame whose bytes
have disappeared.

GET and HEAD require both a committed row and an object. Losing the index
on restore hides even intact objects. Repeating the PUT repairs a missing
row. Back up both stores and protect referenced objects from deletion.
Balise has no automatic reconciliation or cleanup of unreferenced objects.

## Downsampling

Filter the time range first. Each remaining sample belongs to the bucket
starting at `floor(t / width) * width`. PostgreSQL uses decimal arithmetic
to avoid putting values such as 0.3 one bucket early at width 0.1.
Empty buckets produce no rows.

Selecting the first or last sample preserves a real orientation or frame.
A component-wise mean of quaternions need not be a valid rotation.
Numeric aggregates keep objects and FPGA stages separate so unrelated
measurements stay distinct. See the [query rules](API.md#reading-a-stream).

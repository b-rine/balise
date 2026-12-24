# Soak testing Balise

Use a disposable TimescaleDB instance. The harness connects to the
`postgres` database on that instance and needs permission to create and
drop databases. Fault injection damages the scratch database or files.

## Test database

Run this from the Balise root with a fresh Compose project and a free
loopback port. Use the same shell for the following commands.

```bash
uv sync --locked --extra dev
docker compose -p balise-test -f docker-compose.yml -f - up -d --wait db <<'YAML'
services:
  db:
    ports: !override ["127.0.0.1:15432:5432"]
YAML
export DATABASE_URL=postgresql+asyncpg://balise:balise@127.0.0.1:15432/balise
```

For pytest, continue with [Testing](../README.md#testing).
The soak harness runs its own migrations.

## Run the harness

```bash
uv run --no-sync python scripts/soak.py --database-url "$DATABASE_URL" \
  --duration-seconds 300 --concurrency 24
```

The harness starts Uvicorn on loopback with a scratch database and local
blob store. Workers write to shared runs while readers query them.
Separate runs get a fixed set of records so readers can compare results
without racing new writes.

- `--runs` and `--sealed-runs` set the sizes of those two groups.
- `--retry-rate` controls concurrent resends of the same batch.
- `--dup-blob-rate` controls simultaneous PUTs of identical bytes.
- `--abort-rate` controls PUTs disconnected partway through the body.

Each database check uses a read-only repeatable-read snapshot.
The final pass checks for leftover files after the server stops.
A normal run exits 1 for violations and 0 for a clean run.
By default the harness drops its scratch database and removes its files.

## Invariants and fault names

| Check | What the harness checks | `--inject-fault` values |
|---|---|---|
| I1 | Retried batches apply once. Stored counts and sampled values match the input. | `dup-records`, `truncate-batch`, `mutate-record` |
| I2 | Ledger entries and records agree. Rejected batches leave neither. | `orphan-ledger`, `orphan-records` |
| I3 | Sequence numbers are unique within each generated batch. Stored numbers are finite. | `dup-seq`, `nan-t` |
| I4 | Blob files match the index, digest, size and directory layout. | `corrupt-blob`, `shrink-blob`, `delete-blob-file` |
| I5 | The spool is empty after uploads stop. | `spool-leak` |
| I6 | Frame references resolve to indexed objects. | `dangling-frame-ref` |
| I7 | Range bounds, TTC filters, cursors, aggregates, selected rows and summary counts agree with the data. | |
| I8 | No HTTP 5xx responses or unexpected server exceptions occur. | |

## Negative controls

The self-test feeds clean and broken inputs to the checkers in memory.
It needs no database.

```bash
uv run --no-sync python scripts/soak.py --self-test
```

To test a checker against the running stack, choose one fault from the table.

```bash
uv run --no-sync python scripts/soak.py --database-url "$DATABASE_URL" \
  --duration-seconds 10 --inject-fault corrupt-blob
```

This appends a byte to a stored object after the load phase. The control
exits 0 if it detects the expected I4 violation and 1 if it misses it.
Check the report for unrelated violations even when the control succeeds.

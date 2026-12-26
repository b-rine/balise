# Balise HTTP API

Send `X-API-Key` on data requests. A missing or invalid key returns 401.
`GET /health` returns `{"status":"ok"}` without a key. The schema at
`/openapi.json` and the interactive docs at `/docs` and `/redoc` are public.

## Runs

| Method and path | Result |
|---|---|
| `POST /runs` | 201 with the run and its `id`. Supply `platform` and `source_type` (`real` or `sim`). Optional fields are `config_json` and `git_commit`. |
| `PATCH /runs/{id}` | 200 with the updated run. Send `{"mark_ended":true}` to set `ended_at`. Supply `ground_truth_end_pose_json` with `x`, `y`, `z` to enable drift calculation. |
| `GET /runs` | 200 with runs filtered by optional `platform`, `source_type` and `after`. |
| `GET /runs/{id}/summary` | 200 with duration, counts, mean rates and path length. Drift requires ground truth and a pose. |
| `GET /ttc` | 200 with estimates strictly below the required `ttc_seconds_lt`. Optional filters are `run_id` and `after`. |

Both lists sort by increasing ID. Pass the last ID as `after` to exclude it
and earlier rows. Routes under `/runs/{id}` return 404 for an unknown run.

For each stream, `mean_hz` is the number of intervals (`sample_count - 1`)
divided by the time between the first and last samples in seconds. It is
`null` for fewer than two samples or a zero span.

## Writing a stream

POST to `/runs/{id}/{stream}` with a UUID and a nonempty array of records.
Each record needs an integer `seq` and finite run-relative seconds `t`.

| Stream | Other required fields | Optional fields |
|---|---|---|
| `poses` | x, y, z, qw, qx, qy, qz | cov_json |
| `imu` | ax, ay, az, gx, gy, gz | |
| `frames` | blob_ref, width, height | frame_path, exposure_ms |
| `ttc` | object_id, ttc_seconds | bbox_json |
| `fpga_metrics` | stage, latency_us, throughput_mbps | |

Use the local development key below. Replace 1 with the ID from the first response.

```bash
api=http://127.0.0.1:8000
auth='X-API-Key: balise-dev-key'
curl -H "$auth" -H 'Content-Type: application/json' "$api/runs" \
  -d '{"platform":"bench","source_type":"sim"}'
curl -H "$auth" -H 'Content-Type: application/json' "$api/runs/1/poses" \
  -d '{
    "batch_id":"3f0f0a5e-2b31-4e6a-9a0f-9a0f3f0f0a5e",
    "records":[
      {"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0},
      {"seq":1,"t":0.05,"x":0.1,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}
    ]
  }'
```

A new batch returns 202 with `{"status":"accepted"}`. A retry returns 202
with `{"status":"duplicate"}`. Reuse the UUID only for the same payload
within a run and stream. Balise [does not compare payloads](DESIGN.md#batch-retries).

Validation errors return 422. These include non-finite measurements,
non-finite numbers in JSON fields, NUL characters in text and out-of-range
integers for `seq`, image dimensions or `after`.

## Reading a stream

GET the same stream path. Both `t_start` and `t_end` are optional and inclusive.
Raw rows sort by `t` then `id` ascending and omit `seq` and `batch_id`.

```text
GET /runs/1/imu?t_start=0&t_end=60&bucket_seconds=0.1&agg=mean&limit=1000
```

- Supply `bucket_seconds` and `agg` together or omit both. Width must be finite and positive.
- Buckets start at multiples of the width from zero. They exclude the right edge. Empty buckets are omitted.
- `first` and `last` select one original row per bucket across the whole stream by `(t, id)`.
- `mean`, `min` and `max` apply to IMU, TTC and FPGA measurements only. Results include `run_id`, bucket start `t` and count `n`. TTC groups further by `object_id` and FPGA by `stage`. Results sort by bucket then group.
- Optional `limit` takes 1 through 50000 and applies to output rows. Omitting it leaves the query uncapped. Invalid limits or aggregation options return 422.

## Frame uploads

Use `sha256:` followed by 64 lowercase hex digits. With the variables above
and a local `frame.jpg`, upload the bytes before posting frame metadata.

```bash
ref="sha256:$(sha256sum frame.jpg | cut -d' ' -f1)"
curl -i -X PUT -H "$auth" -H 'Content-Type: image/jpeg' \
  --data-binary @frame.jpg "$api/blobs/$ref"
```

| Method and path | Status |
|---|---|
| `PUT /blobs/{ref}` | 204 stored, 400 digest mismatch, 413 over `MAX_BLOB_BYTES` |
| `GET /blobs/{ref}` | 200 streams bytes, 404 if the row or object is missing |
| `HEAD /blobs/{ref}` | 200 with length and no body, same 404 rule |

Malformed references return 422. A new frame batch also returns 422
if any referenced blob lacks a committed database row.

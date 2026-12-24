# Deploying Balise

Status: written but not yet run on a server.

Start with an Ubuntu server with Docker Compose, Git and OpenSSL installed.
Run the commands on the server. Compose binds the published ports to
loopback by default. Put a TLS reverse proxy in front of the API on
`127.0.0.1:8000`, or set `APP_BIND` to a private network address.
Never send the key over plain HTTP on the internet. The browser login needs
HTTPS while `SESSION_HTTPS_ONLY=true`; the API does not.

## Configure the server

Create a DigitalOcean Space using step 1 of the [smoke test](#blob-durability-smoke-test).
In a fresh checkout, replace the placeholders with your Space settings.
Use the endpoint and region for your bucket.

```bash
git clone https://github.com/b-rine/balise.git
cd balise
umask 077
cat > .env <<EOF_ENV
API_KEY=$(openssl rand -hex 32)
SESSION_SECRET=$(openssl rand -hex 32)
SESSION_HTTPS_ONLY=true
GRAFANA_DB_PASSWORD=$(openssl rand -hex 32)
GRAFANA_ADMIN_PASSWORD=$(openssl rand -hex 32)
BLOB_BACKEND=s3
BLOB_S3_ENDPOINT_URL=<endpoint URL>
BLOB_S3_BUCKET=<bucket name>
BLOB_S3_REGION=<region>
BLOB_S3_ACCESS_KEY_ID=<access key>
BLOB_S3_SECRET_ACCESS_KEY=<secret key>
EOF_ENV
```

Keep `SESSION_HTTPS_ONLY=true` for TLS. The API checks for all five S3
settings at startup. Compose sets the spool path on the blob volume.

## Start the database and API

```bash
docker compose up -d --build db app
```

The app runs migrations before serving requests. Migration `0003` sets
the password for the cluster-wide `balise_ro` role on the first upgrade.
Editing `.env` later leaves that password unchanged.

To rotate it, generate a new value with `openssl rand -hex 32`. Run
`docker compose exec db psql -U balise -d balise` and enter
`\password balise_ro` at the prompt. Enter the new value twice and quit
with `\q`. Set `GRAFANA_DB_PASSWORD` in `.env` to match. If Grafana is
running, apply the change with `docker compose up -d grafana`.

## Open Grafana

```bash
docker compose up -d grafana
```

Grafana listens only on the server's loopback address. From your own computer,
forward the port and leave the command running.

```bash
ssh -N -L 3300:127.0.0.1:3000 <user>@<server>
```

Open <http://127.0.0.1:3300> and sign in as `admin` with the
`GRAFANA_ADMIN_PASSWORD` from the server's `.env`.

## Check access

Once startup finishes, run these commands from the checkout on the server.

```bash
api=http://127.0.0.1:8000
key=$(sed -n 's/^API_KEY=//p' .env)
curl -fsS "$api/health"
curl -fsS -H "X-API-Key: $key" "$api/runs"
```

Expect `{"status":"ok"}` and a list of runs, empty on a fresh database.

For a remote [capture client](README.md#capture-client), use the HTTPS
URL and the generated API key. To test recovery, disconnect the device
while recording poses. Check for pending batches in SQLite. Reconnect
and compare the stored poses with the input for gaps or duplicates.

## Blob durability smoke test

1. Create a private Space. Give the application read and write access.
   Keep delete access separate where supported. Enable versioning or
   object lock if available.
2. Confirm the server uses that Space. Use the shell variables from
   [Check access](#check-access).
3. Upload known bytes and keep the reference.

   ```bash
   work=$(mktemp -d)
   printf 'balise blob durability smoke test\n' > "$work/input"
   ref="sha256:$(sha256sum "$work/input" | cut -d' ' -f1)"
   curl -fsS -X PUT -H "X-API-Key: $key" -H 'Content-Type: application/octet-stream' \
     --data-binary @"$work/input" "$api/blobs/$ref"
   ```

4. Rebuild and restart the app. Wait for the health check to succeed.

   ```bash
   docker compose up -d --build db app
   docker compose restart app
   curl -fsS --retry 30 --retry-all-errors --retry-delay 1 "$api/health"
   ```

5. Retrieve the same reference. A successful comparison produces no output.

   ```bash
   curl -fsS -H "X-API-Key: $key" -o "$work/output" "$api/blobs/$ref"
   cmp "$work/input" "$work/output"
   ```

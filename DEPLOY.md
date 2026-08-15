# Deploying Balise

These steps assume a fresh Ubuntu DigitalOcean droplet and are run manually — they are not automated by anything in this repo, since deploying requires real cloud credentials and droplet access that no automated tool in this project has.

## 1. Provision the droplet

Create an Ubuntu 24.04 droplet (the cheapest tier is enough — this is a single-user telemetry API, not a public service). Note its public IP.

## 2. Install Docker

SSH in, then:

```bash
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER
```

Log out and back in for the group change to take effect.

## 3. Clone the repo and set a real API key

```bash
git clone <this repo's URL> balise
cd balise
echo "API_KEY=$(openssl rand -hex 32)" > .env
echo "SESSION_SECRET=$(openssl rand -hex 32)" >> .env
```

Do **not** deploy with the `balise-dev-key`/`balise-dev-session-secret` defaults — they exist only so local development and tests don't require a `.env` file. `SESSION_SECRET` signs the web UI's login cookie; a known secret lets anyone forge a valid session.

## 4. Start it

```bash
docker compose up -d --build
```

This builds the `app` image, starts Postgres/TimescaleDB, waits for the DB healthcheck, then starts the API — which runs `alembic upgrade head` on every container start before binding to port 8000 (safe to run repeatedly; Alembic no-ops once a migration has already been applied).

## 5. Verify

```bash
curl http://<droplet-ip>:8000/health
```

Expected: `{"status":"ok"}` — this route requires no API key by design.

```bash
curl -H "X-API-Key: <the key from step 3>" http://<droplet-ip>:8000/runs
```

Expected: `[]` (or existing runs, if any) — confirms the auth-gated routes work with the real key.

## 6. Point the Jetson client at the deployed instance

```python
from balise_client.client import IngestClient

client = IngestClient(
    run_id=run_id,
    base_url="http://<droplet-ip>:8000",
    api_key="<the key from step 3>",
)
```

## 7. Re-run the network-interruption scenario against the real deployment

`tests/ingest_client/test_network_interruption.py` proves this works against a local server with a *simulated* outage (`FlakyTransport`). Once real deployment exists, repeat it for real: start a capture pointed at the droplet, disable the Jetson's wifi/network interface partway through, confirm records queue locally (check the SQLite buffer file), re-enable networking, confirm the run's data on the server ends up complete with no gaps or duplicates. This deliberately exercises failure modes a simulated transport can't (DNS resolution failing, TCP-level connection refusal, real latency) — worth doing once, by hand, against the real deployment rather than trusting the simulated test alone.

## Firewall note

Port 8000 is open to the internet once this is running — the only protection is the API key. That's an accepted v1 tradeoff (see `BALISE_OVERVIEW.md`'s Non-Goals: single API key, not multi-tenant auth, "this is your own data, not a shared service"). Putting this behind a reverse proxy with TLS is a reasonable future improvement, not required for v1 — once that exists, also set `SESSION_HTTPS_ONLY=true` so the web UI's login cookie is never sent over plain HTTP.

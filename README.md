# HookForge

[![CI](https://github.com/webdomain0126/hookforge/actions/workflows/ci.yml/badge.svg)](https://github.com/webdomain0126/hookforge/actions/workflows/ci.yml)

A reliable webhook delivery service written in Rust.

An app hands HookForge a message and a receiver URL. HookForge stores it in PostgreSQL, signs it with HMAC-SHA256, delivers it, retries with exponential backoff when the receiver is down, and marks it **delivered** or **dead**. No message is lost, even if HookForge crashes mid-delivery.

## Features

- **API keys:** every request needs a key; keys are random, stored only as a SHA-256 hash, created and revoked with admin commands, and each endpoint belongs to the key that created it
- **Durable queue:** every delivery is stored in PostgreSQL before anything is sent
- **Concurrent workers:** a pool of workers claims jobs with `SELECT … FOR UPDATE SKIP LOCKED`, so no delivery is ever claimed by two workers at once
- **Signed payloads:** HMAC-SHA256 over `timestamp.body`, so receivers can reject forged, tampered or replayed messages
- **Retries with backoff:** 30s, 60s, 120s, 240s… capped at 1 hour; marked `dead` after 5 attempts
- **Attempt log:** every try is recorded with status code, error and duration
- **Crash recovery:** claims are leases; a reaper returns stuck deliveries to the queue
- **Fenced writes:** a worker whose lease expired cannot overwrite the result of the worker that took over (`attempts` is the fencing token), proven by a database test
- **Delivery id header:** `X-HookForge-Delivery` stays the same across retries, so receivers can drop duplicates
- **Per-endpoint rate limits:** never sends more than an endpoint's `max_per_second`
- **SSRF protection:** deliveries only go to public internet addresses. URLs are parsed and checked at registration, hostnames are checked again at connect time (stops DNS rebinding), and redirects are never followed
- **Graceful shutdown:** on Ctrl+C, workers finish their current delivery before exiting
- **Automatic migrations:** tables are created and updated at startup (`sqlx::migrate!`); already-applied migrations are skipped
- **Docker:** `docker compose up` starts HookForge with PostgreSQL; the image is built and smoke-tested in CI
- **CI:** GitHub Actions builds and runs the tests on every push

## How it works

```
App ──POST /events──▶ API ──INSERT──▶ PostgreSQL (deliveries: pending)
                                             │
                     workers claim with FOR UPDATE SKIP LOCKED
                                             ▼
                      sign (HMAC) ──POST──▶ Receiver URL
                                             │
               2xx ──▶ delivered    error ──▶ retry with backoff ──▶ dead after 5
```

Delivery is **at-least-once**: a receiver may occasionally get the same message twice (for example after a crash), so receivers should handle duplicates safely.

## Quick start

Requirements: Rust (stable) and PostgreSQL 18.

1. Create a database named `hookforge`.
2. Create a `.env` file in the project folder:

   ```
   DATABASE_URL=postgres://postgres:YOUR_PASSWORD@localhost:5432/hookforge
   ```

3. Run it:

   ```bash
   cargo run
   ```

On first start HookForge creates its tables automatically. It listens on `http://127.0.0.1:3000` and starts 4 workers and a reaper.

Prefer not to build it? Download `hookforge.exe` from [Releases](https://github.com/webdomain0126/hookforge/releases), set `DATABASE_URL`, and run it.

### With Docker (one command)

Needs only Docker. This starts HookForge and PostgreSQL 18 together:

```bash
docker compose up
```

The API is then at `http://localhost:3000`. The image is also published as `ghcr.io/webdomain0126/hookforge`.

With Docker, run the admin commands inside the container: `docker compose exec hookforge hookforge create-key --name "Shop A"`.

## API keys

Every API request except `/health` needs a key. There is no public signup: the server owner creates keys on the server.

```bash
hookforge create-key --name "Shop A"     # prints the key once: hf_...
hookforge list-keys                      # id, prefix, status, name (never the key)
hookforge revoke-key <key-id>            # block it now: requests get 401
```

(With `cargo run`, put the command after `--`: `cargo run -- create-key --name "Shop A"`.)

Send the key on every request:

```
Authorization: Bearer hf_...
```

HookForge keeps only a SHA-256 hash of each key, so the key is shown once and cannot be recovered; a leaked database cannot be used to call the API. Each endpoint belongs to the key that created it: another key sending to it gets `404`, the same as an endpoint that does not exist.

## API

### Register an endpoint

```bash
curl -X POST http://127.0.0.1:3000/endpoints \
  -H "Authorization: Bearer $HOOKFORGE_KEY" \
  -H "Content-Type: application/json" \
  -d '{"url":"https://example.com/hook","secret":"0123456789abcdef","max_per_second":10}'
```

Response `201 Created`: `{"id": "019ad3f2-7c1e-7b4a-9f10-3c2d8e5a6b71"}`

Rules: `url` must use `https://`, `secret` must be at least 16 characters, `max_per_second` must be 1 to 1000. Invalid input returns `400` with a clear message.

### Send an event

```bash
curl -X POST http://127.0.0.1:3000/events \
  -H "Authorization: Bearer $HOOKFORGE_KEY" \
  -H "Content-Type: application/json" \
  -d '{"endpoint_id":"019ad3f2-7c1e-7b4a-9f10-3c2d8e5a6b71","payload":{"type":"order.paid","order_id":123}}'
```

Response `202 Accepted`: `{"delivery_id": "019ad3f4-...", "status": "pending"}`

An unknown `endpoint_id`, or one that belongs to another key, returns `404`. A missing or invalid key returns `401`.

### Health check

`GET /health` returns `ok`.

## Verifying signatures (receiver side)

Every delivery carries three headers:

```
X-HookForge-Delivery: 019ad3f2-7c1e-7b4a-9f10-3c2d8e5a6b71
X-HookForge-Timestamp: 1794990630
X-HookForge-Signature: v1=732a687ec2de84f1...
```

**Duplicates:** delivery is *at least once*. If your "200 OK" is lost on the network, HookForge retries and you receive the same message again. `X-HookForge-Delivery` stays the same on every retry, so store the ids you have processed and skip repeats.

The signature is `HMAC-SHA256(secret, "{timestamp}.{raw_body}")` in hex. Example in Python:

```python
import hashlib, hmac, time

def verify(secret: str, timestamp: str, raw_body: bytes, signature: str) -> bool:
    expected = "v1=" + hmac.new(
        secret.encode(), timestamp.encode() + b"." + raw_body, hashlib.sha256
    ).hexdigest()
    fresh = abs(time.time() - int(timestamp)) < 300  # reject messages older than 5 minutes
    return fresh and hmac.compare_digest(expected, signature)
```

## Project structure

```
src/
  main.rs        API routes, startup, graceful shutdown
  apikey.rs      API keys: generate, hash, check on every request
  commands.rs    admin commands: create-key, list-keys, revoke-key
  store.rs       all database access (the DAO)
  endpoint.rs    endpoint input and validation
  delivery.rs    delivery status
  worker.rs      claim, sign, send, log, retry
  retry.rs       backoff and give-up rules
  net.rs         SSRF protection: public-address checks, safe HTTP client
  signature.rs   HMAC-SHA256 signing
  ratelimit.rs   per-endpoint rate limiter
  reaper.rs      crash recovery
migrations/      PostgreSQL schema
```

## Design decisions

- **PostgreSQL as the queue.** One system to run and back up, and `SKIP LOCKED` gives safe concurrent claiming without a separate message broker.
- **Leases instead of long transactions.** A claim holds a 60-second lease rather than an open database transaction during the HTTP call, so slow receivers don't hold database locks.
- **Rate limited is not a failure.** A rate-limited delivery is released without counting an attempt, so busy receivers don't push messages toward `dead`.

## Limitations and next steps

Honest notes on what a production version would add:

- Rate limits are in-process; running several HookForge instances would need a shared store such as Redis.
- Endpoint secrets are stored as plain text; they should be encrypted at rest.
- The pending-delivery limit (10,000) is shared by all keys; one busy customer can fill it for everyone. A per-key limit is next.
- Keys never expire on their own; rotation means creating a new key and revoking the old one.
- More end-to-end tests with a fake receiver (delivery, retry and signature checked over real HTTP).

## Tech

Rust · Tokio · Axum · SQLx · PostgreSQL · reqwest · Serde · thiserror · HMAC-SHA256 · GitHub Actions
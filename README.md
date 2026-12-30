# stellar-event-engine

**Lightweight, self-hostable Soroban Event Webhook & Streaming Engine for Stellar** — polls `getEvents` across `testnet`, `mainnet`, and `futurenet`, decodes `ScVal` topics/data into JSON (while preserving raw XDR), filters by subscription, and reliably delivers events to HMAC-signed webhooks (with SSRF protection, exponential backoff retries, and DLQ), live SSE streams, Slack/Discord, and Redis Pub/Sub or Streams.

---

## Why This Exists

- **Raw Soroban RPC (`getEvents`)** has a short retention window and leaves every team to rebuild cursor checkpointing, `ScVal` decoding, retries, idempotency, and dead-letter handling.
- **Full data pipelines (Hubble / BigQuery)** are great for analytics, but heavy when you just want _"POST decoded JSON to my backend when Contract X emits event Y."_

**`stellar-event-engine`** fills that missing middle layer with a single, auditable, open-source service.

---

## Architecture

```mermaid
flowchart LR
  RPC["Soroban RPC Pool<br/>(getEvents per network)"] --> POLLER["EventPoller &<br/>Cursor Manager"]
  POLLER --> DEC["ScVal-to-JSON Decoder<br/>(preserves raw XDR)"]
  DEC --> MATCH["Subscription Matcher<br/>(contractIds, type, topics)"]
  MATCH --> DB[(SQLite / PostgreSQL)]
  MATCH --> HUB["Live SSE Stream Hub"]
  DB --> OUTBOX["OutboxWorker<br/>(backoff + retries + DLQ)"]
  OUTBOX --> WH["HMAC Webhook<br/>(+ SSRF Guard)"]
  OUTBOX --> SLACK["Slack / Discord"]
  OUTBOX --> REDIS["Redis Pub/Sub / Streams"]
  API["REST API + OpenAPI 3.1<br/>(/api/v1/*, /metrics)"] --> DB
```

---

## Features

- **Multi-network RPC failover & filter pushdown** — pooled Soroban RPC clients per network with circuit breaking (`src/rpc/pool.ts`), native `getEvents` filter pushdown (`src/matcher/rpcFilter.ts`), multi-page backlog draining, and expired-cursor recovery.
- **Soroban-native event decoding & enrichment** — recursive `ScVal` decoder (`src/decoder/scval.ts`) plus built-in SEP-41/SAC token enrichment and optional WASM contract-spec ABI decoding (`src/decoder/enricher.ts`), while preserving `topicsXdr` and `dataXdr`.
- **Structured wildcard filtering** — filter by `contractIds`, event type (`contract`, `system`, `diagnostic`, `all`), and topic patterns (`*` single segment, `**` trailing wildcard) (`src/matcher/filter.ts`).
- **Reliable delivery & security** — idempotent outbox (`subscriptionId:eventId`), HMAC-SHA256 signing (`X-Event-Signature`, `X-Event-Timestamp`, `X-Event-Idempotency-Key`), DNS/IP SSRF blocking (opt-in `ALLOW_PRIVATE_WEBHOOKS=true` for local dev), exponential backoff, and DLQ retry API.
- **Multi-sink delivery** — `webhook`, `slack` (Slack/Discord), `redis` (`ioredis` Pub/Sub & Streams), and live Server-Sent Events (`/api/v1/stream/events`) + `ws` WebSocket (`/ws/events`).
- **Cursor checkpointing, replay & backfill** — persisted per-network cursors, bounded local event archive, `POST /api/v1/replays`, and `POST /api/v1/backfills` for historical ledger-range backfill from Soroban RPC or Galexie/ledger archives (`ARCHIVE_BASE_URL`).
- **Persistence** — zero-config SQLite backend (WAL mode) default + full async PostgreSQL adapter (`DB_DRIVER=postgres` via `pg`).
- **Tooling** — `event-engine` CLI (`src/cli/index.ts`), TypeScript SDK (`packages/sdk`), Python SDK (`packages/python-sdk`), Dockerfile, Docker Compose, and Helm chart (`charts/stellar-event-engine`).

---

## Quickstart

### Local (Node.js 22+)

```bash
cp .env.example .env
pnpm install
pnpm run dev
```

Verify:

```bash
curl http://localhost:3020/api/v1/health/ready
curl http://localhost:3020/metrics
```

### Docker Compose

```bash
cp .env.example .env
docker compose up -d --build
```

### Kubernetes (Helm)

```bash
helm upgrade --install event-engine ./charts/stellar-event-engine \
  --namespace soroban-ops --create-namespace
```

---

## Configuration

| Variable                        | Default                               | Description                                                                 |
| ------------------------------- | ------------------------------------- | --------------------------------------------------------------------------- |
| `PORT`                          | `3020`                                | HTTP server port                                                            |
| `NODE_ENV`                      | `development`                         | `development`, `test`, or `production`                                      |
| `LOG_LEVEL`                     | `info`                                | Pino log level                                                              |
| `API_KEY`                       | _(empty)_                             | Optional `x-api-key` (or `?apiKey=`) required on `/api/v1/*` & `/ws/events` |
| `DB_DRIVER`                     | `sqlite`                              | `sqlite` or `postgres`                                                      |
| `SQLITE_PATH`                   | `./data/event-engine.db`              | SQLite database file path                                                   |
| `DATABASE_URL`                  | _(empty)_                             | PostgreSQL connection string                                                |
| `RPC_TESTNET_URLS`              | `https://soroban-testnet.stellar.org` | Comma-separated testnet RPC URLs                                            |
| `RPC_MAINNET_URLS`              | `https://mainnet.sorobanrpc.com`      | Comma-separated mainnet RPC URLs                                            |
| `RPC_FUTURENET_URLS`            | `https://rpc-futurenet.stellar.org`   | Comma-separated futurenet RPC URLs                                          |
| `POLL_INTERVAL_MS`              | `5000`                                | `getEvents` polling interval (ms)                                           |
| `MAX_EVENTS_PER_POLL`           | `100`                                 | Max events per RPC poll request                                             |
| `MAX_PAGES_PER_POLL`            | `10`                                  | Max RPC `getEvents` pages drained per poll tick                             |
| `EVENT_HISTORY_LIMIT`           | `50000`                               | Max archived events retained in SQLite                                      |
| `ENABLE_CONTRACT_SPEC_DECODING` | `true`                                | Decode custom contract events using on-chain WASM ABI specs                 |
| `ARCHIVE_BASE_URL`              | _(empty)_                             | Optional base URL for Galexie/ledger XDR archive backfill                   |
| `ALLOW_PRIVATE_WEBHOOKS`        | `false`                               | Set `true` only for local webhook testing                                   |
| `WEBHOOK_TIMEOUT_MS`            | `10000`                               | Per-request webhook timeout (ms)                                            |
| `MAX_DELIVERY_RETRIES`          | `5`                                   | Max retries before moving delivery to DLQ                                   |
| `RETRY_BASE_BACKOFF_MS`         | `5000`                                | Exponential backoff base delay (ms)                                         |
| `REDIS_URL`                     | _(empty)_                             | Optional Redis URL (`redis://` / `rediss://`) enabling `redis` sink         |
| `CONFIG_ENCRYPTION_KEY`         | _(empty)_                             | Optional master secret for AES-256-GCM encryption of sink secrets           |
| `RATE_LIMIT_WINDOW_MS`          | `60000`                               | Rate limiter window in milliseconds                                         |
| `RATE_LIMIT_MAX_REQUESTS`       | `120`                                 | Max requests per IP per window (health probes exempt)                       |

---

## REST API Reference

Full schema: [`openapi.yaml`](openapi.yaml).

| Method & Path                           | Description                                                         |
| --------------------------------------- | ------------------------------------------------------------------- |
| `GET /api/v1/health/live`               | Liveness probe                                                      |
| `GET /api/v1/health/ready`              | Readiness probe                                                     |
| `GET /metrics`                          | Prometheus metrics                                                  |
| `GET /api/v1/rpc/status`                | Per-network RPC pool health                                         |
| `GET /api/v1/cursors`                   | Current per-network polling cursors                                 |
| `GET /api/v1/subscriptions`             | List subscriptions (secrets redacted)                               |
| `POST /api/v1/subscriptions`            | Create subscription (`webhook`, `slack`, `redis`)                   |
| `PATCH /api/v1/subscriptions/:id`       | Update subscription                                                 |
| `DELETE /api/v1/subscriptions/:id`      | Delete subscription                                                 |
| `POST /api/v1/subscriptions/:id/test`   | Send synthetic test event to verify sink delivery                   |
| `POST /api/v1/polls/run`                | Trigger immediate `getEvents` poll                                  |
| `GET /api/v1/events`                    | Query archived events                                               |
| `POST /api/v1/replays`                  | Replay stored events (or backfill via `source: "rpc" \| "archive"`) |
| `POST /api/v1/backfills`                | Backfill historical ledger range from Soroban RPC or archive        |
| `GET /api/v1/deliveries/dlq`            | Inspect dead-lettered deliveries                                    |
| `POST /api/v1/deliveries/dlq/:id/retry` | Retry a dead-lettered delivery                                      |
| `GET /api/v1/stream/events`             | Live Server-Sent Events (SSE) stream                                |
| `WS /ws/events`                         | Live WebSocket stream (`?network=&contractId=&topic=`)              |

---

## CLI Usage

Build first (`pnpm run build`), then run `event-engine`:

```bash
event-engine health --url http://localhost:3020
event-engine cursors
event-engine subscriptions --network testnet
event-engine events --network testnet --limit 20
event-engine poll
event-engine replay --subscription <SUB_ID> --network testnet --start-ledger 100000 --end-ledger 100050
event-engine backfill --network mainnet --start-ledger 55000000 --end-ledger 55000100 --source rpc
event-engine dlq
```

---

## SDKs & Webhook Verification

### TypeScript (`packages/sdk`)

```ts
import {
  StellarEventEngineClient,
  verifyWebhookSignature,
} from "@eulermax255/stellar-event-engine-sdk";

const valid = verifyWebhookSignature(
  rawBody,
  process.env.WEBHOOK_SECRET!,
  req.header("x-event-timestamp")!,
  req.header("x-event-signature")!,
);
```

### Python (`packages/python-sdk`)

```python
from stellar_event_engine import StellarEventEngineClient, verify_webhook_signature

valid = verify_webhook_signature(
    payload=raw_body,
    secret=webhook_secret,
    timestamp=headers["x-event-timestamp"],
    signature_header=headers["x-event-signature"],
)
```

---

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md).

## License

Licensed under the [MIT License](LICENSE).

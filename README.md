# Notification Service

[![CI](https://github.com/Ankitharrao/notification-service/actions/workflows/ci.yml/badge.svg)](https://github.com/Ankitharrao/notification-service/actions/workflows/ci.yml)
![TypeScript](https://img.shields.io/badge/TypeScript-6-blue)
![Node.js](https://img.shields.io/badge/Node.js-22-green)
![License](https://img.shields.io/badge/license-MIT-blue)

A distributed notification service, under active development. One API call fans a notification out to email, SMS, push and in-app channels. Delivery runs asynchronously through Kafka, with per-user rate limiting, retries and dead-letter queues.

> **Project status.** The core pipeline works end to end. **Email is delivered for real through AWS SES.** SMS and push workers run the full pipeline but **simulate** the final provider call. In-app delivery and several HLD features are **not built yet**. The [status table](#status) below is the source of truth.

---

## The problem

Applications need to notify users on several channels without:

- duplicate sends,
- one slow or failing provider blocking the others,
- losing notifications when a provider or worker goes down.

This service separates *accepting* a notification from *delivering* it. The API records the request and returns `202 Accepted` immediately. Channel workers then deliver from Kafka, at their own pace, and isolated from each other.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /api/v1/notify| API[Fastify API]
    API -->|1. idempotency check<br/>2. write PENDING row| PG[(PostgreSQL)]
    API -->|3. publish, keyed by userId| K{{Kafka<br/>topic per channel}}
    K --> EW[Email worker]
    K --> SW[SMS worker]
    K --> PW[Push worker]
    EW & SW & PW -->|token bucket| R[(Redis)]
    EW -->|send| SES[AWS SES]
    SW -.->|simulated| TW[Twilio]
    PW -.->|simulated| FCM[Firebase FCM]
    EW & SW & PW -->|attempt log, final status| PG
    EW & SW & PW -->|after 3 failed attempts| DLQ{{Dead-letter topic<br/>per channel}}
```

Each worker handles a message in five steps:

1. **Rate-limit** the user with a Redis token bucket.
2. **Render** the template.
3. **Deliver** to the provider.
4. **Log** the attempt to `delivery_logs`.
5. **Retry or dead-letter.** On failure, retry with exponential backoff and jitter: up to 3 attempts, waiting about 1s and then about 2s between them. After the third failure, publish to `notifications.<channel>.dlq` and mark the notification `FAILED`.

Design detail lives in:

- **[docs/HLD.md](docs/HLD.md):** requirements, capacity estimation, failure scenarios, trade-offs.
- **[docs/adr/](docs/adr/):** decision records.

## Status

| Capability | Status | Where |
|---|---|---|
| `POST /api/v1/notify` with Zod validation, returning 202 | ✅ Implemented | `src/api/routes/notify.ts` |
| Idempotency keys, scoped per channel (unique index) | ✅ Implemented | `notify.ts`, `prisma/schema.prisma` |
| Write `PENDING` row before publishing (durable on Kafka failure) | ✅ Implemented | `notify.ts` |
| Kafka fan-out, one topic per channel, keyed by user | ✅ Implemented | `src/kafka/producer.ts` |
| Email delivery via AWS SES v2, with templates | ✅ Implemented | `src/workers/email.worker.ts` |
| Atomic per-user token-bucket rate limiting (Redis + Lua), fails open | ✅ Implemented | `src/rate-limit/token-bucket.ts` |
| Exponential backoff with jitter, dead-letter topic after 3 attempts | ✅ Implemented | `src/utils/backoff.ts`, workers |
| Per-attempt delivery log in PostgreSQL | ✅ Implemented | `delivery_logs` table |
| Health and deep-health endpoints | ✅ Implemented | `src/api/routes/health.ts` |
| SMS worker (full pipeline, provider call simulated) | 🟡 Simulated | `src/workers/sms.worker.ts` |
| Push worker (full pipeline, provider call simulated) | 🟡 Simulated | `src/workers/push.worker.ts` |
| Republish rows stuck in `PENDING` (outbox / sweeper) | ⏳ Planned | HLD §5.1 |
| Consumer-side idempotency (skip if already `SENT`) | ⏳ Planned | HLD §5.2 |
| In-app channel (WebSocket) | ⏳ Planned | |
| User preferences and quiet hours enforcement | ⏳ Planned | schema exists, not enforced |
| Priority lanes | ⏳ Planned | priority is stored, not acted on |
| JWT authentication on the API | ⏳ Planned | plugin registered, no route guarded |
| Metrics and dashboards (Prometheus / Grafana) | ⏳ Planned | HLD §3.8 |
| Load testing | ⏳ Planned | |

### Capacity target

The HLD sizes the system for **1M notifications/day**: about 12/s on average and about 60/s at a 5× peak. **This is a design target, not measured throughput.** No load test has been run yet.

## Tech stack

| Layer | Technology | Decision record |
|---|---|---|
| Language | TypeScript (strict) | |
| HTTP | Fastify 5 + Zod | [ADR 002](docs/adr/002-fastify-vs-express.md) |
| Queue | Apache Kafka (kafkajs) | [ADR 001](docs/adr/001-kafka-vs-sqs.md) |
| Rate limiting | Redis (ioredis) + Lua token bucket | [ADR 003](docs/adr/003-redis-token-bucket.md), [ADR 005](docs/adr/005-fail-open-rate-limiting.md) |
| Database | PostgreSQL + Prisma 7 | |
| Email | AWS SES v2 | |
| Delivery semantics | At-least-once + idempotency | [ADR 004](docs/adr/004-at-least-once-delivery.md) |
| Local infra | Docker Compose (Kafka, ZooKeeper, Redis, PostgreSQL, Kafka UI) | |
| Tests / CI | Vitest, GitHub Actions with a Redis service | |

---

## Getting started

### Prerequisites

- Node.js 22+
- Docker with Docker Compose
- An AWS account with a verified SES sender, for real email. Everything else runs locally.

### Run it

```bash
git clone https://github.com/Ankitharrao/notification-service
cd notification-service
npm install

cp .env.example .env          # then fill in your values

docker compose up -d          # Kafka, ZooKeeper, Redis, PostgreSQL, Kafka UI (:8080)
npx prisma migrate dev        # create the schema
npx prisma generate           # generate the Prisma client

npm run dev                   # API on :3000 + email worker in-process
```

SMS and push workers run as separate processes:

```bash
npx tsx src/workers/run-sms-workers.ts
npx tsx src/workers/run-push-worker.ts
```

### Send a notification

`userId` and `templateId` must refer to existing rows.

```bash
curl -X POST http://localhost:3000/api/v1/notify \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "<user uuid>",
    "channels": ["EMAIL", "PUSH"],
    "templateId": "<template uuid>",
    "payload": { "name": "Asha", "link": "https://example.com" },
    "idempotencyKey": "signup-welcome-42"
  }'
```

The response is `202 Accepted`, with one entry per channel:

```json
{
  "success": true,
  "data": [
    { "notificationId": "…", "status": "QUEUED", "message": "Accepted and queued" },
    { "notificationId": "…", "status": "QUEUED", "message": "Accepted and queued" }
  ]
}
```

Sending the same `idempotencyKey` again returns the existing notifications, with `"Deduplicated — already exists"`.

## API

### `POST /api/v1/notify`

| Field | Type | Required | Notes |
|---|---|---|---|
| `userId` | UUID | ✅ | Target user |
| `channels` | `("EMAIL" \| "SMS" \| "PUSH" \| "INAPP")[]` | ✅ | At least one. `INAPP` is accepted but has no worker yet. |
| `templateId` | UUID | ✅ | Template to render |
| `payload` | `Record<string, string>` | ✅ | Values for `{{placeholders}}` |
| `priority` | `"HIGH" \| "NORMAL" \| "LOW"` | | Stored, not yet acted on |
| `scheduledAt` | ISO 8601 datetime | | Stored, not yet acted on |
| `idempotencyKey` | string | | Deduplicates per channel |

### `GET /health` · `GET /health/deep`

Liveness, and a dependency check.

## Testing

```bash
npm test                      # unit tests, no infrastructure needed
docker compose up -d redis
npm run test:integration      # token bucket against a real Redis (DB 15)
npm run lint                  # typecheck
```

| Suite | What it proves |
|---|---|
| `tests/unit/notify.route.test.ts` | Validation, per-channel fan-out, idempotency, **write-PENDING-before-publish ordering**, row stays `PENDING` when Kafka fails |
| `tests/unit/backoff.test.ts` | Delays double, jitter stays within ±20%, retries don't align |
| `tests/unit/token-bucket.fail-open.test.ts` | Limiter **fails open** on an unreachable or slow Redis, and reports it |
| `tests/integration/token-bucket.redis.test.ts` | Burst and refill behaviour, retry-after, TTL cleanup, per-user and per-channel isolation, and **atomicity under 50 concurrent consumers** |

CI runs the typecheck plus both suites on every push and pull request.

## Roadmap

In rough priority order:

1. Republish stuck `PENDING` rows (outbox poller or sweeper)
2. Consumer-side idempotency, to close the duplicate-on-crash window
3. Enforce user preferences and quiet hours
4. Load test against the 60 msg/s peak target
5. Real SMS (Twilio) and push (FCM) providers
6. In-app channel over WebSockets
7. Metrics: delivery rate, consumer lag, DLQ depth, fail-open count

## What I learned

- Designing async pipelines with explicit delivery semantics
- Trade-offs between at-least-once and exactly-once delivery
- Distributed rate limiting: why `INCR` + `EXPIRE` isn't atomic, and how a Lua token bucket fixes it
- Kafka consumer groups and partition-key ordering
- Idempotency patterns in distributed systems

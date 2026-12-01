# ADR 004: At-least-once delivery with idempotency, not exactly-once

- **Status:** Accepted
- **Related:** [HLD §5.1, §5.2, §6.1](../HLD.md)

## Context

A notification must never be silently lost. The pipeline crosses three systems that can each fail independently: PostgreSQL, Kafka, and an external provider (SES, Twilio, FCM). True exactly-once delivery is **not achievable end to end**. An external HTTP provider can accept a send and the response can still be lost, and no transaction can include the provider.

## Decision

Guarantee **at-least-once** delivery, and reduce duplicates with idempotency at the edges.

**Implemented**

- **API idempotency:** callers may send an `idempotencyKey`. It's scoped per channel (`<key>:<channel>`) and enforced by a unique index. A repeated request returns the existing notification instead of creating another.
- **Write before publish:** the API writes the notification row as `PENDING` **before** publishing to Kafka, and only marks it `QUEUED` after the publish succeeds. If Kafka is down, the row survives as a durable record and the client still gets a 202.
- **Retries, then dead-letter:** workers retry delivery with exponential backoff and jitter, up to 3 attempts, then publish to the channel's dead-letter topic. Every attempt is written to `delivery_logs`.

**Not yet implemented** (described in the HLD)

- **Republishing stuck `PENDING` rows:** a sweeper or outbox poller for rows whose publish failed.
- **Consumer-side idempotency:** skipping delivery if the row is already `SENT` when Kafka redelivers a message after a worker crash (HLD §5.2).

Until both exist, the guarantee is: **nothing accepted is lost from the database**, but a failed publish needs a republish step, and a crash right after a successful send can produce a duplicate.

## Alternatives considered

- **Exactly-once with Kafka transactions:** makes the internal Kafka-to-Kafka steps exactly-once, but cannot cover the provider call.
- **At-most-once:** commit the offset before sending. Simpler, but a crash loses the notification, which breaks the core requirement.

## Consequences

- ✅ Much simpler than chasing exactly-once, with the same practical result once consumer-side idempotency is added.
- ✅ Every attempt is auditable in `delivery_logs`.
- ❌ Users can occasionally receive a duplicate. This is an accepted cost for notifications.
- ❌ Correctness depends on the two follow-ups above. They are listed in the README roadmap.

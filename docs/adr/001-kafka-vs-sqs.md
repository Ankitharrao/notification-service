# ADR 001: Kafka over SQS for the delivery pipeline

- **Status:** Accepted
- **Related:** [HLD §3.3, §6.2](../HLD.md)

## Context

The API accepts a notification and returns 202 straight away. Delivery happens later, in channel workers. Something durable has to sit between them. It must:

- keep messages if a worker is down for a long time (a bad deploy, a provider outage),
- let email, SMS, push and in-app scale and fail independently,
- keep one user's notifications in order where possible,
- let messages that failed or were mishandled be **replayed** once the cause is fixed.

## Decision

Use **Apache Kafka** with one topic per channel (`notifications.email`, `.sms`, `.push`, `.inapp`) and one dead-letter topic per channel (`notifications.<channel>.dlq`).

- Messages are keyed by `userId`, so all of one user's messages land on the same partition and are processed in order.
- Each channel has its own consumer group (`email-workers`, …). Adding worker instances spreads partitions across them automatically.

## Alternatives considered

| | Kafka | SQS |
|---|---|---|
| Replay after consumption | Yes (reset offsets) | No (deleted once acknowledged) |
| Ordering | Per partition | Best effort (FIFO queues limit throughput) |
| Operational cost | High: brokers, ZooKeeper/KRaft, or MSK | Low: fully managed |
| Money | Higher | Lower |

## Consequences

- ✅ A worker outage is a delay, not data loss. Workers resume from their last committed offset.
- ✅ An SMS provider outage can't back up email delivery.
- ✅ Dead-lettered messages can be inspected and replayed onto the main topic.
- ❌ More infrastructure to run. Locally this means Kafka + ZooKeeper in Docker Compose.
- ❌ Ordering is only per partition. A retry that sleeps inside the consumer holds up the messages behind it on that partition. That is acceptable at the target load (~60 msg/s at peak, HLD §2), but a delay topic would remove it.
- ⚠️ At ~60 msg/s, the case for Kafka here rests on **replay and isolation, not throughput**. SQS + SNS fan-out would also be a reasonable choice if replay were dropped as a requirement.

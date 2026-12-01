# Architecture Decision Records

Each record covers one decision: the context, the choice, the alternatives considered, and what it costs.

| # | Decision | Status |
|---|---|---|
| [001](001-kafka-vs-sqs.md) | Kafka over SQS for the delivery pipeline | Accepted |
| [002](002-fastify-vs-express.md) | Fastify over Express for the HTTP API | Accepted |
| [003](003-redis-token-bucket.md) | Per-user rate limiting with a Redis token bucket in Lua | Accepted |
| [004](004-at-least-once-delivery.md) | At-least-once delivery with idempotency, not exactly-once | Accepted |
| [005](005-fail-open-rate-limiting.md) | Rate limiter fails open when Redis is unavailable | Accepted |

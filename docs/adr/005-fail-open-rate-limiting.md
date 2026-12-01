# ADR 005: Rate limiter fails open when Redis is unavailable

- **Status:** Accepted
- **Related:** [HLD §5.4, §6.3](../HLD.md), [ADR 003](003-redis-token-bucket.md)

## Context

Every worker checks the Redis token bucket before delivering. When Redis is down or slow, the worker has to pick one of two behaviours:

- **Fail closed:** treat every notification as rate-limited and send nothing until Redis recovers.
- **Fail open:** skip the check and deliver.

## Decision

**Fail open**, with a time limit and an audit trail.

- A Redis error, **or no reply within 250 ms**, counts as unavailable. The time limit matters: a Redis that is reconnecting would otherwise hold each message until ioredis gives up.
- The limiter returns `{ allowed: true, failedOpen: true }` and calls an `onFailOpen` hook. By default the hook logs `[rate-limit] FAIL-OPEN for <channel>:<user>`, so every skipped check can be audited.

PostgreSQL is deliberately treated the other way: it **fails closed**. Without it the service can't enforce idempotency or record what it sent, so continuing would risk duplicates with no audit trail (HLD §5.5).

## Alternatives considered

| | Fail open | Fail closed |
|---|---|---|
| Redis down | Deliver without limit check | Deliver nothing |
| Worst case | Some users exceed 5/hour for the length of the outage | Every user misses every notification |
| Our choice | ✅ | |

## Consequences

- ✅ A Redis outage can't stop delivery. The service's main job continues.
- ✅ Each fail-open event is logged per user and channel.
- ❌ During an outage the anti-spam guarantee is suspended. A misbehaving upstream caller could flood users until Redis recovers.
- 🔧 Future: count fail-open events as a metric and alert on it, so a long silent outage is visible.

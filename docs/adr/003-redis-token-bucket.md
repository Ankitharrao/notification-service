# ADR 003: Per-user rate limiting with a Redis token bucket in Lua

- **Status:** Accepted (replaces the original fixed-window counter)
- **Related:** [HLD §3.5](../HLD.md), [`src/rate-limit/token-bucket.ts`](../../src/rate-limit/token-bucket.ts), [ADR 005](005-fail-open-rate-limiting.md)

## Context

Each channel limits how many notifications one user can receive (currently 5 per hour per channel). This protects users from spam when an upstream bug or campaign misfires. Workers run as several horizontally scaled processes, so the limit must be **shared and race-free** across them.

The first implementation was a fixed-window counter:

```ts
const current = await redis.incr(key)
if (current === 1) await redis.expire(key, 3600)
```

It had two problems:

1. **It wasn't atomic.** `INCR` and `EXPIRE` are separate round trips. If a worker crashes between them, the counter has no TTL, and that user is rate-limited **forever**.
2. **Bursts at window edges.** A fixed window allows 5 sends at 10:59 and 5 more at 11:00, so 10 in two minutes.

## Decision

Implement a **token bucket** as a single **Lua script** run inside Redis.

- **One hash per bucket:** `ratelimit:tb:<channel>:<userId>` → `{ tokens, ts }`.
- **One atomic step:** the script reads the bucket, adds the tokens earned since `ts`, takes one if available, and writes it back. Redis runs scripts one at a time, so concurrent workers can't interleave.
- **Server time:** time comes from Redis `TIME`, so clock skew between worker hosts can't refill a bucket early.
- **Self-expiring keys:** the TTL is set to the time until the bucket would be full again. A full bucket is the same as no key, so idle users cost no memory.
- **Retry-after:** when a request is denied, the script also returns `retryAfterMs`.
- **Called once per script load:** it's called through `defineCommand` (EVALSHA, with a fallback to EVAL), so the script body isn't re-sent on every call.
- **Floating-point safety:** fractional refill uses a small epsilon and is stored with `%.17g`, so rounding error doesn't build up.

## Alternatives considered

- **Fixed window (`INCR`/`EXPIRE`):** simple, but has the two problems above. `SET NX EX` + `INCR` in a `MULTI` would fix atomicity but not the bursts.
- **Sliding-window log (sorted set):** exact, but stores one entry per send. That's more memory than one small hash per bucket.
- **GCRA:** stores a single timestamp and is equivalent to a token bucket. Equally valid. The token bucket was chosen because it maps directly to "capacity + refill rate" and to the HLD's description.

## Consequences

- ✅ Correct under concurrency. An integration test fires 50 concurrent requests from 10 connections at one bucket and checks exactly 5 succeed.
- ✅ Smooth limits. After a burst, a user gets one more notification every 12 minutes instead of 5 at the top of the hour.
- ✅ Every limiter key has a TTL. An integration test checks this.
- ❌ Logic in Lua is harder to debug than TypeScript. Mitigated by the integration suite running against a real Redis in CI.
- ↔️ A denied notification is still marked `FAILED` with status `RATE_LIMITED`, as before. Deferring it until `retryAfterMs` instead of dropping it is possible future work.

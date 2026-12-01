import Redis from 'ioredis'
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { createTokenBucket } from '../../src/rate-limit/token-bucket'

// Runs against a real Redis, because atomicity is a property of
// the Lua script executing inside Redis — a mock can't prove it.
//   docker compose up -d redis
//   npm run test:integration
// Uses DB 15 so it never touches the app's keys.

const REDIS_URL = process.env.TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/15'

let redis: Redis

beforeAll(async () => {
  redis = new Redis(REDIS_URL, { lazyConnect: true, maxRetriesPerRequest: 1 })
  await redis.connect()
})

beforeEach(async () => {
  await redis.flushdb()
})

afterAll(async () => {
  await redis.quit()
})

const T0 = 1_700_000_000_000

describe('token bucket (real Redis)', () => {
  it('allows a burst up to capacity, then denies with a retry-after', async () => {
    // 5 per hour → one token every 720s
    const limiter = createTokenBucket(redis, { name: 'email', capacity: 5, refillPerSecond: 5 / 3600 })

    for (let i = 0; i < 5; i++) {
      expect((await limiter.consume('u1', { nowMs: T0 })).allowed).toBe(true)
    }
    const denied = await limiter.consume('u1', { nowMs: T0 })

    expect(denied.allowed).toBe(false)
    expect(denied.failedOpen).toBe(false)
    expect(denied.retryAfterMs).toBe(720_000)
  })

  it('refills continuously over time rather than resetting at a window edge', async () => {
    const limiter = createTokenBucket(redis, { name: 'email', capacity: 5, refillPerSecond: 5 / 3600 })
    for (let i = 0; i < 5; i++) await limiter.consume('u1', { nowMs: T0 })

    // 719s later: still not a whole token
    expect((await limiter.consume('u1', { nowMs: T0 + 719_000 })).allowed).toBe(false)
    // 720s after the burst: exactly one token has refilled
    expect((await limiter.consume('u1', { nowMs: T0 + 720_000 })).allowed).toBe(true)
    expect((await limiter.consume('u1', { nowMs: T0 + 720_000 })).allowed).toBe(false)
  })

  it('never refills past capacity after a long idle period', async () => {
    const limiter = createTokenBucket(redis, { name: 'email', capacity: 3, refillPerSecond: 1 })
    await limiter.consume('u1', { nowMs: T0 })

    const later = T0 + 24 * 3600 * 1000
    const results = []
    for (let i = 0; i < 4; i++) results.push((await limiter.consume('u1', { nowMs: later })).allowed)

    expect(results).toEqual([true, true, true, false])
  })

  it('is atomic: 50 concurrent consumers on one bucket get exactly `capacity` tokens', async () => {
    // Separate connections, so requests genuinely race inside Redis
    // the way horizontally scaled workers would.
    const clients = Array.from({ length: 10 }, () => new Redis(REDIS_URL))
    try {
      const limiters = clients.map((c) =>
        createTokenBucket(c, { name: 'push', capacity: 5, refillPerSecond: 0.0001 })
      )
      const results = await Promise.all(
        Array.from({ length: 50 }, (_, i) => limiters[i % limiters.length].consume('hot-user', { nowMs: T0 }))
      )

      expect(results.filter((r) => r.allowed)).toHaveLength(5)
      expect(results.filter((r) => !r.allowed)).toHaveLength(45)
    } finally {
      await Promise.all(clients.map((c) => c.quit()))
    }
  })

  it('isolates buckets per user and per channel', async () => {
    const email = createTokenBucket(redis, { name: 'email', capacity: 1, refillPerSecond: 0.001 })
    const sms = createTokenBucket(redis, { name: 'sms', capacity: 1, refillPerSecond: 0.001 })

    expect((await email.consume('u1', { nowMs: T0 })).allowed).toBe(true)
    expect((await email.consume('u1', { nowMs: T0 })).allowed).toBe(false)
    expect((await email.consume('u2', { nowMs: T0 })).allowed).toBe(true)
    expect((await sms.consume('u1', { nowMs: T0 })).allowed).toBe(true)
  })

  it('always leaves a TTL on the key, so idle buckets are cleaned up', async () => {
    const limiter = createTokenBucket(redis, { name: 'email', capacity: 5, refillPerSecond: 5 / 3600 })
    await limiter.consume('u1')

    const ttl = await redis.pttl(limiter.key('u1'))
    // One token used → ~720s until full again (+1s margin)
    expect(ttl).toBeGreaterThan(700_000)
    expect(ttl).toBeLessThanOrEqual(721_000)
  })

  it('uses Redis server time when no clock is injected', async () => {
    const limiter = createTokenBucket(redis, { name: 'email', capacity: 2, refillPerSecond: 0.001 })
    expect((await limiter.consume('u1')).allowed).toBe(true)
    expect((await limiter.consume('u1')).allowed).toBe(true)
    expect((await limiter.consume('u1')).allowed).toBe(false)
  })
})
